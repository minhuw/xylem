//! Memcached protocol implementations
//!
//! The ASCII and binary codecs share the operation enum, the insert-phase
//! state, per-connection sequence numbering, and the UDP framing defined here.
//!
//! Over TCP, responses arrive in request order and match requests by their
//! per-connection sequence numbers. Over UDP (`with_udp_framing`), every
//! datagram carries memcached's frame header (see [`udp`]), and responses
//! match requests by its request id, so loss and reordering are tolerated.
//!
//! The measurement phase sends one operation or a weighted mix of them
//! (see [`MemcachedOp`]); both codecs frame every reply without knowing
//! which request it answers, as replies are self-describing: ASCII by their
//! first line, binary by their opcode.
//!
//! Error replies are counted by kind: the ASCII `ERROR`, `CLIENT_ERROR` and
//! `SERVER_ERROR` lines by keyword, and binary responses with a non-zero
//! status by the status name. A miss or a failed condition is a result, not
//! an error: the ASCII `NOT_FOUND`, `NOT_STORED` and `EXISTS` and a GET's
//! `END` without a value, and their binary statuses `KEY_ENOENT`,
//! `NOT_STORED` and `KEY_EEXISTS`.

use crate::masstree::check_verify_pattern;
use crate::workload::{
    CommandSelector, Draws, FixedCommandSelector, KeyGeneration, ValueSizeGenerator,
};
use crate::{ErrorReply, Parsed};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use xylem_common::{FastHashMap, VerificationMismatch, VerificationReport};

pub mod ascii;
pub mod binary;
mod config;
pub mod udp;

pub use ascii::MemcachedAsciiProtocol;
pub use binary::MemcachedBinaryProtocol;
pub use udp::MAX_UDP_VALUE_SIZE;

/// Operation sent in the measurement phase, shared by the ASCII and binary codecs
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemcachedOp {
    Get,
    Set,
    /// Store only if the key is absent
    Add,
    /// Store only if the key is present
    Replace,
    Delete,
    /// Add `delta` to a numeric value; a missing key is not created
    Incr {
        delta: u64,
    },
    /// Subtract `delta` from a numeric value, saturating at 0; a missing key
    /// is not created
    Decr {
        delta: u64,
    },
    /// Set a key's expiration time in seconds (0: never expires)
    Touch {
        exptime: u32,
    },
    /// Get `count` keys, each drawn from the key distribution, in one request
    MultiGet {
        count: usize,
    },
}

impl MemcachedOp {
    /// Command name, as `value_size.per_command` keys sizes
    pub fn name(&self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Set => "SET",
            Self::Add => "ADD",
            Self::Replace => "REPLACE",
            Self::Delete => "DELETE",
            Self::Incr { .. } => "INCR",
            Self::Decr { .. } => "DECR",
            Self::Touch { .. } => "TOUCH",
            Self::MultiGet { .. } => "MGET",
        }
    }

    /// Whether the operation sends a value
    fn stores(&self) -> bool {
        matches!(self, Self::Set | Self::Add | Self::Replace)
    }

    /// Number of keys per request
    fn key_count(&self) -> usize {
        match self {
            Self::MultiGet { count } => *count,
            _ => 1,
        }
    }
}

/// What the measurement phase sends: the operation mix, the keys and the
/// value sizes, shared by the ASCII and binary codecs
pub(crate) struct Workload {
    draws: Draws<RequestDraws>,
    /// Value size without a size generator
    value_size: usize,
    /// Opt-in check of every GET's reply, for the ASCII codec (`None` when disabled)
    verify: Option<VerifyState>,
}

/// Only these generators change at measurement start. Warmup GETs may still be due.
struct RequestDraws {
    /// Includes the per-command key generators, if configured
    selector: Box<dyn CommandSelector<MemcachedOp>>,
    /// Keys of operations without per-command keys
    key_gen: Option<KeyGeneration>,
    value_sizes: Option<Box<dyn ValueSizeGenerator>>,
}

/// Opt-in check of the replies to GETs over a byte stream, with Masstree's
/// value pattern and error names
#[derive(Default)]
struct VerifyState {
    seed: u64,
    value_size: usize,
    /// Sequence number and key of each connection's GETs without a reply yet
    due: FastHashMap<usize, VecDeque<(u64, Vec<u8>)>>,
    report: VerificationReport,
    stored: u64,
}

impl VerifyState {
    /// The outcome of the complete reply `reply`: that of the GET due, or else
    /// a SET's, which only `STORED` answers
    fn check<'a>(
        &mut self,
        id: (usize, u64),
        (consumed, miss, error): ResponseEnd<'a>,
        reply: &[u8],
    ) -> Parsed<'a, (usize, u64)> {
        let due = self.due.get_mut(&id.0).and_then(|due| due.pop_front_if(|get| get.0 == id.1));
        let error = match (error, due) {
            (None, Some((_, key))) => self.check_get(&key, miss, ascii::hit(reply)),
            (None, None) if reply != b"STORED\r\n" => self.check_get(b"", miss, None),
            (None, None) => {
                self.stored += 1;
                None
            }
            (Some(error), _) => Some(error_reply(error)),
        };
        Parsed::Complete { consumed, id, error, miss: false }
    }

    /// `hit` is the key and value the reply holds, if it is that of a GET that
    /// found its key; `key` is empty if no GET is due but a SET
    fn check_get(
        &mut self,
        key: &[u8],
        miss: bool,
        hit: Option<(&[u8], &[u8])>,
    ) -> Option<ErrorReply<'static>> {
        let size = self.value_size;
        let (kind, detail, offset, expected, actual) = match hit {
            None if key.is_empty() => ("ValueMismatch", "SET reply is not STORED", 0, None, None),
            None if miss => ("UnexpectedMiss", "GET key not found (miss)", 0, None, None),
            None => ("ValueMismatch", "GET reply holds no value", 0, None, None),
            Some((other, _)) if other != key => {
                ("ValueMismatch", "GET reply is for another key", 0, None, None)
            }
            Some((_, value)) if value.len() < size => {
                ("ShortValue", "GET value shorter than expected", value.len() as u64, None, None)
            }
            Some((_, value)) => match check_verify_pattern(self.seed, key, size, 0, &value[..size])
            {
                Some((at, want, got)) => {
                    ("ValueMismatch", "GET value mismatch", at, Some(want), Some(got))
                }
                None if value.len() > size => {
                    let next = Some(value[size]);
                    ("ValueMismatch", "GET value longer than expected", size as u64, None, next)
                }
                None => {
                    self.report.verified += 1;
                    return None;
                }
            },
        };
        self.report.failures += 1;
        self.report.first_mismatch.get_or_insert_with(|| VerificationMismatch {
            kind: kind.to_string(),
            key: (!key.is_empty()).then(|| String::from_utf8_lossy(key).into_owned()),
            offset,
            expected,
            actual,
            expected_len: Some(size),
            actual_len: hit.map(|(_, value)| value.len()),
            detail: detail.to_string(),
        });
        Some(ErrorReply::new(kind, detail))
    }
}

/// One measurement request to encode
pub(crate) struct NextOp {
    op: MemcachedOp,
    keys: Vec<u64>,
    /// Value size of a storage operation, 0 for others
    value_size: usize,
}

impl Workload {
    fn new(op: MemcachedOp, key_gen: Option<KeyGeneration>, value_size: usize) -> Self {
        let draws = RequestDraws {
            selector: Box::new(FixedCommandSelector::new(op)),
            key_gen,
            value_sizes: None,
        };
        Self::from_draws(draws, value_size)
    }

    fn from_draws(draws: RequestDraws, value_size: usize) -> Self {
        Self {
            draws: Draws::new(draws),
            value_size,
            verify: None,
        }
    }

    fn next(&mut self) -> NextOp {
        self.draws.active.next(self.value_size)
    }

    fn reset(&mut self) {
        self.draws.active.reset();
        if let Some(verify) = &mut self.verify {
            verify.due.clear();
            verify.report = VerificationReport::default();
            verify.stored = 0;
        }
    }
}

impl RequestDraws {
    fn next(&mut self, default_size: usize) -> NextOp {
        let op = self.selector.next_command();
        let keys = (0..op.key_count()).map(|_| self.next_key(&op)).collect();
        let value_size = match &mut self.value_sizes {
            _ if !op.stores() => 0,
            Some(sizes) => sizes.next_size_for_command(op.name()),
            None => default_size,
        };
        NextOp { op, keys, value_size }
    }

    fn next_key(&mut self, op: &MemcachedOp) -> u64 {
        if self.selector.has_per_command_keys() {
            self.selector
                .generate_key_for_command(op)
                .expect("a selector with per-command keys generates them")
        } else {
            self.key_gen.as_mut().map(|g| g.next_key()).unwrap_or(0)
        }
    }

    fn reset(&mut self) {
        self.selector.reset();
        if let Some(key_gen) = &mut self.key_gen {
            key_gen.reset();
        }
        if let Some(sizes) = &mut self.value_sizes {
            sizes.reset();
        }
    }
}

/// Insert phase state for data population before measurement
pub type InsertPhaseState = crate::workload::InsertPhaseState<Box<dyn ValueSizeGenerator>>;

impl std::fmt::Debug for InsertPhaseState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InsertPhaseState").field("offsets", &self.offsets).finish()
    }
}

impl InsertPhaseState {
    /// Create new insert phase state
    pub fn new(
        key_count: u64,
        value_size: usize,
        key_gen: Option<crate::workload::KeyGeneration>,
    ) -> Self {
        let sizes = Box::new(crate::workload::FixedSize::new(value_size));
        Self::with_value_sizes(key_count, sizes, key_gen)
    }

    /// Create new insert phase state with a value size generator
    pub fn with_value_sizes(
        key_count: u64,
        value_sizes: Box<dyn ValueSizeGenerator>,
        key_gen: Option<crate::workload::KeyGeneration>,
    ) -> Self {
        Self::range(key_count, value_sizes).with_keys(key_gen.as_ref())
    }

    /// Get next value size for an insert (`SET`) request
    pub fn next_value_size(&mut self) -> usize {
        self.value_size.next_size_for_command("SET")
    }
}

/// Return the next sequence number for `conn_id` and advance it; numbering starts at 0
fn next_conn_seq(conn_seq: &mut HashMap<usize, u64>, conn_id: usize) -> u64 {
    let seq = conn_seq.entry(conn_id).or_insert(0);
    let result = *seq;
    *seq += 1;
    result
}

/// Frame a request body for UDP with its sequence number as the request id
fn frame_udp_request(seq: u64, body: Vec<u8>, framing: Option<&udp::UdpFraming>) -> Vec<u8> {
    match framing {
        Some(_) => udp::frame_request(seq as u16, &body),
        None => body,
    }
}

/// Length, whether the lookup missed, and any error kind and text
type ResponseEnd<'r> = (usize, bool, Option<(&'static str, &'r [u8])>);

/// The error reply of an error with `kind` and text `text`
fn error_reply<'r>((kind, text): (&'static str, &'r [u8])) -> ErrorReply<'r> {
    ErrorReply::from_bytes(kind.as_bytes(), text)
}

/// Parse one response datagram for a codec whose complete responses end
/// where `response_end` says (`Ok(None)` while incomplete)
///
/// Consumes the whole datagram. Returns the request ID once the datagram
/// completes a response; a reassembled response must be exactly one
/// complete response of the codec.
fn parse_udp_response<'a>(
    framing: &mut udp::UdpFraming,
    conn_send_seq: &HashMap<usize, u64>,
    conn_id: usize,
    datagram: &'a [u8],
    response_end: impl for<'r> FnOnce(&'r [u8]) -> anyhow::Result<Option<ResponseEnd<'r>>>,
) -> anyhow::Result<Parsed<'a, (usize, u64)>> {
    let sent = conn_send_seq.get(&conn_id).copied().unwrap_or(0);
    let Some((seq, response)) = framing.receive(conn_id, sent, datagram)? else {
        return Ok(Parsed::Absorbed(datagram.len()));
    };
    let (end, miss, error) = match &response {
        Cow::Borrowed(payload) => {
            let end = response_end(payload)?;
            let error = end.and_then(|(_, _, error)| error).map(error_reply);
            (end.map(|e| e.0), end.is_some_and(|e| e.1), error)
        }
        // A reassembled response is gone after this call, so only its
        // static kind is kept
        Cow::Owned(payload) => {
            let end = response_end(payload)?;
            let error =
                end.and_then(|(_, _, error)| error).map(|(kind, _)| ErrorReply::new(kind, kind));
            (end.map(|e| e.0), end.is_some_and(|e| e.1), error)
        }
    };
    anyhow::ensure!(
        end == Some(response.len()),
        "Memcached UDP response of {} bytes is not one complete response",
        response.len()
    );
    Ok(Parsed::Complete {
        consumed: datagram.len(),
        id: (conn_id, seq),
        error,
        miss,
    })
}
