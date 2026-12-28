//! Protocol contract shared by protocol implementations and the worker.
//!
//! `xylem-protocols` and `xylem-core` both re-export these items, so a
//! protocol implementation can be passed to the worker directly.

use crate::Request;
use std::fmt::Debug;
use std::hash::Hash;

/// What [`Protocol::parse_response`] found at the start of its data
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parsed<'a, Id> {
    /// The response at the start is incomplete; nothing is consumed
    Incomplete,
    /// The first `n` bytes complete no request (see [`Protocol::parse_response`])
    Absorbed(usize),
    /// The first `consumed` bytes complete the request `id`
    Complete {
        consumed: usize,
        id: Id,
        /// Set when the response is an error reply: the server answered,
        /// but the request failed
        error: Option<ErrorReply<'a>>,
        /// True when a lookup found none of its keys
        miss: bool,
    },
}

impl<'a, Id> Parsed<'a, Id> {
    /// A complete successful response of `consumed` bytes to request `id`
    pub fn ok(consumed: usize, id: Id) -> Self {
        Self::Complete { consumed, id, error: None, miss: false }
    }

    /// A complete error reply of `consumed` bytes to request `id`
    pub fn error(consumed: usize, id: Id, error: ErrorReply<'a>) -> Self {
        let error = Some(error);
        Self::Complete { consumed, id, error, miss: false }
    }

    /// Bytes consumed; zero when incomplete
    pub fn consumed(&self) -> usize {
        match *self {
            Self::Incomplete => 0,
            Self::Absorbed(consumed) | Self::Complete { consumed, .. } => consumed,
        }
    }

    /// Convert the request ID, keeping everything else
    pub fn map_id<T>(self, f: impl FnOnce(Id) -> T) -> Parsed<'a, T> {
        match self {
            Self::Incomplete => Parsed::Incomplete,
            Self::Absorbed(consumed) => Parsed::Absorbed(consumed),
            Self::Complete { consumed, id, error, miss } => {
                Parsed::Complete { consumed, id: f(id), error, miss }
            }
        }
    }
}

/// A complete response that reports a failed request, such as a Redis `-ERR`
/// reply or an HTTP 503
///
/// Both strings borrow from the parsed data or are static, so reporting an
/// error reply allocates nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorReply<'a> {
    /// Short, stable class of the error, by which error replies are counted:
    /// the Redis error code (`"WRONGTYPE"`), the HTTP status (`"503"`), ...
    pub kind: &'a str,
    /// The reply as text, for error messages: the Redis error line, the HTTP
    /// status line, ... It may be just the kind.
    pub message: &'a str,
}

impl<'a> ErrorReply<'a> {
    pub fn new(kind: &'a str, message: &'a str) -> Self {
        Self { kind, message }
    }

    /// An error reply from raw bytes, each cut to its longest valid UTF-8 prefix
    pub fn from_bytes(kind: &'a [u8], message: &'a [u8]) -> Self {
        Self::new(utf8_prefix(kind), utf8_prefix(message))
    }
}

/// The longest prefix of `bytes` that is valid UTF-8
fn utf8_prefix(bytes: &[u8]) -> &str {
    match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) => std::str::from_utf8(&bytes[..error.valid_up_to()])
            .expect("the bytes before the first invalid one are valid UTF-8"),
    }
}

/// Most operations a protocol may declare; see [`Protocol::operations`]
pub const MAX_OPERATIONS: usize = 16;

/// Role of a connection the worker opens for a traffic group; see
/// [`Protocol::connection_roles`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionRole {
    /// Carries the group's load: one of its configured connections, with a
    /// traffic policy and statistics
    Load,
    /// Opened for the protocol's own use, such as an NVMe/TCP admin queue.
    /// It has no traffic policy and sends only setup requests
    /// ([`crate::RequestMeta::is_setup`]) and protocol-driven data
    /// ([`Outbox::data`]), so nothing on it is measured. A request that is no
    /// setup request fails the run.
    Control,
}

/// What a protocol asks the worker to do after it parsed received data; see
/// [`Protocol::drain_outbox`]
#[derive(Debug)]
pub struct Outbox {
    /// Bytes to send on the connection the data arrived on, in order, before
    /// its next request: an NVMe/TCP H2CData PDU answering an R2T, an HTTP/2
    /// SETTINGS acknowledgement or WINDOW_UPDATE, ... They are no requests:
    /// nothing waits for a reply to them and they carry no latency.
    pub data: Vec<u8>,
    /// How many bytes the worker takes now: `usize::MAX`, the default, for
    /// all there are, and 0 for none. A protocol whose messages are large
    /// gives at most this many bytes of their payload (their headers may
    /// come on top), subtracts them, and sets `rest`. One whose driven bytes
    /// are few may ignore both and give them all.
    pub room: usize,
    /// What the protocol holds back for this connection after `data`
    pub rest: Rest,
    /// Connections of the same traffic group whose [`Protocol::can_send`] may
    /// have turned true because of the parsed data, such as I/O queues whose
    /// admin queue just connected. The worker reschedules them.
    pub wake: Vec<usize>,
}

impl Default for Outbox {
    fn default() -> Self {
        Self {
            data: Vec::new(),
            room: usize::MAX,
            rest: Rest::Nothing,
            wake: Vec::new(),
        }
    }
}

/// What a protocol holds back of a connection's driven bytes; see
/// [`Outbox::rest`]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Rest {
    /// Nothing: it has given all it can give now
    #[default]
    Nothing,
    /// Whole messages. What it has given ends where a message ends, so a
    /// request may go out before the next one.
    WholeMessages,
    /// The rest of a message it has given a part of. Nothing else may go out
    /// on the connection before that message is complete: no request, and no
    /// other driven bytes.
    OpenMessage,
}

impl Outbox {
    /// Whether the protocol asked for nothing
    pub fn is_empty(&self) -> bool {
        self.data.is_empty() && self.wake.is_empty() && self.rest == Rest::Nothing
    }
}

/// First payload verification mismatch observed by a protocol
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerificationMismatch {
    pub kind: String,
    pub key: Option<String>,
    pub offset: u64,
    pub expected: Option<u8>,
    pub actual: Option<u8>,
    pub expected_len: Option<usize>,
    pub actual_len: Option<usize>,
    pub detail: String,
}

/// Aggregated payload verification summary for one protocol instance / group
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerificationReport {
    pub verified: u64,
    pub failures: u64,
    pub first_mismatch: Option<VerificationMismatch>,
}

impl VerificationReport {
    pub fn merge(&mut self, other: Self) {
        self.verified += other.verified;
        self.failures += other.failures;
        if self.first_mismatch.is_none() {
            self.first_mismatch = other.first_mismatch;
        }
    }
}

/// Application protocol trait for generating requests and parsing responses
/// with request ID tracking
pub trait Protocol: Send {
    /// Type of request ID used by this protocol
    type RequestId: Eq + Hash + Clone + Copy + Debug;

    /// Generate the next request for a connection
    ///
    /// The protocol generates the request based on its internal state
    /// (command selector, key generator, value size, etc.)
    ///
    /// # Arguments
    /// * `conn_id` - Connection identifier (for protocols that need per-connection state)
    ///
    /// # Returns
    /// A Request containing data, ID, and metadata where metadata indicates
    /// whether this is a warm-up request (stats should not be collected)
    fn next_request(&mut self, conn_id: usize) -> Request<Self::RequestId>;

    /// Generate once, optionally reusing `storage` for the returned frame. Its
    /// previous contents are disposable. Ownership of the result is the same
    /// as for [`Self::next_request`], including through transport retries.
    fn next_request_in(&mut self, conn_id: usize, storage: Vec<u8>) -> Request<Self::RequestId> {
        drop(storage);
        self.next_request(conn_id)
    }

    /// Parse the response at the start of `data`
    ///
    /// # Arguments
    /// * `conn_id` - Connection identifier (for protocols that need per-connection state)
    /// * `data` - Response data buffer
    ///
    /// Returns [`Parsed::Complete`] with the bytes consumed and the request
    /// ID once a complete response is found, and [`Parsed::Incomplete`]
    /// while it is not.
    ///
    /// # Error replies
    ///
    /// A complete response that reports a failed request (a Redis error, an
    /// HTTP 4xx or 5xx, ...) is still `Complete`, with an [`ErrorReply`]
    /// whose kind and message borrow from `data` or are static. It completes
    /// its request like any response; the traffic group's `on_error` setting
    /// decides whether it is counted or fails the run. `Err` is for bytes
    /// that cannot be framed or understood, and for failed connection setup
    /// (a rejected AUTH, a failed handshake): either fails the run.
    ///
    /// # Byte streams
    ///
    /// On a stream transport (TCP, Unix, ntcp), `data` holds every byte not
    /// yet consumed, across reads. `Absorbed(n)` consumes `n` bytes that
    /// complete no request: a PDU that is no response (an NVMe/TCP R2T) or a
    /// leading part of one, which lets a parser stream a response longer than
    /// the receive buffer. They count toward the next completed response's
    /// bytes. A stateful parser must not change its state when it returns
    /// `Incomplete`: the same bytes come again with more after them.
    ///
    /// # Datagrams
    ///
    /// On a datagram transport (`ConnectionGroup::is_datagram`, e.g. UDP),
    /// `data` is one received datagram, or the part of it earlier calls left
    /// unconsumed; it never contains bytes of another datagram. Two things
    /// differ from byte streams:
    /// - `Absorbed(n)` with `n > 0` absorbs `n` bytes that complete no
    ///   request yet, such as one fragment of a multi-datagram response, a
    ///   duplicate, or a reply to an unknown request ID.
    /// - A datagram is never completed by a later one: bytes left when the
    ///   parser consumes nothing are an error.
    ///
    /// A returned request ID that is no longer pending (its request timed
    /// out) is dropped by the caller and counted as a late response.
    fn parse_response<'a>(
        &mut self,
        conn_id: usize,
        data: &'a [u8],
    ) -> anyhow::Result<Parsed<'a, Self::RequestId>>;

    /// Opt in after setup/preload on this live connection. Until close or
    /// reset, every next request is a load request expecting a reply, always
    /// eligible when credit is free. There is no quota, unsolicited traffic,
    /// driven output or cross-connection wakeup. Framing remains unchanged.
    fn steady_request_response(&self, _conn_id: usize) -> bool {
        false
    }

    /// Check if the protocol is ready to send a request on this connection
    ///
    /// This allows protocols to impose their own constraints beyond pipeline depth.
    /// For example, protocols that require handshakes (like Masstree) can return
    /// false until the handshake completes, preventing duplicate handshake requests
    /// from filling the pipeline with the same request ID.
    ///
    /// # Arguments
    /// * `conn_id` - Connection identifier
    ///
    /// # Returns
    /// true if the protocol is ready to generate a request for this connection
    ///
    /// The worker asks when it schedules the connection, and may ask for its
    /// next request any time later. So once true, it must stay true until
    /// that request: only the connection's own requests and received data may
    /// turn it false, not data received on another connection.
    ///
    /// Default implementation always returns true (no protocol-level constraints).
    fn can_send(&self, _conn_id: usize) -> bool {
        true
    }

    /// Check if the connection is still in connection setup: it has setup
    /// requests ([`crate::RequestMeta::is_setup`]) left to send, or a setup
    /// reply to wait for
    ///
    /// While this is true, the worker sends the connection's requests as soon
    /// as `can_send` allows, off its intended schedule, so a rate-driven
    /// connection does not wait for its intended send times to set up. Its
    /// schedule starts once setup is done. Return true only while the next
    /// request will be a setup request or a setup reply is pending. A
    /// connection error while it is true, a true once the setup timeout
    /// after the connection's connect passed, or a true at the end of the
    /// run, fails the run.
    ///
    /// Default implementation returns false: any setup requests wait for the
    /// connection's intended send times like other requests.
    fn setup_pending(&self, _conn_id: usize) -> bool {
        false
    }

    /// Check if the connection's next request, once its setup is done, is a
    /// preload request: warmup that fills the server before measurement,
    /// such as an insert phase's SETs
    ///
    /// While any connection of any thread reports it, no thread measures.
    /// The worker sends preload and setup requests as soon as `can_send`
    /// allows, off every schedule, holds every other request, and starts the
    /// measured run, every schedule and the measured window once every
    /// connection of every thread has neither setup nor preload left nor a
    /// reply pending. So true must mean that the next request will be a
    /// warmup request, from the connection's setup on; a measurement request
    /// in its place fails the run. It may turn false on any request of the
    /// group, which is how connections share one insert phase. A connection
    /// error, an error reply, or a timed-out request during preload fails
    /// the run, and so does a thread that gets no data for the setup timeout
    /// while preloading.
    ///
    /// Default implementation returns false: no preload.
    fn preload_pending(&self, _conn_id: usize) -> bool {
        false
    }

    /// The roles of the connections to open for a traffic group whose
    /// threads each have `load` connections (`connections_per_thread`), in
    /// the order to open them
    ///
    /// It must hold exactly `load` [`ConnectionRole::Load`] entries. A
    /// protocol whose sessions span connections adds
    /// [`ConnectionRole::Control`] ones: NVMe/TCP opens an admin queue before
    /// each controller's I/O queues. The worker passes the IDs it opened to
    /// [`Self::bind_connections`] before the run.
    ///
    /// Default implementation returns `load` load connections.
    fn connection_roles(&self, load: usize) -> Vec<ConnectionRole> {
        vec![ConnectionRole::Load; load]
    }

    /// The IDs of the connections the worker opened for this protocol, in
    /// the order of [`Self::connection_roles`]; called once, before the run
    ///
    /// Default implementation does nothing.
    fn bind_connections(&mut self, _conn_ids: &[usize]) {}

    /// Move what the protocol asks of the worker after parsing data received
    /// on `conn_id` into `outbox`, which the worker passes empty
    ///
    /// The worker calls it after each read it parsed on `conn_id`, sends
    /// [`Outbox::data`] on `conn_id` through the transport before any further
    /// request, and reschedules the connections in [`Outbox::wake`]. The
    /// bytes count as sent bytes on a load connection, never as a request.
    ///
    /// # Large messages
    ///
    /// Handing over a large message takes time in which requests on other
    /// connections fall due. A protocol may therefore give its driven bytes
    /// in pieces of at most [`Outbox::room`], and say in [`Outbox::rest`]
    /// what it holds back. The worker sends the requests that are due, then
    /// calls again for the next piece, without another read. While the
    /// connection takes no more bytes, it leaves no room; it goes on once
    /// the connection is writable.
    ///
    /// - With room, a protocol that holds something back gives at least one
    ///   byte.
    /// - After [`Rest::OpenMessage`], the next bytes it gives are the rest of
    ///   that message, whatever it parsed since.
    /// - The worker sends nothing on the connection between two pieces of one
    ///   message. A request that falls due there goes out right after the
    ///   message, before the next one.
    /// - A connection must not be replaced (`max_requests_per_connection`)
    ///   while the protocol holds something back for it: that panics.
    ///
    /// Default implementation leaves `outbox` empty.
    fn drain_outbox(&mut self, _conn_id: usize, _outbox: &mut Outbox) {}

    /// Names of the operations whose requests the results also report apart,
    /// such as `["read", "write"]`: the requests completed, the throughput
    /// and the latency of each, as fio reports a mixed job
    ///
    /// The list is fixed for the protocol's lifetime, and holds at most
    /// [`MAX_OPERATIONS`] distinct names. A protocol that declares
    /// operations sets [`crate::RequestMeta::operation`] to its index in
    /// this list on every measurement request, so that the operations'
    /// requests partition the group's; a measurement request without one
    /// fails the run's results. It completes no request otherwise: no
    /// unsolicited response ([`Self::accepts_unsolicited_responses`]) and no
    /// error reply on a closed connection ([`Self::on_connection_closed`]).
    ///
    /// Default implementation declares none.
    fn operations(&self) -> &'static [&'static str] {
        &[]
    }

    /// Clear only the previous load’s verification figures.
    fn reset_verification(&mut self) {}

    /// Payload verification summary if opt-in verification is enabled on this protocol
    fn verification_report(&self) -> Option<VerificationReport> {
        None
    }

    /// Successful replies exempt from payload verification, over the same
    /// interval as `verification_report` (for example, SET acknowledgements).
    fn verification_exempt(&self) -> u64 {
        0
    }

    /// Whether this protocol wants the worker to read from a connection even
    /// when `pending_count() == 0` (e.g. unidirectional server -> client stream).
    fn accepts_unsolicited_responses(&self) -> bool {
        false
    }

    /// Whether the peer ends each connection itself once it answered the
    /// connection's last request (`max_requests_per_connection`), as an HTTP
    /// server does for `Connection: close`.
    ///
    /// A transport for which it matters who closes first (ntcp, whose
    /// TIME-WAIT holds the port of the side that does) then waits for the
    /// peer's end before its own. A peer that never ends its connections
    /// fails the run there.
    fn peer_closes(&self) -> bool {
        false
    }

    /// Whether this protocol has completed its configured work quota (e.g. a
    /// byte-limited bulk stream). The worker stops early once every group is
    /// done and has no queued writes or pending responses.
    fn is_done(&self) -> bool {
        false
    }

    /// Called when the worker transitions from preload/warmup into the
    /// measurement window. Allows stateful streaming protocols to anchor
    /// measurement byte accounting without resetting TCP stream offsets.
    fn on_measurement_start(&mut self) {}

    /// Called when a connection closes unexpectedly (e.g. EOF or I/O error).
    /// Protocols tracking an in-flight streaming response can clean up per-connection
    /// state and optionally report a named error reply (e.g. `ShortBody`), which
    /// completes the request sent longest ago of those without a response.
    fn on_connection_closed(&mut self, _conn_id: usize) -> Option<ErrorReply<'static>> {
        None
    }

    /// Protocol name
    fn name(&self) -> &'static str;

    /// Reset protocol state
    fn reset(&mut self);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsed_reports_consumed_bytes_and_maps_ids() {
        let error = ErrorReply::new("ERR", "ERR boom");
        assert_eq!(Parsed::<u8>::Incomplete.consumed(), 0);
        assert_eq!(Parsed::<u8>::Absorbed(4).consumed(), 4);
        assert_eq!(Parsed::ok(5, 1u8).consumed(), 5);
        assert_eq!(Parsed::error(7, 1u8, error).map_id(u64::from), Parsed::error(7, 1u64, error));
        assert_eq!(Parsed::<u8>::Absorbed(4).map_id(u64::from), Parsed::Absorbed(4));
    }

    #[test]
    fn error_reply_text_is_its_longest_utf8_prefix() {
        assert_eq!(ErrorReply::from_bytes(b"OOM", b"OOM full"), ErrorReply::new("OOM", "OOM full"));
        assert_eq!(ErrorReply::from_bytes(b"E\xff", b"\xffx"), ErrorReply::new("E", ""));
        // A character cut short is dropped whole
        assert_eq!(ErrorReply::from_bytes("é".as_bytes(), &"aé".as_bytes()[..2]).message, "a");
    }
}
