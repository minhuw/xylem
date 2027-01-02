//! Connection management with pipelining support
//!
//! This module implements Lancet-style connection pooling, allowing multiple
//! outstanding requests per connection for higher throughput.
//!
//! Uses `ConnectionGroup` internally for efficient I/O multiplexing - a single
//! poll syscall checks all connections in the pool.

use crate::scheduler::dispatch::WriteWaits;
use crate::scheduler::ready_heap::SlotKey;
use crate::scheduler::{GroupDispatcher, Policy, ReadyHeap};
use crate::stats::{LatencyBreakdown, MAX_ERROR_KINDS, MAX_ERROR_KIND_LEN, OTHER_ERROR_KIND};
use crate::traffic_group::OnError;
use crate::Result;
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::net::SocketAddr;
use std::time::Duration;
use xylem_common::{ConnectionRole, ErrorReply, FastHashMap, Parsed, Protocol, Rest};
use xylem_transport::{
    Closer, ConnectionGroup, KernelTimestamp, RecvOutcome, SendProgress, Timestamp,
    TransportFactory, TxRange, TxTimestampInfo,
};

/// TX counter subrange for a request ending at `request_end` inside a write
/// that advanced `sent_bytes` from `before` to `after`.
fn tx_subrange(range: TxRange, request_end: u64, after: u64, before: u64) -> TxRange {
    if request_end == after {
        range
    } else {
        TxRange {
            start: range.start,
            end: range.start.wrapping_add((request_end - before) as u32),
        }
    }
}

/// Wrapping less-than-or-equal comparison for u32 counters
///
/// Returns true if `a <= b` accounting for wrapping.
/// Uses signed arithmetic: if (a - b) as i32 <= 0, then a <= b in wrapping sense.
/// This works correctly when the difference is less than 2^31 (~2 billion).
///
/// # Assumptions
///
/// The outstanding data between oldest pending request and newest TX timestamp
/// must be less than the wrap threshold. This is safe in practice:
/// - **TCP**: Counter tracks bytes. With typical max_pending of 64-256 requests
///   and 64KB max request size, that's at most 16MB outstanding per connection.
///   Would need ~32,000 connections each with 64KB max pipeline to hit 2GB.
/// - **UDP**: Counter tracks packets. With typical max_pending of 64-256,
///   we're far below the ~2 billion packet threshold.
#[inline]
fn wrapping_le(a: u32, b: u32) -> bool {
    (a.wrapping_sub(b) as i32) <= 0
}

/// Maximum size of an individual response or incomplete frame
/// Increased to support large values (e.g., YCSB workloads with 10KB+ values)
/// With RESP protocol overhead, 64KB supports ~50KB values
const MAX_PAYLOAD: usize = 65536; // 64KB

/// The most bytes a parse failure shows before its cursor (see
/// [`ParseFailure`]): several whole responses of a small-response protocol
const FAILURE_WINDOW: usize = 512;

/// Where a connection's response stream failed: an error the protocol
/// returned parsing it, or a response it parsed that the stream cannot have
/// (more bytes than received, larger than the payload limit, or for no
/// request sent); for the worker's error log
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParseFailure {
    /// Stream offset of the cursor, at the failing response: the bytes of
    /// the receive stream the protocol consumed before it, on the current
    /// socket (on a datagram connection, of the datagrams before it and of
    /// its own before the cursor)
    pub consumed: u64,
    /// Bytes received from the cursor on, not parsed
    pub unparsed: usize,
    /// Up to [`FAILURE_WINDOW`] bytes right before the cursor that are
    /// still in the receive buffer: those of the read the cursor is in and
    /// the partial frame carried into it; none at the start of a read that
    /// follows a whole frame
    pub before: Vec<u8>,
    /// Every byte from the cursor on, unparsed: `unparsed` bytes, at most
    /// the receive buffer's
    pub after: Vec<u8>,
    /// The request of the last response matched on the socket, by its
    /// `Debug` form
    pub last_matched: Option<String>,
    /// The requests sent longest ago that are still awaiting responses: the
    /// one the failing response should have answered, or every request of
    /// the write that sent it, if it carried more
    pub oldest_outstanding: Vec<String>,
    /// Requests sent and awaiting responses
    pub outstanding: usize,
    /// Requests queued but not yet taken by the transport
    pub queued: usize,
}

/// Queued bytes at which a connection writes its queue without waiting for
/// the round's flush. A round of large requests then reaches the peer in
/// parts, so the peer works on the first while the rest are built, instead
/// of the two taking turns: 4 KiB NVMe/TCP writes at queue depth 32 went
/// from 290k to 430k a second against SPDK's target. Small writes cost the
/// peer and the sender more per byte: at 8 KiB the same writes slow down.
pub(crate) const WRITE_BATCH_BYTES: usize = 32 * 1024;

/// Traffic group configuration: (group_id, target, conn_count, max_pending_per_conn, policy_scheduler)
pub type TrafficGroupConfig =
    (usize, SocketAddr, usize, usize, Box<dyn crate::scheduler::PolicyScheduler>);

/// Unix traffic group configuration: (group_id, path, conn_count, max_pending_per_conn, policy_scheduler)
/// Uses String paths instead of SocketAddr for Unix domain sockets
pub type UnixTrafficGroupConfig =
    (usize, String, usize, usize, Box<dyn crate::scheduler::PolicyScheduler>);

/// Traffic group configuration with either target type, as used by the pool builder:
/// (group_id, target, conn_count, max_pending_per_conn, policy_scheduler)
type GroupConfig<Target> =
    (usize, Target, usize, usize, Box<dyn crate::scheduler::PolicyScheduler>);

/// Connection IDs and addresses of new connections, one for each target, or the
/// index of the target whose connection failed, and why
type AddedConnections = std::result::Result<Vec<(usize, SocketAddr)>, (usize, crate::Error)>;

/// A new connection of a traffic group
struct Opened {
    role: ConnectionRole,
    /// See [`ConnectionState::opened_ns`]
    opened_ns: u64,
    connection_id: usize,
    address: SocketAddr,
}

/// Timeout for stale TX queue entries (1 minute in nanoseconds)
/// Entries older than this are cleaned up to prevent memory leaks from lost packets
const TX_QUEUE_STALE_TIMEOUT_NS: u64 = 60_000_000_000;

/// How long a connection with a request under way must have moved no byte in
/// either direction to count as stalled (see [`ConnectionReport::stalled`])
///
/// It is the default drain timeout: a measurement request that is left without
/// a response for that long counts as timed out, which fails a run by default,
/// so a connection that stands still for no less is judged no harder. With a
/// shorter drain timeout the time stays, as requests under way are normal then.
pub const STALL_TIME: Duration = Duration::from_secs(1);

/// Default for [`ConnectionPool::set_tx_timestamp_timeout`]
pub const DEFAULT_TX_TIMESTAMP_TIMEOUT: Duration = Duration::from_millis(10);

/// Default timeout for a non-blocking TCP reconnect handshake (5 seconds)
const CONNECT_TIMEOUT_NS: u64 = 5_000_000_000;

/// Most timed-out request IDs a connection remembers to recognise their late
/// responses; the oldest are forgotten first
const TIMED_OUT_MEMORY: usize = 4096;

/// Cap on the initial hash-map capacity allocated per connection in
/// [`ConnectionState::new`]; larger `max_pending_requests` values grow on demand
const INITIAL_PENDING_CAPACITY: usize = 64;

/// Maximum requests kept in flight per connection during preload
/// ([`Protocol::preload_pending`]). Kept independent of
/// `max_pending_requests` so a large open-loop cap does not turn
/// unmeasured preload into an unthrottled burst.
const PRELOAD_MAX_PENDING: usize = 1;

/// Kind of an error reply, numbered by the connection that received it; see
/// [`ConnectionPool::error_kind`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorKindId(u8);

impl ErrorKindId {
    /// Every kind after the first [`MAX_ERROR_KINDS`] of a connection
    const OTHER: Self = Self(u8::MAX);
}

/// A request completed by its response, as the receive path returns it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Completion<ReqId> {
    /// The request's ID
    pub id: ReqId,
    /// The request's send lag plus its service latency, from the send to the
    /// receive timestamp
    pub latency: Duration,
    /// Whether the request was a warmup (or setup) request, whose stats are
    /// not collected
    pub is_warmup: bool,
    /// Whether the request was scheduled before the measurement window.
    pub timed_warmup: bool,
    /// Bytes the response took: those the protocol consumed, plus those it
    /// absorbed before it ([`Parsed::Absorbed`])
    pub bytes_consumed: usize,
    /// Set for an error reply; see [`ConnectionPool::error_kind`]
    pub error: Option<ErrorKindId>,
    /// Whether this lookup found none of its keys
    pub miss: bool,
    /// Where the latency went. The worker records it only for a successful
    /// response, as it records only those latencies in the latency
    /// distribution.
    pub breakdown: LatencyBreakdown,
    /// The response came before its request's kernel TX timestamp: the
    /// request is complete, but its latency sample waits for the stamp and
    /// comes from [`ConnectionPool::take_deferred`]. `latency` and
    /// `breakdown` are then the ones measured so far, in cycles, which only
    /// the traffic policy gets.
    pub deferred: bool,
    /// True when this completion came from an unsolicited server payload on a
    /// protocol where [`Protocol::accepts_unsolicited_responses`] is true and
    /// no matching request was in `pending`.
    pub unsolicited: bool,
    /// The request's operation ([`xylem_common::RequestMeta::operation`]);
    /// `None` for an unsolicited response
    pub operation: Option<u8>,
}

/// A writable connection can finish a send after the poll and read its
/// reply alongside older replies. Only those new sends need a later sample.
struct ReadTime {
    timestamp: Timestamp,
    after_write: Option<Timestamp>,
}

impl ReadTime {
    fn new(timestamp: Timestamp) -> Self {
        Self { timestamp, after_write: None }
    }

    fn for_send(&mut self, sent: Timestamp) -> Timestamp {
        if self.timestamp.cycles() >= sent.cycles() {
            return self.timestamp;
        }
        // Later sends share only the cycle sample. Their replies may end in
        // different packets of this read.
        let now = *self.after_write.get_or_insert_with(Timestamp::now);
        self.timestamp.kernel().map_or(now, |kernel| now.with_kernel(kernel))
    }
}

/// A read usually finishes one response. Extra coalesced completions reuse
/// the worker's overflow storage. A parse error discards the current batch
/// before feedback or reporting.
pub(crate) struct ReadBatch<Id> {
    first: Option<Completion<Id>>,
    extra: Vec<Completion<Id>>,
    limit: usize,
    offset: usize,
    /// Resume at `offset` with the original length, stamp for per-byte
    /// lookups and post-write sample. No other read can intervene.
    resume: Option<(usize, Timestamp, ReadTime)>,
}

impl<Id> ReadBatch<Id> {
    pub fn new() -> Self {
        Self {
            first: None,
            extra: Vec::new(),
            limit: usize::MAX,
            offset: 0,
            resume: None,
        }
    }
    pub fn start_read(&mut self, limit: usize) {
        self.limit = limit;
        self.offset = 0;
        self.resume = None;
    }
    pub fn has_more(&self) -> bool {
        self.resume.is_some()
    }
    pub fn is_empty(&self) -> bool {
        self.first.is_none()
    }
    fn clear_completions(&mut self) {
        self.first = None;
        self.extra.clear();
    }
    fn push(&mut self, response: Completion<Id>) {
        if self.first.is_none() {
            self.first = Some(response);
        } else {
            self.extra.push(response);
        }
    }
    pub fn iter(&self) -> impl Iterator<Item = &Completion<Id>> {
        self.first.iter().chain(&self.extra)
    }
    fn into_vec(self) -> Vec<Completion<Id>> {
        self.first.into_iter().chain(self.extra).collect()
    }
}

/// The latency sample of a measurement request whose successful response
/// came before its kernel TX timestamp, taken once the stamp arrived or the
/// wait for it ended; see [`ConnectionPool::take_deferred`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeferredSample {
    pub group_id: usize,
    pub connection_id: usize,
    /// When the response was received (a `timing::time_ns` value): the
    /// sample belongs to that time's bucket and window
    pub received_ns: u64,
    /// Bytes the response took, like [`Completion::bytes_consumed`]
    pub bytes: usize,
    /// Send lag plus service latency, like [`Completion::latency`]
    pub latency: Duration,
    /// Kernel split with the TX timestamp, or the cycles without one
    /// ([`crate::stats::SplitMiss::Tx`])
    pub breakdown: LatencyBreakdown,
    /// The request's operation, like [`Completion::operation`]
    pub operation: Option<u8>,
}

/// A completed measurement request waiting for its kernel TX timestamp
#[derive(Debug)]
struct DeferredResponse {
    send_ts: Timestamp,
    send_lag: Duration,
    recv_ts: Timestamp,
    bytes: usize,
    received_ns: u64,
    connect_start_ts: Option<Timestamp>,
    operation: Option<u8>,
}

impl DeferredResponse {
    /// Its sample, with `tx` as its send's kernel TX timestamp if it arrived
    fn sample(
        self,
        group_id: usize,
        connection_id: usize,
        tx: Option<KernelTimestamp>,
    ) -> DeferredSample {
        let send_ts = tx.map_or(self.send_ts, |kernel| self.send_ts.with_kernel(kernel));
        let mut breakdown = LatencyBreakdown::between(&send_ts, &self.recv_ts);
        if let Some(cs) = self.connect_start_ts {
            breakdown = breakdown.with_connect(
                send_ts.cycles_duration_since(&cs),
                self.recv_ts.cycles_duration_since(&cs),
            );
        }
        DeferredSample {
            group_id,
            connection_id,
            received_ns: self.received_ns,
            bytes: self.bytes,
            latency: self.send_lag + breakdown.service,
            breakdown,
            operation: self.operation,
        }
    }
}

/// What a connection does with error replies, and the kinds it has seen
#[derive(Debug, Default)]
struct ErrorReplies {
    /// Fail on an error reply instead of counting it (`on_error = "abort"`)
    abort: bool,
    /// Kinds seen, in order; at most [`MAX_ERROR_KINDS`], each cut to
    /// [`MAX_ERROR_KIND_LEN`] bytes. Only a new kind allocates.
    kinds: Vec<Box<str>>,
}

impl ErrorReplies {
    /// Report an error reply of traffic group `group_id` on `connection_id`:
    /// an error when aborting, else the ID of its kind
    fn report(
        &mut self,
        group_id: usize,
        connection_id: usize,
        error: &ErrorReply<'_>,
    ) -> Result<ErrorKindId> {
        if self.abort {
            return Err(crate::Error::Protocol(format!(
                "Traffic group {group_id}, connection {connection_id}: error reply {} \
                 (on_error = \"abort\"): {}",
                error.kind.escape_debug(),
                error.message.escape_debug()
            )));
        }
        let mut len = error.kind.len().min(MAX_ERROR_KIND_LEN);
        while !error.kind.is_char_boundary(len) {
            len -= 1;
        }
        let kind = &error.kind[..len];
        if let Some(index) = self.kinds.iter().position(|known| **known == *kind) {
            return Ok(ErrorKindId(index as u8));
        }
        if self.kinds.len() == MAX_ERROR_KINDS {
            return Ok(ErrorKindId::OTHER);
        }
        self.kinds.push(kind.into());
        Ok(ErrorKindId((self.kinds.len() - 1) as u8))
    }

    fn kind(&self, id: ErrorKindId) -> &str {
        self.kinds.get(usize::from(id.0)).map_or(OTHER_ERROR_KIND, |kind| kind)
    }
}

/// A request the transport took the last byte of; see
/// [`ConnectionPool::take_sent`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SentRequest {
    pub group_id: usize,
    pub connection_id: usize,
    /// The request's bytes
    pub bytes: usize,
    /// Time from its intended send time to its send; `None` without a
    /// schedule (closed loop)
    pub lag: Option<Duration>,
    /// Monotonic `timing::time_ns()` timestamp when the send was accepted
    /// (or when the reconnect handshake started), set only when `lag` is
    /// `Some`
    pub sent_ns: Option<u64>,
    /// Last PDU release on this socket at send time, or 0 before the first release.
    pub last_pdu_release_ns: u64,
    /// Whether it is a measurement request: no warmup or setup request
    pub measured: bool,
    /// Whether a two-way request was scheduled before the measurement window.
    pub timed_warmup: bool,
    /// Whether a server response is expected (false for one-way writes)
    pub expects_response: bool,
    /// Whether this request hit transport write backpressure (`WouldBlock` or a
    /// partial write leaving bytes queued waiting for `Writable`)
    pub write_blocked: bool,
}

/// Application bytes a connection moved through its transport, over every
/// socket it opened (a reconnect opens another)
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConnectionBytes {
    /// Bytes the transport accepted from the connection's writes: the sum
    /// of what each write reports it took, not of what it was offered
    pub sent: u64,
    /// Bytes the transport's reads returned
    pub received: u64,
}

impl ConnectionBytes {
    /// The bytes moved since `earlier`, a reading of the same connection
    fn since(self, earlier: Self) -> Self {
        Self {
            sent: self.sent - earlier.sent,
            received: self.received - earlier.received,
        }
    }
}

/// One connection of the pool, as the results report it; see
/// [`ConnectionPool::connection_reports`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionReport {
    pub group_id: usize,
    pub connection_id: usize,
    /// Local socket address the connection had once open, if the transport
    /// has one
    pub local_addr: Option<SocketAddr>,
    /// Bytes from the connection's connect to its close: setup, warmup, the
    /// drain and close included
    pub bytes: ConnectionBytes,
    /// Bytes from the measurement window's start, after warmup, to its end,
    /// before the drain (see [`crate::threading::Worker::run_at`]); `None`
    /// unless the run reached both
    pub window_bytes: Option<ConnectionBytes>,
    /// Replies matched to measurement requests during the window, including
    /// errors. A reply waiting for its TX timestamp counts at receipt.
    /// `Some(0)` for an idle window, `None` when `window_bytes` is `None`.
    pub window_requests_completed: Option<u64>,
    /// Requests whose last byte the transport took, from the connection's
    /// connect to its close: setup, fill, warmup, window and drain included
    pub requests_sent: u64,
    /// Whether, during the window, the transport took the last byte of a
    /// measurement request that expects a reply. Setup, warmup and driven
    /// bytes don't count, nor does a request finished only in the drain.
    pub measured_sent: bool,
    /// Whether the connection stood still when the drain ended: a request was
    /// under way that is not in the timed-out ones, but for [`STALL_TIME`] or
    /// longer no byte had moved in either direction
    /// - since the window's start, for a request from before it (of the
    ///   warmup), so that the connection carried none of the measured load;
    /// - since the window's end, for a closed loop's measurement request that
    ///   the transport had not taken in full.
    pub stalled: bool,
}

/// The measurement requests a connection had left when the run stopped
/// waiting for them; see [`ConnectionPool::give_up_unfinished`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Unfinished {
    pub connection_id: usize,
    pub group_id: usize,
    /// See [`ConnectionReport::local_addr`]
    pub local_addr: Option<SocketAddr>,
    /// Requests sent, without a response
    pub unanswered: u64,
    /// Requests whose last byte the transport never took
    pub unsent: u64,
    /// Of `unsent`, those that hit transport write backpressure
    pub write_blocked: u64,
    /// Of `write_blocked`, those not already attributed to the pending cap
    pub write_blocked_unsent: u64,
    /// The other requests under way, which are in no count: those from before
    /// the window, and an open loop's that were given up at its end
    pub unmeasured: u64,
    /// See [`ConnectionReport::stalled`]
    pub stalled: bool,
}

/// Measured arrivals abandoned on one connection.
#[derive(Default)]
pub(crate) struct Abandoned {
    pub count: u64,
    /// A connecting arrival has not yet reported its cap wait at queue time.
    pub reconnect_cap_blocked: bool,
    /// Physical backpressure, including arrivals delayed by the pending cap.
    pub write_blocked: u64,
    /// Only writes whose arrival was not already counted against the cap.
    pub write_blocked_unsent: u64,
}

/// Arrivals still on a schedule at cutoff, separate from queued requests.
pub(crate) struct ScheduledUnsent {
    pub group_id: usize,
    pub connection_id: usize,
    pub count: u64,
    pub capped: bool,
    /// Arrivals due while the pending cap held the schedule, including any
    /// that stayed on it after a slot opened.
    pub cap_blocked: u64,
    pub write_blocked: u64,
}

pub(crate) type QueueResult<T> = std::result::Result<T, QueueError>;

pub(crate) struct QueueError {
    pub error: crate::Error,
    /// Some(measured) if a scheduled arrival entered the queue, even if
    /// the transport already took its last byte before the write failed.
    pub consumed: Option<bool>,
}

impl From<crate::Error> for QueueError {
    fn from(error: crate::Error) -> Self {
        Self { error, consumed: None }
    }
}

/// Metadata for a request being queued onto a connection
struct QueueMeta<ReqId> {
    req_id: ReqId,
    intended_ns: Option<u64>,
    is_warmup: bool,
    is_setup: bool,
    expects_response: bool,
    connect_start_ts: Option<Timestamp>,
    operation: Option<u8>,
}

/// A request queued on a connection whose last byte the transport has not
/// taken yet
#[derive(Debug)]
struct QueuedRequest<ReqId> {
    /// Stream offset past its last byte, counted in [`ConnectionState::queued_bytes`]
    end: u64,
    len: usize,
    req_id: ReqId,
    intended_ns: Option<u64>,
    is_warmup: bool,
    is_setup: bool,
    expects_response: bool,
    connect_start_ts: Option<Timestamp>,
    write_blocked: bool,
    /// This measured arrival already counted against the cap at pick time.
    cap_blocked: bool,
    operation: Option<u8>,
}

/// Pending request tracking
#[derive(Debug)]
struct PendingRequest {
    /// Cycles read when the send call completed
    send_ts: Timestamp,
    /// Time from the intended send time to the send; zero without a schedule
    send_lag: Duration,
    is_warmup: bool,
    timed_warmup: bool,
    /// Connection setup request; implies `is_warmup`
    is_setup: bool,
    /// Kernel TX timestamp of the send, once reported
    tx_kernel_ts: Option<KernelTimestamp>,
    /// [`TxEntry::seq`] of the send, if it waits for a TX timestamp
    tx_seq: Option<u64>,
    /// Cycles read when the reconnect handshake started for this request
    connect_start_ts: Option<Timestamp>,
    /// [`xylem_common::RequestMeta::operation`] of the request
    operation: Option<u8>,
}

/// Keep the original schedule's decision through an asynchronous handshake.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PickedArrival {
    pub intended_ns: Option<u64>,
    pub timed_warmup: bool,
    pub cap_blocked: bool,
}

/// Connection lifecycle state for `max_requests_per_connection` reconnects
#[derive(Debug, Clone, Copy)]
enum ReconnectState {
    Connected,
    /// Waiting for deferred TX timestamps to drain before closing socket
    DrainingForReconnect,
    /// Socket closed; next scheduled send initiates async reconnect
    NeedsReconnect,
    /// Non-blocking TCP connect in progress
    Connecting {
        connect_start_ts: Timestamp,
        deadline_ns: u64,
        arrival: PickedArrival,
        abandoned: bool,
    },
}

/// A send whose transport reports TX timestamps, waiting for its stamp
#[derive(Debug)]
struct TxEntry<ReqId> {
    /// Exclusive end of the send's TX counter range
    end: u32,
    req_id: ReqId,
    /// When it was queued (a `timing::time_ns` value), for stale entry cleanup
    enqueued_ns: u64,
    /// Number of the send among the connection's stamped sends, in send
    /// order: the queue is sorted by it
    seq: u64,
}

mod requests;
use requests::Requests;

/// Per-connection application state (no transport - I/O goes through ConnectionGroup)
///
/// # Pending Request Tracking
///
/// Uses two data structures for efficient request tracking:
///
/// 1. `requests` holds queued frames and their last-byte receipts. Depth one stores
///    one inline tagged request; deeper pipelines index receipts by the full ID.
///    Used when responses arrive (protocol provides req_id)
///
/// 2. `tx_pending_queue: VecDeque<TxEntry>` - Queue for TX timestamp correlation
///    Holds an entry for each send whose transport reports TX timestamps
///    (`SendReceipt::tx` is `Some`); other sends never enter it.
///    Requests are pushed to back (ends and sequence numbers increase monotonically,
///    ends wrapping), TX timestamps are matched from front (kernel delivers in order).
///
/// Flow (see `xylem_transport`'s "TX Timestamp Correlation" for the contract):
/// - send() -> push_back to tx_pending_queue if `tx` is Some, insert into pending
/// - poll_tx_timestamps() -> a cumulative stamp pops from front while end <= tx_end; an
///   exact stamp removes only the entry with end == tx_end; set `pending[req_id].tx_kernel_ts`,
///   or take the sample of a deferred response
/// - recv() -> lookup pending by req_id, compute latency
///
/// A successful measurement response with a kernel RX timestamp that arrives before its
/// request's TX timestamp completes the request at once, but its latency sample waits in
/// `deferred`, keyed by the entry's sequence number, and its entry stays queued: the
/// stamp, when it arrives, pops the entry and takes the sample in O(1). The pool gives up
/// waiting after its TX timestamp timeout. Any other response arriving before its TX
/// timestamp removes its entry, found by its sequence number.
///
/// # Send Queue
///
/// Requests and protocol-driven bytes go into `out` in order and reach the
/// transport through non-blocking writes: a send round's requests on the
/// connection leave in one write at the pool's flush, or in writes of
/// `WRITE_BATCH_BYTES` as they are queued, and bytes the
/// transport does not take wait for the connection to become writable,
/// ahead of anything queued later. A request enters `pending`, with
/// the timestamp of the write that took its last byte, only then; until
/// then it waits in the queued state and holds its pipeline slot.
///
/// # Scheduling Invariant
///
/// A connection is on the ready heap if and only if it can accept more requests:
/// - `on_heap == true` ⟺ `pending_count < max_pending`
///
/// The heap stores ALL connections that can send, including rate-limited connections
/// with future send times. This allows efficient timeout calculation by peeking at the
/// earliest ready time (needed for epoll_wait timeout).
///
/// A connection of a group-dispatched traffic group is on the heap only while
/// it sets up; once set up, it waits on its dispatcher's idle list instead.
pub struct ConnectionState<ReqId: Eq + Hash + Clone> {
    /// Connection ID in the ConnectionGroup
    connection_id: usize,
    /// Incarnation at which the current socket was opened.
    generation: u64,
    pub(crate) protocol_slot: usize,
    /// Target address
    target: SocketAddr,
    /// Local socket address, if the transport has one (see
    /// [`ConnectionGroup::local_addr`])
    local_addr: Option<SocketAddr>,
    /// Maximum pending requests allowed
    max_pending_requests: usize,
    /// Owns each queued or awaiting request and its pipeline credit.
    requests: Requests<ReqId>,
    /// Sends waiting for their TX timestamps, in send order - push back, pop front
    tx_pending_queue: VecDeque<TxEntry<ReqId>>,
    /// [`TxEntry::seq`] of the next stamped send
    next_tx_seq: u64,
    /// Completed measurement requests whose latency samples wait for their
    /// TX timestamps, by [`TxEntry::seq`]; their entries stay queued
    deferred: FastHashMap<u64, DeferredResponse>,
    /// `(seq, received_ns)` of the requests deferred since the pool last
    /// took them
    newly_deferred: Vec<(u64, u64)>,
    /// Receive buffer: unparsed bytes in `recv_buffer[..recv_len]`, spare
    /// initialised space after them that the transport reads into
    recv_buffer: Vec<u8>,
    /// Number of unparsed bytes at the front of `recv_buffer`
    recv_len: usize,
    /// Bytes of the receive stream the protocol consumed on the current
    /// socket, up to the last read: `recv_buffer` starts at this offset
    recv_consumed: u64,
    /// The request of the last response matched to a pending request
    last_matched: Option<ReqId>,
    /// Where the response stream failed, until the worker takes it
    parse_failure: Option<Box<ParseFailure>>,
    /// Whether connection is closed
    closed: bool,
    /// When the pool started to open the connection (a `timing::time_ns`
    /// value), before its connect
    opened_ns: u64,
    /// Traffic policy for this connection
    policy: Box<dyn Policy>,
    /// Traffic group ID this connection belongs to
    group_id: usize,
    /// Whether this connection is currently in the ready heap, or on its
    /// dispatcher's idle list
    /// Invariant: on_heap == true ⟺ connection can accept more requests
    on_heap: bool,
    /// Observe scheduling before socket invalidation removes any idle entry.
    #[cfg(test)]
    pub(crate) on_heap_at_close: Option<bool>,
    /// Index of the pool's group dispatcher that sends on this connection;
    /// `None` when the connection follows its own policy
    dispatcher: Option<usize>,
    /// Whether the connection was last scheduled for connection setup or
    /// preload: it is on the heap as ready now and sends without consulting
    /// its policy
    in_setup: bool,
    /// How long a request may stay pending before it times out; `None` waits forever
    request_timeout: Option<Duration>,
    /// `(deadline_ns, req_id)` of sends with a request timeout, in send order.
    /// Entries of completed requests are skipped and pruned lazily.
    deadlines: VecDeque<(u64, ReqId)>,
    /// Timed-out requests whose late responses are still recognised, mapped
    /// to whether each was a warmup request
    timed_out_ids: FastHashMap<ReqId, bool>,
    /// `timed_out_ids` keys in timeout order, for forgetting the oldest
    timed_out_order: VecDeque<ReqId>,
    /// Late responses to timed-out measurement requests, not yet taken by the worker
    late_responses: u64,
    /// Successful replies parsed since the window opened but dropped because
    /// no request was pending for their ID, including late warmup replies.
    dropped_successes: u64,
    /// Bytes the protocol absorbed without completing a request; they are
    /// attributed to the next completed response
    absorbed_bytes: usize,
    /// Error reply handling and kinds
    error_replies: ErrorReplies,
    /// Opened for the protocol's own use ([`ConnectionRole::Control`]): it
    /// has no traffic policy of its own and sends only setup requests
    control: bool,
    /// Bytes queued to send; the transport took those before `out_head`
    out: Vec<u8>,
    out_head: usize,
    /// What the protocol holds back of its driven bytes, as it last said
    rest: Rest,
    /// When the last open message ended on this socket, even if no request
    /// was queued yet. Zero until the first release.
    last_pdu_release_ns: u64,
    /// How many bytes at the end of `out` came after the last piece of a
    /// message the protocol gives in pieces ([`Rest::OpenMessage`]): they
    /// wait for its end. 0 without such a message.
    held: usize,
    /// On the pool's list of connections to ask for the next piece
    owing: bool,
    /// Bytes ever queued, and ever taken by the transport: stream offsets
    queued_bytes: u64,
    sent_bytes: u64,
    /// Bytes the transport took and returned on every socket of the
    /// connection: not reset on reconnect
    bytes: ConnectionBytes,
    /// Requests whose last byte the transport took on every socket of the
    /// connection: not reset on reconnect
    requests_sent: u64,
    /// See [`ConnectionReport::measured_sent`]
    measured_sent: bool,
    /// Replies matched to measurement requests since the window opened,
    /// across reconnects. Continues counting through drain.
    measured_replies: u64,
    /// `bytes` as the measurement window started and ended
    window_start: Option<ConnectionBytes>,
    window_end: Option<ConnectionBytes>,
    /// `measured_replies` at `window_end`, before drain
    window_requests_completed: u64,
    /// See [`ConnectionReport::stalled`]
    stalled: bool,
    /// Number of queued requests with `expects_response == false`
    unsent_one_way: usize,
    /// On the pool's list of connections to write at its next flush
    staged: bool,
    /// The transport took fewer bytes than queued: the rest waits for the
    /// connection to become writable, with write interest set
    write_blocked: bool,
    /// When a blocked one-way or final write first prevented another pick.
    /// Only meaningful while that request is still queued and write-blocked.
    schedule_blocked_since_ns: Option<u64>,
    /// Lifecycle state for periodic connection reconnects
    reconnect_state: ReconnectState,
    /// Maximum requests per connection before closing and reconnecting
    max_requests_per_connection: Option<u64>,
    /// Measurement/warmup requests queued on the current underlying connection
    requests_sent_on_conn: u64,
    /// Whether this connection has reported hitting its pending cap, also
    /// counted in its dispatcher until the first slot opens.
    cap_blocked: bool,
    /// On a connection schedule, arrivals before this release waited on the cap.
    blocked_until_ns: u64,
    /// Lower bound for measured arrivals and write waits.
    measure_start_ns: u64,
    /// The last timed-warmup write that held this schedule into measurement.
    /// Empty until its last byte goes out. A later pick may still be overdue.
    warmup_write_wait: std::ops::Range<u64>,
}

impl<ReqId: Eq + Hash + Clone + std::fmt::Debug> ConnectionState<ReqId> {
    /// Create new connection state
    fn new(
        connection_id: usize,
        target: SocketAddr,
        max_pending_requests: usize,
        policy: Box<dyn Policy>,
        group_id: usize,
    ) -> Self {
        Self {
            connection_id,
            generation: 0,
            protocol_slot: usize::MAX,
            target,
            local_addr: None,
            max_pending_requests,
            requests: Requests::new(max_pending_requests),
            tx_pending_queue: VecDeque::new(),
            next_tx_seq: 0,
            deferred: FastHashMap::default(),
            newly_deferred: Vec::new(),
            // Sized as the pool opens the connection, not at its first read:
            // the first reads of every connection come together at the start
            // of the run, where growing each buffer made sends late
            recv_buffer: vec![0; MAX_PAYLOAD],
            recv_len: 0,
            recv_consumed: 0,
            last_matched: None,
            parse_failure: None,
            closed: false,
            opened_ns: 0,
            policy,
            group_id,
            on_heap: false,
            #[cfg(test)]
            on_heap_at_close: None,
            dispatcher: None,
            in_setup: false,
            request_timeout: None,
            deadlines: VecDeque::new(),
            timed_out_ids: FastHashMap::default(),
            timed_out_order: VecDeque::new(),
            late_responses: 0,
            dropped_successes: 0,
            absorbed_bytes: 0,
            error_replies: ErrorReplies::default(),
            control: false,
            out: Vec::new(),
            out_head: 0,
            rest: Rest::Nothing,
            last_pdu_release_ns: 0,
            held: 0,
            owing: false,
            queued_bytes: 0,
            sent_bytes: 0,
            bytes: ConnectionBytes::default(),
            requests_sent: 0,
            measured_sent: false,
            measured_replies: 0,
            window_start: None,
            window_end: None,
            window_requests_completed: 0,
            stalled: false,
            unsent_one_way: 0,
            staged: false,
            write_blocked: false,
            schedule_blocked_since_ns: None,
            reconnect_state: ReconnectState::Connected,
            max_requests_per_connection: None,
            requests_sent_on_conn: 0,
            cap_blocked: false,
            blocked_until_ns: 0,
            measure_start_ns: 0,
            warmup_write_wait: 0..0,
        }
    }

    /// Whether this connection is connected and at its pending request cap
    fn is_at_pending_cap(&self) -> bool {
        !self.closed
            && matches!(self.reconnect_state, ReconnectState::Connected)
            && self.pending_count() >= self.max_pending_requests
    }

    fn cap_blocked_until(&self, end_ns: u64) -> u64 {
        if self.cap_blocked && !self.is_on_heap() {
            end_ns
        } else {
            self.blocked_until_ns
        }
    }

    fn release_cap(&mut self, dispatchers: &mut [GroupDispatcher], now_ns: u64) {
        if std::mem::take(&mut self.cap_blocked) {
            if let Some(index) = self.dispatcher {
                dispatchers[index].note_cap_released(now_ns);
            } else {
                self.blocked_until_ns = now_ns;
            }
        }
    }

    /// After the final write, a reply or expiry can open a slot without
    /// returning the connection to idle. Even the last reply may leave it
    /// draining TX timestamps before reconnect. End the cap wait here.
    fn release_cap_waiting_for_replies(
        &mut self,
        dispatchers: &mut [GroupDispatcher],
        now_ns: impl FnOnce() -> u64,
    ) {
        if self.cap_blocked
            && !self.write_blocked
            && self.holds_schedule()
            && self.pending_count() < self.max_pending_requests
        {
            self.release_cap(dispatchers, now_ns());
        }
    }

    /// Check if this connection can accept more requests (or initiate a reconnect)
    pub fn can_send(&self) -> bool {
        self.can_send_with_limit(self.max_pending_requests)
    }

    fn can_send_with_limit(&self, max_pending: usize) -> bool {
        if self.closed {
            return false;
        }
        match self.reconnect_state {
            ReconnectState::Connected => {
                self.pending_count() < max_pending && !self.holds_schedule()
            }
            ReconnectState::NeedsReconnect => self.pending_count() == 0,
            ReconnectState::DrainingForReconnect | ReconnectState::Connecting { .. } => false,
        }
    }

    /// Whether the connection is closed for reconnect and ready to dial on the next send
    pub fn needs_reconnect(&self) -> bool {
        !self.closed && matches!(self.reconnect_state, ReconnectState::NeedsReconnect)
    }

    /// Whether a non-blocking reconnect handshake is currently in progress
    pub fn is_connecting(&self) -> bool {
        !self.closed && matches!(self.reconnect_state, ReconnectState::Connecting { .. })
    }

    /// Whether the connection is draining deferred TX timestamps before closing for reconnect
    pub fn is_draining_for_reconnect(&self) -> bool {
        !self.closed && matches!(self.reconnect_state, ReconnectState::DrainingForReconnect)
    }

    /// Whether any completed response on this connection is still waiting for its TX timestamp
    pub fn has_deferred(&self) -> bool {
        !self.deferred.is_empty()
    }

    /// Whether the connection has sent its maximum requests and drained all pending replies
    pub fn reached_request_limit(&self) -> bool {
        !self.closed
            && matches!(self.reconnect_state, ReconnectState::Connected)
            && self.pending_count() == 0
            && self
                .max_requests_per_connection
                .is_some_and(|limit| self.requests_sent_on_conn >= limit)
    }

    fn connecting_deadline_ns(&self) -> Option<u64> {
        match self.reconnect_state {
            ReconnectState::Connecting { deadline_ns, .. } => Some(deadline_ns),
            _ => None,
        }
    }

    /// Reset per-socket I/O state for a reconnect transition while reusing
    /// the allocated receive buffer
    fn reset_io_for_reconnect(&mut self, next_state: ReconnectState) {
        self.recv_len = 0;
        self.recv_consumed = 0;
        self.last_matched = None;
        self.tx_pending_queue.clear();
        // Old deferred deadlines can remain until the next maintenance pass.
        // Never recycle their sequence numbers on the replacement socket.
        self.absorbed_bytes = 0;
        self.write_blocked = false;
        self.out.clear();
        self.out_head = 0;
        // The rest of a message has no place on another socket
        assert!(
            self.rest == Rest::Nothing,
            "connection {} is replaced while its protocol holds back {:?}",
            self.connection_id,
            self.rest
        );
        self.queued_bytes = 0;
        self.sent_bytes = 0;
        self.requests.clear_queued();
        self.unsent_one_way = 0;
        self.staged = false;
        self.requests_sent_on_conn = 0;
        self.schedule_blocked_since_ns = None;
        self.reconnect_state = next_state;
    }

    fn key(&self) -> SlotKey {
        SlotKey {
            id: self.connection_id,
            generation: self.generation,
        }
    }

    /// Get connection ID
    pub fn connection_id(&self) -> usize {
        self.connection_id
    }

    /// Get target address
    pub fn target(&self) -> SocketAddr {
        self.target
    }

    /// Local socket address the connection had once open, if the transport
    /// has one
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local_addr
    }

    /// Get pending request count: requests sent and waiting for their
    /// responses, and requests queued but not yet taken by the transport
    pub fn pending_count(&self) -> usize {
        self.requests.depth()
    }

    /// A setup or preload pick runs outside the arrival schedule.
    pub(crate) fn in_setup(&self) -> bool {
        self.in_setup
    }

    /// A queued request that would stop further picks must survive its
    /// first write before it can expose the cap. A threshold write can
    /// leave a stale flush entry after accepting the entire queue.
    pub(crate) fn defer_scheduling(&self, one_way: bool) -> bool {
        (self.staged
            && !self.write_blocked
            && self.has_queued_writes()
            && (self.is_at_pending_cap() || self.holds_schedule()))
            // An immediately accepted final one-way write still needs retirement.
            || (one_way && self.reached_request_limit())
    }

    pub(crate) fn has_unsent_one_way(&self) -> bool {
        self.unsent_one_way > 0
    }

    /// Whether queued bytes wait for the connection to become writable
    pub fn is_write_blocked(&self) -> bool {
        self.write_blocked
    }

    /// Whether any bytes remain queued in the outbound buffer
    pub fn has_queued_writes(&self) -> bool {
        self.out_head < self.out.len()
    }

    /// What the protocol holds back of its driven bytes, as it last said
    pub fn rest(&self) -> Rest {
        self.rest
    }

    /// The picker reserved this connection's sole credit. Its preceding
    /// frame has reached the transport in full; only its allocation remains.
    pub(crate) fn take_steady_request_storage(&mut self) -> Vec<u8> {
        assert!(self.out.is_empty(), "steady pick has unsent bytes");
        std::mem::take(&mut self.out)
    }

    /// Get maximum pending requests allowed
    pub fn max_pending(&self) -> usize {
        self.max_pending_requests
    }

    /// Check if connection is closed
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// When the pool started to open the connection, before its connect (a
    /// `timing::time_ns` value)
    pub fn opened_ns(&self) -> u64 {
        self.opened_ns
    }

    /// Get the traffic group ID
    pub fn group_id(&self) -> usize {
        self.group_id
    }

    /// Whether the connection was opened for the protocol's own use
    /// ([`ConnectionRole::Control`]) rather than to carry load
    pub fn is_control(&self) -> bool {
        self.control
    }

    /// Get the next send or policy-refresh wakeup time (in nanoseconds)
    pub fn next_send_time(&mut self, current_time_ns: u64) -> Option<u64> {
        self.policy.next_send_time(current_time_ns)
    }

    /// Intended send time of the next request; `None` without a schedule
    pub fn intended_send_time(&self) -> Option<u64> {
        self.policy.intended_send_time()
    }

    /// Number of pending measurement (non-warmup) requests the transport took
    pub fn measured_pending_count(&self) -> usize {
        self.requests.count(|p| !p.is_warmup)
    }

    /// Whether the pending request that the transport took first is a
    /// measurement request; false without one. Of a warmup and a measurement
    /// request taken in one write, the warmup request is the first.
    pub(crate) fn oldest_pending_is_measured(&self) -> bool {
        self.requests
            .awaiting()
            .map(|(_, request)| (request.send_ts.cycles(), !request.is_warmup))
            .min()
            .is_some_and(|(_, measured)| measured)
    }

    /// Notify the policy that a request was sent
    pub fn on_request_sent(&mut self, sent_time_ns: u64) {
        self.policy.on_request_sent(sent_time_ns);
    }

    /// Reset the policy state
    pub fn reset_policy(&mut self) {
        self.policy.reset();
    }

    /// Get the policy name (for debugging)
    pub fn policy_name(&self) -> &'static str {
        self.policy.name()
    }

    /// Check if this connection is currently on the ready heap
    pub fn is_on_heap(&self) -> bool {
        self.on_heap
    }

    /// Mark this connection as being on the ready heap
    pub fn set_on_heap(&mut self, on_heap: bool) {
        self.on_heap = on_heap;
    }

    /// Queue `data` after the bytes queued before it; `request` is the
    /// request it carries, if any
    ///
    /// While a message goes out in pieces, `data` waits for its end.
    fn queue(&mut self, data: &[u8], request: Option<QueueMeta<ReqId>>) {
        self.queue_with_cap(data, request, false);
    }

    fn queue_with_cap(
        &mut self,
        data: &[u8],
        request: Option<QueueMeta<ReqId>>,
        cap_blocked: bool,
    ) {
        self.out.extend_from_slice(data);
        if self.rest == Rest::OpenMessage {
            self.held += data.len();
        }
        self.queue_metadata(data.len(), request, cap_blocked);
    }

    /// Put a piece of driven bytes before the bytes that wait for its
    /// message's end; the transport took the first `accepted` of it already.
    /// `rest` is what the protocol holds back after it.
    fn queue_piece(&mut self, piece: &[u8], accepted: usize, rest: Rest) {
        debug_assert!(accepted == 0 || self.ready_bytes().is_empty());
        let before_held = self.queued_bytes - self.held as u64;
        for request in self.requests.queued_mut().rev() {
            if request.end <= before_held {
                break;
            }
            request.end += piece.len() as u64;
        }
        self.queued_bytes += piece.len() as u64;
        self.sent_bytes += accepted as u64;
        self.bytes.sent += accepted as u64;
        let at = self.out.len() - self.held;
        self.out.splice(at..at, piece[accepted..].iter().copied());
        if rest != Rest::OpenMessage {
            if self.rest == Rest::OpenMessage {
                self.last_pdu_release_ns = crate::timing::time_ns();
            }
            self.held = 0;
        }
        self.rest = rest;
    }

    fn queue_metadata(&mut self, len: usize, request: Option<QueueMeta<ReqId>>, cap_blocked: bool) {
        self.queued_bytes += len as u64;
        if let Some(meta) = request {
            if !meta.is_setup {
                self.requests_sent_on_conn += 1;
            }
            if !meta.expects_response {
                self.unsent_one_way += 1;
            }
            self.requests.queue(QueuedRequest {
                end: self.queued_bytes,
                len,
                req_id: meta.req_id,
                intended_ns: meta.intended_ns,
                is_warmup: meta.is_warmup,
                is_setup: meta.is_setup,
                expects_response: meta.expects_response,
                connect_start_ts: meta.connect_start_ts,
                write_blocked: self.write_blocked,
                cap_blocked: cap_blocked && !meta.is_warmup,
                operation: meta.operation,
            });
        }
    }

    /// Mark queued requests whose last byte the transport has not taken yet as
    /// having hit transport write backpressure.
    fn mark_unsent_write_blocked(&mut self) {
        // A writable notification may still leave a blocked tail. Keep
        // its original timestamp until the last byte goes out.
        if !self.write_blocked {
            self.note_blocked_write();
        }
        for request in self.requests.queued_mut().rev() {
            if request.write_blocked {
                break;
            }
            request.write_blocked = true;
        }
    }

    /// At cap a blocked write counts for its queued requests only. A later
    /// reply or timeout can open a slot without enabling the next pick.
    fn note_blocked_write(&mut self) {
        if self.holds_schedule() && self.pending_count() < self.max_pending_requests {
            self.schedule_blocked_since_ns = Some(crate::timing::time_ns());
        }
    }

    /// The two queue limits below the ordinary pending cap in `can_send_with_limit`.
    fn holds_schedule(&self) -> bool {
        self.unsent_one_way > 0
            || self
                .max_requests_per_connection
                .is_some_and(|n| self.requests_sent_on_conn >= n)
    }

    /// A blocked write normally leaves room to queue more arrivals. Only
    /// a one-way write or the final request before a reconnect can prevent
    /// the next pick below the cap. In both cases it is the last request.
    fn schedule_blocked_since(&mut self) -> Option<u64> {
        if !self.write_blocked
            || self.is_on_heap()
            || self.closed
            || self.in_setup
            || !matches!(self.reconnect_state, ReconnectState::Connected)
            || self.pending_count() >= self.max_pending_requests
            || !self.holds_schedule()
        {
            return None;
        }
        let since_ns = self.schedule_blocked_since_ns?;
        let last = self.requests.queued_mut().next_back()?;
        // A scheduled chunk from timed warmup can still hold back measured
        // arrivals. Protocol warmup within the window remains excluded.
        let intended = last.intended_ns?;
        (last.write_blocked
            && !last.is_setup
            && (!last.is_warmup || intended < self.measure_start_ns))
            .then_some(since_ns.max(self.measure_start_ns))
    }

    /// Stop measuring the queued measurement requests whose last byte the
    /// transport has not taken, and count them: they never went out
    ///
    /// Their bytes stay queued, so a partly written request still finishes,
    /// but they no longer count as sent when they go out, nor do their
    /// responses count. Also counts an open-loop arrival waiting on an
    /// in-flight async reconnect.
    pub fn abandon_unsent(&mut self) -> u64 {
        self.abandon_unsent_with_write_blocked(true).count
    }

    /// Like [`Self::abandon_unsent`], also returning how many of the abandoned
    /// queued requests had hit transport write backpressure
    ///
    /// Without `closed_loop`, a closed loop's requests, which have no
    /// intended time, stay measured: they count if they still go out. Its
    /// one-way requests are never counted, as they are in no count when they
    /// do go out.
    pub(crate) fn abandon_unsent_with_write_blocked(&mut self, closed_loop: bool) -> Abandoned {
        let mut abandoned = Abandoned::default();
        for request in self.requests.queued_mut() {
            let counted =
                request.intended_ns.is_some() || (closed_loop && request.expects_response);
            if counted && !request.is_warmup && !request.is_setup {
                request.is_warmup = true;
                abandoned.count += 1;
                if request.write_blocked {
                    abandoned.write_blocked += 1;
                    abandoned.write_blocked_unsent += u64::from(!request.cap_blocked);
                }
            }
        }
        if let ReconnectState::Connecting { arrival, abandoned: flag, .. } =
            &mut self.reconnect_state
        {
            if !*flag && !self.in_setup && !arrival.timed_warmup && arrival.intended_ns.is_some() {
                *flag = true;
                abandoned.count += 1;
                abandoned.reconnect_cap_blocked = arrival.cap_blocked;
            }
        }
        abandoned
    }

    /// Mark the connection closed and drop its pending and queued requests
    fn close(&mut self) {
        self.closed = true;
        self.on_heap = false;
        self.schedule_blocked_since_ns = None;
        self.requests.clear();
        self.unsent_one_way = 0;
        self.out.clear();
        self.out_head = 0;
        self.rest = Rest::Nothing;
        self.held = 0;
        self.reconnect_state = ReconnectState::Connected;
    }

    /// Queued bytes the transport has not taken and may take now: not those
    /// that wait for the end of a message that goes out in pieces
    fn ready_bytes(&self) -> &[u8] {
        &self.out[self.out_head..self.out.len() - self.held]
    }

    /// The transport took the next `progress.accepted` queued bytes: record
    /// every request whose last byte it took as sent, with the write's
    /// timestamp, and push it to `sent`
    ///
    /// A request's lag runs from its intended send time to that timestamp.
    /// The TX range of the write is given to its last request; one ending
    /// earlier in it ends that many bytes into the range. Datagram
    /// transports count datagrams, but write one request at a time.
    fn on_progress(&mut self, progress: SendProgress, mut sent: impl FnMut(SentRequest)) {
        let before = self.sent_bytes;
        self.sent_bytes += progress.accepted as u64;
        self.bytes.sent += progress.accepted as u64;
        self.out_head += progress.accepted;
        if self.out_head == self.out.len() {
            self.out.clear();
            self.out_head = 0;
        } else if self.out_head > self.out.len() / 2 {
            self.out.drain(..self.out_head);
            self.out_head = 0;
        }
        let receipt = progress.receipt;
        while let Some(request) = self.requests.take_accepted(self.sent_bytes) {
            self.requests_sent += 1;
            let timed_warmup = request.is_warmup
                && !request.is_setup
                && request.intended_ns.is_some_and(|t| t < self.measure_start_ns);
            // Only the last queued request can hold the schedule below cap.
            // End its wait on acceptance, even if driven bytes remain queued.
            if timed_warmup
                && request.write_blocked
                && self.requests.queued_mut().next_back().is_none()
            {
                if let Some(since) = self.schedule_blocked_since_ns.take() {
                    self.warmup_write_wait =
                        since.max(self.measure_start_ns)..crate::timing::time_ns();
                }
            }
            if !request.expects_response {
                self.unsent_one_way = self.unsent_one_way.saturating_sub(1);
                if self.unsent_one_way == 0 {
                    self.schedule_blocked_since_ns = None;
                }
            }
            let (lag, sent_ns) = match request.intended_ns {
                Some(intended) => {
                    let start_ns = request
                        .connect_start_ts
                        .map_or_else(|| receipt.timestamp.clock_ns(), |cs| cs.clock_ns());
                    (Some(Duration::from_nanos(start_ns.saturating_sub(intended))), Some(start_ns))
                }
                None => (None, None),
            };
            if request.expects_response {
                self.measured_sent |=
                    !request.is_warmup && !request.is_setup && self.window_end.is_none();
                let tx = receipt
                    .tx
                    .map(|range| tx_subrange(range, request.end, self.sent_bytes, before));
                self.record_request(
                    request.req_id,
                    receipt.timestamp,
                    lag.unwrap_or_default(),
                    tx,
                    request.is_warmup,
                    timed_warmup,
                    request.is_setup,
                    request.connect_start_ts,
                    request.operation,
                );
            }
            sent(SentRequest {
                group_id: self.group_id,
                connection_id: self.connection_id,
                bytes: request.len,
                lag,
                sent_ns,
                last_pdu_release_ns: self.last_pdu_release_ns,
                measured: !request.is_warmup && !request.is_setup,
                timed_warmup: timed_warmup && request.expects_response,
                expects_response: request.expects_response,
                write_blocked: request.write_blocked,
            });
        }
    }

    /// Record a sent request, with its TX range when the transport reports TX timestamps
    ///
    /// Only `tx.end` is needed to determine which TX timestamp covers this request.
    #[cfg(test)]
    fn record_send(
        &mut self,
        req_id: ReqId,
        send_ts: Timestamp,
        send_lag: Duration,
        tx: Option<TxRange>,
        is_warmup: bool,
    ) {
        self.record_request(req_id, send_ts, send_lag, tx, is_warmup, false, false, None, None);
    }

    /// Record a sent request, marking connection setup requests
    #[allow(clippy::too_many_arguments)]
    fn record_request(
        &mut self,
        req_id: ReqId,
        send_ts: Timestamp,
        send_lag: Duration,
        tx: Option<TxRange>,
        is_warmup: bool,
        timed_warmup: bool,
        is_setup: bool,
        connect_start_ts: Option<Timestamp>,
        operation: Option<u8>,
    ) {
        let tx_seq = tx.map(|tx| {
            // Queue for TX timestamp correlation (ends increase monotonically)
            let seq = self.next_tx_seq;
            self.next_tx_seq += 1;
            self.tx_pending_queue.push_back(TxEntry {
                end: tx.end,
                req_id: req_id.clone(),
                enqueued_ns: crate::timing::time_ns(),
                seq,
            });
            seq
        });
        if let Some(timeout) = self.request_timeout {
            // One timeout per connection, so deadlines increase in send order
            let timeout_ns = timeout.as_nanos().min(u64::MAX as u128) as u64;
            let deadline_ns = send_ts.clock_ns().saturating_add(timeout_ns);
            self.deadlines.push_back((deadline_ns, req_id.clone()));
        }
        self.requests.insert(
            req_id,
            PendingRequest {
                send_ts,
                send_lag,
                is_warmup: is_warmup || is_setup,
                timed_warmup,
                is_setup,
                tx_kernel_ts: None,
                tx_seq,
                connect_start_ts,
                operation,
            },
        );
    }

    /// Restart the intended schedule once the last pending setup request of
    /// the connection completed. Setup requests never advance the schedule,
    /// but a schedule started before setup would otherwise turn the time
    /// spent waiting for setup replies into send lag and a burst of overdue
    /// sends. The schedule restarts at its first intended time from then on.
    fn finish_setup_request(&mut self) {
        let unsent_setup = self.requests.queued_mut().any(|request| request.is_setup);
        if !unsent_setup && self.requests.count(|p| p.is_setup) == 0 {
            self.policy.reset();
        }
    }

    /// Remove the TX queue entry of the send numbered `seq`, if still queued
    ///
    /// The queue is sorted by sequence number, so the entry is found by a
    /// binary search; responses in order find it at the front.
    fn remove_tx_entry(&mut self, seq: u64) {
        if self.tx_pending_queue.front().is_some_and(|entry| entry.seq == seq) {
            self.tx_pending_queue.pop_front();
        } else if let Ok(pos) = self.tx_pending_queue.binary_search_by_key(&seq, |entry| entry.seq)
        {
            self.tx_pending_queue.remove(pos);
        }
    }

    /// Clean up stale entries from the TX pending queue
    ///
    /// Removes entries that are older than `TX_QUEUE_STALE_TIMEOUT_NS` (1 minute).
    /// This prevents memory growth when TX timestamps are never received (e.g., packet loss,
    /// NIC doesn't support HW timestamps, or kernel drops error queue messages).
    /// A deferred response whose entry goes stays deferred until the pool gives up on it.
    ///
    /// Returns the number of stale entries removed.
    pub fn cleanup_stale_tx_queue_entries(&mut self) -> usize {
        self.cleanup_stale_tx_queue_entries_at(crate::timing::time_ns())
    }

    fn cleanup_stale_tx_queue_entries_at(&mut self, now_ns: u64) -> usize {
        let mut removed = 0;

        // Pop stale entries from front
        // Queue is ordered by tx_end, and since sends are sequential, enqueue_time
        // increases monotonically. Thus if front is not stale, none are.
        while let Some(entry) = self.tx_pending_queue.front() {
            if now_ns.saturating_sub(entry.enqueued_ns) > TX_QUEUE_STALE_TIMEOUT_NS {
                self.tx_pending_queue.pop_front();
                removed += 1;
            } else {
                break;
            }
        }

        removed
    }

    /// Give the send of `entry`, just taken off the queue, its TX timestamp:
    /// set it on its pending request, or take the sample of its deferred
    /// response into `samples`. Returns whether it went to a request.
    fn stamp(
        &mut self,
        entry: TxEntry<ReqId>,
        tx_ts: KernelTimestamp,
        samples: &mut Vec<DeferredSample>,
    ) -> bool {
        if let Some(deferred) = self.deferred.remove(&entry.seq) {
            samples.push(deferred.sample(self.group_id, self.connection_id, Some(tx_ts)));
            return true;
        }
        // A request that reused the ID of a completed one is another send
        match self.requests.get_mut(&entry.req_id) {
            Some(pending) if pending.tx_seq == Some(entry.seq) => {
                pending.tx_kernel_ts = Some(tx_ts);
                true
            }
            _ => false,
        }
    }

    /// Update pending requests with a kernel TX timestamp
    ///
    /// `tx_end` is the exclusive end of the TX counter range the stamp covers.
    /// - `cumulative` (byte streams): every queued request with `end <= tx_end`
    ///   was transmitted by then; pop them all from the front and set their
    ///   TX timestamp. A single TX timestamp may cover multiple small requests.
    /// - Otherwise (datagrams): only the request with `end == tx_end` gets
    ///   it. Earlier entries stay queued, so a stamp that is lost or arrives
    ///   out of order is never given to another request.
    ///
    /// A request whose response came first and waits for the stamp
    /// ([`Completion::deferred`]) has its sample pushed to `samples`.
    ///
    /// Uses wrapping comparison to handle u32 counter overflow correctly.
    ///
    /// Returns the number of requests, pending or deferred, given the TX timestamp.
    pub fn set_tx_timestamp(
        &mut self,
        tx_end: u32,
        cumulative: bool,
        tx_ts: KernelTimestamp,
        samples: &mut Vec<DeferredSample>,
    ) -> usize {
        if !cumulative {
            let Some(pos) = self.tx_pending_queue.iter().position(|entry| entry.end == tx_end)
            else {
                return 0;
            };
            let entry = self.tx_pending_queue.remove(pos).expect("position is in range");
            return usize::from(self.stamp(entry, tx_ts, samples));
        }

        let mut updated_count = 0;

        // Pop from front while end <= tx_end (queue is ordered by end)
        // Use wrapping comparison to handle counter overflow after ~4GB (TCP) or ~4B packets (UDP)
        while self
            .tx_pending_queue
            .front()
            .is_some_and(|entry| wrapping_le(entry.end, tx_end))
        {
            let entry = self.tx_pending_queue.pop_front().expect("checked the front");
            updated_count += usize::from(self.stamp(entry, tx_ts, samples));
        }

        updated_count
    }

    /// Give up waiting for the TX timestamp of the deferred response of the
    /// send numbered `seq`, if it still waits: push its sample, measured in
    /// cycles, to `samples`
    fn give_up_deferred(&mut self, seq: u64, samples: &mut Vec<DeferredSample>) {
        if let Some(deferred) = self.deferred.remove(&seq) {
            self.remove_tx_entry(seq);
            samples.push(deferred.sample(self.group_id, self.connection_id, None));
        }
    }

    /// Give up waiting for every deferred response's TX timestamp, in send
    /// order, as [`Self::give_up_deferred`] does
    fn give_up_all_deferred(&mut self, samples: &mut Vec<DeferredSample>) {
        if self.deferred.is_empty() {
            return;
        }
        let (group_id, connection_id) = (self.group_id, self.connection_id);
        let deferred = &mut self.deferred;
        self.tx_pending_queue.retain(|entry| match deferred.remove(&entry.seq) {
            Some(response) => {
                samples.push(response.sample(group_id, connection_id, None));
                false
            }
            None => true,
        });
        // Entries removed as stale leave their responses behind
        let mut rest: Vec<_> = self.deferred.drain().collect();
        rest.sort_unstable_by_key(|&(seq, _)| seq);
        samples.extend(rest.into_iter().map(|(_, r)| r.sample(group_id, connection_id, None)));
    }

    /// Deadline of the oldest pending request with a timeout, pruning the
    /// entries of completed requests in front of it
    fn next_deadline(&mut self) -> Option<u64> {
        while let Some((deadline_ns, req_id)) = self.deadlines.front() {
            if self.requests.get(req_id).is_some() {
                return Some(*deadline_ns);
            }
            self.deadlines.pop_front();
        }
        None
    }

    /// Time out every pending request whose deadline is at or before `now_ns`
    ///
    /// Each one leaves the pipeline, and its ID is remembered so a late
    /// response is dropped. Returns `(expired, expired measurement requests)`.
    fn expire_requests_at(&mut self, now_ns: u64) -> (usize, u64) {
        let mut expired = 0;
        let mut measured = 0;
        while let Some(deadline_ns) = self.next_deadline() {
            if deadline_ns > now_ns {
                break;
            }
            let (_, req_id) = self.deadlines.pop_front().expect("next_deadline found an entry");
            let pending = self.requests.remove(&req_id).expect("next_deadline checked it");
            if let (None, Some(seq)) = (pending.tx_kernel_ts, pending.tx_seq) {
                self.remove_tx_entry(seq);
            }
            expired += 1;
            if !pending.is_warmup {
                measured += 1;
            }
            self.remember_timed_out(req_id, pending.is_warmup);
        }
        (expired, measured)
    }

    fn remember_timed_out(&mut self, req_id: ReqId, is_warmup: bool) {
        if self.timed_out_order.len() == TIMED_OUT_MEMORY {
            if let Some(oldest) = self.timed_out_order.pop_front() {
                self.timed_out_ids.remove(&oldest);
            }
        }
        self.timed_out_order.push_back(req_id.clone());
        self.timed_out_ids.insert(req_id, is_warmup);
    }

    /// Complete the pending request `req_id` with a response received at
    /// `read_time`, an error reply of kind `error` if set, taking the bytes
    /// absorbed so far
    ///
    /// A response to a timed-out request is dropped (`Ok(None)`) and, for a
    /// measurement request, counted as late. Any other unknown ID is an error
    /// on a byte stream; on a datagram connection it is a duplicate or stray
    /// datagram and is dropped.
    ///
    /// A successful measurement response with a kernel RX timestamp whose
    /// request has no TX timestamp yet but waits for one is deferred
    /// ([`Completion::deferred`]).
    fn complete(
        &mut self,
        req_id: ReqId,
        read_time: &mut ReadTime,
        datagram: bool,
        accepts_unsolicited: bool,
        error: Option<ErrorKindId>,
        miss: bool,
    ) -> Result<Option<Completion<ReqId>>> {
        let Some(pending) = self.requests.remove(&req_id) else {
            if let Some(is_warmup) = self.timed_out_ids.remove(&req_id) {
                if !is_warmup {
                    self.late_responses += 1;
                }
            } else if accepts_unsolicited {
                let recv_ts = read_time.timestamp;
                return Ok(Some(Completion {
                    id: req_id,
                    latency: Duration::ZERO,
                    is_warmup: false,
                    timed_warmup: false,
                    bytes_consumed: std::mem::take(&mut self.absorbed_bytes),
                    error,
                    miss: false,
                    breakdown: LatencyBreakdown::between(&recv_ts, &recv_ts),
                    deferred: false,
                    unsolicited: true,
                    operation: None,
                }));
            } else if datagram {
                tracing::debug!(?req_id, "Dropping a datagram response for no pending request");
            } else {
                return Err(crate::Error::Protocol(format!(
                    "Received response for unknown request ID: {req_id:?}"
                )));
            }
            self.dropped_successes += u64::from(error.is_none());
            return Ok(None);
        };
        self.last_matched = Some(req_id.clone());
        self.measured_replies += u64::from(!pending.is_warmup);
        let recv_ts = read_time.for_send(pending.send_ts);
        // The kernel TX timestamp joins the send's own cycles, so the
        // latency falls back to cycles unless the receive has a kernel
        // timestamp from the same clock
        let mut deferred = false;
        let send_ts = match (pending.tx_kernel_ts, pending.tx_seq) {
            (Some(kernel), _) => pending.send_ts.with_kernel(kernel),
            (None, Some(seq)) => {
                // The stamp may still be on its way: a NIC reports it once
                // the transmit completed, which can be after a fast round
                // trip. Only a sample that can split waits for it.
                if !pending.is_warmup && error.is_none() && recv_ts.kernel().is_some() {
                    let received_ns = crate::timing::time_ns();
                    self.deferred.insert(
                        seq,
                        DeferredResponse {
                            send_ts: pending.send_ts,
                            send_lag: pending.send_lag,
                            recv_ts,
                            bytes: self.absorbed_bytes,
                            received_ns,
                            connect_start_ts: pending.connect_start_ts,
                            operation: pending.operation,
                        },
                    );
                    self.newly_deferred.push((seq, received_ns));
                    deferred = true;
                } else {
                    self.remove_tx_entry(seq);
                }
                pending.send_ts
            }
            (None, None) => pending.send_ts,
        };
        let mut breakdown = LatencyBreakdown::between(&send_ts, &recv_ts);
        if let Some(cs) = pending.connect_start_ts {
            breakdown = breakdown.with_connect(
                send_ts.cycles_duration_since(&cs),
                recv_ts.cycles_duration_since(&cs),
            );
        }
        let latency = pending.send_lag + breakdown.service;
        if pending.is_setup {
            self.finish_setup_request();
        }
        Ok(Some(Completion {
            id: req_id,
            latency,
            is_warmup: pending.is_warmup,
            timed_warmup: pending.timed_warmup,
            bytes_consumed: std::mem::take(&mut self.absorbed_bytes),
            error,
            miss,
            breakdown,
            deferred,
            unsolicited: false,
            operation: pending.operation,
        }))
    }

    /// Process `data` as if the transport had just read it into the spare tail
    #[cfg(test)]
    fn process_recv<F>(
        &mut self,
        data: &[u8],
        recv_ts: Timestamp,
        process_fn: F,
    ) -> Result<Vec<Completion<ReqId>>>
    where
        F: for<'a> FnMut(&'a [u8]) -> Result<Parsed<'a, ReqId>>,
    {
        let needed = self.recv_len + data.len();
        if self.recv_buffer.len() < needed {
            self.recv_buffer.resize(needed, 0);
        }
        self.recv_buffer[self.recv_len..needed].copy_from_slice(data);
        let mut responses = ReadBatch::new();
        let mut time = ReadTime::new(recv_ts);
        let at = |_| recv_ts;
        self.process_received(data.len(), &mut time, at, false, &mut responses, process_fn)?;
        Ok(responses.into_vec())
    }

    /// Unparsed bytes buffered from earlier reads
    #[cfg(test)]
    fn buffered(&self) -> &[u8] {
        &self.recv_buffer[..self.recv_len]
    }

    /// Spare tail of the receive buffer for the transport to read into
    ///
    /// Offers `MAX_PAYLOAD` bytes: enough that a datagram transport never
    /// truncates a response, and no more once a partial frame grew the
    /// buffer, so a parser streaming a long response never takes more than
    /// that in one step. Grows the buffer only when needed.
    fn recv_spare(&mut self) -> &mut [u8] {
        let needed = self.recv_len + MAX_PAYLOAD;
        if self.recv_buffer.len() < needed {
            self.recv_buffer.resize(needed, 0);
        }
        &mut self.recv_buffer[self.recv_len..needed]
    }

    /// Process the next batch of responses in the receive buffer.
    ///
    /// Appends a [`Completion`] for each completed response; its error kind
    /// is set for an error reply. Bytes the parser absorbs count toward the
    /// next completed response. The latency is the request's send lag plus
    /// its service latency, from the send to the receive timestamp. With
    /// `on_error = "abort"`, an error reply is an error. Any other error
    /// leaves its [`ParseFailure`] for [`ConnectionPool::take_parse_failure`].
    fn process_received<F>(
        &mut self,
        len: usize,
        read_time: &mut ReadTime,
        mut timestamp_at: impl FnMut(u64) -> Timestamp,
        accepts_unsolicited: bool,
        responses: &mut ReadBatch<ReqId>,
        mut process_fn: F,
    ) -> Result<()>
    where
        F: for<'a> FnMut(&'a [u8]) -> Result<Parsed<'a, ReqId>>,
    {
        if len == 0 {
            return Ok(());
        }
        let mut remaining = responses.limit;
        let mut cursor = std::mem::take(&mut responses.offset);
        if cursor == 0 {
            self.recv_len += len;
            self.bytes.received += len as u64;
        }
        // A read can finish a near-limit frame and contain subsequent frames.
        // Limit individual frames, not the sum of buffered and newly read bytes.
        while cursor < self.recv_len {
            if remaining == 0 {
                responses.offset = cursor;
                return Ok(());
            }
            let available = self.recv_len - cursor;
            let parsed = match process_fn(&self.recv_buffer[cursor..self.recv_len]) {
                Ok(parsed) => parsed,
                Err(error) => return Err(self.fail_parse(cursor, self.recv_len, error)),
            };
            let consumed = parsed.consumed();
            if consumed > available {
                return Err(self.fail_parse(
                    cursor,
                    self.recv_len,
                    crate::Error::Protocol(
                        "Response parser consumed more bytes than available".to_string(),
                    ),
                ));
            }
            if consumed > MAX_PAYLOAD || (consumed == 0 && available > MAX_PAYLOAD) {
                return Err(self.fail_parse(
                    cursor,
                    self.recv_len,
                    crate::Error::Protocol("Response exceeds maximum payload size".to_string()),
                ));
            }
            if consumed == 0 {
                break;
            }
            cursor += consumed;
            self.absorbed_bytes += consumed;
            let Parsed::Complete { id: req_id, error, miss, .. } = parsed else {
                continue;
            };
            remaining -= 1;
            let error = error
                .map(|error| self.error_replies.report(self.group_id, self.connection_id, &error))
                .transpose()?;
            read_time.timestamp = timestamp_at(self.recv_consumed + cursor as u64 - 1);
            match self.complete(req_id, read_time, false, accepts_unsolicited, error, miss) {
                Ok(Some(completion)) => responses.push(completion),
                Ok(None) => {}
                Err(error) => return Err(self.fail_parse(cursor - consumed, self.recv_len, error)),
            }
        }
        self.recv_consumed += cursor as u64;
        // Compact the remaining partial frame once, regardless of response count.
        self.recv_buffer.copy_within(cursor..self.recv_len, 0);
        self.recv_len -= cursor;

        Ok(())
    }

    /// Note where the response stream failed, `cursor` bytes into the `end`
    /// bytes at the front of the receive buffer, and return `error`
    ///
    /// Both windows come from the buffer, which is compacted only after a
    /// read is parsed: nothing is kept of earlier reads for them. The one
    /// after the cursor is the whole unparsed rest.
    #[cold]
    fn fail_parse(&mut self, cursor: usize, end: usize, error: crate::Error) -> crate::Error {
        let before = self.recv_buffer[cursor.saturating_sub(FAILURE_WINDOW)..cursor].to_vec();
        let after = self.recv_buffer[cursor..end].to_vec();
        let awaiting: Vec<_> = self
            .requests
            .awaiting()
            .map(|(id, request)| (id, request.send_ts.cycles()))
            .collect();
        let oldest = awaiting.iter().map(|&(_, sent)| sent).min();
        let oldest_outstanding = awaiting
            .iter()
            .filter(|&&(_, sent)| Some(sent) == oldest)
            .map(|(id, _)| format!("{id:?}"))
            .collect();
        self.parse_failure = Some(Box::new(ParseFailure {
            consumed: self.recv_consumed + cursor as u64,
            unparsed: end - cursor,
            before,
            after,
            last_matched: self.last_matched.as_ref().map(|id| format!("{id:?}")),
            oldest_outstanding,
            outstanding: awaiting.len(),
            queued: self.requests.depth() - awaiting.len(),
        }));
        error
    }

    /// Process one datagram of `len` bytes the transport read into `recv_spare()`
    ///
    /// The datagram is parsed on its own: nothing of it is kept for the next
    /// one. The parser may absorb bytes without completing a request (a
    /// fragment, duplicate, or stray), but must consume the whole datagram.
    /// Appends the completed responses like [`Self::process_received`]; each
    /// one's byte count includes the absorbed bytes before it.
    fn process_datagram<F>(
        &mut self,
        len: usize,
        read_time: &mut ReadTime,
        accepts_unsolicited: bool,
        responses: &mut ReadBatch<ReqId>,
        mut process_fn: F,
    ) -> Result<()>
    where
        F: for<'a> FnMut(&'a [u8]) -> Result<Parsed<'a, ReqId>>,
    {
        debug_assert_eq!(self.recv_len, 0, "datagrams leave no unparsed bytes");
        self.bytes.received += len as u64;
        let mut cursor = 0;
        while cursor < len {
            let available = len - cursor;
            let parsed = match process_fn(&self.recv_buffer[cursor..len]) {
                Ok(parsed) => parsed,
                Err(error) => return Err(self.fail_parse(cursor, len, error)),
            };
            let consumed = parsed.consumed();
            if consumed > available {
                return Err(self.fail_parse(
                    cursor,
                    len,
                    crate::Error::Protocol(
                        "Response parser consumed more bytes than available".to_string(),
                    ),
                ));
            }
            if consumed == 0 {
                return Err(self.fail_parse(
                    cursor,
                    len,
                    crate::Error::Protocol(format!(
                        "Protocol left {available} bytes of a {len}-byte datagram unparsed"
                    )),
                ));
            }
            cursor += consumed;
            self.absorbed_bytes += consumed;
            let Parsed::Complete { id: req_id, error, miss, .. } = parsed else {
                continue;
            };
            let error = error
                .map(|error| self.error_replies.report(self.group_id, self.connection_id, &error))
                .transpose()?;
            match self.complete(req_id, read_time, true, accepts_unsolicited, error, miss) {
                Ok(Some(completion)) => responses.push(completion),
                Ok(None) => {}
                Err(error) => return Err(self.fail_parse(cursor - consumed, len, error)),
            }
        }
        self.recv_consumed += len as u64;
        Ok(())
    }
}

/// A connection picked to send, and the schedule its request follows
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pick {
    /// Connection to send on
    pub connection_id: usize,
    /// Index of the group dispatcher whose due arrival the request takes;
    /// `None` when the request follows the connection's own policy
    dispatcher: Option<usize>,
}

/// The flush list doubles as the commit order for depth-one writes. A zero
/// length means this flush did not accept a measured request's last byte.
struct StagedWrite {
    id: usize,
    measured_bytes: usize,
}

/// Connection pool managing multiple connections with per-connection policies
///
/// Uses a single `ConnectionGroup` internally for efficient I/O multiplexing.
/// One `poll()` syscall checks all connections instead of O(N) syscalls.
///
/// Connection scheduling uses a min-heap (`TemporalScheduler`) for O(log N)
/// `pick_connection()` instead of O(N) iteration.
pub struct ConnectionPool<G: ConnectionGroup, ReqId: Eq + Hash + Clone> {
    /// Connection group for I/O (single multiplexer for all connections)
    group: G,
    /// Per-connection application state
    connection_states: crate::slots::Slots<ConnectionState<ReqId>>,
    /// Poll snapshots predate all subsequent socket incarnations.
    generation: u64,
    /// Ordered list of connection IDs for iteration
    connection_ids: Vec<usize>,
    /// Min-heap for O(log N) lookup of next ready connection
    ready_heap: ReadyHeap,
    /// Arrival processes of the group-dispatched traffic groups, one per
    /// group, with their idle connections
    dispatchers: Vec<GroupDispatcher>,
    /// Continuous schedules keep their warmup prefix until cutoff.
    unsent_start_ns: Option<u64>,
    /// Reused buffer for TX timestamps drained from the group
    tx_timestamps: Vec<TxTimestampInfo>,
    /// Whether the group carries datagrams, which are parsed one at a time
    datagram: bool,
    /// See [`ConnectionGroup::spins_in_poll`].
    spins_in_poll: bool,
    /// No pending request times out before this (a `timing::time_ns` value);
    /// `None` when none can. May be earlier than the true next deadline.
    next_deadline_ns: Option<u64>,
    /// Connections with bytes queued since the last flush, which writes them
    staged: Vec<StagedWrite>,
    /// Connections whose protocol holds driven bytes back and that take
    /// more, in the order to ask for them (see [`Self::next_owing`])
    owing: VecDeque<usize>,
    /// Connections a flush could not write to, with the connection error,
    /// for the worker to close (see [`Self::take_write_failures`])
    write_failures: Vec<(usize, crate::Error)>,
    /// Requests the transport took since the last [`Self::take_sent`]
    sent: Vec<SentRequest>,
    /// See [`Self::set_preloading`]
    preloading: bool,
    /// See [`Self::set_tx_timestamp_timeout`]
    tx_timestamp_timeout_ns: u64,
    /// `(deadline_ns, connection_id, seq)` of the deferred responses, in
    /// receive order, so in deadline order. Entries of responses no longer
    /// waiting are pruned from the front.
    deferred_deadlines: VecDeque<(u64, usize, u64)>,
    /// Samples of deferred responses not yet taken by [`Self::take_deferred`]
    deferred_samples: Vec<DeferredSample>,
    /// Timeout for non-blocking reconnect handshakes
    connect_timeout_ns: u64,
    /// `(deadline_ns, connection_id)` of in-flight non-blocking reconnects,
    /// in FIFO deadline order
    connecting_deadlines: VecDeque<(u64, usize)>,
    /// Number of connections currently waiting in `DrainingForReconnect`
    draining_for_reconnect: usize,
    /// `DrainingForReconnect` connections whose last deferred TX stamp just
    /// resolved or expired and are ready to close for reconnect
    ready_to_close_for_reconnect: Vec<usize>,
}

impl<G: ConnectionGroup, ReqId: Eq + Hash + Clone + std::fmt::Debug> ConnectionPool<G, ReqId> {
    /// Create a new connection pool with per-connection policies for a single group
    ///
    /// # Parameters
    /// - `factory`: Transport factory to create the connection group
    /// - `target`: Target server address
    /// - `conn_count`: Number of connections to create
    /// - `max_pending_per_conn`: Maximum pending requests per connection
    /// - `policy_scheduler`: Scheduler that assigns policies to connections
    /// - `group_id`: Traffic group ID for all connections in this pool
    pub fn new<F: TransportFactory<Group = G>>(
        factory: &F,
        target: SocketAddr,
        connection_count: usize,
        max_pending_per_connection: usize,
        policy_scheduler: Box<dyn crate::scheduler::PolicyScheduler>,
        group_id: usize,
    ) -> Result<Self> {
        // With a single group, the pool-wide policy index is the per-group index
        let groups = vec![(
            group_id,
            target,
            connection_count,
            max_pending_per_connection,
            policy_scheduler,
        )];

        Self::new_multi_group_with_targets(factory, groups)
    }

    /// Create a new connection pool with connections from multiple traffic groups
    pub fn new_multi_group<F: TransportFactory<Group = G>>(
        factory: &F,
        target: SocketAddr,
        groups: Vec<(usize, usize, usize, Box<dyn crate::scheduler::PolicyScheduler>)>,
    ) -> Result<Self> {
        let groups_with_targets: Vec<_> = groups
            .into_iter()
            .map(|(group_id, connection_count, max_pending, scheduler)| {
                (group_id, target, connection_count, max_pending, scheduler)
            })
            .collect();

        Self::new_multi_group_with_targets(factory, groups_with_targets)
    }

    /// Create a new connection pool with multiple traffic groups, each with its own target
    pub fn new_multi_group_with_targets<F: TransportFactory<Group = G>>(
        factory: &F,
        groups: Vec<TrafficGroupConfig>,
    ) -> Result<Self> {
        Self::new_multi_group_with_roles(factory, groups, &HashMap::new())
    }

    /// Create a pool like [`Self::new_multi_group_with_targets`], opening
    /// each group's connections in the order and with the roles `roles` maps
    /// its group ID to (see [`Protocol::connection_roles`]); a group without
    /// an entry gets only load connections
    pub fn new_multi_group_with_roles<F: TransportFactory<Group = G>>(
        factory: &F,
        groups: Vec<TrafficGroupConfig>,
        roles: &HashMap<usize, Vec<ConnectionRole>>,
    ) -> Result<Self> {
        Self::build(factory.create_group()?, groups, roles, |group, targets, starting| {
            let targets: Vec<SocketAddr> = targets.iter().map(|target| **target).collect();
            let ids = group.add_connections(&targets, starting);
            let ids = ids.map_err(|(index, error)| (index, error.into()))?;
            Ok(ids.into_iter().zip(targets).collect())
        })
    }

    /// Open the connections of all `groups` in `group`, with their roles;
    /// returns those of each traffic group. See [`Self::build`].
    fn open_connections<T>(
        group: &mut G,
        groups: &[GroupConfig<T>],
        roles: &HashMap<usize, Vec<ConnectionRole>>,
        add_connections: impl FnOnce(&mut G, &[&T], &mut dyn FnMut(usize)) -> AddedConnections,
    ) -> Result<Vec<Vec<Opened>>>
    where
        T: std::fmt::Display,
    {
        let mut group_roles = Vec::with_capacity(groups.len());
        // The group ID and target of each connection, in the order they open
        let mut wanted = Vec::new();
        for (group_id, target, connection_count, _, _) in groups {
            let roles = match roles.get(group_id) {
                Some(roles) => roles.clone(),
                None => vec![ConnectionRole::Load; *connection_count],
            };
            let load = roles.iter().filter(|&&role| role == ConnectionRole::Load).count();
            if load != *connection_count {
                return Err(crate::Error::Config(format!(
                    "Traffic group {group_id}: the protocol asked for {load} load connections, \
                     not the {connection_count} configured"
                )));
            }
            wanted.extend(roles.iter().map(|_| (group_id, target)));
            group_roles.push(roles);
        }

        let targets: Vec<&T> = wanted.iter().map(|&(_, target)| target).collect();
        let mut opened_ns = Vec::with_capacity(targets.len());
        let mut starting = |_| opened_ns.push(crate::timing::time_ns());
        let added = add_connections(group, &targets, &mut starting).map_err(|(index, e)| {
            let (group_id, target) = wanted[index];
            e.context(format_args!(
                "Traffic group {group_id}: cannot open a connection to {target}"
            ))
        })?;
        let mut added = added.into_iter().zip(opened_ns);
        let mut opened = |role| {
            let ((connection_id, address), opened_ns) = added.next().expect("one for each target");
            Opened { role, opened_ns, connection_id, address }
        };
        Ok(group_roles
            .into_iter()
            .map(|roles| roles.into_iter().map(&mut opened).collect())
            .collect())
    }

    /// Build a pool by adding every group's connections to `group`
    ///
    /// `add_connections` opens a connection to each target it gets, as
    /// [`ConnectionGroup::add_connections`] does, and returns their connection
    /// IDs and the addresses recorded in their states. Each group's scheduler
    /// assigns policies by the load connection's index within that group; a
    /// control connection gets a closed-loop policy and sends only while its
    /// protocol is setting it up.
    fn build<T>(
        mut group: G,
        groups: Vec<GroupConfig<T>>,
        roles: &HashMap<usize, Vec<ConnectionRole>>,
        add_connections: impl FnOnce(&mut G, &[&T], &mut dyn FnMut(usize)) -> AddedConnections,
    ) -> Result<Self>
    where
        T: std::fmt::Display,
    {
        let opened = Self::open_connections(&mut group, &groups, roles, add_connections)?;
        let total_connections = opened.iter().map(Vec::len).sum();
        let mut connection_states = crate::slots::Slots::with_capacity(total_connections);
        let mut connection_ids = Vec::with_capacity(total_connections);
        let mut ready_heap = ReadyHeap::new();
        let mut dispatchers: Vec<GroupDispatcher> = Vec::new();

        for ((group_id, _, _, max_pending_per_connection, mut policy_scheduler), opened) in
            groups.into_iter().zip(opened)
        {
            let group_dispatcher = policy_scheduler.dispatch_policy().map(|policy| {
                dispatchers.push(GroupDispatcher::new(group_id, policy));
                dispatchers.len() - 1
            });
            let mut load_index = 0;
            for Opened { role, opened_ns, connection_id, address } in opened {
                // A control connection takes no arrivals of the group's
                // dispatcher: it sends its setup requests off the heap
                let (mut policy, dispatcher) = match role {
                    ConnectionRole::Load => {
                        load_index += 1;
                        (policy_scheduler.assign_policy(load_index - 1), group_dispatcher)
                    }
                    ConnectionRole::Control => {
                        let policy: Box<dyn Policy> = Box::new(crate::scheduler::ClosedLoopPolicy);
                        (policy, None)
                    }
                };

                // The first call starts the connection's intended schedule once
                // all are connected, or for a group-dispatched connection, the
                // group's; anchoring the schedules restarts it. Then add it to
                // the heap or its dispatcher's idle list.
                let now_ns = crate::timing::time_ns();
                match dispatcher {
                    Some(dispatcher) => dispatchers[dispatcher].push_idle(connection_id, now_ns),
                    None => ready_heap.push(connection_id, policy.next_send_time(now_ns)),
                }

                let mut state = ConnectionState::new(
                    connection_id,
                    address,
                    max_pending_per_connection,
                    policy,
                    group_id,
                );

                state.opened_ns = opened_ns;
                state.dispatcher = dispatcher;
                state.control = role == ConnectionRole::Control;
                state.local_addr = group.local_addr(connection_id);
                state.set_on_heap(true);
                connection_states.insert(connection_id, state);
                connection_ids.push(connection_id);
            }
        }

        Ok(Self {
            datagram: group.is_datagram(),
            spins_in_poll: group.spins_in_poll(),
            group,
            connection_states,
            generation: 0,
            connection_ids,
            ready_heap,
            dispatchers,
            unsent_start_ns: None,
            tx_timestamps: Vec::new(),
            next_deadline_ns: None,
            staged: Vec::new(),
            owing: VecDeque::new(),
            write_failures: Vec::new(),
            sent: Vec::new(),
            preloading: false,
            tx_timestamp_timeout_ns: DEFAULT_TX_TIMESTAMP_TIMEOUT.as_nanos() as u64,
            deferred_deadlines: VecDeque::new(),
            deferred_samples: Vec::new(),
            connect_timeout_ns: CONNECT_TIMEOUT_NS,
            connecting_deadlines: VecDeque::new(),
            draining_for_reconnect: 0,
            ready_to_close_for_reconnect: Vec::new(),
        })
    }

    /// Start or end preload (see [`Protocol::preload_pending`]): while it
    /// runs, [`Self::try_schedule_connection`] schedules only connections
    /// in setup or with preload left, off their schedules, keeps at most
    /// `PRELOAD_MAX_PENDING` (1) request in flight per connection
    /// regardless of `max_pending_requests`, and holds the others until
    /// preload ends and their schedules are anchored again
    pub fn set_preloading(&mut self, preloading: bool) {
        self.leave_steady();
        self.preloading = preloading;
    }

    fn max_pending_for(preloading: bool, state: &ConnectionState<ReqId>) -> usize {
        if preloading {
            state.max_pending_requests.min(PRELOAD_MAX_PENDING)
        } else {
            state.max_pending_requests
        }
    }

    fn can_send_state(preloading: bool, state: &ConnectionState<ReqId>) -> bool {
        state.can_send_with_limit(Self::max_pending_for(preloading, state))
    }

    /// Set how long the latency sample of a response that came before its
    /// request's kernel TX timestamp ([`Completion::deferred`]) waits for
    /// the stamp, counted from the receive (default
    /// [`DEFAULT_TX_TIMESTAMP_TIMEOUT`]); see [`Self::expire_deferred_at`]
    pub fn set_tx_timestamp_timeout(&mut self, timeout: Duration) {
        self.tx_timestamp_timeout_ns = timeout.as_nanos().min(u64::MAX as u128) as u64;
    }

    /// Whether a response's latency sample waits for its TX timestamp
    pub fn has_deferred(&self) -> bool {
        !self.deferred_deadlines.is_empty()
    }

    /// Earliest time a deferred response may stop waiting for its TX
    /// timestamp (a `timing::time_ns` value); it may be early, never late
    pub fn next_deferred_deadline(&self) -> Option<u64> {
        self.deferred_deadlines.front().map(|&(deadline_ns, _, _)| deadline_ns)
    }

    /// Give up waiting for the TX timestamps of the deferred responses whose
    /// wait ended by `now_ns`: their samples, measured in cycles, are taken
    /// by [`Self::take_deferred`]. Visits only those and the entries of
    /// responses no longer waiting in front of them.
    pub fn expire_deferred_at(&mut self, now_ns: u64) {
        while let Some(&(deadline_ns, connection_id, seq)) = self.deferred_deadlines.front() {
            let state = self.connection_states.get_mut(&connection_id);
            let Some(state) = state.filter(|state| state.deferred.contains_key(&seq)) else {
                self.deferred_deadlines.pop_front();
                continue;
            };
            if deadline_ns > now_ns {
                break;
            }
            self.deferred_deadlines.pop_front();
            state.give_up_deferred(seq, &mut self.deferred_samples);
            if state.is_draining_for_reconnect() && !state.has_deferred() {
                self.ready_to_close_for_reconnect.push(connection_id);
            }
        }
    }

    /// Give up waiting for every deferred response's TX timestamp, as
    /// [`Self::expire_deferred_at`] does once their wait ended; read the
    /// TX timestamps that arrived first ([`Self::poll_tx_timestamps`])
    pub fn give_up_deferred(&mut self) {
        while let Some((_, connection_id, seq)) = self.deferred_deadlines.pop_front() {
            if let Some(state) = self.connection_states.get_mut(&connection_id) {
                state.give_up_deferred(seq, &mut self.deferred_samples);
            }
        }
    }

    /// Take the samples of the deferred responses whose TX timestamps
    /// arrived, or whose wait for them ended, since the last call
    pub fn take_deferred(&mut self, samples: &mut Vec<DeferredSample>) {
        samples.clear();
        std::mem::swap(samples, &mut self.deferred_samples);
    }

    /// Whether preload runs; see [`Self::set_preloading`]
    pub fn is_preloading(&self) -> bool {
        self.preloading
    }

    /// Whether the connections carry datagrams (see [`ConnectionGroup::is_datagram`])
    pub fn is_datagram(&self) -> bool {
        self.datagram
    }

    pub(crate) fn spins_in_poll(&self) -> bool {
        self.spins_in_poll
    }

    /// See [`ConnectionGroup::open_ntcp_window`].
    pub(crate) fn open_ntcp_window(&mut self, start_ns: u64) {
        self.group.open_ntcp_window(start_ns);
    }

    /// See [`ConnectionGroup::close_ntcp_window`].
    pub(crate) fn close_ntcp_window(&mut self) {
        self.group.close_ntcp_window();
    }

    /// See [`ConnectionGroup::ntcp_counters`].
    pub fn ntcp_counters(&self) -> Option<xylem_transport::NtcpCounters> {
        self.group.ntcp_counters()
    }

    /// See [`ConnectionGroup::rdma_counters`].
    pub(crate) fn rdma_counters(&self) -> Option<xylem_transport::RdmaCounters> {
        self.group.rdma_counters()
    }

    /// See [`ConnectionGroup::nic_tx_packets`].
    pub fn nic_tx_packets(&self) -> Option<(u16, Option<u64>)> {
        self.group.nic_tx_packets()
    }

    /// See [`ConnectionGroup::nic_rx_drops`].
    pub fn nic_rx_drops(&self) -> Option<(String, Option<xylem_transport::NicRxDrops>)> {
        self.group.nic_rx_drops()
    }

    /// See [`ConnectionGroup::close_linger_timeouts`].
    pub(crate) fn close_linger_timeouts(&self) -> Option<u64> {
        self.group.close_linger_timeouts()
    }

    /// See [`ConnectionGroup::clock_calibration`]
    pub fn clock_calibration(&self) -> Option<xylem_transport::ClockCalibrationReport> {
        self.group.clock_calibration()
    }

    /// Point-in-time transport diagnostics for `connection_id`, if the
    /// transport exposes them (see [`ConnectionGroup::transport_info`]).
    pub fn transport_info(
        &self,
        connection_id: usize,
    ) -> Option<xylem_transport::ConnectionTransportInfo> {
        self.group.transport_info(connection_id)
    }

    /// See [`ConnectionGroup::readable_bytes`]
    pub(crate) fn readable_bytes(&self, connection_id: usize) -> Option<usize> {
        self.group.readable_bytes(connection_id)
    }

    /// Where `connection_id`'s response stream failed, once its receive
    /// returned the error; see [`ConnectionState::process_received`]
    pub(crate) fn take_parse_failure(&mut self, connection_id: usize) -> Option<Box<ParseFailure>> {
        self.connection_states.get_mut(&connection_id)?.parse_failure.take()
    }

    /// `(local, peer)` socket addresses of `connection_id`: those the
    /// transport reports while it is open, or else the local address the
    /// connection had once open and the target it connected to
    pub fn connection_ends(
        &self,
        connection_id: usize,
    ) -> (Option<SocketAddr>, Option<SocketAddr>) {
        let state = self.connection_states.get(&connection_id);
        let local = self.group.local_addr(connection_id).or(state.and_then(|s| s.local_addr));
        let peer = self.group.peer_addr(connection_id).or(state.map(|s| s.target));
        (local, peer)
    }

    /// `(connection_id, local port, last matched request)` of every
    /// connection of the pool, closed ones included, by connection ID: the
    /// request of the last response each matched on its current socket, by
    /// its `Debug` form; for a parse failure's log
    #[cold]
    pub(crate) fn last_matched_by_connection(&self) -> Vec<(usize, Option<u16>, Option<String>)> {
        let mut matched: Vec<_> = self
            .connection_states
            .values()
            .map(|state| {
                let id = state.connection_id;
                let local = self.group.local_addr(id).or(state.local_addr);
                let last = state.last_matched.as_ref().map(|req_id| format!("{req_id:?}"));
                (id, local.map(|addr| addr.port()), last)
            })
            .collect();
        matched.sort_unstable_by_key(|&(id, ..)| id);
        matched
    }

    /// See [`ConnectionGroup::endpoint`]
    pub fn endpoint(&self) -> Option<String> {
        self.group.endpoint()
    }

    /// See [`ConnectionGroup::settle`]
    pub(crate) fn settle(&mut self) -> Result<()> {
        Ok(self.group.settle()?)
    }

    /// See [`ConnectionGroup::log_counters`]
    #[cold]
    pub(crate) fn log_counters(&self) {
        self.group.log_counters();
    }

    /// Set how long each request of traffic group `group_id` may stay pending
    ///
    /// A request still pending at its deadline times out: it leaves the
    /// pipeline, gets no latency, and a late response to it is dropped.
    /// `None` (the default) waits forever. Applies to requests sent from now on.
    pub fn set_request_timeout(&mut self, group_id: usize, timeout: Option<Duration>) {
        self.leave_steady();
        for state in self.connection_states.values_mut() {
            if state.group_id == group_id {
                state.request_timeout = timeout;
            }
        }
    }

    /// Set what error replies on traffic group `group_id` do: count them
    /// (the default), or fail the receive that got one
    pub fn set_on_error(&mut self, group_id: usize, on_error: OnError) {
        for state in self.connection_states.values_mut() {
            if state.group_id == group_id {
                state.error_replies.abort = on_error == OnError::Abort;
            }
        }
    }

    /// Set the maximum requests per connection for traffic group `group_id`
    /// before closing and reconnecting (`None` keeps connections persistent)
    pub fn set_max_requests_per_connection(&mut self, group_id: usize, limit: Option<u64>) {
        self.leave_steady();
        for state in self.connection_states.values_mut() {
            if state.group_id == group_id {
                state.max_requests_per_connection = limit;
            }
        }
    }

    /// Set the timeout for non-blocking reconnect handshakes
    pub fn set_connect_timeout(&mut self, timeout: Duration) {
        self.connect_timeout_ns = timeout.as_nanos().min(u64::MAX as u128) as u64;
    }

    /// Number of connections currently draining deferred TX timestamps before closing
    pub fn draining_for_reconnect_count(&self) -> usize {
        self.draining_for_reconnect
    }

    /// Whether any draining connection has finished draining and is ready to close
    pub fn has_ready_to_close_for_reconnect(&self) -> bool {
        !self.ready_to_close_for_reconnect.is_empty()
    }

    /// Take connections that finished draining deferred TX timestamps and are ready to close
    pub fn take_ready_to_close_for_reconnect(&mut self, out: &mut Vec<usize>) {
        out.clear();
        std::mem::swap(out, &mut self.ready_to_close_for_reconnect);
    }

    /// Earliest deadline among in-flight non-blocking reconnects, if any
    pub fn next_connect_deadline(&self) -> Option<u64> {
        self.connecting_deadlines.iter().find_map(|&(deadline_ns, connection_id)| {
            self.connection_states
                .get(&connection_id)
                .is_some_and(|state| {
                    !state.is_closed() && state.connecting_deadline_ns() == Some(deadline_ns)
                })
                .then_some(deadline_ns)
        })
    }

    /// Expire any in-flight non-blocking reconnect whose deadline passed by `now_ns`
    pub fn expire_connects_at(&mut self, now_ns: u64, mut on_expired: impl FnMut(usize, usize)) {
        while let Some(&(deadline_ns, connection_id)) = self.connecting_deadlines.front() {
            let live = self.connection_states.get(&connection_id).is_some_and(|state| {
                !state.is_closed() && state.connecting_deadline_ns() == Some(deadline_ns)
            });
            if !live {
                self.connecting_deadlines.pop_front();
                continue;
            }
            if deadline_ns > now_ns {
                break;
            }
            self.connecting_deadlines.pop_front();
            let group_id = self.connection_states[&connection_id].group_id;
            on_expired(connection_id, group_id);
        }
    }

    /// Initiate a reconnect on `connection_id`.
    ///
    /// Returns `Ok(Some(connect_start_ts))` if immediately connected, or
    /// `Ok(None)` if the non-blocking handshake is in progress (wait for
    /// `poll` + [`Self::finish_reconnect`]).
    pub fn start_reconnect(
        &mut self,
        connection_id: usize,
        intended_ns: Option<u64>,
    ) -> Result<Option<Timestamp>> {
        self.start_reconnect_for_pick(
            connection_id,
            PickedArrival { intended_ns, ..Default::default() },
        )
    }

    pub(crate) fn start_reconnect_for_pick(
        &mut self,
        connection_id: usize,
        arrival: PickedArrival,
    ) -> Result<Option<Timestamp>> {
        let target = self
            .connection_states
            .get(&connection_id)
            .ok_or_else(|| crate::Error::Connection("Connection not found".to_string()))?
            .target;
        let connect_start_ts = Timestamp::now();
        let started_ns = crate::timing::time_ns();

        let connected = self.group.start_reconnect(connection_id, &target)?;
        self.invalidate_socket(connection_id);
        if connected {
            let local_addr = self.group.local_addr(connection_id);
            let state = self
                .connection_states
                .get_mut(&connection_id)
                .expect("checked connection exists");
            if state.is_draining_for_reconnect() {
                self.draining_for_reconnect -= 1;
            }
            state.reset_io_for_reconnect(ReconnectState::Connected);
            state.local_addr = local_addr;
            Ok(Some(connect_start_ts))
        } else {
            let deadline_ns = started_ns.saturating_add(self.connect_timeout_ns);
            let state = self
                .connection_states
                .get_mut(&connection_id)
                .expect("checked connection exists");
            if state.is_draining_for_reconnect() {
                self.draining_for_reconnect -= 1;
            }
            state.reset_io_for_reconnect(ReconnectState::Connecting {
                connect_start_ts,
                deadline_ns,
                arrival,
                abandoned: false,
            });
            self.connecting_deadlines.push_back((deadline_ns, connection_id));
            Ok(None)
        }
    }

    /// Complete an in-progress non-blocking reconnect on `connection_id`.
    ///
    /// Returns `Ok(Some((connect_start_ts, intended_ns, abandoned)))` when
    /// connected and ready for I/O, or `Ok(None)` if still connecting.
    pub fn finish_reconnect(
        &mut self,
        connection_id: usize,
    ) -> Result<Option<(Timestamp, Option<u64>, bool)>> {
        Ok(self
            .finish_reconnect_for_pick(connection_id)?
            .map(|(ts, arrival, abandoned)| (ts, arrival.intended_ns, abandoned)))
    }

    pub(crate) fn finish_reconnect_for_pick(
        &mut self,
        connection_id: usize,
    ) -> Result<Option<(Timestamp, PickedArrival, bool)>> {
        if !self.group.finish_reconnect(connection_id)? {
            return Ok(None);
        }
        let local_addr = self.group.local_addr(connection_id);
        let state = self
            .connection_states
            .get_mut(&connection_id)
            .ok_or_else(|| crate::Error::Connection("Connection not found".to_string()))?;
        let ReconnectState::Connecting { connect_start_ts, arrival, abandoned, .. } =
            state.reconnect_state
        else {
            return Ok(None);
        };
        state.reset_io_for_reconnect(ReconnectState::Connected);
        state.local_addr = local_addr;
        // Prune finished entries from the front of connecting_deadlines
        while let Some(&(deadline_ns, id)) = self.connecting_deadlines.front() {
            let live = self
                .connection_states
                .get(&id)
                .is_some_and(|s| !s.is_closed() && s.connecting_deadline_ns() == Some(deadline_ns));
            if live {
                break;
            }
            self.connecting_deadlines.pop_front();
        }
        Ok(Some((connect_start_ts, arrival, abandoned)))
    }

    /// Close the underlying socket for `connection_id` and mark the slot as
    /// ready to reconnect on the next scheduled send (keeps slot and buffers).
    pub fn close_for_reconnect(&mut self, connection_id: usize) -> Result<()> {
        self.group.close(connection_id)?;
        self.await_reconnect(connection_id);
        Ok(())
    }

    /// [`Self::close_for_reconnect`] of a connection that answered its last
    /// request, after which its peer closes it too if `peer_closes`
    /// ([`ConnectionGroup::close_after_peer`]).
    pub fn retire_for_reconnect(&mut self, connection_id: usize, peer_closes: bool) -> Result<()> {
        if !peer_closes {
            return self.close_for_reconnect(connection_id);
        }
        self.group.close_after_peer(connection_id)?;
        self.await_reconnect(connection_id);
        Ok(())
    }

    /// The transport closed `connection_id`: its next scheduled send opens
    /// another connection
    fn await_reconnect(&mut self, connection_id: usize) {
        self.invalidate_socket(connection_id);
        if let Some(state) = self.connection_states.get_mut(&connection_id) {
            if state.is_draining_for_reconnect() {
                self.draining_for_reconnect -= 1;
            }
            state.give_up_all_deferred(&mut self.deferred_samples);
            state.reset_io_for_reconnect(ReconnectState::NeedsReconnect);
        }
    }

    /// Pause read/write interest on `connection_id` while waiting for pending
    /// kernel TX timestamps to drain before closing for reconnect.
    pub fn begin_drain_for_reconnect(&mut self, connection_id: usize) -> Result<()> {
        self.group.pause_io(connection_id)?;
        if let Some(state) = self.connection_states.get_mut(&connection_id) {
            if !state.is_draining_for_reconnect() {
                self.draining_for_reconnect += 1;
            }
            state.reconnect_state = ReconnectState::DrainingForReconnect;
        }
        Ok(())
    }

    /// Abort any in-flight non-blocking reconnects when entering post-window
    /// drain so drain never waits on unsent requests.
    pub fn abort_connecting_for_drain(&mut self) -> Result<()> {
        let mut to_close = Vec::new();
        while let Some((deadline_ns, connection_id)) = self.connecting_deadlines.pop_front() {
            let live = self.connection_states.get(&connection_id).is_some_and(|state| {
                !state.is_closed() && state.connecting_deadline_ns() == Some(deadline_ns)
            });
            if live {
                to_close.push(connection_id);
            }
        }
        for connection_id in to_close {
            self.close_for_reconnect(connection_id)?;
        }
        Ok(())
    }

    /// The kind of an error reply received on `connection_id`, as numbered
    /// by [`Self::recv_responses`]; [`OTHER_ERROR_KIND`] past the
    /// connection's first [`MAX_ERROR_KINDS`] kinds
    pub fn error_kind(&self, connection_id: usize, id: ErrorKindId) -> &str {
        self.connection_states
            .get(&connection_id)
            .map_or(OTHER_ERROR_KIND, |state| state.error_replies.kind(id))
    }

    /// Earliest time a pending request may time out (a `timing::time_ns`
    /// value), or `None` if none can. It may be early, never late.
    pub fn next_request_deadline(&self) -> Option<u64> {
        self.next_deadline_ns
    }

    /// Time out the requests whose deadline passed by `now_ns`
    ///
    /// Calls `on_expired(connection_id, group_id, expired, expired_measured)`
    /// for every connection that lost requests. Cheap until the earliest
    /// deadline passes.
    pub fn expire_requests_at(
        &mut self,
        now_ns: u64,
        mut on_expired: impl FnMut(usize, usize, usize, u64),
    ) {
        if self.next_deadline_ns.is_none_or(|deadline| deadline > now_ns) {
            return;
        }
        let mut next = None;
        for &connection_id in &self.connection_ids {
            let Some(state) = self.connection_states.get_mut(&connection_id) else {
                continue;
            };
            let (expired, measured) = state.expire_requests_at(now_ns);
            if expired > 0 {
                state.release_cap_waiting_for_replies(&mut self.dispatchers, || now_ns);
                on_expired(connection_id, state.group_id, expired, measured);
            }
            next = match (next, state.next_deadline()) {
                (Some(a), Some(b)) => Some(u64::min(a, b)),
                (a, b) => a.or(b),
            };
        }
        self.next_deadline_ns = next;
    }

    /// Take the count of late responses to timed-out measurement requests
    /// received on `connection_id` since the last call
    pub fn take_late_responses(&mut self, connection_id: usize) -> u64 {
        self.connection_states
            .get_mut(&connection_id)
            .map_or(0, |state| std::mem::take(&mut state.late_responses))
    }

    /// Write the bytes queued since the last flush, one write per
    /// connection, and put them on the wire (see [`ConnectionGroup::flush`])
    ///
    /// A connection waiting to become writable is left for
    /// [`Self::write_queued`] once it is.
    ///
    /// Fails with the error of the first connection it could not write to;
    /// the worker instead closes each such connection.
    pub fn flush(&mut self) -> Result<()> {
        self.flush_reporting(None::<fn(usize, usize, usize)>)?;
        match self.take_write_failures().into_iter().next() {
            Some((_, error)) => Err(error),
            None => Ok(()),
        }
    }

    /// Finish stats after the group flush (including its accepted prefix on
    /// error). An immediate threshold write can already have sent events;
    /// in that case keep them together in their original acceptance order.
    pub(crate) fn flush_reporting(
        &mut self,
        record: Option<impl FnMut(usize, usize, usize)>,
    ) -> Result<()> {
        let mut record = record.filter(|_| self.steady() && self.sent.is_empty());
        let mut result = Ok(());
        for entry in &mut self.staged {
            let Some(state) = self.connection_states.get_mut(&entry.id) else {
                continue;
            };
            state.staged = false;
            if result.is_err() || state.write_blocked {
                continue;
            }
            let written =
                Self::write_state(&mut self.group, state, &mut self.next_deadline_ns, |sent| {
                    if record.is_none() {
                        self.sent.push(sent);
                        return;
                    }
                    debug_assert!(
                        sent.expects_response && sent.lag.is_none() && !sent.write_blocked
                    );
                    if sent.measured {
                        entry.measured_bytes = sent.bytes;
                    }
                });
            // A connection error ends that connection alone, as on a read:
            // the round's other writes go on
            match written {
                Err(e @ (crate::Error::Connection(_) | crate::Error::Closed(..))) => {
                    self.write_failures.push((entry.id, e));
                }
                written => result = written,
            }
        }
        let result = result.and_then(|_| self.group.flush().map_err(Into::into));
        if let Some(record) = &mut record {
            for entry in &self.staged {
                if entry.measured_bytes != 0 {
                    record(
                        self.connection_states.at(entry.id).group_id,
                        entry.id,
                        entry.measured_bytes,
                    );
                }
            }
        }
        self.staged.clear();
        result
    }

    /// The connections the flushes since the last call could not write to,
    /// in order, each with its connection error; the caller closes them
    pub(crate) fn take_write_failures(&mut self) -> Vec<(usize, crate::Error)> {
        std::mem::take(&mut self.write_failures)
    }

    /// Whether a flush could not write to a connection since the last
    /// [`Self::take_write_failures`]
    pub(crate) fn has_write_failures(&self) -> bool {
        !self.write_failures.is_empty()
    }

    /// Hand the bytes queued on `connection_id` to the transport, as many as
    /// it takes now
    ///
    /// Requests whose last byte it took count as sent (see
    /// [`Self::take_sent`]). If bytes are left, the connection gets write
    /// interest, so a poll reports it once it can take more; call this
    /// again then. Does nothing on a closed connection.
    pub fn write_queued(&mut self, connection_id: usize) -> Result<()> {
        let state = self
            .connection_states
            .get_mut(&connection_id)
            .ok_or_else(|| crate::Error::Connection("Connection not found".to_string()))?;
        Self::write_state(&mut self.group, state, &mut self.next_deadline_ns, |sent| {
            self.sent.push(sent)
        })?;
        // It takes more again, so its next piece may come
        Self::list_owing(&mut self.owing, state);
        Ok(())
    }

    fn write_state(
        group: &mut G,
        state: &mut ConnectionState<ReqId>,
        next_deadline_ns: &mut Option<u64>,
        sent: impl FnMut(SentRequest),
    ) -> Result<()> {
        if state.closed {
            return Ok(());
        }
        let data = state.ready_bytes();
        if !data.is_empty() {
            let progress = group.try_send(state.connection_id, data)?;
            let deadlines = state.deadlines.len();
            state.on_progress(progress, sent);
            if state.deadlines.len() > deadlines {
                // Deadlines grow in send order, so the first new one is the earliest
                let deadline_ns = state.deadlines[deadlines].0;
                *next_deadline_ns =
                    Some(next_deadline_ns.map_or(deadline_ns, |next| next.min(deadline_ns)));
            }
        }
        let blocked = !state.ready_bytes().is_empty();
        if blocked {
            state.mark_unsent_write_blocked();
        }
        if blocked != state.write_blocked {
            if !blocked {
                state.schedule_blocked_since_ns = None;
            }
            state.write_blocked = blocked;
            group.set_write_interest(state.connection_id, blocked)?;
        }
        Ok(())
    }

    pub(crate) fn has_sent_events(&self) -> bool {
        !self.sent.is_empty()
    }

    /// Take the requests the transport took the last byte of since the last
    /// call, in the order it took them
    pub fn take_sent(&mut self, sent: &mut Vec<SentRequest>) {
        sent.clear();
        std::mem::swap(sent, &mut self.sent);
    }

    /// Queue `data` on `connection_id` to write at the next flush, before
    /// anything queued later; a datagram is written at once, and the
    /// connection's queue once it holds [`WRITE_BATCH_BYTES`]
    fn queue(
        &mut self,
        connection_id: usize,
        data: &[u8],
        request: Option<QueueMeta<ReqId>>,
        cap_blocked: bool,
    ) -> QueueResult<()> {
        let preloading = self.preloading;
        let state = self
            .connection_states
            .get_mut(&connection_id)
            .ok_or_else(|| crate::Error::Connection("Connection not found".to_string()))?;
        let is_request = request.is_some();
        if is_request
            && (!matches!(state.reconnect_state, ReconnectState::Connected)
                || !Self::can_send_state(preloading, state))
        {
            return Err(crate::Error::Connection(
                "Connection cannot accept more requests".to_string(),
            )
            .into());
        }
        let consumed = request.as_ref().and_then(|meta| meta.intended_ns.map(|_| !meta.is_warmup));
        state.queue_with_cap(data, request, cap_blocked);
        // Datagrams keep their boundaries. For streams the peer can start
        // on a long round's first requests while the rest are built.
        let write_now = if state.write_blocked {
            // Until this request joined the blocked queue there was still
            // room to pick another arrival.
            if is_request {
                state.note_blocked_write();
            }
            self.datagram
        } else {
            self.datagram || state.ready_bytes().len() >= WRITE_BATCH_BYTES
        };
        if write_now {
            return self
                .write_queued(connection_id)
                .map_err(|error| QueueError { error, consumed });
        }
        if !state.staged {
            state.staged = true;
            self.staged.push(StagedWrite { id: connection_id, measured_bytes: 0 });
        }
        Ok(())
    }

    /// Poll all connections for readability (single syscall)
    ///
    /// Clears `ready`, waits up to `timeout` (zero means do not wait), and
    /// fills it with the IDs of tracked connections that are ready to read.
    pub fn poll(&mut self, timeout: Duration, ready: &mut Vec<usize>) -> Result<()> {
        self.group.poll(timeout, ready)?;
        // Filter to only include connections we're tracking
        ready.retain(|id| self.connection_states.get(id).is_some());
        Ok(())
    }

    /// Send a request on a connection now: queue it and write the
    /// connection's queue (see [`Self::write_queued`])
    ///
    /// # Arguments
    /// * `connection_id` - The connection to send on
    /// * `data` - The request data
    /// * `req_id` - The request ID for tracking
    /// * `is_warmup` - Whether this is a warmup request (stats will not be collected for response)
    pub fn send(
        &mut self,
        connection_id: usize,
        data: &[u8],
        req_id: ReqId,
        is_warmup: bool,
    ) -> Result<()> {
        self.queue_request(connection_id, data, req_id, is_warmup, None)?;
        self.write_queued(connection_id)
    }

    /// Queue a request that was intended to go out at `intended_ns`, to
    /// write at the next flush
    ///
    /// Once the transport takes its last byte it is sent (see
    /// [`Self::take_sent`]): its send lag is the time from `intended_ns` to
    /// the cycles the transport read when that write completed, on the
    /// [`crate::timing::time_ns`] clock, and is added to its latency. A
    /// request without an intended time (closed loop) has no lag. It holds
    /// a pipeline slot from now on.
    pub fn queue_request(
        &mut self,
        connection_id: usize,
        data: &[u8],
        req_id: ReqId,
        is_warmup: bool,
        intended_ns: Option<u64>,
    ) -> Result<()> {
        self.queue_request_with_connect(
            connection_id,
            data,
            req_id,
            is_warmup,
            intended_ns,
            None,
            None,
        )
    }

    /// Like [`Self::queue_request`], attaching the `connect_start_ts` of the
    /// reconnect handshake that preceded this request, and its `operation`
    /// ([`xylem_common::RequestMeta::operation`]), which its completion
    /// carries ([`Completion::operation`])
    #[allow(clippy::too_many_arguments)]
    pub fn queue_request_with_connect(
        &mut self,
        connection_id: usize,
        data: &[u8],
        req_id: ReqId,
        is_warmup: bool,
        intended_ns: Option<u64>,
        connect_start_ts: Option<Timestamp>,
        operation: Option<u8>,
    ) -> Result<()> {
        self.queue_picked_request(
            connection_id,
            data,
            req_id,
            xylem_common::RequestMeta {
                is_warmup,
                operation,
                ..Default::default()
            },
            PickedArrival { intended_ns, ..Default::default() },
            connect_start_ts,
        )
        .map_err(|e| e.error)
    }

    /// The pick reserved this slot's sole credit. Move the generated frame
    /// into its normal byte queue so retries use the same bytes and tag.
    pub(crate) fn queue_steady(
        &mut self,
        id: usize,
        frame: Vec<u8>,
        req_id: ReqId,
        operation: Option<u8>,
    ) -> Result<()> {
        let state = self.connection_states.at_mut(id);
        debug_assert!(!state.staged && state.out.is_empty() && state.can_send());
        let len = frame.len();
        state.out = frame;
        state.queue_metadata(
            len,
            Some(QueueMeta {
                req_id,
                intended_ns: None,
                is_warmup: false,
                is_setup: false,
                expects_response: true,
                connect_start_ts: None,
                operation,
            }),
            false,
        );
        if len >= WRITE_BATCH_BYTES {
            return self.write_queued(id);
        }
        state.staged = true;
        self.staged.push(StagedWrite { id, measured_bytes: 0 });
        Ok(())
    }

    /// Queue a one-way write that expects no server response (see
    /// [`xylem_common::RequestMeta::expects_response`]).
    ///
    /// When the transport takes its last byte, it is reported via
    /// [`Self::take_sent`] with `expects_response = false`, without inserting
    /// into `pending` or arming a response timeout.
    pub fn queue_one_way(
        &mut self,
        connection_id: usize,
        data: &[u8],
        req_id: ReqId,
        is_warmup: bool,
        intended_ns: Option<u64>,
        connect_start_ts: Option<Timestamp>,
    ) -> Result<()> {
        self.queue_picked_request(
            connection_id,
            data,
            req_id,
            xylem_common::RequestMeta {
                is_warmup,
                ..xylem_common::RequestMeta::one_way()
            },
            PickedArrival { intended_ns, ..Default::default() },
            connect_start_ts,
        )
        .map_err(|e| e.error)
    }

    pub(crate) fn queue_picked_request(
        &mut self,
        connection_id: usize,
        data: &[u8],
        req_id: ReqId,
        meta: xylem_common::RequestMeta,
        arrival: PickedArrival,
        connect_start_ts: Option<Timestamp>,
    ) -> QueueResult<()> {
        debug_assert!(!meta.is_setup);
        self.queue(
            connection_id,
            data,
            Some(QueueMeta {
                req_id,
                intended_ns: arrival.intended_ns,
                is_warmup: meta.is_warmup,
                is_setup: false,
                expects_response: meta.expects_response,
                connect_start_ts,
                operation: meta.operation,
            }),
            arrival.cap_blocked,
        )
    }

    /// Send protocol-driven data (see [`xylem_common::Outbox::data`]) on a
    /// connection: no request, so nothing is tracked and the pipeline limit
    /// does not apply
    ///
    /// It goes out after the bytes queued before it and before those queued
    /// later. With nothing queued, the transport takes what it can of it at
    /// once, without a copy; the rest is queued for the connection to become
    /// writable (see [`Self::write_queued`]).
    ///
    /// # Panics
    ///
    /// While a message goes out on the connection in pieces
    /// ([`Self::send_piece`]): the data would land inside it.
    pub fn send_driven(&mut self, connection_id: usize, data: &[u8]) -> Result<()> {
        let state = self
            .connection_states
            .get_mut(&connection_id)
            .ok_or_else(|| crate::Error::Connection("Connection not found".to_string()))?;
        if state.closed {
            return Err(crate::Error::Connection("Connection closed".to_string()));
        }
        assert!(
            state.rest != Rest::OpenMessage,
            "driven bytes for connection {connection_id} would land inside a message"
        );
        if !state.ready_bytes().is_empty() {
            return self.queue(connection_id, data, None, false).map_err(|e| e.error);
        }
        // The transport counts these bytes in its TX ranges too, so later
        // requests' ranges stay right. This send's own TX timestamp ends past
        // every earlier request, whose own timestamps came first.
        let accepted = self.group.try_send(connection_id, data)?.accepted;
        state.queued_bytes += accepted as u64;
        state.sent_bytes += accepted as u64;
        state.bytes.sent += accepted as u64;
        if accepted < data.len() {
            state.queue(&data[accepted..], None);
            state.write_blocked = true;
            self.group.set_write_interest(connection_id, true)?;
        }
        Ok(())
    }

    /// Send a piece of the driven bytes a protocol gave when it had room for
    /// them (see [`xylem_common::Outbox::room`]); it holds back `rest`
    ///
    /// Like [`Self::send_driven`], but the piece may go on with a message or
    /// leave one open. Requests queued while one is open wait for its end,
    /// and go out with its last piece.
    ///
    /// # Panics
    ///
    /// If the protocol gave nothing though it said it holds something back:
    /// asking again would never end, or leave its message open.
    pub fn send_piece(&mut self, connection_id: usize, piece: &[u8], rest: Rest) -> Result<()> {
        let state = self
            .connection_states
            .get_mut(&connection_id)
            .ok_or_else(|| crate::Error::Connection("Connection not found".to_string()))?;
        if state.closed {
            return Err(crate::Error::Connection("Connection closed".to_string()));
        }
        assert!(
            !piece.is_empty() || (state.rest != Rest::OpenMessage && rest == Rest::Nothing),
            "the protocol gave nothing for connection {connection_id} with room for a piece: it \
             held back {:?}, and now {rest:?}",
            state.rest
        );
        let accepted = if piece.is_empty() || !state.ready_bytes().is_empty() {
            0
        } else {
            self.group.try_send(connection_id, piece)?.accepted
        };
        state.queue_piece(piece, accepted, rest);
        if !state.write_blocked && !state.ready_bytes().is_empty() {
            // What the transport did not take, or the requests that waited
            return self.write_queued(connection_id);
        }
        Self::list_owing(&mut self.owing, state);
        Ok(())
    }

    /// The protocol holds back `rest` for `connection_id` after a read: ask
    /// for it once it is the connection's turn (see [`Self::next_owing`])
    ///
    /// # Panics
    ///
    /// If a message was open and is not now: no piece ended it.
    pub(crate) fn hold_back(&mut self, connection_id: usize, rest: Rest) {
        let Some(state) = self.connection_states.get_mut(&connection_id) else {
            return;
        };
        assert!(
            (state.rest == Rest::OpenMessage) == (rest == Rest::OpenMessage),
            "the protocol held back {:?} for connection {connection_id}, and without a piece in \
             between {rest:?}",
            state.rest
        );
        state.rest = rest;
        Self::list_owing(&mut self.owing, state);
    }

    /// Put a connection that takes more bytes and whose protocol holds some
    /// back on the list to ask for them: first with a message open, which a
    /// request may wait for, else last
    fn list_owing(owing: &mut VecDeque<usize>, state: &mut ConnectionState<ReqId>) {
        if state.rest == Rest::Nothing || state.write_blocked || state.owing || state.closed {
            return;
        }
        state.owing = true;
        match state.rest {
            Rest::OpenMessage => owing.push_front(state.connection_id),
            _ => owing.push_back(state.connection_id),
        }
    }

    /// Whether a protocol may have driven bytes to send without a read
    #[inline]
    pub(crate) fn has_owing(&self) -> bool {
        !self.owing.is_empty()
    }

    /// Take the next connection whose protocol to ask for a piece, with its
    /// group and whether a message is open on it; [`Self::send_piece`] lists
    /// it again if there is more
    pub(crate) fn next_owing(&mut self) -> Option<(usize, usize, bool)> {
        while let Some(id) = self.owing.pop_front() {
            let Some(state) = self.connection_states.get_mut(&id) else {
                continue;
            };
            state.owing = false;
            // A blocked one is listed again once it takes more
            if !state.closed && !state.write_blocked && state.rest != Rest::Nothing {
                return Some((id, state.group_id, state.rest == Rest::OpenMessage));
            }
        }
        None
    }

    /// Queue a connection setup request (a handshake, AUTH, ...)
    ///
    /// The request is tracked like a warmup request, but has no intended send
    /// time and does not advance the policy's schedule, which restarts: while
    /// setup is pending it is not running, so it intends no sends and counts
    /// none as unsent. When the reply to the connection's last pending setup
    /// request arrives, the schedule starts afresh the next time the
    /// connection is scheduled.
    pub fn queue_setup(&mut self, connection_id: usize, data: &[u8], req_id: ReqId) -> Result<()> {
        self.queue(
            connection_id,
            data,
            Some(QueueMeta {
                req_id,
                intended_ns: None,
                is_warmup: true,
                is_setup: true,
                expects_response: true,
                connect_start_ts: None,
                operation: None,
            }),
            false,
        )
        .map_err(|e| e.error)?;
        if let Some(state) = self.connection_states.get_mut(&connection_id) {
            state.policy.reset();
        }
        Ok(())
    }

    /// Receive and process responses for a connection
    ///
    /// Returns a [`Completion`] for each completed response.
    /// The `is_warmup` flag indicates whether the original request was a warmup request
    /// and stats should not be collected. The error kind is set for an error
    /// reply; see [`Self::error_kind`]. Only successful measurement responses
    /// feed their latency back to the policy.
    pub fn recv_responses<F>(
        &mut self,
        connection_id: usize,
        process_fn: F,
    ) -> Result<Vec<Completion<ReqId>>>
    where
        F: for<'a> FnMut(&'a [u8]) -> Result<Parsed<'a, ReqId>>,
    {
        self.recv_responses_with_options(connection_id, false, process_fn)
    }

    /// Like [`Self::recv_responses`], allowing protocols with
    /// [`Protocol::accepts_unsolicited_responses`] to emit unsolicited
    /// completions when `pending` has no matching request ID.
    pub fn recv_responses_with_options<F>(
        &mut self,
        connection_id: usize,
        accepts_unsolicited: bool,
        process_fn: F,
    ) -> Result<Vec<Completion<ReqId>>>
    where
        F: for<'a> FnMut(&'a [u8]) -> Result<Parsed<'a, ReqId>>,
    {
        let mut responses = ReadBatch::new();
        self.recv_responses_with_buffer(
            connection_id,
            None,
            accepts_unsolicited,
            &mut responses,
            process_fn,
        )?;
        Ok(responses.into_vec())
    }

    /// Receive the next batch, reusing the previous batch's storage.
    /// Finish this read before receiving on another socket. The transport's
    /// per-byte timestamps describe only the most recent read.
    pub(crate) fn recv_responses_with_buffer<F>(
        &mut self,
        connection_id: usize,
        ready_at: Option<&Timestamp>,
        accepts_unsolicited: bool,
        responses: &mut ReadBatch<ReqId>,
        process_fn: F,
    ) -> Result<()>
    where
        F: for<'a> FnMut(&'a [u8]) -> Result<Parsed<'a, ReqId>>,
    {
        responses.clear_completions();
        let state = self
            .connection_states
            .get_mut(&connection_id)
            .ok_or_else(|| crate::Error::Connection("Connection state not found".to_string()))?;

        let (len, timestamp, mut read_time) = if let Some(resume) = responses.resume.take() {
            resume
        } else {
            // Read straight into the spare tail after any partial frame.
            let outcome = self.group.recv_at(connection_id, state.recv_spare(), ready_at)?;
            let (len, timestamp) = match outcome {
                RecvOutcome::Data { len, timestamp } => (len, timestamp),
                RecvOutcome::WouldBlock => return Ok(()),
                RecvOutcome::Eof => {
                    return Err(crate::Error::Closed(
                        Closer::Peer,
                        "Connection closed by peer".to_string(),
                    ))
                }
            };
            (len, timestamp, ReadTime::new(timestamp))
        };
        let parsed = if self.datagram {
            state.process_datagram(len, &mut read_time, accepts_unsolicited, responses, process_fn)
        } else {
            state.process_received(
                len,
                &mut read_time,
                |offset| self.group.recv_timestamp_at(timestamp, offset),
                accepts_unsolicited,
                responses,
                process_fn,
            )
        };
        if let Err(error) = parsed {
            responses.clear_completions();
            return Err(error);
        }
        state.release_cap_waiting_for_replies(&mut self.dispatchers, || {
            read_time.after_write.unwrap_or(timestamp).clock_ns()
        });
        if responses.offset != 0 {
            responses.resume = Some((len, timestamp, read_time));
        }
        let timeout_ns = self.tx_timestamp_timeout_ns;
        for (seq, received_ns) in state.newly_deferred.drain(..) {
            let deadline_ns = received_ns.saturating_add(timeout_ns);
            self.deferred_deadlines.push_back((deadline_ns, connection_id, seq));
        }
        // A deferred response gives the policy its latency measured so far:
        // waiting for the TX timestamp would delay the policy's feedback
        if self.ready_heap.batches_enabled() {
            return Ok(());
        }
        for response in responses.iter() {
            // A fast error reply would make an adaptive policy speed up
            if !response.is_warmup && !response.unsolicited && response.error.is_none() {
                match state.dispatcher {
                    Some(dispatcher) => self.dispatchers[dispatcher].on_response(response.latency),
                    None => state.policy.on_response(response.latency),
                }
            }
        }
        Ok(())
    }

    /// Clear write interest on every open connection that was write-blocked
    /// (used before entering quiescent `idle_hold` so poll does not spin on
    /// writability).
    pub fn clear_write_interest_all(&mut self) {
        for &connection_id in &self.connection_ids {
            if let Some(state) = self.connection_states.get_mut(&connection_id) {
                if !state.closed && state.write_blocked {
                    state.write_blocked = false;
                    state.schedule_blocked_since_ns = None;
                    let _ = self.group.set_write_interest(connection_id, false);
                }
            }
        }
    }

    /// Drain and discard inbound bytes on `connection_id` without parsing
    /// responses or recording statistics (used during post-run `idle_hold`).
    ///
    /// Closes the connection on peer EOF or connection error so level-triggered
    /// pollers do not spin.
    pub fn discard_inbound(&mut self, connection_id: usize) -> Result<()> {
        let Some(state) = self.connection_states.get_mut(&connection_id) else {
            return Ok(());
        };
        if state.closed {
            return Ok(());
        }
        state.recv_len = 0;
        match self.group.recv(connection_id, state.recv_spare()) {
            Ok(RecvOutcome::Data { len, .. }) => {
                state.bytes.received += len as u64;
                Ok(())
            }
            Ok(RecvOutcome::WouldBlock) => Ok(()),
            Ok(RecvOutcome::Eof)
            | Err(xylem_transport::Error::Connection(_) | xylem_transport::Error::Closed(..)) => {
                let _ = self.close(connection_id);
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Poll for and process TX timestamps from the transport layer
    ///
    /// TX timestamps arrive asynchronously from the kernel's error queue.
    /// This method retrieves them and updates the corresponding pending requests
    /// so that latency calculations can use hardware TX timestamps. Deferred
    /// responses whose stamps arrived have their samples taken by
    /// [`Self::take_deferred`].
    ///
    /// Returns the number of requests, pending or deferred, given TX timestamps.
    /// Note: A single TX timestamp may update multiple requests if they were
    /// batched together in a single kernel acknowledgment.
    pub fn poll_tx_timestamps(&mut self) -> Result<usize> {
        self.group.poll_tx_timestamps(&mut self.tx_timestamps)?;
        Ok(self.apply_polled_tx_timestamps())
    }

    /// Poll pending TX timestamps for a single connection in O(1)
    pub fn poll_tx_timestamps_for(&mut self, connection_id: usize) -> Result<usize> {
        self.group.poll_tx_timestamps_for(connection_id, &mut self.tx_timestamps)?;
        Ok(self.apply_polled_tx_timestamps())
    }

    fn apply_polled_tx_timestamps(&mut self) -> usize {
        let mut count = 0;

        for tx_info in &self.tx_timestamps {
            if let Some(state) = self.connection_states.get_mut(&tx_info.conn_id) {
                let updated = state.set_tx_timestamp(
                    tx_info.tx_end,
                    tx_info.cumulative,
                    tx_info.timestamp,
                    &mut self.deferred_samples,
                );
                count += updated;
                if updated > 0 && state.is_draining_for_reconnect() && !state.has_deferred() {
                    self.ready_to_close_for_reconnect.push(tx_info.conn_id);
                }
            }
        }

        count
    }

    /// Clean up stale TX queue entries across all connections
    ///
    /// Removes TX queue entries older than 1 minute to prevent memory leaks
    /// when TX timestamps are never received (packet loss, unsupported NIC, etc.).
    ///
    /// This should be called periodically (e.g., once per second).
    /// Returns the total number of stale entries removed across all connections.
    pub fn cleanup_stale_tx_queues(&mut self) -> usize {
        self.cleanup_stale_tx_queues_at(crate::timing::time_ns())
    }

    pub(crate) fn cleanup_stale_tx_queues_at(&mut self, now_ns: u64) -> usize {
        let mut total_removed = 0;
        for state in self.connection_states.values_mut() {
            total_removed += state.cleanup_stale_tx_queue_entries_at(now_ns);
        }
        total_removed
    }

    /// Group dispatchers run their own arrival processes even though their
    /// individual connections have closed-loop policies.
    pub(crate) fn is_closed_loop(&self) -> bool {
        self.dispatchers.is_empty()
            && self.connection_states.values().all(|state| state.policy.is_closed_loop())
    }

    pub(crate) fn steady(&self) -> bool {
        self.ready_heap.batches_enabled()
    }

    /// Bind once all live connections can use the same immediate policy.
    /// During initial setup or a blocked write, return the IDs whose eventual
    /// rearm should retry binding. No poll-time scan is needed.
    pub(crate) fn bind_steady<P: Protocol>(&mut self, protocol: &P) -> u64 {
        if self.steady()
            || self.preloading
            || !self.group.user_timestamped_stream()
            || !self.connection_states.is_dense()
            || self.connection_ids.is_empty()
            || self.connection_states.len() > u64::BITS as usize
            || !self.dispatchers.is_empty()
        {
            return 0;
        }
        let mut waiting = 0;
        for state in self.connection_states.values() {
            if state.closed
                || state.protocol_slot != 0
                || state.control
                || !matches!(state.reconnect_state, ReconnectState::Connected)
                || state.max_pending_requests != 1
                || !state.policy.is_stateless_immediate()
                || state.max_requests_per_connection.is_some()
                || state.request_timeout.is_some()
            {
                return 0;
            }
            if state.in_setup
                || protocol.setup_pending(state.connection_id)
                || state.has_queued_writes()
                || state.staged
            {
                waiting |= 1 << state.connection_id;
            } else if !protocol.steady_request_response(state.connection_id) {
                return 0;
            }
        }
        if waiting == 0 {
            self.ready_heap.enable_batches();
        }
        waiting
    }

    pub(crate) fn leave_steady(&mut self) {
        self.ready_heap.disable_batches();
    }

    /// A matched reply returned the sole credit. Its next pick is in the
    /// send phase, after the whole current receive burst has been visited.
    pub(crate) fn rearm_completed(&mut self, id: usize) {
        let state = self.connection_states.at_mut(id);
        debug_assert!(!state.on_heap && state.pending_count() == 0 && !state.closed);
        state.on_heap = true;
        self.ready_heap.push_slot(state.key(), None);
    }

    /// Every ID in this poll predates a subsequent socket replacement. The
    /// worker checks the snapshot while visiting each ID in transport order.
    pub(crate) fn poll_snapshot(&mut self, timeout: Duration, ids: &mut Vec<usize>) -> Result<u64> {
        self.group.poll(timeout, ids)?;
        Ok(self.generation)
    }

    pub(crate) fn polled_state(&self, id: usize, snapshot: u64) -> Option<&ConnectionState<ReqId>> {
        self.get_state(id).filter(|s| !s.closed && s.generation <= snapshot)
    }

    fn invalidate_socket(&mut self, id: usize) {
        self.leave_steady();
        if let Some(state) = self.connection_states.get_mut(&id) {
            self.generation = self.generation.checked_add(1).expect("socket generation exhausted");
            state.generation = self.generation;
            state.last_pdu_release_ns = 0;
            if state.on_heap && !state.in_setup {
                if let Some(index) = state.dispatcher {
                    self.dispatchers[index].remove_idle(id);
                }
            }
            state.on_heap = false;
            if std::mem::take(&mut state.staged) {
                self.staged.retain(|entry| entry.id != id);
            }
        }
    }

    /// Pick the next ready connection (O(log N) via min-heap)
    ///
    /// Pops the next ready connection from the heap and marks it as off-heap.
    ///
    /// Policy-refresh entries are rescheduled if they do not yet permit a send.
    /// Closed connections and full pipelines are skipped defensively.
    pub fn pick_connection(&mut self) -> Option<usize> {
        self.pick_connection_at(crate::timing::time_ns())
    }

    /// Pick the next connection to send on: one the ready heap holds ready,
    /// else the idle connection a group dispatcher's due arrival goes to
    ///
    /// Send the request with [`Self::intended_send_time`] of the pick, then
    /// call [`Self::on_request_sent`]; a connection setup request takes no
    /// arrival and calls neither.
    pub fn pick_send(&mut self) -> Option<Pick> {
        self.pick_send_at(crate::timing::time_ns())
    }

    pub(crate) fn pick_send_at(&mut self, current_time_ns: u64) -> Option<Pick> {
        if let Some(connection_id) = self.pick_connection_at(current_time_ns) {
            return Some(Pick { connection_id, dispatcher: None });
        }
        let preloading = self.preloading;
        let states = &mut self.connection_states;
        for (index, dispatcher) in self.dispatchers.iter_mut().enumerate() {
            let picked = dispatcher.pop_due(current_time_ns, |connection_id| {
                states.get_mut(&connection_id).is_some_and(|state| {
                    state.set_on_heap(false);
                    Self::can_send_state(preloading, state)
                })
            });
            if let Some(connection_id) = picked {
                return Some(Pick { connection_id, dispatcher: Some(index) });
            }
        }
        None
    }

    /// Only worker picks can span a flush that changes other members.
    pub(crate) fn begin_pick(&mut self, pick: Pick) {
        if let Some(index) = pick.dispatcher {
            self.dispatchers[index].begin_pick();
        }
    }

    pub(crate) fn finish_pick(&mut self, pick: Pick) {
        if let Some(index) = pick.dispatcher {
            self.dispatchers[index].finish_pick();
        }
    }

    /// The opening write or a previously blocked write completed during poll.
    /// Its scheduling decision still waits for the worker's write pass.
    pub(crate) fn defer_completion(&mut self, connection_id: usize) -> Pick {
        let state = self.connection_states.get_mut(&connection_id).unwrap();
        let pick = Pick {
            connection_id,
            dispatcher: state.dispatcher,
        };
        // A final one-way write can open a slot while earlier replies or
        // deferred TX timestamps still prevent the socket's retirement.
        if state.cap_blocked && state.holds_schedule() && !state.is_at_pending_cap() {
            state.release_cap(&mut self.dispatchers, crate::timing::time_ns());
        }
        self.begin_pick(pick);
        pick
    }

    #[cfg(test)]
    pub(crate) fn note_unavailable(&mut self, pick: Pick) {
        if let Some(index) = pick.dispatcher {
            self.dispatchers[index].note_unavailable();
        }
    }

    /// Intended send time of the request sent on `pick`: the due arrival of
    /// its dispatcher, or the next one of its connection's policy
    pub fn intended_send_time(&self, pick: Pick) -> Option<u64> {
        match pick.dispatcher {
            Some(dispatcher) => self.dispatchers[dispatcher].intended_send_time(),
            None => self.get_state(pick.connection_id)?.intended_send_time(),
        }
    }

    /// Advance the schedule `pick`'s request followed past it
    pub fn on_request_sent(&mut self, pick: Pick, sent_time_ns: u64) {
        match pick.dispatcher {
            Some(dispatcher) => self.dispatchers[dispatcher].on_request_sent(sent_time_ns),
            None => {
                if let Some(state) = self.get_state_mut(pick.connection_id) {
                    state.on_request_sent(sent_time_ns);
                }
            }
        }
    }

    pub(crate) fn pick_connection_at(&mut self, current_time_ns: u64) -> Option<usize> {
        let preloading = self.preloading;
        while let Some(key) = self.ready_heap.pop_slot(current_time_ns) {
            let connection_id = key.id;
            let Some(state) = self.connection_states.get_mut(&connection_id) else {
                continue;
            };
            if state.generation != key.generation {
                continue;
            }
            state.set_on_heap(false);
            if self.ready_heap.batches_enabled() {
                return Some(connection_id);
            }
            if !Self::can_send_state(preloading, state) {
                continue;
            }
            if state.in_setup || state.policy.ready_to_send(current_time_ns) {
                return Some(connection_id);
            }
            // Dynamic policies wake at their refresh cadence even when paused or
            // waiting for a much later send. Recalculate only those popped entries.
            let next_wakeup = state.next_send_time(current_time_ns);
            state.set_on_heap(true);
            self.ready_heap.push_slot(state.key(), next_wakeup);
        }
        None
    }

    /// Add a connection to the ready heap if not already on it
    ///
    /// Maintains the invariant: on_heap == true ⟺ connection can send (pipeline not full AND protocol ready).
    ///
    /// A connection whose protocol reports [`Protocol::setup_pending`], or
    /// during preload [`Protocol::preload_pending`], is ready at once, off
    /// its schedule, so its setup and preload requests go out as soon as it
    /// can send. During preload, no other connection is scheduled. Any other
    /// connection waits for its policy's next wakeup, which starts its
    /// schedule if setup restarted it, or for a group-dispatched connection,
    /// joins the back of its dispatcher's idle list.
    ///
    /// The heap stores ALL connections that can send, including rate-limited connections
    /// with future send times. This allows us to peek at the earliest ready time for
    /// efficient epoll_wait timeout calculation.
    ///
    /// This method should be called:
    /// 1. After sending a request (if pipeline still has capacity AND protocol is ready)
    /// 2. After receiving a response (if pipeline transitioned from full to available AND protocol is ready)
    ///
    /// # Parameters
    /// - `connection_id`: Connection to potentially schedule
    /// - `protocol`: Protocol instance to check readiness
    ///
    /// # Returns
    /// - `true` if connection was added to heap
    /// - `false` if connection was already on heap or cannot be scheduled (pipeline full or protocol not ready)
    pub fn try_schedule_connection<P>(&mut self, connection_id: usize, protocol: &P) -> bool
    where
        P: Protocol,
    {
        self.try_schedule_connection_with_time(connection_id, protocol, None)
    }

    pub(crate) fn try_schedule_connection_with_time<P: Protocol>(
        &mut self,
        connection_id: usize,
        protocol: &P,
        pass_ns: Option<u64>,
    ) -> bool {
        let preloading = self.preloading;
        let Some(state) = self.connection_states.get_mut(&connection_id) else {
            return false;
        };

        // Don't add if already on heap (maintain invariant: no duplicates)
        if state.is_on_heap() {
            return false;
        }

        // A reply or timeout may open a slot while the final queued write
        // still prevents a pick. End cap attribution at that observation and
        // start the write interval there, without advancing the schedule.
        if !Self::can_send_state(preloading, state) {
            if preloading || state.in_setup {
                return false;
            }
            let at_cap = state.is_at_pending_cap();
            if at_cap && state.cap_blocked {
                return false;
            }
            if at_cap && !protocol.setup_pending(connection_id) {
                state.cap_blocked = true;
                if let Some(index) = state.dispatcher {
                    self.dispatchers[index].note_cap_full();
                }
            } else {
                if state.cap_blocked && state.write_blocked && state.holds_schedule() {
                    let now_ns = pass_ns.unwrap_or_else(crate::timing::time_ns);
                    state.release_cap(&mut self.dispatchers, now_ns);
                    state.schedule_blocked_since_ns = Some(now_ns);
                }
                if let Some(index) = state.dispatcher {
                    self.dispatchers[index].note_unavailable();
                }
            }
            return false;
        }

        // An open slot ends the cap wait even if the protocol is not ready.
        if !protocol.can_send(connection_id) {
            if state.cap_blocked {
                state.release_cap(
                    &mut self.dispatchers,
                    pass_ns.unwrap_or_else(crate::timing::time_ns),
                );
            }
            if let Some(index) = state.dispatcher {
                self.dispatchers[index].note_unavailable();
            }
            return false;
        }

        let current_time_ns = pass_ns.unwrap_or_else(crate::timing::time_ns);
        state.release_cap(&mut self.dispatchers, current_time_ns);

        // Add to heap regardless of next_send_time
        // - Connection setup or closed-loop (None): ready immediately
        // - Rate-limited (Some(future)): will be popped when time arrives
        state.in_setup = protocol.setup_pending(connection_id)
            || (self.preloading && protocol.preload_pending(connection_id));
        if self.preloading && !state.in_setup {
            // Held until the measured run starts
            return false;
        }
        if let Some(index) = state.dispatcher {
            if !state.in_setup {
                state.set_on_heap(true);
                self.dispatchers[index].push_idle(connection_id, current_time_ns);
                return true;
            }
            self.dispatchers[index].note_unavailable();
        }
        let next_send_time = if state.in_setup {
            None
        } else {
            state.next_send_time(current_time_ns)
        };
        state.set_on_heap(true);
        self.ready_heap.push_slot(state.key(), next_send_time);
        true
    }

    /// Get the next time when a connection is scheduled to send or refresh its policy
    ///
    /// Returns `Some(time_ns)` for the earliest send or policy-refresh wakeup,
    /// or `None` if a connection is ready now (closed-loop) or heap is empty.
    ///
    /// Useful for determining how long to sleep in the worker loop.
    pub fn peek_next_ready_time(&self) -> Option<u64> {
        let heap = self.ready_heap.peek_next_time();
        if heap.is_none() && !self.ready_heap.is_empty() {
            return None;
        }
        self.dispatchers
            .iter()
            .filter_map(GroupDispatcher::next_wakeup)
            .chain(heap)
            .min()
    }

    pub(crate) fn has_ready(&self, current_time_ns: u64) -> bool {
        self.ready_heap.has_ready(current_time_ns)
            || self
                .dispatchers
                .iter()
                .any(|dispatcher| dispatcher.next_wakeup().is_some_and(|t| t <= current_time_ns))
    }

    /// Replace only arrival policies and reporting state on the drained sockets.
    pub(crate) fn next_load(
        &mut self,
        groups: &[(usize, crate::traffic_group::TrafficGroup)],
        policy: &crate::traffic_group::PolicyConfig,
        seed: Option<u64>,
    ) -> Result<()> {
        self.group.reset_calibration_report();
        self.unsent_start_ns = None;
        for state in self.connection_states.values_mut() {
            state.bytes = ConnectionBytes::default();
            state.requests_sent = 0;
            state.measured_sent = false;
            state.measured_replies = 0;
            state.window_start = None;
            state.window_end = None;
            state.window_requests_completed = 0;
            state.error_replies.kinds.clear();
            state.stalled = false;
            state.cap_blocked = false;
            state.blocked_until_ns = 0;
            state.schedule_blocked_since_ns = None;
            state.measure_start_ns = 0;
            state.warmup_write_wait = 0..0;
        }
        let mut ids = self.connection_ids.iter();
        for (index, (group_id, group)) in groups.iter().enumerate() {
            let mut scheduler = policy.create_scheduler(group, seed)?;
            if let Some(arrivals) = scheduler.dispatch_policy() {
                self.dispatchers[index] = GroupDispatcher::new(*group_id, arrivals);
            }
            for i in 0..group.connections_per_thread {
                let id = ids.find(|id| !self.connection_states.get(id).unwrap().control).unwrap();
                self.connection_states.get_mut(id).unwrap().policy = scheduler.assign_policy(i);
            }
        }
        Ok(())
    }

    /// Anchor every connection's intended schedule at `start_ns`, the start
    /// time all connections of all threads share (see [`Policy::anchor`]), and
    /// take every connection off the ready heap. Reschedule them as of
    /// `start_ns` (`try_schedule_connection_with_time`): a thread that gets
    /// there late then still owes every request since `start_ns`.
    pub fn anchor_schedules(&mut self, start_ns: u64) {
        self.unsent_start_ns = None;
        self.leave_steady();
        self.ready_heap.clear();
        for dispatcher in &mut self.dispatchers {
            dispatcher.anchor(start_ns);
        }
        for state in self.connection_states.values_mut() {
            state.policy.anchor(start_ns);
            state.set_on_heap(false);
            state.in_setup = false;
            state.cap_blocked = false;
            state.blocked_until_ns = 0;
            state.schedule_blocked_since_ns = None;
            state.measure_start_ns = 0;
            state.warmup_write_wait = 0..0;
        }
    }

    /// Set the boundary before timed warmup without changing any live schedule.
    pub(crate) fn set_measurement_start(&mut self, start_ns: u64) {
        self.unsent_start_ns = Some(start_ns);
        for state in self.connection_states.values_mut() {
            state.measure_start_ns = start_ns;
        }
    }

    /// Drop overdue warmup arrivals, keeping the original phases, idle
    /// order and pending-cap waits. Rebuild wakeups for the advanced picks.
    pub(crate) fn finish_warmup(&mut self, start_ns: u64) {
        self.ready_heap.clear();
        for dispatcher in &mut self.dispatchers {
            dispatcher.finish_warmup(start_ns);
        }
        for state in self.connection_states.values_mut() {
            state.measure_start_ns = start_ns;
            state.policy.finish_warmup(start_ns);
            if state.is_on_heap() && (state.in_setup || state.dispatcher.is_none()) {
                let wake = if state.in_setup {
                    None
                } else {
                    state.next_send_time(start_ns)
                };
                self.ready_heap.push_slot(state.key(), wake);
            }
        }
    }

    /// Whether the arrival picked at `intended_ns` was delayed by the pending cap
    pub(crate) fn is_pick_cap_blocked(&self, pick: Pick, intended_ns: u64) -> bool {
        match pick.dispatcher {
            Some(dispatcher) => self.dispatchers[dispatcher].is_arrival_cap_blocked(intended_ns),
            None => self
                .get_state(pick.connection_id)
                .is_some_and(|state| intended_ns < state.blocked_until_ns),
        }
    }

    /// A cap wait can extend into the scan prefix even when the oldest
    /// arrival is still from warmup. A release at or before its start doesn't count.
    pub(crate) fn has_scan_cap_wait(
        &self,
        window: std::ops::Range<u64>,
        active: impl Fn(usize) -> bool,
    ) -> bool {
        if self.dispatchers.is_empty() {
            return self.connection_states.values().any(|state| {
                let until = state.cap_blocked_until(window.end).min(window.end);
                until > window.start
                    && state
                        .intended_send_time()
                        .is_some_and(|t| t < until && active(state.group_id()))
            });
        }
        self.dispatchers.iter().any(|dispatcher| {
            dispatcher.intended_send_time().is_some_and(|t| {
                let t = t.max(window.start);
                t < window.end
                    && (dispatcher.is_cap_blocked() || dispatcher.is_arrival_cap_blocked(t))
                    && active(dispatcher.group_id())
            })
        })
    }

    /// Highest `pending_count()` currently observed across connections in the pool
    pub(crate) fn max_current_pending_count(&self) -> usize {
        self.connection_states
            .values()
            .map(ConnectionState::pending_count)
            .max()
            .unwrap_or(0)
    }

    /// Stop measuring the open-loop requests still queued on every
    /// connection (see [`ConnectionState::abandon_unsent`]), calling
    /// `on_abandoned(connection_id, group_id, count)` for each connection
    /// with some. A closed loop's may still go out, and count, until the
    /// drain ends.
    pub fn abandon_unsent(&mut self, mut on_abandoned: impl FnMut(usize, usize, u64)) {
        self.abandon_unsent_with_write_blocked(|connection_id, group_id, abandoned| {
            on_abandoned(connection_id, group_id, abandoned.count);
        });
    }

    pub(crate) fn abandon_unsent_with_write_blocked(
        &mut self,
        mut on_abandoned: impl FnMut(usize, usize, Abandoned),
    ) {
        for state in self.connection_states.values_mut() {
            let abandoned = state.abandon_unsent_with_write_blocked(false);
            if abandoned.count > 0 {
                on_abandoned(state.connection_id, state.group_id, abandoned);
            }
        }
    }

    /// Stop measuring the requests still under way on the open connections,
    /// once the run waits for them no more, and return what each connection
    /// had left, by connection ID; those with nothing left are not listed
    ///
    /// `window_ns` is when the measurement window started and ended, if it
    /// did. Its byte counts tell which connections are stalled.
    #[cold]
    pub(crate) fn give_up_unfinished(
        &mut self,
        now_ns: u64,
        window_ns: Option<(u64, u64)>,
    ) -> Vec<Unfinished> {
        let long_since =
            |edge_ns: u64| u128::from(now_ns.saturating_sub(edge_ns)) >= STALL_TIME.as_nanos();
        let (start_long_ago, end_long_ago) =
            window_ns.map_or((false, false), |(start, end)| (long_since(start), long_since(end)));
        let mut unfinished = Vec::new();
        for &connection_id in &self.connection_ids {
            let Some(state) = self.connection_states.get_mut(&connection_id) else {
                continue;
            };
            let unanswered = state.measured_pending_count() as u64;
            let abandoned = state.abandon_unsent_with_write_blocked(true);
            let unsent = abandoned.count;
            let unmeasured = state.pending_count() as u64 - unanswered - unsent;
            let silent_since = |edge: Option<ConnectionBytes>| edge == Some(state.bytes);
            state.stalled = (unmeasured > 0 && start_long_ago && silent_since(state.window_start))
                || (unsent > 0 && end_long_ago && silent_since(state.window_end));
            if unanswered > 0 || unsent > 0 || state.stalled {
                unfinished.push(Unfinished {
                    connection_id,
                    group_id: state.group_id,
                    local_addr: state.local_addr,
                    unanswered,
                    unsent,
                    write_blocked: abandoned.write_blocked,
                    write_blocked_unsent: abandoned.write_blocked_unsent,
                    unmeasured,
                    stalled: state.stalled,
                });
            }
        }
        unfinished.sort_unstable_by_key(|left| left.connection_id);
        unfinished
    }

    /// Count each connection's remaining measured arrivals before `end_ns`,
    /// stopping at `cap` measured arrivals per connection.
    ///
    /// Returns `(group_id, connection_id, count, capped)` for every connection
    /// with a nonzero count, including closed ones. A group dispatcher's
    /// arrivals count under its lowest connection ID, with the cap applying
    /// to the dispatcher as a whole. Consumes the schedules, so call it only
    /// once the connections stop sending.
    pub fn count_unsent(&mut self, end_ns: u64, cap: u64) -> Vec<(usize, usize, u64, bool)> {
        self.count_unsent_with_cap(end_ns, cap, |_| false)
            .into_iter()
            .map(|u| (u.group_id, u.connection_id, u.count, u.capped))
            .collect()
    }

    pub(crate) fn count_unsent_with_cap(
        &mut self,
        end_ns: u64,
        cap: u64,
        protocol_ready: impl Fn(&ConnectionState<ReqId>) -> bool,
    ) -> Vec<ScheduledUnsent> {
        // Several dispatchers may belong to one group. A shared schedule
        // waits on writes only from the time its last usable member blocked.
        let mut members = vec![(usize::MAX, WriteWaits::default()); self.dispatchers.len()];
        let start_ns = self.unsent_start_ns.take();
        let mut unsent = Vec::new();
        for state in self.connection_states.values_mut() {
            let until = state.cap_blocked_until(end_ns);
            let mut since = state.schedule_blocked_since();
            let mut warmup = state.warmup_write_wait.clone();
            if (since.is_some() || !warmup.is_empty()) && !protocol_ready(state) {
                since = None;
                warmup = 0..0;
            }
            if let Some(dispatcher) = state.dispatcher {
                let (lowest, waits) = &mut members[dispatcher];
                *lowest = (*lowest).min(state.connection_id);
                waits.include_member(warmup, since);
                continue;
            }
            let mut waits = WriteWaits::default();
            waits.include_member(warmup, since);
            if let Some(start_ns) = start_ns {
                state.policy.finish_warmup(start_ns);
            }
            let (count, capped, cap_blocked, write_blocked) =
                waits.count(&mut *state.policy, end_ns, cap, until);
            if count > 0 {
                unsent.push(ScheduledUnsent {
                    group_id: state.group_id,
                    connection_id: state.connection_id,
                    count,
                    capped,
                    cap_blocked,
                    write_blocked,
                });
            }
        }
        for (dispatcher, (connection_id, waits)) in self.dispatchers.iter_mut().zip(members) {
            if let Some(start_ns) = start_ns {
                dispatcher.finish_warmup(start_ns);
            }
            let (count, capped, cap_blocked, write_blocked) =
                dispatcher.count_intended_by_cause(end_ns, cap, waits);
            if count > 0 {
                unsent.push(ScheduledUnsent {
                    group_id: dispatcher.group_id(),
                    connection_id,
                    count,
                    capped,
                    cap_blocked,
                    write_blocked,
                });
            }
        }
        unsent.sort_unstable_by_key(|u| (u.group_id, u.connection_id));
        unsent
    }

    #[cfg(test)]
    pub(crate) fn dispatcher_for_test(&self, connection_id: usize) -> &GroupDispatcher {
        &self.dispatchers[self.get_state(connection_id).unwrap().dispatcher.unwrap()]
    }

    /// Get connection state by ID
    pub fn get_state(&self, connection_id: usize) -> Option<&ConnectionState<ReqId>> {
        self.connection_states.get(&connection_id)
    }

    /// Get mutable connection state by ID
    pub fn get_state_mut(&mut self, connection_id: usize) -> Option<&mut ConnectionState<ReqId>> {
        self.connection_states.get_mut(&connection_id)
    }

    /// Iterate over all connection IDs
    pub fn connection_ids(&self) -> &[usize] {
        &self.connection_ids
    }

    /// IDs of the connections of traffic group `group_id`, in the order they
    /// were opened
    pub fn group_connection_ids(&self, group_id: usize) -> Vec<usize> {
        self.connection_ids
            .iter()
            .copied()
            .filter(|id| self.connection_states.get(id).is_some_and(|s| s.group_id == group_id))
            .collect()
    }

    /// Get the number of connections in the pool
    pub fn connection_count(&self) -> usize {
        self.connection_ids.len()
    }

    /// Get mapping of connection ID to target address
    pub fn connection_targets(&self) -> Vec<(usize, SocketAddr)> {
        self.connection_ids
            .iter()
            .filter_map(|&id| self.connection_states.get(&id).map(|s| (id, s.target())))
            .collect()
    }

    /// Every connection, closed ones included, by connection ID
    pub fn connection_reports(&self) -> Vec<ConnectionReport> {
        let mut reports: Vec<_> = self
            .connection_states
            .values()
            .map(|state| {
                let window = state.window_start.zip(state.window_end);
                ConnectionReport {
                    group_id: state.group_id,
                    connection_id: state.connection_id,
                    local_addr: state.local_addr,
                    bytes: state.bytes,
                    window_bytes: window.map(|(start, end)| end.since(start)),
                    window_requests_completed: window.map(|_| state.window_requests_completed),
                    requests_sent: state.requests_sent,
                    measured_sent: state.measured_sent,
                    stalled: state.stalled,
                }
            })
            .collect();
        reports.sort_unstable_by_key(|report| report.connection_id);
        reports
    }

    /// Snapshot bytes and start counting measured replies on every connection,
    /// closed ones included (see [`ConnectionReport::window_bytes`])
    #[cold]
    pub(crate) fn snapshot_window_start(&mut self) {
        for state in self.connection_states.values_mut() {
            state.window_start = Some(state.bytes);
            state.window_end = None;
            state.measured_sent = false;
            state.measured_replies = 0;
            state.dropped_successes = 0;
        }
    }

    /// Successful replies dropped through drain, including on closed connections.
    pub(crate) fn take_dropped_successes(&mut self) -> impl Iterator<Item = (usize, u64)> + '_ {
        self.connection_states
            .values_mut()
            .filter(|s| s.dropped_successes > 0)
            .map(|s| (s.group_id, std::mem::take(&mut s.dropped_successes)))
    }

    /// Snapshot every connection's bytes and measured replies before drain
    #[cold]
    pub(crate) fn snapshot_window_end(&mut self) {
        for state in self.connection_states.values_mut() {
            state.window_end = Some(state.bytes);
            state.window_requests_completed = state.measured_replies;
        }
    }

    /// Get connection count
    pub fn len(&self) -> usize {
        self.connection_states.len()
    }

    /// Check if pool is empty
    pub fn is_empty(&self) -> bool {
        self.connection_states.is_empty()
    }

    /// Close a specific connection
    ///
    /// This marks the connection as closed, clears pending requests, and removes
    /// it from the connection pool to prevent drain_iteration from hanging.
    /// Its deferred responses stop waiting for their TX timestamps, as in
    /// [`Self::give_up_deferred`].
    pub fn close(&mut self, connection_id: usize) -> Result<()> {
        #[cfg(test)]
        if let Some(state) = self.get_state_mut(connection_id) {
            state.on_heap_at_close = Some(state.is_on_heap());
        }
        self.invalidate_socket(connection_id);
        if let Some(state) = self.connection_states.get_mut(&connection_id) {
            if state.is_draining_for_reconnect() {
                self.draining_for_reconnect -= 1;
            }
            state.give_up_all_deferred(&mut self.deferred_samples);
            if state.cap_blocked {
                state.release_cap(&mut self.dispatchers, crate::timing::time_ns());
            }
            // A failed pick or opening write may never have rejoined idle.
            if let Some(index) = state.dispatcher {
                self.dispatchers[index].note_unavailable();
            }
            state.close();
        }
        // Remove from connection_ids to prevent drain_iteration from waiting on it
        self.connection_ids.retain(|&id| id != connection_id);
        self.group.close(connection_id)?;
        Ok(())
    }

    /// Close all connections; their deferred responses stop waiting for
    /// their TX timestamps, as in [`Self::give_up_deferred`]
    pub fn close_all(&mut self) -> Result<()> {
        self.leave_steady();
        self.give_up_deferred();
        for state in self.connection_states.values_mut() {
            if state.cap_blocked {
                state.release_cap(&mut self.dispatchers, crate::timing::time_ns());
            }
            state.close();
        }
        for dispatcher in &mut self.dispatchers {
            dispatcher.clear_idle();
        }
        self.draining_for_reconnect = 0;
        self.connecting_deadlines.clear();
        self.ready_to_close_for_reconnect.clear();
        self.connection_ids.clear();
        self.group.close_all()?;
        Ok(())
    }
}

/// Specialized implementation for Unix domain sockets
impl<ReqId: Eq + Hash + Clone + std::fmt::Debug>
    ConnectionPool<xylem_transport::UnixConnectionGroup, ReqId>
{
    /// Create a new connection pool for Unix domain sockets with path-based targets
    ///
    /// This method uses string paths instead of SocketAddr for Unix socket targets.
    pub fn new_multi_group_unix(
        factory: &xylem_transport::UnixTransportFactory,
        groups: Vec<UnixTrafficGroupConfig>,
    ) -> Result<Self> {
        Self::new_multi_group_unix_with_roles(factory, groups, &HashMap::new())
    }

    /// Create a Unix socket pool whose groups open connections with the
    /// roles `roles` maps their group IDs to; see
    /// [`ConnectionPool::new_multi_group_with_roles`]
    pub fn new_multi_group_unix_with_roles(
        factory: &xylem_transport::UnixTransportFactory,
        groups: Vec<UnixTrafficGroupConfig>,
        roles: &HashMap<usize, Vec<ConnectionRole>>,
    ) -> Result<Self> {
        // Placeholder address for Unix sockets (not used for actual connections)
        let placeholder_addr: SocketAddr = "0.0.0.0:0".parse().unwrap();

        Self::build(factory.create_group()?, groups, roles, |group, paths, starting| {
            let connect = |(index, path): (usize, &&String)| {
                starting(index);
                let id = group.add_connection_path(path).map_err(|e| (index, e.into()))?;
                // Unix sockets don't have a SocketAddr
                Ok((id, placeholder_addr))
            };
            paths.iter().enumerate().map(connect).collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> ConnectionState<u64> {
        ConnectionState::new(
            0,
            "127.0.0.1:1".parse().unwrap(),
            1024,
            Box::new(crate::scheduler::ClosedLoopPolicy),
            0,
        )
    }

    fn tx(start: u32, end: u32) -> Option<TxRange> {
        Some(TxRange { start, end })
    }

    // Test frames encode their total size and request ID in an eight-byte header.
    fn frame(id: u32, size: usize) -> Vec<u8> {
        let mut data = vec![0; size];
        data[..4].copy_from_slice(&(size as u32).to_le_bytes());
        data[4..8].copy_from_slice(&id.to_le_bytes());
        data
    }

    fn parse_frame(data: &[u8]) -> Result<Parsed<'_, u64>> {
        if data.len() < 8 {
            return Ok(Parsed::Incomplete);
        }
        let size = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
        let id = u32::from_le_bytes(data[4..8].try_into().unwrap()) as u64;
        Ok(if data.len() < size {
            Parsed::Incomplete
        } else {
            Parsed::ok(size, id)
        })
    }

    /// Give a test parser closure the signature the receive path takes
    fn parser<F>(parse: F) -> F
    where
        F: for<'a> FnMut(&'a [u8]) -> Result<Parsed<'a, u64>>,
    {
        parse
    }

    #[test]
    fn fragmented_limit_frame_followed_by_coalesced_frame() {
        let mut state = state();
        let ts = Timestamp::now();
        state.record_send(1, ts, Duration::ZERO, tx(0, 1), false);
        state.record_send(2, ts, Duration::ZERO, tx(1, 2), false);
        let first = frame(1, MAX_PAYLOAD);
        assert!(state
            .process_recv(&first[..MAX_PAYLOAD - 4], ts, parse_frame)
            .unwrap()
            .is_empty());
        let tail = [&first[MAX_PAYLOAD - 4..], &frame(2, 16)].concat();
        let responses = state.process_recv(&tail, ts, parse_frame).unwrap();
        assert_eq!(
            responses.iter().map(|r| (r.id, r.bytes_consumed)).collect::<Vec<_>>(),
            vec![(1, MAX_PAYLOAD), (2, 16)]
        );
        assert!(state.buffered().is_empty());
        assert_eq!(state.pending_count(), 0);
    }

    #[test]
    fn reads_get_max_payload_bytes_once_a_partial_frame_grew_the_buffer() {
        let mut state = state();
        let ts = Timestamp::now();
        state.record_send(1, ts, Duration::ZERO, tx(0, 1), false);
        let data = frame(1, 16);
        assert!(state.process_recv(&data[..10], ts, parse_frame).unwrap().is_empty());
        assert_eq!(state.recv_spare().len(), MAX_PAYLOAD);
        assert_eq!(state.process_recv(&data[10..], ts, parse_frame).unwrap()[0].id, 1);
        // The buffer is larger now, but a read still gets MAX_PAYLOAD bytes,
        // so a step streaming a read's data stays within the frame limit
        assert!(state.recv_buffer.len() > MAX_PAYLOAD);
        assert_eq!(state.recv_spare().len(), MAX_PAYLOAD);
    }

    #[test]
    fn rejects_oversized_complete_and_incomplete_frames() {
        for complete in [false, true] {
            let mut state = state();
            let ts = Timestamp::now();
            state.record_send(1, ts, Duration::ZERO, tx(0, 1), false);
            let data = frame(1, MAX_PAYLOAD + 2);
            let len = if complete { data.len() } else { data.len() - 1 };
            let error = state.process_recv(&data[..len], ts, parse_frame).unwrap_err();
            assert!(error.to_string().contains("maximum payload"));
            assert_eq!(state.pending_count(), 1);
        }
    }

    /// A masstree-like response: a tag byte, the request ID and 64 'x's
    fn tagged(id: u64) -> Vec<u8> {
        [&[0x95][..], &id.to_le_bytes(), &[b'x'; 64]].concat()
    }

    fn parse_tagged(data: &[u8]) -> Result<Parsed<'_, u64>> {
        match data {
            [] => Ok(Parsed::Incomplete),
            [0x95, ..] if data.len() < 73 => Ok(Parsed::Incomplete),
            [0x95, ..] => Ok(Parsed::ok(73, u64::from_le_bytes(data[1..9].try_into().unwrap()))),
            [tag, ..] => Err(crate::Error::Protocol(format!("bad tag {tag:#04x}"))),
        }
    }

    /// Send requests `ids` on `state`, each in its own write
    fn send_each(state: &mut ConnectionState<u64>, ids: std::ops::Range<u64>) {
        for id in ids {
            state.record_send(id, Timestamp::now(), Duration::ZERO, None, false);
        }
    }

    /// A response that lost bytes of its value makes the parser take the
    /// start of the next one with it, and fail in that one's value: the
    /// failure has the cursor's stream offset, the bytes of its read before
    /// it, and the bytes after it
    #[test]
    fn a_parse_failure_has_its_stream_offset_and_the_bytes_of_its_read_around_it() {
        let mut state = state();
        send_each(&mut state, 0..16);
        let ts = Timestamp::now();
        let first: Vec<u8> = (0..7).flat_map(tagged).collect();
        let mut short = tagged(8);
        short.truncate(63);
        let second = [tagged(7), short, tagged(9), tagged(10)].concat();
        assert_eq!(state.process_recv(&first, ts, parse_tagged).unwrap().len(), 7);
        let error = state.process_recv(&second, ts, parse_tagged).unwrap_err();
        assert_eq!(error.to_string(), "Protocol error: bad tag 0x78");
        let (offset, cursor) = (first.len(), 2 * 73);
        assert_eq!(
            *state.parse_failure.take().unwrap(),
            ParseFailure {
                consumed: (offset + cursor) as u64,
                unparsed: second.len() - cursor,
                before: second[..cursor].to_vec(),
                after: second[cursor..].to_vec(),
                last_matched: Some("8".to_string()),
                oldest_outstanding: vec!["9".to_string()],
                outstanding: 7,
                queued: 0,
            }
        );
    }

    /// A read that fails at once, after a read that ended with a whole
    /// response, has no bytes before the cursor, and all of its own after it
    #[test]
    fn a_parse_failure_at_the_start_of_a_read_shows_only_the_bytes_after_it() {
        let mut state = state();
        send_each(&mut state, 0..2);
        let ts = Timestamp::now();
        assert_eq!(state.process_recv(&tagged(0), ts, parse_tagged).unwrap().len(), 1);
        let garbage: Vec<u8> = (0..1425u32).map(|i| b'x' + (i % 3) as u8).collect();
        state.process_recv(&garbage, ts, parse_tagged).unwrap_err();
        let failure = state.parse_failure.take().unwrap();
        assert_eq!((failure.consumed, failure.unparsed), (73, 1425));
        assert!(failure.before.is_empty());
        assert_eq!(failure.after, garbage);
        assert_eq!(failure.last_matched.as_deref(), Some("0"));
        assert_eq!(failure.oldest_outstanding, ["1"]);
        assert_eq!((failure.outstanding, failure.queued), (1, 0));
    }

    /// A failure deep in a read shows the 512 bytes before its cursor, and
    /// every unparsed byte after it, however many: a whole 1425-byte rest
    #[test]
    fn a_parse_failure_shows_512_bytes_before_its_cursor_and_the_whole_rest_after_it() {
        let mut state = state();
        send_each(&mut state, 0..16);
        let ts = Timestamp::now();
        let matched: Vec<u8> = (0..10).flat_map(tagged).collect();
        let rest: Vec<u8> = (0..1425u32).map(|i| b'x' + (i % 3) as u8).collect();
        let read = [&matched[..], &rest].concat();
        state.process_recv(&read, ts, parse_tagged).unwrap_err();
        let failure = state.parse_failure.take().unwrap();
        assert_eq!((failure.consumed, failure.unparsed), (730, 1425));
        assert_eq!(failure.before, matched[730 - FAILURE_WINDOW..]);
        assert_eq!(failure.after, rest);
        assert_eq!(failure.last_matched.as_deref(), Some("9"));
    }

    /// A pool lists the last request each of its connections matched, and
    /// its local port: none for a connection that matched nothing yet
    #[test]
    fn a_pool_lists_the_last_request_each_connection_matched() {
        let factory = test_support::FakeFactory::default();
        factory.0.lock().unwrap().local_addr = Some("10.10.1.13:41234".parse().unwrap());
        let mut pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            3,
            4,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        for (connection_id, id) in [(0, 10u64), (0, 11), (1, 20), (2, 30)] {
            pool.send(connection_id, &[0], id, false).unwrap();
        }
        for (connection_id, id) in [(0, 10), (0, 11), (2, 30)] {
            factory.0.lock().unwrap().responses.push_back(Ok(tagged(id)));
            assert_eq!(pool.recv_responses(connection_id, parse_tagged).unwrap().len(), 1);
        }
        assert_eq!(
            pool.last_matched_by_connection(),
            [
                (0, Some(41234), Some("11".to_string())),
                (1, Some(41235), None),
                (2, Some(41236), Some("30".to_string())),
            ]
        );
    }

    /// A response for no request sent fails at its own start; requests
    /// sent in one write are all the oldest
    #[test]
    fn a_response_for_no_request_fails_at_its_start() {
        let mut state = state();
        let ts = Timestamp::now();
        for id in 0..3 {
            state.record_send(id, ts, Duration::ZERO, None, false);
        }
        let data = [tagged(0), tagged(99)].concat();
        let error = state.process_recv(&data, ts, parse_tagged).unwrap_err();
        assert!(error.to_string().contains("unknown request ID: 99"), "{error}");
        let failure = state.parse_failure.take().unwrap();
        assert_eq!((failure.consumed, failure.unparsed), (73, 73));
        assert_eq!((failure.before, failure.after), (data[..73].to_vec(), data[73..].to_vec()));
        let mut oldest = failure.oldest_outstanding;
        oldest.sort();
        assert_eq!(oldest, ["1", "2"]);
    }

    #[test]
    fn coalesced_small_frames_preserve_partial_tail() {
        let mut state = state();
        let ts = Timestamp::now();
        let mut data = Vec::new();
        for id in 0..100 {
            state.record_send(id, ts, Duration::ZERO, tx(0, id as u32), false);
            data.extend(frame(id as u32, 8));
        }
        let tail = frame(100, 12);
        state.record_send(100, ts, Duration::ZERO, tx(0, 100), false);
        data.extend_from_slice(&tail[..6]);
        assert_eq!(state.process_recv(&data, ts, parse_frame).unwrap().len(), 100);
        assert_eq!(state.buffered(), &tail[..6]);
        assert_eq!(state.process_recv(&tail[6..], ts, parse_frame).unwrap()[0].id, 100);
        assert!(state.buffered().is_empty());
    }

    #[test]
    fn invalid_parser_consumption_does_not_complete_request() {
        let mut state = state();
        let ts = Timestamp::now();
        state.record_send(1, ts, Duration::ZERO, tx(0, 1), false);
        assert!(state.process_recv(&[0], ts, |_| Ok(Parsed::ok(2, 1))).is_err());
        assert_eq!(state.pending_count(), 1);
    }

    #[test]
    fn absorbed_stream_bytes_count_toward_the_next_response() {
        let mut state = state();
        let ts = Timestamp::now();
        state.record_send(1, ts, Duration::ZERO, tx(0, 1), false);
        // A 3-byte frame that completes nothing, then the 5-byte response
        // split across reads: the parser streams its first 2 bytes
        let mut calls = 0;
        let mut parse = parser(|data| {
            calls += 1;
            Ok(match calls {
                1 => Parsed::Absorbed(3),
                2 => Parsed::Absorbed(2),
                _ if data.len() < 3 => Parsed::Incomplete,
                _ => Parsed::ok(3, 1),
            })
        });
        assert!(state.process_recv(b"r2tab", ts, &mut parse).unwrap().is_empty());
        assert_eq!(state.pending_count(), 1);
        let responses = state.process_recv(b"cde", ts, &mut parse).unwrap();
        assert_eq!(
            responses.iter().map(|r| (r.id, r.bytes_consumed)).collect::<Vec<_>>(),
            [(1, 8)]
        );
        assert!(state.buffered().is_empty());

        // Consuming nothing is an incomplete response, with or without an ID
        for parsed in [Parsed::Incomplete, Parsed::ok(0, 1)] {
            let mut state = self::state();
            state.record_send(1, ts, Duration::ZERO, tx(0, 1), false);
            let responses = state.process_recv(b"hel", ts, |_| Ok(parsed)).unwrap();
            assert!(responses.is_empty());
            assert_eq!(state.buffered(), b"hel");
            assert_eq!(state.pending_count(), 1);
        }
    }

    #[test]
    fn roles_must_hold_the_configured_load_connections() {
        let factory = test_support::FakeFactory::default();
        let groups = || {
            vec![(
                0,
                "127.0.0.1:1".parse().unwrap(),
                2,
                1,
                Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop())
                    as Box<dyn crate::scheduler::PolicyScheduler>,
            )]
        };
        let roles = HashMap::from([(0, vec![ConnectionRole::Control, ConnectionRole::Load])]);
        let error =
            ConnectionPool::<_, u64>::new_multi_group_with_roles(&factory, groups(), &roles)
                .err()
                .unwrap();
        assert!(error.to_string().contains("asked for 1 load connections, not the 2"));

        let roles = HashMap::from([(
            0,
            vec![ConnectionRole::Load, ConnectionRole::Control, ConnectionRole::Load],
        )]);
        let pool = ConnectionPool::<_, u64>::new_multi_group_with_roles(&factory, groups(), &roles)
            .unwrap();
        assert_eq!(pool.group_connection_ids(0).len(), 3);
        let control: Vec<_> = (0..3).map(|id| pool.get_state(id).unwrap().is_control()).collect();
        assert_eq!(control, [false, true, false]);
    }

    #[test]
    fn receive_returns_completion_tuples() {
        let factory = test_support::FakeFactory::default();
        let mut pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            1,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        pool.send(0, &[0], 7u64, true).unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(vec![0]));
        let breakdown = LatencyBreakdown::user_space(Duration::ZERO);
        assert_eq!(
            pool.recv_responses(0, |_| Ok(Parsed::ok(1, 7))).unwrap(),
            vec![Completion {
                id: 7,
                latency: Duration::ZERO,
                is_warmup: true,
                timed_warmup: false,
                bytes_consumed: 1,
                error: None,
                miss: false,
                breakdown,
                deferred: false,
                unsolicited: false,
                operation: None,
            }]
        );
        assert_eq!(pool.get_state(0).unwrap().pending_count(), 0);
    }

    #[test]
    fn pool_receive_reuses_buffer_and_maps_outcomes() {
        let factory = test_support::FakeFactory::default();
        let mut pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            2,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        pool.send(0, &[0], 1u64, false).unwrap();
        pool.send(0, &[0], 2u64, false).unwrap();
        let data = [frame(1, 16), frame(2, 12)].concat();
        let io = factory.0.clone();

        // A frame split across reads stays buffered between them
        io.lock().unwrap().responses.push_back(Ok(data[..10].to_vec()));
        let responses = pool.recv_responses(0, parse_frame).unwrap();
        assert!(responses.is_empty());
        assert_eq!(pool.get_state(0).unwrap().buffered(), &data[..10]);

        io.lock().unwrap().responses.push_back(Ok(data[10..].to_vec()));
        let responses = pool.recv_responses(0, parse_frame).unwrap();
        assert_eq!(responses.iter().map(|r| r.id).collect::<Vec<_>>(), vec![1, 2]);
        let state = pool.get_state(0).unwrap();
        assert!(state.buffered().is_empty());
        assert!(state.recv_buffer.len() >= MAX_PAYLOAD);
        let buffer = (state.recv_buffer.as_ptr(), state.recv_buffer.len());

        // Once large enough, later reads neither grow nor reallocate it
        pool.send(0, &[0], 3u64, false).unwrap();
        io.lock().unwrap().responses.push_back(Ok(frame(3, 8)));
        assert_eq!(pool.recv_responses(0, parse_frame).unwrap()[0].id, 3);
        let state = pool.get_state(0).unwrap();
        assert_eq!((state.recv_buffer.as_ptr(), state.recv_buffer.len()), buffer);

        // Nothing to read is not an error; EOF is the peer's end
        assert!(pool.recv_responses(0, parse_frame).unwrap().is_empty());
        io.lock().unwrap().eof = true;
        assert!(matches!(
            pool.recv_responses(0, parse_frame),
            Err(crate::Error::Closed(Closer::Peer, _))
        ));
        assert!(matches!(pool.send(9, &[0], 4, false), Err(crate::Error::Connection(_))));
    }

    #[test]
    fn connections_count_the_bytes_their_transport_took_and_returned() {
        let factory = test_support::FakeFactory::default();
        let io = factory.0.clone();
        let mut pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            2,
            4,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        let bytes = |sent, received| ConnectionBytes { sent, received };
        let totals = |pool: &ConnectionPool<test_support::FakeGroup, u64>| -> Vec<_> {
            pool.connection_reports().iter().map(|report| report.bytes).collect()
        };

        // Before the window: a request and its reply on connection 0
        pool.send(0, &[0; 16], 1, true).unwrap();
        io.lock().unwrap().responses.push_back(Ok(frame(1, 12)));
        pool.recv_responses(0, parse_frame).unwrap();
        pool.snapshot_window_start();

        // In it: the transport takes 10 bytes of connection 1's request,
        // which count, not the 30 offered, and the rest once writable
        io.lock().unwrap().accept_limit = Some(10);
        pool.send(1, &[0; 30], 2, false).unwrap();
        assert_eq!(totals(&pool), [bytes(16, 12), bytes(10, 0)]);
        {
            let mut io = io.lock().unwrap();
            io.accept_limit = None;
            io.writable = true;
        }
        pool.write_queued(1).unwrap();
        // Protocol-driven bytes, and a reply in two reads
        pool.send_driven(0, &[0; 5]).unwrap();
        let reply = frame(2, 20);
        io.lock().unwrap().responses.push_back(Ok(reply[..7].to_vec()));
        pool.recv_responses(1, parse_frame).unwrap();
        io.lock().unwrap().responses.push_back(Ok(reply[7..].to_vec()));
        assert_eq!(pool.recv_responses(1, parse_frame).unwrap().len(), 1);
        pool.snapshot_window_end();

        // After it: a request and reply on a new socket of connection 0, and
        // bytes discarded on connection 1, as in the idle hold
        pool.close_for_reconnect(0).unwrap();
        assert!(pool.start_reconnect(0, None).unwrap().is_some());
        pool.send(0, &[0; 8], 3, false).unwrap();
        io.lock().unwrap().responses.push_back(Ok(frame(3, 9)));
        assert_eq!(pool.recv_responses(0, parse_frame).unwrap().len(), 1);
        io.lock().unwrap().responses.push_back(Ok(vec![0; 4]));
        pool.discard_inbound(1).unwrap();
        pool.close_all().unwrap();

        let reports: Vec<_> = pool
            .connection_reports()
            .iter()
            .map(|report| {
                (report.connection_id, report.bytes, report.window_bytes, report.requests_sent)
            })
            .collect();
        assert_eq!(
            reports,
            [
                (0, bytes(16 + 5 + 8, 12 + 9), Some(bytes(5, 0)), 2),
                (1, bytes(30, 20 + 4), Some(bytes(30, 20)), 1),
            ]
        );

        // A datagram counts whole, and without both snapshots there is no window
        let (factory, mut pool) = fake_pool(true, 1);
        pool.send(0, &[0; 8], 1, false).unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(frame(1, 8)));
        assert_eq!(pool.recv_responses(0, parse_frame).unwrap().len(), 1);
        pool.snapshot_window_start();
        let [report] = pool.connection_reports()[..] else {
            unreachable!()
        };
        assert_eq!(
            (report.bytes, report.window_bytes, report.requests_sent),
            (bytes(8, 8), None, 1)
        );
    }

    #[test]
    fn window_counts_only_measured_replies_matched_before_drain() {
        let (factory, mut pool) = fake_pool(true, 8);
        let io = factory.0.clone();
        pool.queue_setup(0, &[0], 1).unwrap();
        pool.send(0, &[0], 2, true).unwrap();
        pool.snapshot_window_start();
        pool.send(0, &[0], 3, false).unwrap();
        pool.send(0, &[0], 4, false).unwrap();
        pool.queue_one_way(0, &[0], 5, false, None, None).unwrap();

        // Setup and warmup replies cross the start. The error matches a
        // measured request, and the one-way write left no request to match.
        let data = [frame(1, 8), frame(2, 8), error_frame(3, "ERR"), error_frame(5, "UNSOLICITED")]
            .concat();
        io.lock().unwrap().responses.push_back(Ok(data));
        let replies = pool.recv_responses_with_options(0, true, parse_error_frame).unwrap();
        assert!(replies[2].error.is_some());
        assert!(replies[3].unsolicited && replies[3].error.is_some());
        pool.snapshot_window_end();

        io.lock().unwrap().responses.push_back(Ok(frame(4, 8)));
        assert_eq!(pool.recv_responses(0, parse_frame).unwrap().len(), 1);
        let report = pool.connection_reports()[0];
        assert_eq!(report.window_requests_completed, Some(1));
        assert_eq!(report.requests_sent, 5);

        // A new start invalidates the previous end. An idle window counts zero.
        pool.snapshot_window_start();
        assert_eq!(pool.connection_reports()[0].window_requests_completed, None);
        pool.snapshot_window_end();
        assert_eq!(pool.connection_reports()[0].window_requests_completed, Some(0));
    }

    #[test]
    fn only_a_measured_request_sent_whole_in_the_window_sets_measured_sent() {
        let (factory, mut pool) = fake_pool(false, 8);
        let io = factory.0.clone();
        let limit = |accept_limit| {
            let mut io = io.lock().unwrap();
            (io.accept_limit, io.writable) = (accept_limit, true);
        };

        // A warmup request half written before the window ends in it, along
        // with a setup request, driven bytes and part of a measured request
        limit(Some(10));
        pool.send(0, &[0; 16], 1, true).unwrap();
        pool.snapshot_window_start();
        limit(None);
        pool.write_queued(0).unwrap();
        pool.queue_setup(0, &[0; 8], 2).unwrap();
        pool.flush().unwrap();
        pool.send_driven(0, &[0; 5]).unwrap();
        limit(Some(10));
        pool.send(0, &[0; 16], 3, false).unwrap();
        pool.snapshot_window_end();
        let report = pool.connection_reports()[0];
        assert_eq!(report.window_bytes, Some(ConnectionBytes { sent: 29, received: 0 }));
        assert_eq!((report.requests_sent, report.measured_sent), (2, false));

        // The drain finishes the measured request, too late for the window
        limit(None);
        pool.write_queued(0).unwrap();
        let report = pool.connection_reports()[0];
        assert_eq!((report.requests_sent, report.measured_sent), (3, false));

        // One sent whole in the window counts, and a reply in the drain
        // changes neither that nor the window's bytes
        pool.snapshot_window_start();
        pool.send(0, &[0; 16], 4, false).unwrap();
        pool.snapshot_window_end();
        io.lock().unwrap().responses.push_back(Ok(frame(4, 8)));
        assert_eq!(pool.recv_responses(0, parse_frame).unwrap().len(), 1);
        let report = pool.connection_reports()[0];
        assert_eq!(report.window_bytes, Some(ConnectionBytes { sent: 16, received: 0 }));
        assert!(report.measured_sent);

        pool.snapshot_window_start();
        assert!(!pool.connection_reports()[0].measured_sent);
    }

    #[test]
    fn connections_count_requests_sent_across_writes_reconnects_and_loads() {
        let (factory, mut pool) = fake_pool(false, 8);
        let io = factory.0.clone();
        let count = |pool: &ConnectionPool<test_support::FakeGroup, u64>| {
            pool.connection_reports()[0].requests_sent
        };

        // Setup request and pipelined requests taken in one write
        pool.snapshot_window_start();
        pool.queue_setup(0, &[0; 8], 1).unwrap();
        pool.queue_request(0, &[0; 16], 2, true, None).unwrap();
        pool.queue_request(0, &[0; 16], 3, false, None).unwrap();
        assert_eq!(count(&pool), 0, "queued only, not taken by transport yet");
        pool.flush().unwrap();
        assert_eq!(count(&pool), 3);

        // Partial writes across two pipelined requests: each counts only when
        // its last byte is taken
        io.lock().unwrap().accept_limit = Some(24);
        pool.queue_request(0, &[0; 16], 4, false, None).unwrap();
        pool.queue_request(0, &[0; 16], 5, false, None).unwrap();
        pool.flush().unwrap();
        assert_eq!(count(&pool), 4);
        {
            let mut io = io.lock().unwrap();
            io.accept_limit = Some(4);
            io.writable = true;
        }
        pool.write_queued(0).unwrap();
        assert_eq!(count(&pool), 4);
        io.lock().unwrap().accept_limit = None;
        pool.write_queued(0).unwrap();
        assert_eq!(count(&pool), 5);

        // Protocol-driven bytes (and pieces holding a request) do not count,
        // while the held request counts once its last byte is taken
        pool.send_driven(0, &[0; 6]).unwrap();
        pool.send_piece(0, &[0; 4], Rest::OpenMessage).unwrap();
        pool.queue_one_way(0, &[0; 10], 6, false, None, None).unwrap();
        pool.flush().unwrap();
        assert_eq!(count(&pool), 5);
        pool.send_piece(0, &[0; 4], Rest::Nothing).unwrap();
        assert_eq!(count(&pool), 6);

        // Partial write cut off by reconnect does not count; resending the
        // same request ID on the replacement socket counts again
        io.lock().unwrap().accept_limit = Some(10);
        pool.send(0, &[0; 30], 7, false).unwrap();
        assert_eq!(count(&pool), 6);
        pool.close_for_reconnect(0).unwrap();
        assert!(pool.start_reconnect(0, None).unwrap().is_some());
        io.lock().unwrap().accept_limit = None;
        pool.send(0, &[0; 16], 3, false).unwrap();
        assert_eq!(count(&pool), 7);
        io.lock().unwrap().responses.push_back(Ok(frame(3, 8)));
        pool.recv_responses(0, parse_frame).unwrap();
        pool.snapshot_window_end();
        assert_eq!(pool.connection_reports()[0].window_requests_completed, Some(1));
        assert!(pool.connection_reports()[0].measured_sent);

        // Closing while requests await replies keeps them counted
        let group = crate::traffic_group::TrafficGroup {
            id: 0,
            name: "g".to_string(),
            protocol: "echo".to_string(),
            target: "127.0.0.1:1".to_string(),
            transport: "tcp".to_string(),
            threads: vec![0],
            connections_per_thread: 1,
            first_connection: 0,
            max_pending_per_connection: 8,
            sampling_policy: crate::stats::SamplingPolicy::Unlimited,
            protocol_config: None,
        };
        // A scan's next_load resets requests_sent alongside bytes
        pool.next_load(&[(0, group)], &crate::traffic_group::PolicyConfig::ClosedLoop, Some(1))
            .unwrap();
        assert_eq!(count(&pool), 0);
        let report = pool.connection_reports()[0];
        assert_eq!(report.bytes, ConnectionBytes::default());
        assert_eq!(report.window_bytes, None);
        assert_eq!(report.window_requests_completed, None);
        assert!(!report.measured_sent);
        pool.send(0, &[0; 8], 9, false).unwrap();
        pool.close_all().unwrap();
        assert_eq!(count(&pool), 1);
    }

    #[test]
    fn kernel_tx_timestamp_keeps_send_cycles() {
        use xylem_transport::KernelClock;
        let kernel = |nanos, clock| KernelTimestamp { nanos, clock };
        // TX has a software kernel stamp: (RX clock, whether the kernel delta is used)
        for (rx_clock, kernel_used) in [
            (None, false),
            (Some(KernelClock::NicHardware), false),
            (Some(KernelClock::Realtime), true),
        ] {
            let mut state = state();
            let send_ts = Timestamp::now();
            state.record_send(
                1,
                send_ts,
                Duration::ZERO,
                Some(TxRange { start: 0, end: 8 }),
                false,
            );
            std::thread::sleep(Duration::from_millis(10));
            // The TX stamp is decoded long after the send; its decode time
            // must not stand in for the send time
            assert_eq!(
                state.set_tx_timestamp(
                    8,
                    true,
                    kernel(1_000_000, KernelClock::Realtime),
                    &mut Vec::new()
                ),
                1
            );
            let recv_ts = Timestamp::now();
            let recv_ts = match rx_clock {
                Some(clock) => recv_ts.with_kernel(kernel(1_500_000, clock)),
                None => recv_ts,
            };
            let latency =
                state.process_recv(&frame(1, 8), recv_ts, parse_frame).unwrap()[0].latency;
            if kernel_used {
                assert_eq!(latency, Duration::from_micros(500));
            } else {
                assert_eq!(latency, recv_ts.duration_since(&send_ts));
                assert!(latency >= Duration::from_millis(5), "{rx_clock:?}: {latency:?}");
            }
        }
    }

    fn stamped(state: &ConnectionState<u64>, id: u64) -> Option<u64> {
        state.requests.get(&id).unwrap().tx_kernel_ts.map(|k| k.nanos)
    }

    fn sw(nanos: u64) -> KernelTimestamp {
        KernelTimestamp {
            nanos,
            clock: xylem_transport::KernelClock::Realtime,
        }
    }

    /// Two 10-byte TCP writes: the kernel reports IDs 9 and 19, which the
    /// transport normalises to tx_end 10 and 20. Each request gets its own
    /// stamp; before the fix, request 1 waited for and took request 2's.
    #[test]
    fn cumulative_tx_stamp_maps_to_its_own_request() {
        let mut state = state();
        let ts = Timestamp::now();
        state.record_send(1, ts, Duration::ZERO, tx(0, 10), false);
        state.record_send(2, ts, Duration::ZERO, tx(10, 20), false);
        assert_eq!(state.set_tx_timestamp(10, true, sw(100), &mut Vec::new()), 1);
        assert_eq!((stamped(&state, 1), stamped(&state, 2)), (Some(100), None));
        assert_eq!(state.set_tx_timestamp(20, true, sw(200), &mut Vec::new()), 1);
        assert_eq!(stamped(&state, 2), Some(200));
        assert!(state.tx_pending_queue.is_empty());

        // A stamp for coalesced writes covers every request it ends past
        state.record_send(3, ts, Duration::ZERO, tx(20, 25), false);
        state.record_send(4, ts, Duration::ZERO, tx(25, 30), false);
        state.record_send(5, ts, Duration::ZERO, tx(30, 40), false);
        assert_eq!(state.set_tx_timestamp(30, true, sw(300), &mut Vec::new()), 2);
        assert_eq!(
            (stamped(&state, 3), stamped(&state, 4), stamped(&state, 5)),
            (Some(300), Some(300), None)
        );

        // Across the u32 wrap
        let mut state = self::state();
        state.record_send(1, ts, Duration::ZERO, tx(u32::MAX - 4, 5), false);
        state.record_send(2, ts, Duration::ZERO, tx(5, 15), false);
        assert_eq!(state.set_tx_timestamp(5, true, sw(1), &mut Vec::new()), 1);
        assert_eq!((stamped(&state, 1), stamped(&state, 2)), (Some(1), None));
    }

    /// UDP datagrams 0, 1, 2 give tx_end 1, 2, 3. A missing or reordered
    /// stamp goes to its own datagram or nowhere.
    #[test]
    fn exact_tx_stamp_never_goes_to_another_datagram() {
        let mut state = state();
        let ts = Timestamp::now();
        for id in 0..4u64 {
            state.record_send(id, ts, Duration::ZERO, tx(id as u32, id as u32 + 1), false);
        }
        // Datagram 0's stamp is lost; 2 arrives before 1
        assert_eq!(state.set_tx_timestamp(3, false, sw(30), &mut Vec::new()), 1);
        assert_eq!(state.set_tx_timestamp(2, false, sw(20), &mut Vec::new()), 1);
        assert_eq!(
            (0..4).map(|id| stamped(&state, id)).collect::<Vec<_>>(),
            vec![None, Some(20), Some(30), None]
        );
        // A duplicate or unknown stamp matches nothing
        assert_eq!(state.set_tx_timestamp(3, false, sw(31), &mut Vec::new()), 0);
        assert_eq!(state.set_tx_timestamp(9, false, sw(90), &mut Vec::new()), 0);
        assert_eq!(stamped(&state, 2), Some(30));

        // Completing the unstamped request removes its queue entry
        state.process_recv(&frame(0, 8), ts, parse_frame).unwrap();
        assert_eq!(state.tx_pending_queue.iter().map(|e| e.req_id).collect::<Vec<_>>(), vec![3]);
    }

    /// Responses that come before their TX stamps wait in send order, and
    /// each stamp takes the samples it covers off the front of the queue
    #[test]
    fn deferred_responses_take_their_own_stamps_when_they_arrive() {
        let mut state = state();
        let ts = Timestamp::now();
        let rx = Timestamp::now().with_kernel(sw(5_000));
        for id in 1..=3u64 {
            let end = id as u32 * 10;
            state.record_send(id, ts, Duration::ZERO, tx(end - 10, end), false);
        }
        // 2 and 1 are answered, out of order, before any stamp; 3 is pending
        let done = state
            .process_recv(&[frame(2, 8), frame(1, 9)].concat(), rx, parse_frame)
            .unwrap();
        assert_eq!(
            done.iter().map(|c| (c.id, c.deferred)).collect::<Vec<_>>(),
            [(2, true), (1, true)]
        );
        let newly: Vec<_> = state.newly_deferred.iter().map(|&(seq, _)| seq).collect();
        assert_eq!(newly, [1, 0]);
        assert_eq!(state.pending_count(), 1);
        // A new send reuses ID 1 before the stamps arrive
        state.record_send(1, ts, Duration::ZERO, tx(30, 40), false);

        // One stamp covers 1 and 2, the next 3, the last the new 1
        let mut samples = Vec::new();
        assert_eq!(state.set_tx_timestamp(20, true, sw(1_000), &mut samples), 2);
        assert_eq!(samples.iter().map(|s| s.bytes).collect::<Vec<_>>(), [9, 8], "send order");
        for sample in &samples {
            let split = sample.breakdown.kernel.unwrap();
            assert_eq!(split.network_server, Duration::from_micros(4));
            assert_eq!(sample.latency, Duration::from_micros(4));
        }
        assert_eq!(stamped(&state, 1), None, "the reused ID is another send");
        assert_eq!(state.set_tx_timestamp(30, true, sw(2_000), &mut samples), 1);
        assert_eq!(state.set_tx_timestamp(40, true, sw(3_000), &mut samples), 1);
        assert_eq!((stamped(&state, 3), stamped(&state, 1)), (Some(2_000), Some(3_000)));
        assert_eq!(samples.len(), 2);
        assert!(state.deferred.is_empty() && state.tx_pending_queue.is_empty());
    }

    /// Warmup requests, error replies and responses without a kernel RX
    /// stamp cannot split, so they do not wait for their TX stamps
    #[test]
    fn only_a_sample_that_can_split_waits_for_its_tx_stamp() {
        let mut state = state();
        let ts = Timestamp::now();
        let rx = Timestamp::now().with_kernel(sw(5_000));
        state.record_send(1, ts, Duration::ZERO, tx(0, 8), true);
        state.record_send(2, ts, Duration::ZERO, tx(8, 16), false);
        state.record_send(3, ts, Duration::ZERO, tx(16, 24), false);
        let done = state.process_recv(&frame(1, 8), rx, parse_frame).unwrap();
        assert!(!done[0].deferred);
        let done = state.process_recv(&frame(2, 8), ts, parse_frame).unwrap();
        assert!(!done[0].deferred);
        let done = state
            .process_recv(&frame(3, 8), rx, |data| {
                parse_frame(data).map(|parsed| match parsed {
                    Parsed::Complete { consumed, id, .. } => {
                        Parsed::error(consumed, id, ErrorReply::new("ERR", "test"))
                    }
                    other => other,
                })
            })
            .unwrap();
        assert!(done[0].error.is_some() && !done[0].deferred);
        assert!(state.deferred.is_empty() && state.tx_pending_queue.is_empty());
    }

    /// Giving up on a closed connection's samples takes them in send order,
    /// in cycles
    #[test]
    fn closing_a_connection_gives_up_on_its_deferred_samples() {
        let factory = test_support::FakeFactory::default();
        let mut pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            4,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        for id in 0..3u64 {
            pool.send(0, &id.to_le_bytes(), id, false).unwrap();
        }
        let rx = Timestamp::now().with_kernel(sw(5_000));
        factory.0.lock().unwrap().timestamp = rx;
        let response: Vec<u8> = [2u64, 0].iter().flat_map(|id| id.to_le_bytes()).collect();
        factory.0.lock().unwrap().responses.push_back(Ok(response));
        let done = pool
            .recv_responses(0, |data| {
                Ok(Parsed::ok(8, u64::from_le_bytes(data[..8].try_into().unwrap())))
            })
            .unwrap();
        assert!(done.iter().all(|c| c.deferred));
        assert_eq!(pool.deferred_deadlines.len(), 2);
        pool.close(0).unwrap();
        let mut samples = Vec::new();
        pool.take_deferred(&mut samples);
        let misses: Vec<_> = samples.iter().map(|s| s.breakdown.miss).collect();
        assert_eq!(misses, [Some(crate::stats::SplitMiss::Tx); 2]);
        // The deadlines of samples given up on are pruned
        pool.expire_deferred_at(0);
        assert!(!pool.has_deferred());
    }

    #[test]
    fn sends_without_tx_range_skip_correlation() {
        let mut state = state();
        let ts = Timestamp::now();
        state.record_send(1, ts, Duration::ZERO, None, false);
        assert!(state.tx_pending_queue.is_empty());
        assert_eq!(state.set_tx_timestamp(1, true, sw(1), &mut Vec::new()), 0);
        assert_eq!(state.process_recv(&frame(1, 8), ts, parse_frame).unwrap().len(), 1);
    }

    #[test]
    fn stale_tx_cleanup_preserves_expiry_boundary() {
        let mut state = state();
        state.tx_pending_queue.extend((1..=3).map(|n| TxEntry {
            end: n as u32,
            req_id: n,
            enqueued_ns: 9 + n,
            seq: n,
        }));
        assert_eq!(state.cleanup_stale_tx_queue_entries_at(TX_QUEUE_STALE_TIMEOUT_NS + 11), 1);
        assert_eq!(state.tx_pending_queue.front().unwrap().req_id, 2);
        assert_eq!(state.cleanup_stale_tx_queue_entries_at(TX_QUEUE_STALE_TIMEOUT_NS + 13), 2);
    }

    fn pattern_pool(baseline: f64) -> ConnectionPool<test_support::FakeGroup, u64> {
        use crate::scheduler::{PatternAwarePolicy, UniformPolicyScheduler};
        use crate::workload::patterns::SpikePattern;
        let factory = test_support::FakeFactory::default();
        let mut pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            1,
            Box::new(UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        pool.connection_states.get_mut(&0).unwrap().policy = Box::new(PatternAwarePolicy::new(
            std::sync::Arc::new(SpikePattern::new(
                baseline,
                1000.0,
                Duration::from_millis(20),
                Duration::from_millis(20),
            )),
            100,
        ));
        pool.ready_heap.clear();
        let next = pool.connection_states.get_mut(&0).unwrap().next_send_time(100);
        pool.ready_heap.push(0, next);
        pool
    }

    /// Send on connection 0 as the worker does and put it back on the heap
    fn send_and_reschedule(pool: &mut ConnectionPool<test_support::FakeGroup, u64>, now: u64) {
        let state = pool.connection_states.get_mut(&0).unwrap();
        state.on_request_sent(now);
        let next = state.next_send_time(now);
        state.set_on_heap(true);
        pool.ready_heap.push(0, next);
    }

    #[test]
    fn paused_pattern_refreshes_without_sending_and_resumes() {
        let mut pool = pattern_pool(0.0);
        assert_eq!(pool.pick_connection_at(100), None);
        assert_eq!(pool.pick_connection_at(10_000_100), None);
        assert_eq!(pool.peek_next_ready_time(), Some(20_000_100));
        assert_eq!(pool.pick_connection_at(20_000_100), Some(0));
        let state = pool.connection_states.get_mut(&0).unwrap();
        assert_eq!(state.intended_send_time(), Some(20_000_100));
        send_and_reschedule(&mut pool, 20_000_100);
        // Requests intended during the spike are still sent after it ends,
        // each with its own intended time, but the idle phase adds none.
        let mut intended = Vec::new();
        while pool.pick_connection_at(45_000_100).is_some() {
            intended.push(pool.connection_states[&0].intended_send_time().unwrap());
            send_and_reschedule(&mut pool, 45_000_100);
        }
        assert_eq!(intended, (21..40).map(|ms| ms * 1_000_000 + 100).collect::<Vec<_>>());
        assert_eq!(pool.peek_next_ready_time(), Some(55_000_100));
        assert_eq!(pool.pick_connection_at(55_000_100), None);
    }

    #[test]
    fn queued_low_rate_pattern_observes_short_spike() {
        let mut pool = pattern_pool(0.1); // Ten seconds between baseline requests.
        assert_eq!(pool.pick_connection_at(100), Some(0));
        send_and_reschedule(&mut pool, 100);
        assert_eq!(pool.pick_connection_at(10_000_100), None);
        // The low rate accumulated 0.002 requests before the spike, so the
        // spike's rate completes the next one 0.998 ms into it.
        assert_eq!(pool.pick_connection_at(20_000_100), None);
        assert_eq!(pool.pick_connection_at(21_000_100), Some(0));
        assert_eq!(pool.connection_states[&0].intended_send_time(), Some(20_998_100));
    }

    #[test]
    fn latency_adds_send_lag_to_the_service_latency() {
        use xylem_transport::KernelClock;
        let kernel = |nanos| KernelTimestamp { nanos, clock: KernelClock::Realtime };
        let lag = Duration::from_millis(3);
        let mut state = state();
        let send_ts = Timestamp::now();
        state.record_send(1, send_ts, lag, tx(0, 8), false);
        state.record_send(2, send_ts, lag, tx(8, 16), false);
        // A kernel TX stamp still measures the service part: 500 µs
        assert_eq!(state.set_tx_timestamp(8, true, kernel(1_000_000), &mut Vec::new()), 1);
        let recv_ts = Timestamp::now().with_kernel(kernel(1_500_000));
        let responses = state
            .process_recv(&[frame(1, 8), frame(2, 8)].concat(), recv_ts, parse_frame)
            .unwrap();
        assert_eq!(responses[0].latency, lag + Duration::from_micros(500));
        // Without one, the service part is measured in cycles, for the
        // policy: the sample waits for the stamp
        assert_eq!(responses[1].latency, lag + recv_ts.duration_since(&send_ts));
        assert_eq!((responses[0].deferred, responses[1].deferred), (false, true));
        // The breakdown's service part is the latency without the send lag;
        // only the stamped request splits it, against the send's own cycles
        let (stamped, unstamped) = (responses[0].breakdown, responses[1].breakdown);
        assert_eq!(stamped.service, Duration::from_micros(500));
        let split = stamped.kernel.unwrap();
        assert_eq!(split.network_server, Duration::from_micros(500));
        assert_eq!(
            split.host_stack,
            recv_ts.cycles_duration_since(&send_ts).saturating_sub(split.network_server)
        );
        assert_eq!(split.user_round_trip, recv_ts.cycles_duration_since(&send_ts));
        assert_eq!(unstamped.service, recv_ts.duration_since(&send_ts));
        assert_eq!(unstamped.kernel, None);
        // and says it lacked its TX timestamp
        assert_eq!(stamped.miss, None);
        assert_eq!(unstamped.miss, Some(crate::stats::SplitMiss::Tx));
    }

    #[test]
    fn reversed_timestamps_use_cycles_and_lag_for_immediate_and_deferred_samples() {
        use crate::stats::SplitMiss;
        let mut state = state();
        let lag = Duration::from_millis(3);
        let send = Timestamp::now();
        state.record_send(1, send, lag, tx(0, 8), false);
        state.record_send(2, send, lag, tx(8, 16), false);

        // Both requests have the same timestamps. Only the first TX stamp arrives before RX.
        let mut samples = Vec::new();
        assert_eq!(state.set_tx_timestamp(8, true, sw(101), &mut samples), 1);
        let recv = Timestamp::now().with_kernel(sw(100));
        let cycles = recv.cycles_duration_since(&send);
        let responses = state
            .process_recv(&[frame(1, 8), frame(2, 8)].concat(), recv, parse_frame)
            .unwrap();
        let (immediate, waiting) = (&responses[0], &responses[1]);
        assert!(!immediate.deferred && waiting.deferred);
        assert_eq!(immediate.latency, lag + cycles);
        assert_eq!(immediate.breakdown.service, cycles);
        assert_eq!(immediate.breakdown.kernel, None);
        assert_eq!(immediate.breakdown.miss, Some(SplitMiss::Reversed));
        assert_eq!(waiting.latency, lag + cycles);
        assert_eq!(waiting.breakdown.miss, Some(SplitMiss::Tx));

        assert!(samples.is_empty());
        assert_eq!(state.set_tx_timestamp(16, true, sw(101), &mut samples), 1);
        assert!(!state.has_deferred());
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].latency, immediate.latency);
        assert_eq!(samples[0].breakdown, immediate.breakdown);
    }

    #[test]
    fn a_connection_the_transport_cannot_set_up_fails_the_pool_naming_its_group() {
        let factory = test_support::FakeFactory::default();
        factory.0.lock().unwrap().connect_error = Some(|| {
            xylem_transport::Error::Config(
                "Could not enable kernel software timestamps on TCP connection 0: \
                 setsockopt(SOL_SOCKET, SO_TIMESTAMPING, 0x89a) failed: Operation not \
                 supported (os error 95)"
                    .into(),
            )
        });
        let Err(error) = ConnectionPool::<_, u64>::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            1,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            4,
        ) else {
            panic!("built a pool whose connection failed");
        };
        assert!(matches!(error, crate::Error::Config(_)), "{error:?}");
        assert_eq!(
            error.to_string(),
            "Configuration error: Traffic group 4: cannot open a connection to 127.0.0.1:1: \
             Could not enable kernel software timestamps on TCP connection 0: \
             setsockopt(SOL_SOCKET, SO_TIMESTAMPING, 0x89a) failed: Operation not supported \
             (os error 95)"
        );
    }

    #[test]
    fn a_connection_refused_among_many_fails_the_pool_naming_its_own_group() {
        let factory = test_support::FakeFactory::default();
        {
            let mut io = factory.0.lock().unwrap();
            io.connect_error =
                Some(|| xylem_transport::Error::Connection("Connection refused".into()));
            io.connect_error_after = 3;
        }
        let group = |id, target: &str, count| -> TrafficGroupConfig {
            let scheduler = crate::scheduler::UniformPolicyScheduler::closed_loop();
            (id, target.parse().unwrap(), count, 1, Box::new(scheduler))
        };
        let groups = vec![
            group(4, "127.0.0.1:1", 2),
            group(9, "127.0.0.1:2", 3),
            group(5, "127.0.0.1:3", 1),
        ];
        let pool = ConnectionPool::<_, u64>::new_multi_group_with_targets(&factory, groups);
        assert_eq!(
            pool.err().expect("built a pool whose connection failed").to_string(),
            "Connection error: Traffic group 9: cannot open a connection to 127.0.0.1:2: \
             Connection refused"
        );
    }

    #[test]
    fn scheduled_send_measures_lag_from_the_intended_time() {
        let factory = test_support::FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        let mut pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            4,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        let intended = crate::timing::time_ns().saturating_sub(5_000_000);
        pool.queue_request(0, &[1], 1u64, false, Some(intended)).unwrap();
        // A request without an intended time has no lag
        pool.queue_request(0, &[2, 2], 2u64, true, None).unwrap();
        // Queued requests hold their slots, but are sent only by the flush
        assert_eq!(pool.get_state(0).unwrap().pending_count(), 2);
        assert_eq!(pool.get_state(0).unwrap().measured_pending_count(), 0);
        assert!(factory.0.lock().unwrap().sent.is_empty());
        pool.flush().unwrap();

        // Both went out in one write, which timed them both
        assert_eq!(factory.0.lock().unwrap().sent, [vec![1, 2, 2]]);
        let mut sent = Vec::new();
        pool.take_sent(&mut sent);
        let lag = sent[0].lag.unwrap();
        assert!(lag >= Duration::from_millis(5) && lag < Duration::from_secs(1), "{lag:?}");
        let second = SentRequest {
            connection_id: 0,
            group_id: 0,
            bytes: 2,
            lag: None,
            sent_ns: None,
            last_pdu_release_ns: 0,
            measured: false,
            timed_warmup: false,
            expects_response: true,
            write_blocked: false,
        };
        assert_eq!(sent[1], second);
        assert_eq!((sent.len(), sent[0].bytes, sent[0].measured), (2, 1, true));
        let state = pool.get_state(0).unwrap();
        assert_eq!((state.measured_pending_count(), state.pending_count()), (1, 2));
        let send_ns = |id: u64| state.requests.get(&id).unwrap().send_ts.clock_ns();
        assert_eq!(send_ns(1), send_ns(2), "one send timestamp");
        assert_eq!(sent[0].sent_ns, Some(send_ns(1)));
    }

    #[test]
    fn only_ending_an_open_message_records_a_pdu_release() {
        use crate::timing::{test_clock, time_ns};

        let _clock = test_clock::TestClock::start();
        let (_, mut pool) = fake_pool(false, 1);
        let start = time_ns();
        for rest in [Rest::WholeMessages, Rest::OpenMessage, Rest::OpenMessage] {
            pool.send_piece(0, b"p", rest).unwrap();
        }
        assert_eq!(pool.get_state(0).unwrap().last_pdu_release_ns, 0);

        // No request is queued yet. Giving a whole message afterwards does
        // not move the release.
        pool.send_piece(0, b"p", Rest::WholeMessages).unwrap();
        pool.send_piece(0, b"p", Rest::Nothing).unwrap();
        assert_eq!(pool.get_state(0).unwrap().last_pdu_release_ns, start + test_clock::TICK_NS);

        pool.send_piece(0, b"p", Rest::OpenMessage).unwrap();
        pool.queue_one_way(0, b"q", 1, false, Some(start), None).unwrap();
        pool.send_piece(0, b"p", Rest::Nothing).unwrap();
        assert_eq!(pool.get_state(0).unwrap().last_pdu_release_ns, start + 2 * test_clock::TICK_NS);
        assert_eq!(time_ns(), start + 3 * test_clock::TICK_NS);
        pool.close_for_reconnect(0).unwrap();
        assert_eq!(pool.get_state(0).unwrap().last_pdu_release_ns, 0);
    }

    #[test]
    fn each_send_captures_the_last_pdu_release_at_acceptance() {
        let (_, mut pool) = fake_pool(false, 2);
        let releases = [10, 20];
        for release in releases {
            pool.queue_request(0, b"q", release, false, None).unwrap();
            pool.get_state_mut(0).unwrap().last_pdu_release_ns = release;
            pool.flush().unwrap();
        }
        let mut sent = Vec::new();
        pool.take_sent(&mut sent);
        assert_eq!(sent.iter().map(|s| s.last_pdu_release_ns).collect::<Vec<_>>(), releases);
    }

    #[test]
    fn a_partial_write_keeps_the_rest_queued_in_order_until_writable() {
        let factory = test_support::FakeFactory::default();
        let mut pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            4,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        factory.0.lock().unwrap().accept_limit = Some(4);
        let written = |factory: &test_support::FakeFactory| factory.0.lock().unwrap().sent.concat();

        // The transport takes 4 bytes of the driven data; the rest waits
        // for the connection to become writable
        pool.send_driven(0, b"0123456789").unwrap();
        assert!(pool.get_state(0).unwrap().is_write_blocked());
        assert_eq!(factory.0.lock().unwrap().write_interest, [0]);
        assert_eq!(written(&factory), b"0123");

        // A request queued later waits behind it, holding its slot, and a
        // flush leaves the blocked connection alone; more driven data goes
        // after the request
        pool.queue_request(0, b"REQ", 7u64, false, None).unwrap();
        pool.flush().unwrap();
        pool.send_driven(0, b"ab").unwrap();
        assert_eq!(written(&factory), b"0123");
        assert_eq!(pool.get_state(0).unwrap().pending_count(), 1);

        // Once it is writable, each write takes 4 more bytes. The request is
        // sent once the transport takes its last byte, not before.
        factory.0.lock().unwrap().writable = true;
        let mut sent = Vec::new();
        for expected in [&b"01234567"[..], b"0123456789RE"] {
            pool.write_queued(0).unwrap();
            pool.take_sent(&mut sent);
            assert_eq!(written(&factory), expected);
            assert!(sent.is_empty());
            assert!(pool.get_state(0).unwrap().requests.get(&7).is_none());
        }
        pool.write_queued(0).unwrap();
        pool.take_sent(&mut sent);
        assert_eq!(written(&factory), b"0123456789REQab");
        let request = SentRequest {
            group_id: 0,
            connection_id: 0,
            bytes: 3,
            lag: None,
            sent_ns: None,
            last_pdu_release_ns: 0,
            measured: true,
            timed_warmup: false,
            expects_response: true,
            write_blocked: true,
        };
        assert_eq!(sent, [request]);
        let state = pool.get_state(0).unwrap();
        assert!(state.requests.get(&7).is_some());
        assert_eq!(state.pending_count(), 1);

        // Everything went out: no more write interest, and a write is a no-op
        assert!(!state.is_write_blocked());
        assert!(factory.0.lock().unwrap().write_interest.is_empty());
        let writes = factory.0.lock().unwrap().sent.len();
        pool.write_queued(0).unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), writes);
    }

    fn pool_with_first_member_full(
        factory: &test_support::FakeFactory,
        group: bool,
        members: usize,
        request_limit: Option<u64>,
    ) -> ConnectionPool<test_support::FakeGroup, u64> {
        use crate::scheduler::{FixedRatePolicy, GroupDispatchScheduler, UniformPolicyScheduler};
        use xylem_protocols::xylem_echo::XylemEchoProtocol;

        let scheduler: Box<dyn crate::scheduler::PolicyScheduler> = if group {
            Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(1000.0))))
        } else {
            Box::new(UniformPolicyScheduler::fixed_rate(1000.0))
        };
        let mut pool =
            ConnectionPool::new(factory, "127.0.0.1:1".parse().unwrap(), members, 1, scheduler, 0)
                .unwrap();
        let start = factory.0.lock().unwrap().timestamp.clock_ns();
        let protocol = XylemEchoProtocol::new(0);
        pool.set_max_requests_per_connection(0, request_limit);
        pool.set_request_timeout(0, Some(Duration::from_millis(5)));
        pool.anchor_schedules(start);
        for id in 0..members {
            assert!(pool.try_schedule_connection_with_time(id, &protocol, Some(start)));
        }
        let pick = pool.pick_send_at(start).unwrap();
        assert_eq!(pick.connection_id, 0);
        pool.queue_request(0, b"data", 0, false, Some(start)).unwrap();
        pool.on_request_sent(pick, start);
        pool.flush().unwrap();
        for _ in 0..2 {
            assert!(!pool.try_schedule_connection_with_time(0, &protocol, Some(start)));
        }
        assert!(pool.get_state(0).unwrap().cap_blocked);
        pool
    }

    #[test]
    fn a_reply_releases_the_cap_even_when_the_protocol_cannot_send() {
        use xylem_protocols::{StreamConfig, StreamDirection, StreamProtocol};

        let config = StreamConfig {
            direction: StreamDirection::Recv,
            ..Default::default()
        };
        let unready = StreamProtocol::from_config(&config).unwrap();
        assert!(!unready.can_send(0));
        for group in [false, true] {
            let factory = test_support::FakeFactory::default();
            let mut pool = pool_with_first_member_full(&factory, group, 1, None);
            let now = factory.0.lock().unwrap().timestamp.clock_ns() + 4_000_000;
            factory.0.lock().unwrap().responses.push_back(Ok(frame(0, 8)));
            assert_eq!(pool.recv_responses(0, parse_frame).unwrap().len(), 1);
            assert!(!pool.try_schedule_connection_with_time(0, &unready, Some(now)));
            assert!(!pool.get_state(0).unwrap().cap_blocked);
            let rows = pool.count_unsent_with_cap(now + 3_000_000, u64::MAX, |_| false);
            assert_eq!((rows[0].count, rows[0].cap_blocked), (6, 3));
        }
    }

    #[test]
    fn an_unready_protocol_without_a_cap_wait_does_not_read_the_clock() {
        use crate::timing::{test_clock, time_ns};
        use xylem_protocols::{StreamConfig, StreamDirection, StreamProtocol};

        let _clock = test_clock::TestClock::start();
        let unready = StreamProtocol::from_config(&StreamConfig {
            direction: StreamDirection::Recv,
            ..Default::default()
        })
        .unwrap();
        let factory = test_support::FakeFactory::default();
        let mut pool = pool_with_first_member_full(&factory, false, 1, None);
        factory.0.lock().unwrap().responses.push_back(Ok(frame(0, 8)));
        assert_eq!(pool.recv_responses(0, parse_frame).unwrap().len(), 1);
        assert!(!pool.try_schedule_connection(0, &unready));
        let now = time_ns();
        assert!(!pool.try_schedule_connection(0, &unready));
        assert_eq!(time_ns(), now + test_clock::TICK_NS);
    }

    #[test]
    fn setup_on_the_last_idle_member_exposes_the_group_cap() {
        let config = serde_json::from_str(r#"{"query":"SELECT 1"}"#).unwrap();
        let setup = xylem_protocols::ClickHouseProtocol::from_config(&config, None).unwrap();
        for at_cap in [false, true] {
            let factory = test_support::FakeFactory::default();
            let mut pool = pool_with_first_member_full(&factory, true, 2, None);
            let now = factory.0.lock().unwrap().timestamp.clock_ns() + 1_000_000;
            assert_eq!(pool.pick_send_at(now).unwrap().connection_id, 1);
            if at_cap {
                pool.queue_request(1, b"data", 1, false, Some(now)).unwrap();
            }
            assert_eq!(pool.try_schedule_connection_with_time(1, &setup, Some(now)), !at_cap);
            assert!(pool.dispatchers[0].is_cap_blocked());
            assert!(!pool.get_state(1).unwrap().cap_blocked);
        }
    }

    #[test]
    fn expiring_the_only_request_releases_the_cap_before_reconnect() {
        for group in [false, true] {
            let factory = test_support::FakeFactory::default();
            let mut pool = pool_with_first_member_full(&factory, group, 1, Some(1));
            let deadline = pool.next_request_deadline().unwrap();
            pool.expire_requests_at(deadline, |_, _, n, _| assert_eq!(n, 1));
            let state = pool.get_state(0).unwrap();
            assert!(state.reached_request_limit());
            assert!(!state.cap_blocked);
            let rows = pool.count_unsent_with_cap(deadline + 3_000_000, u64::MAX, |_| true);
            assert_eq!((rows[0].count, rows[0].cap_blocked), (7, 4));
        }
    }

    #[test]
    fn closing_the_last_idle_member_exposes_the_cap_before_another_pick() {
        for picked in [false, true] {
            let factory = test_support::FakeFactory::default();
            let mut pool = pool_with_first_member_full(&factory, true, 2, None);
            let now = factory.0.lock().unwrap().timestamp.clock_ns() + 1_000_000;
            let pick = picked.then(|| pool.pick_send_at(now).unwrap());
            assert!(!pool.dispatchers[0].is_cap_blocked());
            pool.close(1).unwrap();
            if let Some(pick) = pick {
                pool.note_unavailable(pick);
            }
            assert_eq!(pool.dispatchers[0].idle_count(), 0);
            assert!(pool.dispatchers[0].is_cap_blocked());
            pool.close(0).unwrap();
            assert!(!pool.dispatchers[0].is_cap_blocked());
        }
    }

    #[test]
    fn only_arrivals_due_during_the_warmup_write_or_the_later_block_count() {
        use crate::scheduler::{FixedRatePolicy, GroupDispatchScheduler, UniformPolicyScheduler};
        use crate::timing::{test_clock, time_ns};
        use xylem_protocols::xylem_echo::XylemEchoProtocol;

        const MS: u64 = 1_000_000;
        let _clock = test_clock::TestClock::start();
        let protocol = XylemEchoProtocol::new(0);
        for group in [false, true] {
            for offset in [3 * MS - 1, 3 * MS, 3 * MS + 1] {
                let factory = test_support::FakeFactory::default();
                let scheduler: Box<dyn crate::scheduler::PolicyScheduler> = if group {
                    Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(1000.0))))
                } else {
                    Box::new(UniformPolicyScheduler::fixed_rate(1000.0))
                };
                let mut pool = ConnectionPool::<_, u64>::new(
                    &factory,
                    "127.0.0.1:1".parse().unwrap(),
                    1,
                    2,
                    scheduler,
                    0,
                )
                .unwrap();
                let start = time_ns();
                let measure = start + 2 * MS;
                let release = measure + offset;
                pool.anchor_schedules(start);
                let send = |pool: &mut ConnectionPool<test_support::FakeGroup, u64>,
                            now,
                            warmup,
                            limit| {
                    let pick = pool.pick_send_at(now).unwrap();
                    let intended = pool.intended_send_time(pick);
                    pool.queue_one_way(0, b"data", 0, warmup, intended, None).unwrap();
                    pool.on_request_sent(pick, now);
                    factory.0.lock().unwrap().accept_limit = limit;
                    pool.flush().unwrap();
                };
                assert!(pool.try_schedule_connection_with_time(0, &protocol, Some(start)));
                send(&mut pool, start, true, Some(0));
                pool.finish_warmup(measure);
                // A partial acceptance does not end the inherited wait.
                {
                    let mut io = factory.0.lock().unwrap();
                    (io.writable, io.accept_limit) = (true, Some(2));
                }
                pool.write_queued(0).unwrap();
                test_clock::advance(Duration::from_nanos(
                    release - time_ns() - test_clock::TICK_NS,
                ));
                pool.write_queued(0).unwrap();
                assert!(pool.try_schedule_connection_with_time(0, &protocol, Some(release)));
                // Pick slot 0 cleanly, pause, then pick slot 1 and block again.
                send(&mut pool, release, false, None);
                assert!(pool.try_schedule_connection_with_time(0, &protocol, Some(release)));
                crate::timing::busy_wait_until(measure + 5 * MS + MS / 2);
                send(&mut pool, time_ns(), false, Some(0));
                let rows = pool.count_unsent_with_cap(measure + 8 * MS, u64::MAX, |_| true);
                assert_eq!(rows.len(), 1);
                let row = &rows[0];
                // Slot 2, possibly 3, and 6 and 7. Slots 4 and 5 were a client pause.
                assert_eq!((row.count, row.cap_blocked), (6, 0));
                assert_eq!(row.write_blocked, 3 + u64::from(offset > 3 * MS));
            }
        }
    }

    #[test]
    fn an_inherited_blocked_write_starts_holding_the_schedule_only_after_cap_release() {
        use crate::scheduler::{FixedRatePolicy, GroupDispatchScheduler, UniformPolicyScheduler};
        use xylem_protocols::xylem_echo::XylemEchoProtocol;

        const MS: u64 = 1_000_000;
        for (group, timeout, recovered) in [
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (true, true, true),
        ] {
            let factory = test_support::FakeFactory::default();
            let start = factory.0.lock().unwrap().timestamp.clock_ns();
            let scheduler: Box<dyn crate::scheduler::PolicyScheduler> = if group {
                Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(1000.0))))
            } else {
                Box::new(UniformPolicyScheduler::fixed_rate(1000.0))
            };
            let mut pool = ConnectionPool::<_, u64>::new(
                &factory,
                "127.0.0.1:1".parse().unwrap(),
                1,
                3,
                scheduler,
                0,
            )
            .unwrap();
            let protocol = XylemEchoProtocol::new(0);
            pool.set_max_requests_per_connection(0, Some(3));
            pool.set_request_timeout(0, timeout.then_some(Duration::from_millis(5)));
            pool.anchor_schedules(start);
            assert!(pool.try_schedule_connection_with_time(0, &protocol, Some(start)));
            // The first request goes out. The second blocks and the third
            // inherits the blocked queue, filling the last pending slot.
            for id in 0..3 {
                let now = start + id * MS;
                let pick = pool.pick_send_at(now).unwrap();
                pool.queue_request(0, b"data", id, false, Some(now)).unwrap();
                pool.on_request_sent(pick, now);
                assert_eq!(pool.try_schedule_connection_with_time(0, &protocol, Some(now)), id < 2);
                factory.0.lock().unwrap().accept_limit = (id > 0).then_some(0);
                pool.flush().unwrap();
                pool.set_request_timeout(0, None);
            }
            for ms in [3, 4] {
                pool.write_queued(0).unwrap();
                assert!(!pool.try_schedule_connection_with_time(
                    0,
                    &protocol,
                    Some(start + ms * MS)
                ));
                let state = pool.get_state(0).unwrap();
                assert!(state.cap_blocked && state.write_blocked);
                assert_eq!(state.schedule_blocked_since_ns, None);
            }
            if recovered {
                let mut io = factory.0.lock().unwrap();
                (io.accept_limit, io.writable) = (None, true);
                drop(io);
                pool.write_queued(0).unwrap();
            }
            if timeout {
                pool.expire_requests_at(start + 5 * MS, |_, _, n, _| assert_eq!(n, 1));
            } else {
                factory.0.lock().unwrap().responses.push_back(Ok(frame(0, 8)));
                assert_eq!(pool.recv_responses(0, parse_frame).unwrap().len(), 1);
            }
            for ms in [5, 6] {
                assert!(!pool.try_schedule_connection_with_time(
                    0,
                    &protocol,
                    Some(start + ms * MS)
                ));
                pool.write_queued(0).unwrap();
                let state = pool.get_state_mut(0).unwrap();
                assert!(!state.cap_blocked);
                assert_eq!(state.schedule_blocked_since(), (!recovered).then_some(start + 5 * MS));
            }
            // The cap held 3 and 4 ms. Only a write still blocked at the
            // release holds 5 through 7 ms. A reply wait alone does not.
            let rows = pool.count_unsent_with_cap(start + 8 * MS, u64::MAX, |_| true);
            assert_eq!(rows.len(), 1);
            let row = &rows[0];
            assert_eq!((row.count, row.cap_blocked), (5, 2));
            assert_eq!(row.write_blocked, if recovered { 0 } else { 3 });
            assert!(!row.capped);
        }
    }

    #[test]
    fn requests_sharing_a_write_end_at_their_own_bytes_of_its_tx_range() {
        let mut state = state();
        state.queue(
            &[0; 3],
            Some(QueueMeta {
                req_id: 1,
                intended_ns: None,
                is_warmup: false,
                is_setup: false,
                expects_response: true,
                connect_start_ts: None,
                operation: None,
            }),
        );
        state.queue(
            &[0; 5],
            Some(QueueMeta {
                req_id: 2,
                intended_ns: None,
                is_warmup: true,
                is_setup: false,
                expects_response: true,
                connect_start_ts: None,
                operation: None,
            }),
        );
        let tx = Some(TxRange { start: 100, end: 108 });
        let receipt = xylem_transport::SendReceipt { timestamp: Timestamp::now(), tx };
        let mut sent = Vec::new();
        state.on_progress(SendProgress { accepted: 8, receipt }, |request| sent.push(request));
        let ends: Vec<_> = state.tx_pending_queue.iter().map(|e| (e.req_id, e.end)).collect();
        assert_eq!(ends, [(1, 103), (2, 108)]);
        // The warmup request is sent, but not measured
        assert_eq!(sent.iter().map(|sent| sent.measured).collect::<Vec<_>>(), [true, false]);
    }

    fn fake_pool(
        datagram: bool,
        max_pending: usize,
    ) -> (test_support::FakeFactory, ConnectionPool<test_support::FakeGroup, u64>) {
        let factory = test_support::FakeFactory::default();
        factory.0.lock().unwrap().datagram = datagram;
        let pool = ConnectionPool::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            max_pending,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        (factory, pool)
    }

    #[test]
    fn a_deferred_deadline_cannot_expire_a_reused_tag_on_a_new_socket() {
        let (factory, mut pool) = fake_pool(false, 1);
        factory.0.lock().unwrap().timestamp = Timestamp::now().with_kernel(sw(5_000));
        let defer = |pool: &mut ConnectionPool<test_support::FakeGroup, u64>| {
            pool.send(0, &[0], 7u64, false).unwrap();
            factory.0.lock().unwrap().responses.push_back(Ok(frame(7, 8)));
            assert!(pool.recv_responses(0, parse_frame).unwrap()[0].deferred);
        };
        pool.snapshot_window_start();
        pool.set_tx_timestamp_timeout(Duration::from_nanos(1));
        defer(&mut pool);
        let old_deadline = pool.next_deferred_deadline().unwrap();
        pool.close_for_reconnect(0).unwrap();
        pool.start_reconnect(0, None).unwrap();
        pool.set_tx_timestamp_timeout(Duration::from_secs(1));
        defer(&mut pool);
        pool.expire_deferred_at(old_deadline);
        assert!(pool.get_state(0).unwrap().has_deferred());
        assert!(pool.next_deferred_deadline().unwrap() > old_deadline);
        // Both replies count at RX, even though the second still awaits TX.
        pool.snapshot_window_end();
        assert_eq!(pool.connection_reports()[0].window_requests_completed, Some(2));
    }

    #[test]
    fn an_old_ready_key_and_poll_snapshot_cannot_select_a_reconnected_socket() {
        let (_, mut pool) = fake_pool(false, 1);
        let snapshot = pool.generation;
        let old = pool.get_state(0).unwrap().key(); // still on the ready heap
        pool.close_for_reconnect(0).unwrap();
        assert!(pool.start_reconnect(0, None).unwrap().is_some());
        let state = pool.get_state_mut(0).unwrap();
        let new = state.key();
        assert_ne!(new, old);
        state.on_heap = true;
        pool.ready_heap.push_slot(new, None);
        assert!(pool.polled_state(0, snapshot).is_none());
        assert!(pool.polled_state(0, pool.generation).is_some());
        assert_eq!(pool.pick_connection_at(0), Some(0));
        assert_eq!(pool.pick_connection_at(0), None);
    }

    #[test]
    fn single_credit_matches_the_full_tag_across_sequence_wrap_and_retries() {
        use std::hash::{Hash, Hasher};
        #[derive(Debug, Clone, PartialEq, Eq)]
        struct Tag(usize, u16);
        impl Hash for Tag {
            fn hash<H: Hasher>(&self, _: &mut H) {
                panic!("depth-one live tag was hashed")
            }
        }
        let mut state = ConnectionState::new(
            4,
            "127.0.0.1:1".parse().unwrap(),
            1,
            Box::new(crate::scheduler::ClosedLoopPolicy),
            71,
        );
        for seq in [u16::MAX, 0] {
            state.queue(
                &[1, 2, 3],
                Some(QueueMeta {
                    req_id: Tag(4, seq),
                    is_warmup: false,
                    is_setup: false,
                    expects_response: true,
                    intended_ns: None,
                    connect_start_ts: None,
                    operation: None,
                }),
            );
            let mut recorded = Vec::new();
            let mut stamp = Timestamp::now();
            for accepted in [0, 2, 1] {
                stamp = Timestamp::now();
                state.on_progress(
                    SendProgress {
                        accepted,
                        receipt: xylem_transport::SendReceipt { timestamp: stamp, tx: None },
                    },
                    |s| recorded.push(s),
                );
                assert_eq!(recorded.len(), usize::from(accepted == 1));
                assert_eq!(state.pending_count(), 1);
                assert!(!state.can_send());
            }
            assert!(state.requests.remove(&Tag(5, seq)).is_none());
            assert!(state.requests.remove(&Tag(4, seq.wrapping_add(1))).is_none());
            let rx = Timestamp::now();
            let response = state
                .complete(Tag(4, seq), &mut ReadTime::new(rx), false, false, None, false)
                .unwrap()
                .unwrap();
            assert_eq!(response.latency, rx.duration_since(&stamp));
            assert_eq!(recorded[0].bytes, 3);
            assert_eq!(state.pending_count(), 0);
        }
    }

    #[test]
    fn anchored_groups_number_their_connections_from_zero() {
        use crate::scheduler::{FixedRatePolicy, GroupPolicyScheduler};
        // Two groups of one pool, each this thread's connections 2.. of 4
        // sharing 4000 req/s, whose slots are 250 µs apart
        let striped = || -> Box<dyn crate::scheduler::PolicyScheduler> {
            Box::new(GroupPolicyScheduler::new(2, |c| {
                Box::new(FixedRatePolicy::striped(4000.0, c, 4))
            }))
        };
        let factory = test_support::FakeFactory::default();
        let target: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mut pool: ConnectionPool<test_support::FakeGroup, u64> =
            ConnectionPool::new_multi_group_with_targets(
                &factory,
                vec![(0, target, 2, 1, striped()), (1, target, 2, 1, striped())],
            )
            .unwrap();
        let start = crate::timing::time_ns() + 1_000_000_000;
        pool.anchor_schedules(start);
        assert_eq!(pool.peek_next_ready_time(), None, "anchoring empties the heap");
        let firsts: Vec<_> = (0..4)
            .map(|id| pool.get_state_mut(id).unwrap().next_send_time(0).unwrap() - start)
            .collect();
        assert_eq!(firsts, [500_000, 750_000, 500_000, 750_000]);
    }

    /// Test datagram parser: an eight-byte frame completes its ID; a datagram
    /// starting with `F` is a four-byte fragment that completes nothing.
    fn parse_datagram(data: &[u8]) -> Result<Parsed<'_, u64>> {
        if data[0] == b'F' {
            return Ok(Parsed::Absorbed(4));
        }
        parse_frame(data)
    }

    /// A test frame whose payload is the kind of an error reply
    fn error_frame(id: u32, kind: &str) -> Vec<u8> {
        let mut data = frame(id, 8 + kind.len());
        data[8..].copy_from_slice(kind.as_bytes());
        data
    }

    /// Test parser: a frame with a payload is an error reply of the kind in
    /// it, borrowed from the receive buffer; a datagram starting with `F` is a
    /// four-byte fragment
    fn parse_error_frame(data: &[u8]) -> Result<Parsed<'_, u64>> {
        Ok(match parse_datagram(data)? {
            Parsed::Complete { consumed, id, .. } if consumed > 8 => {
                let kind = std::str::from_utf8(&data[8..consumed]).unwrap();
                Parsed::error(consumed, id, ErrorReply::new(kind, "test error"))
            }
            parsed => parsed,
        })
    }

    #[test]
    fn error_replies_complete_their_requests_with_a_kind() {
        let ready = Timestamp::now();
        for datagram in [false, true] {
            let (factory, mut pool) = fake_pool(datagram, 8);
            for id in 1..=5 {
                pool.send(0, &[0], id, false).unwrap();
            }
            // Pipelined successes and error replies, completed in one read
            let mut data = [
                frame(1, 8),
                error_frame(2, "WRONGTYPE"),
                frame(3, 8),
                error_frame(4, "OOM"),
                error_frame(5, "WRONGTYPE"),
            ]
            .concat();
            if !datagram {
                // Consume four stream bytes and buffer part of the first reply.
                let prefix = [b"Frag".to_vec(), data.drain(..3).collect()].concat();
                factory.0.lock().unwrap().responses.push_back(Ok(prefix));
                assert!(pool.recv_responses(0, parse_error_frame).unwrap().is_empty());
                // The poll preceded the sends. Only the later cycle sample is shared.
                factory.0.lock().unwrap().timestamp = ready;
                pool.group.timestamp_at = |read, byte| match byte {
                    11 | 28 | 36 | 64 => read.with_kernel(sw(100 + byte)),
                    47 => read,
                    _ => panic!("unexpected last byte {byte}"),
                };
                let state = pool.get_state_mut(0).unwrap();
                state.set_tx_timestamp(2, true, sw(100), &mut Vec::new());
            }
            factory.0.lock().unwrap().responses.push_back(Ok(data));
            let responses = pool.recv_responses(0, parse_error_frame).unwrap();
            assert_eq!(pool.get_state(0).unwrap().pending_count(), 0);
            if !datagram {
                let split = |i: usize| responses[i].breakdown.kernel.unwrap();
                assert_eq!(split(0).network_server.as_nanos(), 11);
                assert_eq!(split(1).network_server.as_nanos(), 28);
                assert_eq!(split(0).user_round_trip, split(1).user_round_trip);
                assert!(responses[2].deferred);
                let mut samples = Vec::new();
                pool.get_state_mut(0).unwrap().set_tx_timestamp(3, true, sw(100), &mut samples);
                assert_eq!(samples[0].latency.as_nanos(), 36);
                assert_eq!(responses[3].breakdown.miss, Some(crate::stats::SplitMiss::TxAndRx));
            }
            let kinds: Vec<_> = responses
                .iter()
                .map(|r| (r.id, r.bytes_consumed, r.error.map(|kind| pool.error_kind(0, kind))))
                .collect();
            assert_eq!(
                kinds,
                [
                    (1, if datagram { 8 } else { 12 }, None),
                    (2, 17, Some("WRONGTYPE")),
                    (3, 8, None),
                    (4, 11, Some("OOM")),
                    (5, 17, Some("WRONGTYPE")),
                ]
            );
            // A kind is numbered once per connection
            assert_eq!(responses[1].error, responses[4].error);
        }
    }

    #[test]
    fn error_kinds_are_bounded_and_cut() {
        let mut replies = ErrorReplies::default();
        let report = |replies: &mut ErrorReplies, kind: &str| {
            replies.report(0, 0, &ErrorReply::new(kind, kind)).unwrap()
        };
        let ids: Vec<_> = (0..MAX_ERROR_KINDS + 2)
            .map(|n| report(&mut replies, &format!("E{n}")))
            .collect();
        assert_eq!(replies.kind(ids[0]), "E0");
        assert_eq!(replies.kind(ids[MAX_ERROR_KINDS - 1]), format!("E{}", MAX_ERROR_KINDS - 1));
        assert_eq!(ids[MAX_ERROR_KINDS], ErrorKindId::OTHER);
        assert_eq!(ids[MAX_ERROR_KINDS + 1], ErrorKindId::OTHER);
        assert_eq!(replies.kind(ErrorKindId::OTHER), OTHER_ERROR_KIND);
        assert_eq!(report(&mut replies, "E3"), ids[3]);
        assert_eq!(replies.kinds.len(), MAX_ERROR_KINDS);

        // A long kind is cut at a character boundary
        let mut replies = ErrorReplies::default();
        let long = format!("{}é{}", "x".repeat(MAX_ERROR_KIND_LEN - 1), "y".repeat(10));
        let id = report(&mut replies, &long);
        assert_eq!(replies.kind(id), "x".repeat(MAX_ERROR_KIND_LEN - 1));
        assert_eq!(report(&mut replies, &long), id);
    }

    #[test]
    fn abort_on_error_fails_without_completing_the_request() {
        for datagram in [false, true] {
            let (factory, mut pool) = fake_pool(datagram, 4);
            pool.set_on_error(0, OnError::Abort);
            pool.send(0, &[0], 1, false).unwrap();
            pool.send(0, &[0], 2, false).unwrap();
            let data = [frame(1, 8), error_frame(2, "MOVED")].concat();
            factory.0.lock().unwrap().responses.push_back(Ok(data));
            let error = pool.recv_responses(0, parse_error_frame).unwrap_err();
            assert!(matches!(error, crate::Error::Protocol(_)), "{error}");
            assert_eq!(
                error.to_string(),
                "Protocol error: Traffic group 0, connection 0: error reply MOVED \
                 (on_error = \"abort\"): test error"
            );
            assert!(pool.get_state(0).unwrap().requests.get(&2).is_some());

            // Counted, the default, the reply completes its request
            let (factory, mut pool) = fake_pool(datagram, 4);
            pool.send(0, &[0], 2, false).unwrap();
            factory.0.lock().unwrap().responses.push_back(Ok(error_frame(2, "MOVED")));
            assert_eq!(pool.recv_responses(0, parse_error_frame).unwrap().len(), 1);
        }
    }

    /// Records the latencies a policy is told about
    struct FeedbackPolicy(std::sync::Arc<std::sync::Mutex<Vec<Duration>>>);

    impl Policy for FeedbackPolicy {
        fn next_send_time(&mut self, _: u64) -> Option<u64> {
            None
        }
        fn on_response(&mut self, latency: Duration) {
            self.0.lock().unwrap().push(latency);
        }
        fn on_request_sent(&mut self, _: u64) {}
        fn reset(&mut self) {}
        fn name(&self) -> &'static str {
            "Feedback"
        }
    }

    #[test]
    fn reused_completion_batch_is_replaced_on_each_read() {
        for datagram in [false, true] {
            let (factory, mut pool) = fake_pool(datagram, 4);
            let feedback = std::sync::Arc::<std::sync::Mutex<Vec<Duration>>>::default();
            pool.get_state_mut(0).unwrap().policy = Box::new(FeedbackPolicy(feedback.clone()));
            pool.set_on_error(0, OnError::Abort);
            for id in 1..=4 {
                pool.send(0, &[0], id, false).unwrap();
            }
            let mut batch = ReadBatch::new();
            batch.extra.reserve(4);
            let storage = batch.extra.as_ptr();
            factory
                .0
                .lock()
                .unwrap()
                .responses
                .push_back(Ok([frame(1, 8), frame(2, 8)].concat()));
            pool.recv_responses_with_buffer(0, None, false, &mut batch, parse_error_frame)
                .unwrap();
            assert_eq!(batch.iter().map(|r| r.id).collect::<Vec<_>>(), [1, 2]);
            assert_eq!(batch.extra.as_ptr(), storage);
            pool.recv_responses_with_buffer(0, None, false, &mut batch, parse_error_frame)
                .unwrap();
            assert!(batch.is_empty()); // WouldBlock after a coalesced read
            assert_eq!(batch.extra.as_ptr(), storage);

            let data = [frame(3, 8), error_frame(4, "ERR")].concat();
            factory.0.lock().unwrap().responses.push_back(Ok(data));
            assert!(pool
                .recv_responses_with_buffer(0, None, false, &mut batch, parse_error_frame)
                .is_err());
            assert!(batch.is_empty());
            assert_eq!(feedback.lock().unwrap().len(), 2);
            assert!(pool.recv_responses(0, parse_error_frame).unwrap().is_empty());
        }
    }

    #[test]
    fn error_replies_give_the_policy_no_latency_feedback() {
        let (factory, mut pool) = fake_pool(false, 4);
        let feedback = std::sync::Arc::<std::sync::Mutex<Vec<Duration>>>::default();
        pool.get_state_mut(0).unwrap().policy = Box::new(FeedbackPolicy(feedback.clone()));
        for id in 1..=3 {
            pool.send(0, &[0], id, false).unwrap();
        }
        let data = [frame(1, 8), error_frame(2, "ERR"), frame(3, 8)].concat();
        factory.0.lock().unwrap().responses.push_back(Ok(data));
        assert_eq!(pool.recv_responses(0, parse_error_frame).unwrap().len(), 3);
        assert_eq!(feedback.lock().unwrap().len(), 2);
    }

    #[test]
    fn datagrams_are_parsed_one_at_a_time() {
        let (factory, mut pool) = fake_pool(true, 4);
        assert!(pool.is_datagram());
        for id in 1..=3 {
            pool.send(0, &[0], id, false).unwrap();
        }
        let io = factory.0.clone();

        // Fragments are absorbed; their bytes count with the response they precede
        io.lock()
            .unwrap()
            .responses
            .extend([Ok(b"Fab1".to_vec()), Ok(b"Fab2".to_vec())]);
        assert!(pool.recv_responses(0, parse_datagram).unwrap().is_empty());
        assert!(pool.recv_responses(0, parse_datagram).unwrap().is_empty());
        assert!(pool.get_state(0).unwrap().buffered().is_empty());
        io.lock().unwrap().responses.push_back(Ok(frame(1, 8)));
        let responses = pool.recv_responses(0, parse_datagram).unwrap();
        assert_eq!(
            responses.iter().map(|r| (r.id, r.bytes_consumed)).collect::<Vec<_>>(),
            vec![(1, 16)]
        );

        // One datagram may hold several frames, and a fragment after them
        let data = [frame(2, 8), frame(3, 12), b"Fxyz".to_vec()].concat();
        io.lock().unwrap().responses.push_back(Ok(data));
        let responses = pool.recv_responses(0, parse_datagram).unwrap();
        assert_eq!(
            responses.iter().map(|r| (r.id, r.bytes_consumed)).collect::<Vec<_>>(),
            vec![(2, 8), (3, 12)]
        );
        assert_eq!(pool.get_state(0).unwrap().pending_count(), 0);

        // A datagram is never joined with the next: a partial frame is an error
        pool.send(0, &[0], 4, false).unwrap();
        io.lock().unwrap().responses.push_back(Ok(frame(4, 16)[..10].to_vec()));
        let error = pool.recv_responses(0, parse_datagram).unwrap_err();
        assert!(error.to_string().contains("10 bytes of a 10-byte datagram unparsed"), "{error}");
        assert!(pool.get_state(0).unwrap().buffered().is_empty());
        assert_eq!(pool.get_state(0).unwrap().pending_count(), 1);

        // A duplicate datagram for a completed request is dropped, not an error
        io.lock().unwrap().responses.push_back(Ok(frame(3, 12)));
        assert!(pool.recv_responses(0, parse_datagram).unwrap().is_empty());
        assert_eq!(pool.take_late_responses(0), 0);
    }

    #[test]
    fn stream_pool_keeps_joining_reads() {
        let (factory, mut pool) = fake_pool(false, 1);
        assert!(!pool.is_datagram());
        pool.send(0, &[0], 1, false).unwrap();
        let data = frame(1, 16);
        factory.0.lock().unwrap().responses.push_back(Ok(data[..10].to_vec()));
        assert!(pool.recv_responses(0, parse_frame).unwrap().is_empty());
        factory.0.lock().unwrap().responses.push_back(Ok(data[10..].to_vec()));
        assert_eq!(pool.recv_responses(0, parse_frame).unwrap()[0].id, 1);
        // Unknown IDs and fragments stay errors on a byte stream
        factory.0.lock().unwrap().responses.push_back(Ok(frame(9, 8)));
        assert!(pool.recv_responses(0, parse_frame).is_err());
    }

    #[test]
    fn timed_out_request_frees_its_slot_and_its_late_response_is_dropped() {
        for datagram in [true, false] {
            let (factory, mut pool) = fake_pool(datagram, 2);
            let timeout = Duration::from_millis(10);
            pool.snapshot_window_start();
            pool.set_request_timeout(0, Some(timeout));
            let sent_ns = factory.0.lock().unwrap().timestamp.clock_ns();
            assert_eq!(pool.next_request_deadline(), None);
            pool.send(0, &[0], 1, false).unwrap();
            pool.send(0, &[0], 2, true).unwrap();
            assert!(!pool.get_state(0).unwrap().can_send());
            let deadline = sent_ns + 10_000_000;
            assert_eq!(pool.next_request_deadline(), Some(deadline));

            let mut expired = Vec::new();
            pool.expire_requests_at(deadline - 1, |c, g, n, m| expired.push((c, g, n, m)));
            assert!(expired.is_empty());
            pool.expire_requests_at(deadline, |c, g, n, m| expired.push((c, g, n, m)));
            // Both expired, one of them a measurement request
            assert_eq!(expired, vec![(0, 0, 2, 1)]);
            let state = pool.get_state(0).unwrap();
            assert_eq!(state.pending_count(), 0);
            assert!(state.can_send());
            assert!(state.tx_pending_queue.is_empty());
            assert_eq!(pool.next_request_deadline(), None);

            // Both successes are dropped. Only the measured one counts as late.
            let io = factory.0.clone();
            io.lock().unwrap().responses.push_back(Ok([frame(2, 8), frame(1, 8)].concat()));
            assert!(pool.recv_responses(0, parse_frame).unwrap().is_empty());
            assert_eq!(pool.get_state(0).unwrap().dropped_successes, 2);
            assert_eq!(pool.take_late_responses(0), 1);
            assert_eq!(pool.take_late_responses(0), 0);
            // A second copy is no longer recognised: dropped on datagrams only
            io.lock().unwrap().responses.push_back(Ok(frame(1, 8)));
            assert_eq!(pool.recv_responses(0, parse_frame).is_ok(), datagram);
            assert_eq!(pool.get_state(0).unwrap().dropped_successes, 2 + u64::from(datagram));
            pool.snapshot_window_end();
            assert_eq!(pool.connection_reports()[0].window_requests_completed, Some(0));
        }
    }

    #[test]
    fn completed_requests_do_not_time_out() {
        let (factory, mut pool) = fake_pool(true, 4);
        pool.set_request_timeout(0, Some(Duration::from_millis(10)));
        let sent_ns = factory.0.lock().unwrap().timestamp.clock_ns();
        for id in 1..=3 {
            pool.send(0, &[0], id, false).unwrap();
        }
        factory.0.lock().unwrap().responses.push_back(Ok(frame(2, 8)));
        assert_eq!(pool.recv_responses(0, parse_frame).unwrap().len(), 1);
        let mut expired = Vec::new();
        pool.expire_requests_at(sent_ns + 20_000_000, |c, g, n, m| expired.push((c, g, n, m)));
        assert_eq!(expired, vec![(0, 0, 2, 2)]);
        // Request 2 completed before its deadline and is not remembered
        let state = pool.get_state(0).unwrap();
        assert_eq!(state.timed_out_order, VecDeque::from([1, 3]));
        assert!(state.deadlines.is_empty());

        // Other groups and connections without a timeout never expire
        let (_, mut pool) = fake_pool(true, 4);
        pool.set_request_timeout(1, Some(Duration::from_millis(10)));
        pool.send(0, &[0], 1, false).unwrap();
        assert_eq!(pool.next_request_deadline(), None);
        pool.expire_requests_at(u64::MAX, |_, _, _, _| panic!("no timeout"));
        assert_eq!(pool.get_state(0).unwrap().pending_count(), 1);
    }

    #[test]
    fn timed_out_ids_are_forgotten_oldest_first() {
        let mut state = state();
        for id in 0..TIMED_OUT_MEMORY as u64 + 2 {
            state.remember_timed_out(id, false);
        }
        assert_eq!(state.timed_out_ids.len(), TIMED_OUT_MEMORY);
        assert!(!state.timed_out_ids.contains_key(&1));
        assert!(state.timed_out_ids.contains_key(&2));
    }

    #[test]
    fn test_wrapping_le() {
        // Normal cases
        assert!(wrapping_le(0, 0));
        assert!(wrapping_le(0, 1));
        assert!(wrapping_le(100, 200));
        assert!(!wrapping_le(200, 100));

        // Near max value
        assert!(wrapping_le(u32::MAX - 1, u32::MAX));
        assert!(wrapping_le(u32::MAX, u32::MAX));
        assert!(!wrapping_le(u32::MAX, u32::MAX - 1));

        // Wrap-around cases (critical for byte/packet counter overflow)
        // After wrapping: 0xFFFFFFFF -> 0x00000000 -> 0x00000001
        assert!(wrapping_le(u32::MAX, 0)); // MAX is "before" 0 after wrap
        assert!(wrapping_le(u32::MAX, 1)); // MAX is "before" 1 after wrap
        assert!(wrapping_le(u32::MAX - 10, 5)); // Near-MAX is "before" small values after wrap

        // Realistic scenario: tx_end wraps around, kernel reports wrapped offset
        let tx_end = u32::MAX - 100; // Request sent just before wrap
        let offset = 50u32; // Kernel reports offset after wrap
        assert!(wrapping_le(tx_end, offset)); // Should match

        // Large gap within valid range (< 2^31)
        assert!(wrapping_le(0, i32::MAX as u32));
        assert!(wrapping_le(1000, 1000 + (i32::MAX as u32 - 1)));
    }

    #[test]
    fn connection_state_bounds_initial_pending_preallocation() {
        let state = ConnectionState::<u64>::new(
            0,
            "127.0.0.1:1".parse().unwrap(),
            65_536,
            Box::new(crate::scheduler::ClosedLoopPolicy),
            0,
        );
        assert_eq!(state.max_pending(), 65_536);
        let Requests::Pipelined { awaiting: map, .. } = state.requests else {
            panic!("expected keyed pipeline")
        };
        assert!(map.capacity() <= 128);
        assert_eq!(state.tx_pending_queue.capacity(), 0);
    }

    #[test]
    fn preload_caps_pool_scheduling_and_queueing_at_one_pending() {
        struct PreloadProtocol;

        impl Protocol for PreloadProtocol {
            type RequestId = u64;

            fn next_request(&mut self, _: usize) -> xylem_common::Request<u64> {
                xylem_common::Request::measurement(0u64.to_le_bytes().to_vec(), 0)
            }

            fn parse_response<'a>(
                &mut self,
                _: usize,
                _: &'a [u8],
            ) -> anyhow::Result<Parsed<'a, u64>> {
                Ok(Parsed::Incomplete)
            }

            fn preload_pending(&self, _: usize) -> bool {
                true
            }

            fn name(&self) -> &'static str {
                "Preload"
            }

            fn reset(&mut self) {}
        }

        let factory = test_support::FakeFactory::default();
        let mut pool = ConnectionPool::<_, u64>::new(
            &factory,
            "127.0.0.1:1".parse().unwrap(),
            1,
            1024,
            Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop()),
            0,
        )
        .unwrap();
        let protocol = PreloadProtocol;

        pool.set_preloading(true);
        assert_eq!(pool.pick_connection_at(0), Some(0));

        // First request succeeds during preload; second is rejected by both
        // try_schedule_connection and queue_request despite max_pending = 1024.
        pool.queue_request(0, &0u64.to_le_bytes(), 0, true, None).unwrap();
        assert_eq!(pool.get_state(0).unwrap().pending_count(), 1);
        assert!(pool.get_state(0).unwrap().can_send());
        assert!(!pool.try_schedule_connection(0, &protocol));
        assert!(pool.queue_request(0, &1u64.to_le_bytes(), 1, true, None).is_err());

        // Ending preload restores the full max_pending_requests capacity.
        pool.set_preloading(false);
        assert!(pool.try_schedule_connection(0, &protocol));
        assert_eq!(pool.pick_connection_at(0), Some(0));
        pool.queue_request(0, &1u64.to_le_bytes(), 1, false, None).unwrap();
        pool.queue_request(0, &2u64.to_le_bytes(), 2, false, None).unwrap();
        assert_eq!(pool.get_state(0).unwrap().pending_count(), 3);
        assert!(pool.try_schedule_connection(0, &protocol));
    }
}

/// Deterministic transport shared by execution tests; no sockets or timing waits.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// How `FakeGroup::start_reconnect` / `finish_reconnect` behave in tests
    #[derive(Debug, Clone, Copy, Default)]
    pub enum ReconnectMode {
        /// `start_reconnect` returns `Ok(true)` immediately
        #[default]
        Immediate,
        /// `start_reconnect` returns `Ok(false)`; `poll` reports connecting
        /// connections when `connecting_ready` is true and `finish_reconnect`
        /// returns `Ok(true)`
        Async,
        /// `start_reconnect` returns `Ok(false)` and `finish_reconnect` always
        /// returns `Ok(false)` (simulating a hung SYN)
        HangAsync,
        /// `start_reconnect` immediately returns this error
        FailStart(fn() -> xylem_transport::Error),
        /// `start_reconnect` returns `Ok(false)`, then `finish_reconnect`
        /// returns this error once `connecting_ready` is true
        FailFinish(fn() -> xylem_transport::Error),
    }

    pub struct FakeIo {
        pub responses: VecDeque<xylem_transport::Result<Vec<u8>>>,
        pub sent: Vec<Vec<u8>>,
        /// The connection of each of `sent`
        pub sent_on: Vec<usize>,
        pub fail_send: bool,
        pub fail_send_at: Option<usize>,
        /// Sends on this connection fail with this error
        pub send_error: Option<(usize, fn() -> xylem_transport::Error)>,
        pub timeouts: Vec<Duration>,
        /// When each poll of `timeouts` was made (`timing::time_ns`)
        pub poll_times: Vec<u64>,
        pub tx_polls: usize,
        pub tx_polled_at: Option<Timestamp>,
        pub closed: bool,
        pub closed_conns: Vec<usize>,
        pub timestamp: Timestamp,
        pub response_connection_id: usize,
        pub response_ids: Vec<usize>,
        pub tx_timestamps: Vec<xylem_transport::TxTimestampInfo>,
        /// Report EOF once `responses` is empty
        pub eof: bool,
        /// Stamp sends and receives with the current time instead of `timestamp`
        pub live_timestamps: bool,
        /// Answer every request: each send's bytes come back as a response
        pub echo: bool,
        /// Report a datagram group; read when the pool is built
        pub datagram: bool,
        pub spins_in_poll: bool,
        pub user_stream: bool,
        /// The number of sends made when each `flush` was called
        pub flushes: Vec<usize>,
        /// Most bytes each `try_send` takes; `None` takes all
        pub accept_limit: Option<usize>,
        /// Bytes `try_send` takes in all, like a socket the peer stopped
        /// reading; `None` takes all
        pub capacity: Option<usize>,
        /// Connections with write interest: `poll` reports them, and
        /// `try_send` takes bytes on them, only while `writable` is set
        pub write_interest: Vec<usize>,
        pub clear_interest_error: Option<fn() -> xylem_transport::Error>,
        pub writable: bool,
        /// `add_connection` fails with this, as a transport fails to set a
        /// socket up
        pub connect_error: Option<fn() -> xylem_transport::Error>,
        /// Connections that connect before `connect_error` applies
        pub connect_error_after: usize,
        /// How long a connect takes, on the test's clock. Those of one call of
        /// `add_connections` are under way at once.
        pub connect_time: Duration,
        /// `poll_tx_timestamps` fails with this, as reading an error queue can
        pub tx_error: Option<fn() -> xylem_transport::Error>,
        /// Reconnect behavior for tests
        pub reconnect_mode: ReconnectMode,
        /// Connections currently mid-async-reconnect
        pub connecting: Vec<usize>,
        /// Whether `poll` reports `connecting` connections as ready
        pub connecting_ready: bool,
        /// Log of `start_reconnect` calls
        pub reconnect_started: Vec<usize>,
        /// Log of successful `finish_reconnect` calls
        pub reconnect_finished: Vec<usize>,
        /// Log of `close_after_peer` calls
        pub closed_after_peer: Vec<usize>,
        /// Log of `pause_io` calls
        pub paused_io: Vec<usize>,
        /// Log of `poll_tx_timestamps_for` calls
        pub tx_polls_for: Vec<usize>,
        /// Optional transport diagnostics returned by `transport_info`
        pub transport_info: HashMap<usize, xylem_transport::ConnectionTransportInfo>,
        /// What `readable_bytes` returns for each connection
        pub readable: HashMap<usize, usize>,
        /// Log of `transport_info` queries
        pub transport_info_queries: Vec<usize>,
        /// Report ntcp counters (their defaults) at the window's edges
        pub ntcp: bool,
        pub drive_maxima: xylem_transport::DriveMaxima,
        /// Report RDMA counters: at the n-th read, 3n joined and 5n refused
        /// writes, and 7n and 11n ends without a confirmation
        pub rdma: bool,
        /// Reads of the RDMA counters
        pub rdma_reads: u64,
        /// Publish this NIC port's TX counter: the sends made so far
        pub nic_tx_port: Option<u16>,
        /// How long each `nic_tx_packets` read takes
        pub nic_tx_delay: Duration,
        /// Log of `settle` calls: the responses queued but not yet received
        pub settled: Vec<usize>,
        /// Log of `nic_tx_packets` reads
        pub nic_tx_reads: Vec<NicTxRead>,
        /// Report NIC receive drops counted over this scope, as the
        /// function makes them of the fake at each read
        pub nic_rx_drops: Option<(String, RxDrops)>,
        /// Log of `nic_rx_drops` reads
        pub nic_rx_reads: Vec<NicTxRead>,
        /// What `local_addr` (with the connection's ID added to its port),
        /// `peer_addr` and `endpoint` report
        pub local_addr: Option<SocketAddr>,
        pub peer_addr: Option<SocketAddr>,
        pub endpoint: Option<String>,
        /// Calls of `log_counters`
        pub counters_logged: usize,
    }

    /// The NIC receive drops of the fake at a read; `None` if it failed
    pub type RxDrops = fn(&FakeIo) -> Option<xylem_transport::NicRxDrops>;

    /// What the fake looked like at a `nic_tx_packets` or `nic_rx_drops` read
    #[derive(Debug, Clone, Copy)]
    pub struct NicTxRead {
        /// When the read started and ended (`timing::time_ns`)
        pub started_ns: u64,
        pub ended_ns: u64,
        pub sent: usize,
        /// Responses queued but not yet received
        pub responses: usize,
        pub tx_polls: usize,
        /// Calls of `settle` so far
        pub settled: usize,
    }

    impl Default for FakeIo {
        fn default() -> Self {
            Self {
                responses: VecDeque::new(),
                sent: Vec::new(),
                sent_on: Vec::new(),
                fail_send: false,
                fail_send_at: None,
                send_error: None,
                timeouts: Vec::new(),
                poll_times: Vec::new(),
                tx_polls: 0,
                tx_polled_at: None,
                closed: false,
                closed_conns: Vec::new(),
                timestamp: Timestamp::now(),
                response_connection_id: 0,
                response_ids: Vec::new(),
                tx_timestamps: Vec::new(),
                eof: false,
                live_timestamps: false,
                echo: false,
                datagram: false,
                spins_in_poll: false,
                user_stream: false,
                flushes: Vec::new(),
                accept_limit: None,
                capacity: None,
                write_interest: Vec::new(),
                clear_interest_error: None,
                writable: false,
                connect_error: None,
                connect_error_after: 0,
                connect_time: Duration::ZERO,
                tx_error: None,
                reconnect_mode: ReconnectMode::Immediate,
                connecting: Vec::new(),
                connecting_ready: false,
                reconnect_started: Vec::new(),
                reconnect_finished: Vec::new(),
                closed_after_peer: Vec::new(),
                paused_io: Vec::new(),
                tx_polls_for: Vec::new(),
                transport_info: HashMap::new(),
                readable: HashMap::new(),
                transport_info_queries: Vec::new(),
                ntcp: false,
                drive_maxima: Default::default(),
                rdma: false,
                rdma_reads: 0,
                nic_tx_port: None,
                nic_tx_delay: Duration::ZERO,
                settled: Vec::new(),
                nic_tx_reads: Vec::new(),
                nic_rx_drops: None,
                nic_rx_reads: Vec::new(),
                local_addr: None,
                peer_addr: None,
                endpoint: None,
                counters_logged: 0,
            }
        }
    }

    impl FakeIo {
        fn now(&self) -> Timestamp {
            if self.live_timestamps {
                Timestamp::now()
            } else {
                self.timestamp
            }
        }
    }

    #[derive(Default)]
    pub struct FakeFactory(pub Arc<Mutex<FakeIo>>);

    pub struct FakeGroup {
        io: Arc<Mutex<FakeIo>>,
        connections: usize,
        pub(super) timestamp_at: fn(Timestamp, u64) -> Timestamp,
    }

    impl FakeGroup {
        fn check(&self, id: usize) -> xylem_transport::Result<()> {
            if id < self.connections {
                Ok(())
            } else {
                Err(xylem_transport::Error::Connection("Connection not found".into()))
            }
        }
    }

    impl ConnectionGroup for FakeGroup {
        fn user_timestamped_stream(&self) -> bool {
            self.io.lock().unwrap().user_stream
        }

        fn add_connection(&mut self, _: &SocketAddr) -> xylem_transport::Result<usize> {
            let io = self.io.lock().unwrap();
            if let Some(error) =
                io.connect_error.filter(|_| self.connections >= io.connect_error_after)
            {
                return Err(error());
            }
            crate::timing::test_clock::advance(io.connect_time);
            drop(io);
            let id = self.connections;
            self.connections += 1;
            Ok(id)
        }

        fn add_connections(
            &mut self,
            targets: &[SocketAddr],
            starting: &mut dyn FnMut(usize),
        ) -> std::result::Result<Vec<usize>, (usize, xylem_transport::Error)> {
            let connect_time = std::mem::take(&mut self.io.lock().unwrap().connect_time);
            let connect = |(index, target)| {
                starting(index);
                self.add_connection(target).map_err(|error| (index, error))
            };
            let ids = targets.iter().enumerate().map(connect).collect();
            crate::timing::test_clock::advance(connect_time);
            ids
        }

        fn send(
            &mut self,
            conn_id: usize,
            data: &[u8],
        ) -> xylem_transport::Result<xylem_transport::SendReceipt> {
            self.check(conn_id)?;
            let mut io = self.io.lock().unwrap();
            if io.fail_send || io.fail_send_at == Some(io.sent.len()) {
                return Err(xylem_transport::Error::Io(std::io::Error::other("send failed")));
            }
            if let Some((_, error)) = io.send_error.filter(|&(id, _)| id == conn_id) {
                return Err(error());
            }
            io.sent.push(data.to_vec());
            io.sent_on.push(conn_id);
            if io.echo {
                io.responses.push_back(Ok(data.to_vec()));
            }
            let end = io.sent.len() as u32;
            Ok(xylem_transport::SendReceipt {
                timestamp: io.now(),
                tx: (!io.user_stream).then_some(TxRange { start: end - 1, end }),
            })
        }

        fn try_send(
            &mut self,
            conn_id: usize,
            data: &[u8],
        ) -> xylem_transport::Result<SendProgress> {
            let mut io = self.io.lock().unwrap();
            // A connection waiting to become writable takes nothing until it is
            let blocked = io.write_interest.contains(&conn_id) && !io.writable;
            let limit = if blocked { Some(0) } else { io.accept_limit };
            let limit = match (limit, io.capacity) {
                (Some(limit), Some(capacity)) => Some(limit.min(capacity)),
                (limit, capacity) => limit.or(capacity),
            };
            let accepted = limit.map_or(data.len(), |limit| limit.min(data.len()));
            if let Some(capacity) = &mut io.capacity {
                *capacity -= accepted;
            }
            drop(io);
            if accepted == 0 && !data.is_empty() {
                self.check(conn_id)?;
                let timestamp = self.io.lock().unwrap().now();
                let receipt = xylem_transport::SendReceipt { timestamp, tx: None };
                return Ok(SendProgress { accepted, receipt });
            }
            let receipt = self.send(conn_id, &data[..accepted])?;
            Ok(SendProgress { accepted, receipt })
        }

        fn set_write_interest(
            &mut self,
            conn_id: usize,
            interested: bool,
        ) -> xylem_transport::Result<()> {
            self.check(conn_id)?;
            let mut io = self.io.lock().unwrap();
            if !interested {
                if let Some(error) = io.clear_interest_error.take() {
                    return Err(error());
                }
            }
            io.write_interest.retain(|&id| id != conn_id);
            if interested {
                io.write_interest.push(conn_id);
            }
            Ok(())
        }

        fn recv(&mut self, conn_id: usize, buf: &mut [u8]) -> xylem_transport::Result<RecvOutcome> {
            self.recv_at(conn_id, buf, None)
        }

        // An empty queued response stands for "no data right now"
        fn recv_at(
            &mut self,
            conn_id: usize,
            buf: &mut [u8],
            ready_at: Option<&Timestamp>,
        ) -> xylem_transport::Result<RecvOutcome> {
            self.check(conn_id)?;
            let mut io = self.io.lock().unwrap();
            if io.eof && io.responses.is_empty() {
                return Ok(RecvOutcome::Eof);
            }
            let data = io.responses.pop_front().unwrap_or_else(|| Ok(Vec::new()))?;
            if data.is_empty() {
                return Ok(RecvOutcome::WouldBlock);
            }
            buf[..data.len()].copy_from_slice(&data);
            let timestamp = if io.live_timestamps {
                ready_at.copied().unwrap_or_else(Timestamp::now)
            } else {
                io.timestamp
            };
            Ok(RecvOutcome::Data { len: data.len(), timestamp })
        }

        fn recv_timestamp_at(&mut self, read: Timestamp, offset: u64) -> Timestamp {
            (self.timestamp_at)(read, offset)
        }

        fn is_datagram(&self) -> bool {
            self.io.lock().unwrap().datagram
        }

        fn spins_in_poll(&self) -> bool {
            self.io.lock().unwrap().spins_in_poll
        }

        fn flush(&mut self) -> xylem_transport::Result<()> {
            let mut io = self.io.lock().unwrap();
            let sends = io.sent.len();
            io.flushes.push(sends);
            Ok(())
        }

        fn poll(
            &mut self,
            timeout: Duration,
            ready: &mut Vec<usize>,
        ) -> xylem_transport::Result<()> {
            let mut io = self.io.lock().unwrap();
            io.timeouts.push(timeout);
            io.poll_times.push(crate::timing::time_ns());
            ready.clear();
            if !io.response_ids.is_empty() {
                ready.append(&mut io.response_ids);
            } else if !io.responses.is_empty() {
                ready.push(io.response_connection_id);
            }
            if io.writable {
                let writable: Vec<usize> =
                    io.write_interest.iter().copied().filter(|id| !ready.contains(id)).collect();
                ready.extend(writable);
            }
            if io.connecting_ready {
                let connecting: Vec<usize> =
                    io.connecting.iter().copied().filter(|id| !ready.contains(id)).collect();
                ready.extend(connecting);
            }
            // On a test's clock, a poll that finds nothing waits its timeout
            if ready.is_empty() {
                crate::timing::test_clock::advance(timeout);
            }
            Ok(())
        }

        fn poll_tx_timestamps(
            &mut self,
            out: &mut Vec<xylem_transport::TxTimestampInfo>,
        ) -> xylem_transport::Result<()> {
            let mut io = self.io.lock().unwrap();
            io.tx_polled_at = io.live_timestamps.then(Timestamp::now);
            io.tx_polls += 1;
            out.clear();
            if let Some(error) = io.tx_error {
                return Err(error());
            }
            out.append(&mut io.tx_timestamps);
            Ok(())
        }

        fn poll_tx_timestamps_for(
            &mut self,
            conn_id: usize,
            out: &mut Vec<xylem_transport::TxTimestampInfo>,
        ) -> xylem_transport::Result<()> {
            let mut io = self.io.lock().unwrap();
            io.tx_polls_for.push(conn_id);
            out.clear();
            if let Some(error) = io.tx_error {
                return Err(error());
            }
            let mut rest = Vec::new();
            for ts in io.tx_timestamps.drain(..) {
                if ts.conn_id == conn_id {
                    out.push(ts);
                } else {
                    rest.push(ts);
                }
            }
            io.tx_timestamps = rest;
            Ok(())
        }

        fn start_reconnect(
            &mut self,
            conn_id: usize,
            _target: &SocketAddr,
        ) -> xylem_transport::Result<bool> {
            self.check(conn_id)?;
            let mut io = self.io.lock().unwrap();
            io.reconnect_started.push(conn_id);
            io.connecting.retain(|&id| id != conn_id);
            match io.reconnect_mode {
                ReconnectMode::Immediate => Ok(true),
                ReconnectMode::Async | ReconnectMode::HangAsync | ReconnectMode::FailFinish(_) => {
                    io.connecting.push(conn_id);
                    Ok(false)
                }
                ReconnectMode::FailStart(err) => Err(err()),
            }
        }

        fn finish_reconnect(&mut self, conn_id: usize) -> xylem_transport::Result<bool> {
            self.check(conn_id)?;
            let mut io = self.io.lock().unwrap();
            if !io.connecting.contains(&conn_id) {
                return Ok(true);
            }
            match io.reconnect_mode {
                ReconnectMode::HangAsync => Ok(false),
                ReconnectMode::FailFinish(err) => {
                    if !io.connecting_ready {
                        return Ok(false);
                    }
                    io.connecting.retain(|&id| id != conn_id);
                    Err(err())
                }
                _ => {
                    if !io.connecting_ready {
                        return Ok(false);
                    }
                    io.connecting.retain(|&id| id != conn_id);
                    io.reconnect_finished.push(conn_id);
                    Ok(true)
                }
            }
        }

        fn close_after_peer(&mut self, conn_id: usize) -> xylem_transport::Result<()> {
            self.io.lock().unwrap().closed_after_peer.push(conn_id);
            self.close(conn_id)
        }

        fn pause_io(&mut self, conn_id: usize) -> xylem_transport::Result<()> {
            self.check(conn_id)?;
            self.io.lock().unwrap().paused_io.push(conn_id);
            Ok(())
        }

        fn transport_info(
            &self,
            conn_id: usize,
        ) -> Option<xylem_transport::ConnectionTransportInfo> {
            let mut io = self.io.lock().unwrap();
            io.transport_info_queries.push(conn_id);
            io.transport_info.get(&conn_id).copied()
        }

        fn readable_bytes(&self, conn_id: usize) -> Option<usize> {
            self.io.lock().unwrap().readable.get(&conn_id).copied()
        }

        fn open_ntcp_window(&mut self, start_ns: u64) {
            self.io.lock().unwrap().drive_maxima.open(start_ns);
        }

        fn ntcp_counters(&self) -> Option<xylem_transport::NtcpCounters> {
            let FakeIo { ntcp, drive_maxima, .. } = *self.io.lock().unwrap();
            ntcp.then(|| xylem_transport::NtcpCounters { drive_maxima, ..Default::default() })
        }

        fn rdma_counters(&self) -> Option<xylem_transport::RdmaCounters> {
            let mut io = self.io.lock().unwrap();
            io.rdma_reads += 1;
            io.rdma.then_some(xylem_transport::RdmaCounters {
                slots: 512,
                peer_slots: 64,
                max_message: 4096,
                peer_max_message: 2048,
                wait_limit: 1024,
                joined_writes: 3 * io.rdma_reads,
                refused_writes: 5 * io.rdma_reads,
                ended_data_unconfirmed: 7 * io.rdma_reads,
                ended_control_unconfirmed: 11 * io.rdma_reads,
            })
        }

        fn local_addr(&self, conn_id: usize) -> Option<SocketAddr> {
            self.check(conn_id).ok()?;
            let addr = self.io.lock().unwrap().local_addr?;
            Some(SocketAddr::new(addr.ip(), addr.port() + conn_id as u16))
        }

        fn settle(&mut self) -> xylem_transport::Result<()> {
            let mut io = self.io.lock().unwrap();
            let responses = io.responses.len();
            io.settled.push(responses);
            Ok(())
        }

        fn log_counters(&self) {
            self.io.lock().unwrap().counters_logged += 1;
        }

        fn peer_addr(&self, conn_id: usize) -> Option<SocketAddr> {
            self.check(conn_id).ok()?;
            self.io.lock().unwrap().peer_addr
        }

        fn endpoint(&self) -> Option<String> {
            self.io.lock().unwrap().endpoint.clone()
        }

        fn nic_tx_packets(&self) -> Option<(u16, Option<u64>)> {
            let mut io = self.io.lock().unwrap();
            let port = io.nic_tx_port?;
            let started_ns = crate::timing::time_ns();
            std::thread::sleep(io.nic_tx_delay);
            let read = NicTxRead {
                started_ns,
                ended_ns: crate::timing::time_ns(),
                sent: io.sent.len(),
                responses: io.responses.len(),
                tx_polls: io.tx_polls,
                settled: io.settled.len(),
            };
            io.nic_tx_reads.push(read);
            Some((port, Some(io.sent.len() as u64)))
        }

        fn nic_rx_drops(&self) -> Option<(String, Option<xylem_transport::NicRxDrops>)> {
            let mut io = self.io.lock().unwrap();
            let now_ns = crate::timing::time_ns();
            let read = NicTxRead {
                started_ns: now_ns,
                ended_ns: now_ns,
                sent: io.sent.len(),
                responses: io.responses.len(),
                tx_polls: io.tx_polls,
                settled: io.settled.len(),
            };
            let (scope, drops) = io.nic_rx_drops.clone()?;
            let reading = drops(&io);
            io.nic_rx_reads.push(read);
            Some((scope, reading))
        }

        fn len(&self) -> usize {
            self.connections
        }

        fn close(&mut self, conn_id: usize) -> xylem_transport::Result<()> {
            let mut io = self.io.lock().unwrap();
            io.closed = true;
            io.closed_conns.push(conn_id);
            io.connecting.retain(|&id| id != conn_id);
            Ok(())
        }

        fn close_all(&mut self) -> xylem_transport::Result<()> {
            self.close(0)
        }
    }

    impl TransportFactory for FakeFactory {
        type Group = FakeGroup;

        fn create_group(&self) -> xylem_transport::Result<Self::Group> {
            Ok(FakeGroup {
                io: self.0.clone(),
                connections: 0,
                timestamp_at: |read, _| read,
            })
        }
    }
}
