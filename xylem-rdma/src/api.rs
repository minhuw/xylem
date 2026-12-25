//! The plain types of the public interface

use std::fmt;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

/// Bytes of the header in front of every message
pub const HEADER_BYTES: u32 = 8;

/// A connection of one [`Context`](crate::Context)
///
/// `index` is below [`Config::max_connections`] and is used again by later
/// connections, so it suits as an index into a table of the caller's. The
/// generation differs each time: a call with the id of a connection that was
/// closed returns `Unknown` and never reaches the index's next connection.
/// An id means nothing to another context, which can't tell.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConnId {
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

impl ConnId {
    pub fn index(self) -> usize {
        self.index as usize
    }

    /// Counts the connections that had this index; wraps after 2^32 of them
    pub fn generation(self) -> u32 {
        self.generation
    }
}

/// A listener attached to a context
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ListenerId(pub(crate) u64);

/// Which RDMA device a context uses. It uses only one: a connection that
/// would need another fails (connecting) or is refused (listening).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Device {
    /// The host's only device; an error if it has several
    Only,
    /// By name, such as `mlx5_0`
    Named(String),
    /// The one with this local address
    WithAddress(IpAddr),
    /// The one that leads to this peer. Opening the context then waits until
    /// the address is resolved, at most [`Config::connect_timeout`].
    Toward(SocketAddr),
}

/// The settings of a context, valid for all its connections
///
/// Nothing is ever reduced: what the device or a limit can't provide makes
/// [`Context::open`](crate::Context::open) fail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub device: Device,
    /// DATA messages each connection can hold for its peer, at least 1
    pub slots: u16,
    /// Bytes of a receive buffer: the largest message a peer may send here,
    /// its 8-byte header included; at least 64
    pub max_message: u32,
    /// Bytes of a send buffer, header included; at least 64. `None`:
    /// `max_message`. Messages are as large as this and the peer's
    /// `max_message` allow.
    pub send_message: Option<u32>,
    /// DATA messages of one connection that can be on their way at once (not
    /// yet confirmed by the peer's device), at least 1. `None`: `slots`. Of
    /// the peer's slots no more than this can be used at once.
    pub send_queue: Option<u16>,
    /// Bytes of one connection that may wait here for a slot. With 0 a write
    /// takes only what goes out at once.
    ///
    /// They wait as messages, each in a send buffer, and a connection gets no
    /// more buffers for them than this many bytes fill. So fewer bytes may
    /// wait for a peer whose `max_message` is below `send_message`.
    pub wait_limit: u32,
    /// Most connections at once. A closed one counts until its close is
    /// complete, about `close_timeout` later at most.
    ///
    /// So does one whose peer's host has died while nothing was on its way to
    /// it: there is no keepalive (see [`Cause::NotAnswering`]). Enough dead
    /// clients fill all places of a server, which then refuses every new one,
    /// as with TCP without keepalive. A server that must outlive them has to
    /// close connections that are idle for too long.
    pub max_connections: u32,
    /// Receive buffers of the pool. `None`: `max_connections * (slots + 3)`,
    /// what the settings need. Fewer is an error.
    pub recv_buffers: Option<u32>,
    /// Send buffers of the pool, shared by all connections. `None`: enough
    /// for `send_queue` and `wait_limit` of every connection at once, so that
    /// none ever waits for another's. Fewer is allowed, down to
    /// `max_connections`: one is kept for each, so that a connection whose
    /// peer doesn't read can't stop the others. The rest is for whoever comes
    /// first, and a write that finds none is refused with
    /// [`NoSendBuffer`](WriteError::NoSendBuffer).
    pub send_buffers: Option<u32>,
    /// Limit for a handshake, on both sides. The kernel's connection manager
    /// repeats a lost packet only after more than 4 s, so with less than about
    /// 5 s one lost packet fails a connect.
    ///
    /// A server that gives up before the client's confirmation has arrived
    /// refuses the client, but only once. If that packet is lost as well, the
    /// client's connection stays open until it sends something, just as with a
    /// peer whose host has died (see [`Cause::NotAnswering`]).
    pub connect_timeout: Duration,
    /// Limit for what a close still has to do. It is also how long a break of
    /// this side's waits for the peer to answer its disconnect. The kernel
    /// repeats a lost one only after about 4 s: with a shorter limit, a peer
    /// that only waits then never hears of the break (see
    /// [`Cause::NotAnswering`]).
    pub close_timeout: Duration,
    /// How often a [`wait`](crate::Context::wait) looks for what only a system
    /// call tells: handshakes, disconnects and time limits. Zero: every time.
    pub check_interval: Duration,
}

impl Default for Config {
    /// The only device, 64 slots of 4,096 bytes, 64 KiB waiting, 64
    /// connections, 15 s to connect, 2 s to close, and a look for handshakes
    /// every 50 us
    fn default() -> Self {
        Self {
            device: Device::Only,
            slots: 64,
            max_message: 4096,
            send_message: None,
            send_queue: None,
            wait_limit: 64 << 10,
            max_connections: 64,
            recv_buffers: None,
            send_buffers: None,
            connect_timeout: Duration::from_secs(15),
            close_timeout: Duration::from_secs(2),
            check_interval: Duration::from_micros(50),
        }
    }
}

/// What [`Context::wait`](crate::Context::wait) reports about one connection
///
/// `opened` and `accepted` are reported once. The others are reported by
/// every `wait` for as long as they hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event {
    pub conn: ConnId,
    /// The connection's tag; of a new one from a listener, the listener's
    pub tag: u64,
    /// A [`connect`](crate::Context::connect) succeeded
    pub opened: bool,
    /// New from a listener, and the caller's to close. Every connection whose
    /// handshake was complete is reported, also one that has ended or broken
    /// since: then together with `readable` or `broken`, and what it sent can be
    /// read. If the handshake's last packet is lost, it comes only once the
    /// kernels have repeated that, after about 4 s; what the client sends
    /// meanwhile is kept.
    pub accepted: bool,
    /// A read returns bytes, the end or the failure. For bytes it holds until
    /// all of them were read. For the end and the failure it holds until
    /// `close`, also after a read has returned them, or until
    /// [`watch_readable`](crate::Context::watch_readable) switches it off.
    pub readable: bool,
    /// A write takes at least one byte, and the last one was refused, in
    /// whole or in part (or [`watch_writable`](crate::Context::watch_writable)
    /// asked for it). Holds until a write is taken whole.
    pub writable: bool,
    /// The connection is broken. Bytes from before the break can still be
    /// read. Holds until `close`, also after a call has returned `Broken`, or
    /// until [`watch_broken`](crate::Context::watch_broken) switches it off.
    pub broken: bool,
    /// The peer has ended its stream: its END has arrived, perhaps with unread
    /// bytes before it. Only reported once
    /// [`watch_peer_end`](crate::Context::watch_peer_end) has asked for it;
    /// holds until `close`, or until that switches it off. If the connection
    /// breaks later, `broken` comes with it. If it breaks before the peer's
    /// end, only `broken` is reported.
    pub peer_ended: bool,
}

/// What a read returned
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Received {
    /// This many bytes, at the front of the buffer; 0 only for an empty one
    Bytes(usize),
    /// The peer ended its stream, and every byte before that was read. Every
    /// later read returns it again, and `readable` stays reported until the
    /// connection is closed.
    End,
}

/// Why a read returned nothing
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadError {
    /// Nothing has arrived. `readable` follows with the next bytes, the end
    /// or a failure.
    Empty,
    /// The handshake is under way. `opened`, `accepted` or `broken` follows.
    Connecting,
    /// Broken before the peer ended its stream; every byte that arrived was
    /// read. Every later read returns it again, and `readable` and `broken`
    /// stay reported until the connection is closed.
    Broken(Failure),
    /// No such connection, or closed already. No event follows.
    Unknown,
}

/// Why a write was refused, with no byte taken
///
/// A write that returns fewer bytes than it was given was refused in part,
/// for one of the first three reasons: writing the rest again tells which,
/// and `writable` follows as well.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteError {
    /// The peer has no free slot, and as much waits here already as may (see
    /// [`Config::wait_limit`]). `writable` follows once the peer has handed
    /// slots back, or `broken`.
    NoSlot,
    /// `send_queue` messages are on their way, and as much waits here already
    /// as may. `writable` follows once the peer's device has confirmed one, or
    /// `broken`.
    QueueFull,
    /// The context's pool has no send buffer for this connection. `writable`
    /// follows once one is free, whichever connection it comes from, or
    /// `broken`. Connections get them in the order of their refusals.
    NoSendBuffer,
    /// The handshake is under way. `opened` and `writable` follow, or
    /// `broken`.
    Connecting,
    /// This side ended its stream with `shutdown`. No event follows.
    Ended,
    /// The connection is broken. No `writable` follows; `broken` stays reported
    /// until the connection is closed, and `readable` with it.
    Broken(Failure),
    /// No such connection, or closed already. No event follows.
    Unknown,
}

/// Why a connection can't be started. No event follows any of them.
#[derive(Debug)]
pub enum ConnectError {
    /// `max_connections` are in use, of which `closing` are closed but not
    /// complete. A place is free once `wait` has completed one of those, or
    /// the caller has closed another.
    TooManyConnections { max: u32, closing: u32 },
    /// A system call failed
    System { call: &'static str, error: io::Error },
}

/// No such connection or listener, or closed already. No event follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unknown;

/// Why a context can't be opened
#[derive(Debug)]
pub enum OpenError {
    /// A setting has a value it can't have; `allowed` says which it can
    Setting {
        name: &'static str,
        value: u64,
        allowed: String,
    },
    /// No device fits [`Config::device`], or several do
    NoDevice(String),
    /// The settings need more than the device or the system provides
    Limit {
        /// The limit's name: `max_srq_wr`, `max_cqe`, `max_qp_wr`,
        /// `max_qp`, `max_mr_size`, `max_inline_data` or `RLIMIT_MEMLOCK`
        limit: &'static str,
        needed: u64,
        available: u64,
        /// The settings it comes from
        settings: &'static str,
    },
    /// A system call failed
    System { call: &'static str, error: io::Error },
}

/// Why an address can't be listened on
#[derive(Debug)]
pub struct ListenError {
    pub address: SocketAddr,
    pub call: &'static str,
    pub error: io::Error,
}

/// The device, its completion queue or its receive queue failed. Every
/// connection of the context is lost; all that is left is to drop it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextError(pub String);

/// Why a connection is broken
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub cause: Cause,
    /// One line for people, with the numbers that matter
    pub detail: String,
}

/// The kinds of [`Failure`]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Cause {
    /// Connecting: nobody listens there
    Refused,
    /// Connecting: the peer has no buffers for another connection
    PeerFull,
    /// Connecting: the peer refused this side's hello
    HelloRefused,
    /// Connecting: this side refused the peer's hello
    BadHello,
    /// Connecting: the address can't be resolved or reached, or needs
    /// another device than the context's
    Unreachable,
    /// The handshake took longer than `connect_timeout`
    ConnectTimeout,
    /// The peer disconnected without ending its stream: it aborted, or its
    /// process is gone
    Disconnected,
    /// The peer's device doesn't answer any more. This is noticed only while a
    /// message is on its way to it: there is no keepalive yet. So a caller that
    /// waits for an answer needs a time limit of its own, and a server keeps the
    /// places of such peers (see [`Config::max_connections`]).
    NotAnswering,
    /// The peer had no buffer posted for a message it had a slot for
    NoBuffer,
    /// The peer broke this rule of the format
    Violation(Rule),
    /// This side's device or a system call failed
    Local,
}

/// The rules of the format's section 5, as far as this side can see them
/// broken
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rule {
    UnknownType,
    UnknownFlags,
    ImmediateData,
    /// The length doesn't match the bytes received, or isn't one the type
    /// can have
    Length,
    /// Longer than this side's `max_message`. None of its bytes is read.
    TooLong,
    /// A CREDIT with fewer credits than half of the peer's slots, rounded up;
    /// 0 is one of these
    SmallCredit,
    /// More unread or not yet credited DATA than this side has slots
    TooManyData,
    DataAfterEnd,
    SecondEnd,
    /// More credits than would make all slots free
    TooManyCredits,
}

/// Counts of one connection, or sums over those of a context
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Messages by type
    pub data_sent: u64,
    pub data_received: u64,
    pub credit_sent: u64,
    pub credit_received: u64,
    pub end_sent: u64,
    pub end_received: u64,
    /// Payload bytes of the DATA messages
    pub bytes_sent: u64,
    pub bytes_received: u64,
    /// Slots handed back, in messages of any type
    pub credits_sent: u64,
    pub credits_received: u64,
    /// Writes of at least one byte on an open connection. Of those, `joined`:
    /// some bytes had to wait here, to be joined into later messages;
    /// `refused`: not taken whole. One write can be both.
    pub writes: u64,
    pub writes_joined: u64,
    pub writes_refused: u64,
    /// Most slots in use at once: of the peer's by this side (sent and not
    /// handed back), and of this side's by the peer. In sums, the largest.
    pub peer_slots_used_max: u16,
    pub own_slots_used_max: u16,
    /// Ends in order, so no failure: both sides had sent END. But messages of
    /// this side were still unconfirmed when the connection went, that is, no
    /// successful send completion was seen for them although the completion
    /// queue was drained to the end. For a connection 0 or 1, and never both.
    ///
    /// `ended_data_unconfirmed`: DATA was among them. BYTES MAY BE LOST: the
    /// peer may have given up before they arrived. Or only the confirmation
    /// was lost; this side can't tell. `bytes_unconfirmed` of the context says
    /// how many bytes at most.
    ///
    /// `ended_control_unconfirmed`: only END or CREDIT. No byte can be lost:
    /// every DATA message was confirmed.
    pub ended_data_unconfirmed: u64,
    pub ended_control_unconfirmed: u64,
}

impl Counters {
    /// Add another connection's
    #[cfg_attr(not(all(target_os = "linux", feature = "verbs")), allow(dead_code))]
    pub(crate) fn add(&mut self, other: &Counters) {
        // By name, so that a new counter can't be forgotten
        let Counters {
            data_sent,
            data_received,
            credit_sent,
            credit_received,
            end_sent,
            end_received,
            bytes_sent,
            bytes_received,
            credits_sent,
            credits_received,
            writes,
            writes_joined,
            writes_refused,
            peer_slots_used_max,
            own_slots_used_max,
            ended_data_unconfirmed,
            ended_control_unconfirmed,
        } = other;
        self.data_sent += data_sent;
        self.data_received += data_received;
        self.credit_sent += credit_sent;
        self.credit_received += credit_received;
        self.end_sent += end_sent;
        self.end_received += end_received;
        self.bytes_sent += bytes_sent;
        self.bytes_received += bytes_received;
        self.credits_sent += credits_sent;
        self.credits_received += credits_received;
        self.writes += writes;
        self.writes_joined += writes_joined;
        self.writes_refused += writes_refused;
        self.peer_slots_used_max = self.peer_slots_used_max.max(*peer_slots_used_max);
        self.own_slots_used_max = self.own_slots_used_max.max(*own_slots_used_max);
        self.ended_data_unconfirmed += ended_data_unconfirmed;
        self.ended_control_unconfirmed += ended_control_unconfirmed;
    }
}

/// How far a connection is
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Connecting,
    Open,
    Broken,
}

/// The state of a connection, by [`Context::info`](crate::Context::info)
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnInfo {
    pub phase: Phase,
    /// Why it is broken, whether or not a call has returned it
    pub failure: Option<Failure>,
    pub counters: Counters,
    /// The peer's hello; 0 while connecting
    pub peer_slots: u16,
    pub peer_max_message: u32,
    /// Of the peer's slots, free for this side now
    pub free_slots: u16,
    /// Slots of this side that are free again and not handed back yet
    pub credits_owed: u16,
    /// DATA messages on their way: not yet confirmed by the peer's device
    pub sends_in_flight: u32,
    /// Bytes that were taken and wait here for a slot
    pub waiting_bytes: u64,
    /// Bytes and messages that arrived and are unread
    pub unread_bytes: u64,
    pub unread_messages: u32,
    /// `shutdown` was called; END has gone out (after the waiting bytes)
    pub shut_down: bool,
    pub end_sent: bool,
    /// The peer's END has arrived, perhaps with unread bytes before it
    pub end_received: bool,
}

impl ConnInfo {
    /// Of a connection that isn't open yet, or never was
    #[cfg_attr(not(all(target_os = "linux", feature = "verbs")), allow(dead_code))]
    pub(crate) fn without_stream(failure: Option<Failure>, shut_down: bool) -> Self {
        Self {
            phase: if failure.is_some() {
                Phase::Broken
            } else {
                Phase::Connecting
            },
            failure,
            counters: Counters::default(),
            peer_slots: 0,
            peer_max_message: 0,
            free_slots: 0,
            credits_owed: 0,
            sends_in_flight: 0,
            waiting_bytes: 0,
            unread_bytes: 0,
            unread_messages: 0,
            shut_down,
            end_sent: false,
            end_received: false,
        }
    }
}

/// The state of a context, by [`Context::totals`](crate::Context::totals)
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContextInfo {
    /// Sums over all connections since the context was opened
    pub counters: Counters,
    /// Connections now: not closed by the caller, and closed but incomplete
    pub open: u32,
    pub closing: u32,
    /// Connections since the start: by `connect`, from listeners, refused
    /// for want of a place, refused for their hello, device or
    /// `rnr_retry_count`, and broken (failed connects included, aborted ones
    /// not)
    pub connected: u64,
    pub accepted: u64,
    pub refused_full: u64,
    pub refused_hello: u64,
    pub broken: u64,
    /// Handshakes with clients of a listener that never got complete, so that
    /// no event has named them, and what was wrong with the last one
    pub handshakes_failed: u64,
    pub last_handshake_failure: Option<String>,
    /// Closes that were cut off: by `close_timeout`, or because the
    /// connection broke before both sides had ended. The last one's story.
    pub closes_cut: u64,
    pub last_cut: Option<String>,
    /// Over all connections that are gone: bytes taken by writes that never
    /// went out; bytes sent whose arrival the peer's device never confirmed
    /// (they may have arrived); bytes that arrived and no read took
    pub bytes_unsent: u64,
    pub bytes_unconfirmed: u64,
    pub bytes_discarded: u64,
    /// The pools' accounts. `recv_posted + recv_held` is always
    /// `recv_buffers`; without connections `recv_held` is 0 and `send_free`
    /// is `send_buffers`.
    ///
    /// Software RDMA (Linux 6.12) loses a posted buffer each time a connection
    /// stops in the middle of a message of several packets, and doesn't say so:
    /// it still counts as posted here. After enough of them, messages find
    /// none ([`Cause::NoBuffer`]).
    pub recv_buffers: u32,
    pub recv_posted: u32,
    pub recv_held: u32,
    pub send_buffers: u32,
    pub send_free: u32,
    /// Completions of connections that were gone already. They touched no
    /// other connection, and their buffers are back in the pools.
    pub late_completions: u64,
    /// Connections whose device didn't say in time that it had finished with
    /// the receive queue: buffers may be missing from it. Expect 0.
    pub drains_cut: u64,
}

impl Failure {
    /// Whether the peer caused it: it refused, disconnected, stopped
    /// answering or broke a rule. If not, this side or the network did.
    pub fn by_peer(&self) -> bool {
        !matches!(self.cause, Cause::Local | Cause::Unreachable | Cause::ConnectTimeout)
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.detail)
    }
}

impl fmt::Display for Rule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Rule::UnknownType => "unknown message type",
            Rule::UnknownFlags => "unknown flags",
            Rule::ImmediateData => "a message with immediate data",
            Rule::Length => "a length that doesn't match the message",
            Rule::TooLong => "a message longer than this side's max_message",
            Rule::SmallCredit => "a CREDIT with less than half of the sender's slots",
            Rule::TooManyData => "more DATA than slots",
            Rule::DataAfterEnd => "DATA after END",
            Rule::SecondEnd => "a second END",
            Rule::TooManyCredits => "more credits than slots",
        })
    }
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReadError::Empty => f.write_str("nothing to read now"),
            ReadError::Connecting => f.write_str("still connecting"),
            ReadError::Broken(failure) => failure.fmt(f),
            ReadError::Unknown => Unknown.fmt(f),
        }
    }
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WriteError::NoSlot => f.write_str("the peer has no free slot"),
            WriteError::QueueFull => f.write_str("the send queue is full"),
            WriteError::NoSendBuffer => f.write_str("the pool has no send buffer"),
            WriteError::Connecting => f.write_str("still connecting"),
            WriteError::Ended => f.write_str("this side has ended its stream"),
            WriteError::Broken(failure) => failure.fmt(f),
            WriteError::Unknown => Unknown.fmt(f),
        }
    }
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectError::TooManyConnections { max, closing } => write!(
                f,
                "all {max} connections (max_connections) are in use, {closing} of them closing"
            ),
            ConnectError::System { call, error } => write!(f, "{call}: {error}"),
        }
    }
}

impl fmt::Display for Unknown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no such connection, or closed already")
    }
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenError::Setting { name, value, allowed } => {
                write!(f, "{name} is {value}, but must be {allowed}")
            }
            OpenError::NoDevice(why) => f.write_str(why),
            OpenError::Limit { limit, needed, available, settings } => write!(
                f,
                "{limit} is too small: {settings} need {needed}, available are {available}"
            ),
            OpenError::System { call, error } => write!(f, "{call}: {error}"),
        }
    }
}

impl fmt::Display for ListenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot listen on {}: {}: {}", self.address, self.call, self.error)
    }
}

impl fmt::Display for ContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failure {}
impl std::error::Error for ReadError {}
impl std::error::Error for WriteError {}
impl std::error::Error for ConnectError {}
impl std::error::Error for Unknown {}
impl std::error::Error for OpenError {}
impl std::error::Error for ListenError {}
impl std::error::Error for ContextError {}
