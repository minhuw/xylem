//! Xylem Transport Layer
//!
//! This crate provides transport layer implementations for the Xylem latency
//! measurement tool. Transports handle the low-level network I/O using non-blocking
//! sockets and one readiness multiplexer per connection group: epoll on Linux,
//! mio (kqueue) elsewhere.
//!
//! ## Available Transports
//!
//! - **TCP**: Non-blocking TCP sockets
//! - **UDP**: Non-blocking UDP sockets
//! - **Unix**: Unix domain sockets (Unix only)
//! - **ntcp**: User-space TCP over a packet backend: a Linux TUN device
//!   (Linux only, `ntcp` feature), a DPDK port (`ntcp-dpdk` feature),
//!   AF_XDP sockets (`ntcp-af-xdp` feature) or a ConnectX port driven by
//!   ntcp's own mlx5 driver (`ntcp-mlx5` feature)
//! - **RDMA**: Byte streams over reliable RDMA connections (Linux only,
//!   `rdma` feature)
//!
//! ## Kernel Timestamping (Linux only)
//!
//! User-space cycles mark send completion and the poll that reported a
//! ready batch, or read completion for direct receives. TCP and UDP groups
//! use kernel timestamps
//! (SO_TIMESTAMPING) only when asked, through `TimestampConfig`:
//! - NIC hardware timestamps, when an interface is configured and has
//!   hardware timestamping switched on (e.g. with `enable_nic_timestamping`,
//!   which needs root or CAP_NET_ADMIN);
//! - otherwise kernel software timestamps, if requested explicitly.
//!
//! `TimestampConfig::require_hardware` never falls back: a group is not
//! created unless its interface has hardware timestamping switched on.
//! Once a group resolved its source, adding a connection fails if its socket
//! refuses `SO_TIMESTAMPING` (or `SO_BINDTODEVICE` for hardware timestamps),
//! and `poll_tx_timestamps` fails on any error-queue read error but an empty
//! queue: a connection never silently loses its kernel timestamps.
//!
//! Each group logs the source in effect once, at info level. A kernel
//! timestamp is used for a latency only when the send and the receive both
//! have one from the same clock; see [`Timestamp::duration_since`]. The
//! cycles of both stay available through
//! [`Timestamp::cycles_duration_since`].
//!
//! ## TX Timestamp Correlation
//!
//! Each connection counts what it sends in the units of its TX timestamp
//! counter: bytes for byte streams (TCP), datagrams for datagram transports
//! (UDP). Counters start at zero before the first send and wrap at
//! `u32::MAX`; compare them with wrapping arithmetic.
//!
//! - A send returns [`SendReceipt::tx`] `= Some(TxRange { start, end })`, the
//!   half-open range of counter values it used. `end` is exclusive: two
//!   10-byte TCP sends give `[0, 10)` and `[10, 20)`; two UDP sends give
//!   `[0, 1)` and `[1, 2)`. It is `None` when the connection reports no TX
//!   timestamps.
//! - A TX timestamp ([`TxTimestampInfo`]) carries `tx_end`, the exclusive end
//!   of what it covers, in the same units. Transports normalise the kernel's
//!   value to this: with `SOF_TIMESTAMPING_OPT_ID`, Linux reports the offset
//!   of the last byte for TCP (`seq + len - 1`) and the datagram index for
//!   UDP, both `tx_end - 1`.
//! - If `cumulative` (TCP), the stamp covers every not yet stamped send with
//!   `end <= tx_end`: the kernel stamps only the last segment of what it
//!   transmits together. Otherwise (UDP) it covers only the send with
//!   `end == tx_end`, so a missing or reordered stamp is never given to
//!   another send.
//!
//! ## Connection Group API
//!
//! Efficient API for managing multiple connections. A single multiplexer is
//! shared across all connections in the group, so polling N connections requires
//! only 1 syscall.
//!
//! ```rust,no_run
//! use xylem_transport::{ConnectionGroup, RecvOutcome, TcpTransportFactory, TransportFactory};
//! use std::net::SocketAddr;
//! use std::time::Duration;
//!
//! let factory = TcpTransportFactory::default();
//! let mut group = factory.create_group().unwrap();
//!
//! let addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
//! let conn_id = group.add_connection(&addr).unwrap();
//!
//! // Send on connection
//! let receipt = group.send(conn_id, b"PING\r\n").unwrap();
//!
//! // Poll all connections with one syscall
//! let mut ready = Vec::new();
//! let mut buf = vec![0u8; 65536];
//! group.poll(Duration::from_millis(100), &mut ready).unwrap();
//! for &id in &ready {
//!     if let RecvOutcome::Data { len, timestamp } = group.recv(id, &mut buf).unwrap() {
//!         let latency = timestamp.duration_since(&receipt.timestamp);
//!         println!("Received {:?} after {:?}", &buf[..len], latency);
//!     }
//! }
//! ```

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

/// Result type for transport operations
pub type Result<T> = std::result::Result<T, Error>;

/// Who ended a connection, as its transport tells (see [`Error::Closed`])
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closer {
    /// The peer: it reset or closed the connection, refused a reconnect, or
    /// stopped answering until the stack gave up on it (a retransmission,
    /// user or keepalive timeout)
    Peer,
    /// The client's own stack: an abort it made itself (for a broken
    /// invariant, say), or its network stopped
    Local,
}

/// Transport layer error types
#[derive(Debug)]
pub enum Error {
    /// I/O errors from transport layer
    Io(std::io::Error),

    /// Connection errors the transport cannot attribute to the peer or to
    /// itself
    Connection(String),

    /// A connection that ended, and who ended it
    Closed(Closer, String),

    /// Configuration errors
    Config(String),

    /// Other errors
    Other(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Connection(msg) | Error::Closed(_, msg) => {
                write!(f, "Connection error: {msg}")
            }
            Error::Config(msg) => write!(f, "Configuration error: {msg}"),
            Error::Other(msg) => write!(f, "Error: {msg}"),
        }
    }
}

impl Error {
    /// The error of a kernel stream socket's `call` that failed with `e`:
    /// the peer's end for a reset (ECONNRESET), a write after its close
    /// (EPIPE), a refused connect (ECONNREFUSED) or a retransmission
    /// timeout (ETIMEDOUT); any other is the client's own I/O error
    pub(crate) fn stream(call: &str, e: std::io::Error) -> Error {
        use std::io::ErrorKind;
        match e.kind() {
            ErrorKind::ConnectionReset
            | ErrorKind::BrokenPipe
            | ErrorKind::ConnectionRefused
            | ErrorKind::TimedOut => Error::Closed(Closer::Peer, format!("{call}: {e}")),
            _ => Error::Io(e),
        }
    }

    /// The error of a kernel stream socket's connect that failed with `e`:
    /// the peer's end as for [`Self::stream`], else unattributed
    pub(crate) fn connect_failed(e: std::io::Error) -> Error {
        match Error::stream("Connection failed", e) {
            Error::Io(e) => Error::Connection(format!("Connection failed: {e}")),
            closed => closed,
        }
    }
}

#[cfg(target_os = "linux")]
impl From<nix::Error> for Error {
    fn from(err: nix::Error) -> Self {
        Error::Io(std::io::Error::from(err))
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Error::Io(err)
    }
}

// =============================================================================
// Connection Group API (ConnectionGroup trait)
// =============================================================================

/// Half-open range `[start, end)` of TX counter values used by one send
///
/// See [TX timestamp correlation](crate#tx-timestamp-correlation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxRange {
    /// First counter value of the send (wrapping)
    pub start: u32,
    /// Exclusive end: one past the last counter value of the send (wrapping)
    pub end: u32,
}

/// Information about a TX timestamp received from the kernel
///
/// TX timestamps arrive asynchronously via the socket's error queue.
/// `tx_end` and `cumulative` say which sends the stamp belongs to.
#[derive(Debug, Clone, Copy)]
pub struct TxTimestampInfo {
    /// Connection ID that sent the data
    pub conn_id: usize,
    /// Exclusive end of the TX counter range the stamp covers; equal to the
    /// `TxRange::end` of the last send it belongs to
    pub tx_end: u32,
    /// Whether the stamp also covers earlier sends not yet stamped (byte
    /// streams), rather than only the send ending at `tx_end` (datagrams)
    pub cumulative: bool,
    /// The kernel-provided TX timestamp; attach it to the send's own
    /// `Timestamp` with [`Timestamp::with_kernel`]
    pub timestamp: KernelTimestamp,
}

/// What a send handed to the transport
///
/// The kernel TX timestamp, if any, arrives later via
/// `ConnectionGroup::poll_tx_timestamps()` and is matched with `tx`.
#[derive(Debug, Clone, Copy)]
pub struct SendReceipt {
    /// Software timestamp taken once the transport accepted every byte
    pub timestamp: Timestamp,
    /// TX counter range of this send, or `None` if the connection reports no
    /// TX timestamps
    pub tx: Option<TxRange>,
}

/// What a non-blocking send handed to the transport; see
/// [`ConnectionGroup::try_send`]
#[derive(Debug, Clone, Copy)]
pub struct SendProgress {
    /// Leading bytes of the data the transport accepted, possibly none
    pub accepted: usize,
    /// Timestamp taken once the transport accepted them, and their TX
    /// counter range (`None` when none was accepted)
    pub receipt: SendReceipt,
}

/// How a group converted NIC timestamps to the [`time_ns`] clock
///
/// The group fits the NIC clock to `time_ns` over a sliding window of 32
/// paired readings. It takes 8 readings 15 ms apart at startup, then about
/// one per second. It converts each RX hardware timestamp with the fit in
/// effect when it was read.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ClockCalibrationReport {
    /// Nanoseconds of `time_ns` per NIC clock tick, by the last fit
    pub ns_per_tick: Option<f64>,
    /// RMS residual of the last fit's inliers, in nanoseconds
    pub residual_rms_ns: Option<f64>,
    /// Largest inlier residual of any fit during the run, in nanoseconds
    pub max_residual_ns: Option<f64>,
    /// Paired readings in the last fit's window that it used and rejected
    pub inliers: usize,
    pub outliers: usize,
    /// Paired readings refused because a clock did not move forward
    pub rejected_samples: u64,
    /// Reads whose last byte had a convertible RX hardware timestamp
    pub converted: u64,
    /// Reads whose last byte lacked a convertible RX hardware timestamp.
    /// Earlier replies in the same read can still have a kernel split.
    pub unconverted: u64,
}

/// Maxima of an ntcp worker's `Network::drive` calls, each of which looks at
/// its receive queue, since [`ConnectionGroup::open_ntcp_window`]. Times are
/// [`time_ns`] values.
#[derive(Debug, Clone, Copy, Default)]
pub struct DriveMaxima {
    pub window_start_ns: u64,
    /// Longest time from one drive's start, or the window's, to the next
    /// drive's, and when it began; 0 without a drive
    pub gap_ns: u64,
    pub gap_start_ns: u64,
    /// Most frames received in a row of drives that each took a whole
    /// `receive_burst`, with the drive that ended the row, or by one drive
    pub backlog: u64,
    /// Start of that row's first drive, and the time from it to the start of
    /// the last one that received a frame
    pub backlog_start_ns: u64,
    pub backlog_ns: u64,
    last_ns: u64,
    /// Frames of the row so far, 0 once it ended
    row_frames: u64,
    row_start_ns: u64,
}

impl DriveMaxima {
    /// Start anew; a gap that began before `start_ns` counts from there on
    pub fn open(&mut self, start_ns: u64) {
        let last_ns = self.last_ns.max(start_ns);
        *self = Self {
            window_start_ns: start_ns,
            last_ns,
            ..Self::default()
        };
    }

    /// Count a drive that started at `now` and received `frames` of at most `burst`
    #[inline]
    pub fn count(&mut self, now: u64, frames: usize, burst: usize) {
        let gap = now.saturating_sub(self.last_ns);
        if gap > self.gap_ns {
            (self.gap_ns, self.gap_start_ns) = (gap, self.last_ns);
        }
        self.last_ns = now;
        if self.row_frames == 0 {
            self.row_start_ns = now;
        }
        let backlog = self.row_frames + frames as u64;
        if backlog > self.backlog {
            self.backlog = backlog;
            (self.backlog_start_ns, self.backlog_ns) = (self.row_start_ns, now - self.row_start_ns);
        }
        self.row_frames = if frames >= burst { backlog } else { 0 };
    }
}

/// A snapshot of a worker's ntcp network gauges, cumulative counters, and optional port counter.
#[derive(Debug, Default)]
pub struct NtcpCounters {
    pub fast_path_supported: bool,
    pub fast_path_active: bool,
    /// Connections currently armed for the fast path.
    pub active_flows: u32,
    /// Connections currently waiting for memory to synchronize fast-path state.
    pub sync_pending_flows: u32,
    /// Cumulative entries into the fast path, including re-graduations.
    pub graduations: u64,
    pub exits: std::collections::BTreeMap<&'static str, u64>,
    pub graduate_rejects: std::collections::BTreeMap<&'static str, u64>,
    /// Calls to `Network::try_write` that accepted at least one byte.
    pub tx_accepted_writes: u64,
    /// Of those calls, writes accepted by ntcp's buffered fast entry.
    pub tx_fast_writes: u64,
    /// Fast DATA segments accepted by the backend for staging.
    pub tx_fast_wire_packets: u64,
    /// Cumulative TX mbuf exhaustion events on this queue for DPDK. Native
    /// mlx5 can also count a full TX ring. `None` if the backend has no count.
    pub tx_nombuf: Option<u64>,
    pub rx_fallbacks: std::collections::BTreeMap<&'static str, u64>,
    pub tx_fallbacks: std::collections::BTreeMap<&'static str, u64>,
    pub native_fallbacks: std::collections::BTreeMap<&'static str, u64>,
    /// Cumulative packets the network discarded, by every drop reason
    /// (`FAST_PATH_RX_REWIND`, ...), zero or not: the stack's own counts,
    /// read without the device counters' port-wide query
    pub drops: std::collections::BTreeMap<&'static str, u64>,
    /// Cumulative stack TCP counts the periodic `ntcp_counters` line prints
    /// (`out_segments`, `retransmitted_segments`, `timeouts`, ...), read
    /// with `drops`
    pub tcp: std::collections::BTreeMap<&'static str, u64>,
    /// Empty unless the network hands its device TCP segments to split (TSO).
    /// Then the cumulative `aggregates`, the segments longer than one frame
    /// that the device took, and `refused`, those it refused, whose data
    /// went out in single frames.
    pub tcp_segmentation: std::collections::BTreeMap<&'static str, u64>,
    /// Cumulative service passes (one drive of the stack and one drain of its
    /// events) made by [`ConnectionGroup::poll`]; one call makes at least
    /// one, and passes made by `add_connection`, a send or `close_all` do not
    /// count. The handshakes of reconnects and the closes before them are
    /// `poll`'s work.
    pub polls: u64,
    /// Of those, the passes in which the drive received, transmitted,
    /// discarded and reclaimed no packet, reported no blocked TX and left
    /// no work or events pending, and no connection was ready
    pub empty_polls: u64,
    /// Cumulative nanoseconds of the empty passes, each from the previous
    /// clock reading in the same `poll` call (its entry, for the first pass)
    /// to the pass's end. A backend with a file descriptor (TUN) sleeps
    /// between those readings, so an empty pass includes the sleep before
    /// it. The caller's work between `poll` calls is never included.
    pub empty_poll_ns: u64,
    pub drive_maxima: DriveMaxima,
    /// RX descriptors of the worker's queue as its device granted them, which
    /// may be another number than asked for; `None` for a backend without a
    /// device queue of its own (TUN, AF_XDP) and for a DPDK driver that does
    /// not tell
    pub rx_desc: Option<u16>,
    /// Maximum packets received per `Network::drive` call
    pub receive_burst: usize,
    /// Places the stack has for received packets that wait, set or ntcp's own
    pub retained_receive_packets: usize,
    /// Whole-port device counter from its publishing worker. A failed read
    /// retains the port ID and leaves the value unavailable.
    ///
    /// [`ConnectionGroup::ntcp_counters`] leaves it `None`: the worker reads
    /// it with [`ConnectionGroup::nic_tx_packets`] outside the measured
    /// window and fills it in.
    pub dpdk_port_tx: Option<(u16, Option<u64>)>,
}

/// An RDMA group's settings in effect, and its cumulative counts
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdmaCounters {
    /// Messages each connection can hold for its peer until they are read
    pub slots: usize,
    /// Messages a peer can hold for its connection, the fewest of any
    /// connection
    pub peer_slots: usize,
    /// Bytes of the largest message this side receives and sends, its 8-byte
    /// header included, and of the largest one every peer receives
    pub max_message: usize,
    pub peer_max_message: usize,
    /// Bytes of a connection's writes that may wait for a free slot
    pub wait_limit: usize,
    /// Writes of which bytes had to wait until the peer had a slot free, and
    /// were then sent joined with others
    pub joined_writes: u64,
    /// Writes the transport took only a part of, or nothing
    pub refused_writes: u64,
    /// Connections that ended in order, but whose last messages the peer's
    /// device never confirmed. With `data`, some of them carried bytes, which
    /// may be lost; with `control`, none did.
    pub ended_data_unconfirmed: u64,
    pub ended_control_unconfirmed: u64,
}

/// A NIC counter's reading: its count, or why the NIC does not measure it
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NicCount {
    Measured(u64),
    /// The NIC does not measure the counter, for this reason: never a zero
    Unmeasured(String),
}

/// Cumulative receive losses of a NIC's device counters: frames it received
/// but never handed to the stack
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NicRxDrops {
    /// Received frames the device dropped for want of a posted receive
    /// buffer (DPDK `imissed`, an AF_XDP socket's `rx_dropped` plus
    /// `rx_ring_full`), unmeasured where neither the driver nor sysfs
    /// counts them
    pub rx_missed: NicCount,
    /// The sysfs `out_of_buffer` file that gave `rx_missed` because the DPDK
    /// mlx5 driver lacks its q-counter. It counts the port's RX queue drops,
    /// not physical discards. `None` for any other count or none.
    pub rx_missed_source: Option<String>,
    /// Times the driver found no receive buffer to post (DPDK
    /// `rx_nombuf`, an AF_XDP socket's `rx_fill_ring_empty_descs`)
    pub rx_nombuf: u64,
}

/// Point-in-time transport diagnostics for one open connection, queried
/// only on cold diagnostic paths (such as drain-timeout logging).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionTransportInfo {
    /// Transport connection state name (e.g. `"Established"`, `"CloseWait"`)
    pub state: Option<&'static str>,
    /// Unacknowledged segments currently in flight
    pub unacked: u32,
    /// Cumulative segments retransmitted over the connection's life
    pub total_retrans: u64,
    /// Current RTO exponential backoff count
    pub rto_backoff: u32,
    /// Current retransmission timeout in microseconds
    pub rto_us: u64,
    /// Queued payload bytes not yet first-transmitted
    pub notsent_bytes: usize,
    /// Bytes currently queued in the transport's send buffer
    pub send_used: usize,
    /// Unread bytes currently queued in the transport's receive buffer
    pub receive_used: usize,
    /// Congestion window in segments
    pub cwnd: u32,
    /// Largest observed peer send window in bytes
    pub max_send_window: u32,
    /// Milliseconds since establishment or last newly accepted payload
    pub last_data_recv_ms: u32,
}

/// Result of one receive attempt
#[derive(Debug, Clone, Copy)]
pub enum RecvOutcome {
    /// `len` bytes were written to the front of the buffer; `timestamp` holds
    /// the ready batch's cycles or those at read completion, plus the
    /// kernel/HW receive timestamp when one was reported
    Data { len: usize, timestamp: Timestamp },
    /// No data available right now
    WouldBlock,
    /// The peer closed its sending side; no more data will arrive
    Eof,
}

/// A group of connections that can be polled together efficiently
///
/// This trait enables efficient I/O multiplexing across multiple connections
/// using a single poll/epoll instance. One `poll()` call checks all connections,
/// reducing syscall overhead compared to polling connections individually.
///
/// All I/O goes through the group by connection ID, so a group may own its
/// connections in any form (e.g., a user-space network stack). Groups need
/// not be `Send`: typical usage creates one `ConnectionGroup` per thread,
/// from a shared `TransportFactory`.
pub trait ConnectionGroup {
    /// This group's byte stream uses only user-space timestamps.
    fn user_timestamped_stream(&self) -> bool {
        false
    }

    /// Create and connect a new connection in this group
    ///
    /// Blocks until the connection is established. Returns the connection ID
    /// used for all later operations on the connection.
    fn add_connection(&mut self, target: &SocketAddr) -> Result<usize>;

    /// Create and connect a new connection to each of `targets`, in order
    ///
    /// Blocks until all are established, and returns their connection IDs.
    /// Calls `starting` with the index of a target right before its connect
    /// starts. The first failure ends it, and comes with its target's index;
    /// the other connections are then in the group or on their way into it.
    ///
    /// The default connects one after another. A group may have several
    /// connects under way at once.
    fn add_connections(
        &mut self,
        targets: &[SocketAddr],
        starting: &mut dyn FnMut(usize),
    ) -> std::result::Result<Vec<usize>, (usize, Error)> {
        let connect = |(index, target)| {
            starting(index);
            self.add_connection(target).map_err(|error| (index, error))
        };
        targets.iter().enumerate().map(connect).collect()
    }

    /// Send all of `data` on `conn_id`
    ///
    /// Either every byte is handed to the transport or an error is returned;
    /// the transport spins while it would block. Returns the software
    /// timestamp and, when TX timestamps are on, the TX range used to
    /// correlate them.
    ///
    /// Unknown connection IDs return `Error::Connection`.
    fn send(&mut self, conn_id: usize, data: &[u8]) -> Result<SendReceipt>;

    /// Send a leading part of `data` on `conn_id` without waiting
    ///
    /// Hands the transport as many bytes as it takes now, possibly none,
    /// and reports how many, with the timestamp taken once it accepted them
    /// and their TX range. The caller keeps the rest, asks for
    /// [`Self::set_write_interest`], and sends it once `poll` reports the
    /// connection, so it can keep reading meanwhile. Bytes go on the wire as
    /// with `send`.
    ///
    /// The default sends all of `data` with `send`, which suits datagram
    /// transports: a datagram is sent whole or not at all.
    fn try_send(&mut self, conn_id: usize, data: &[u8]) -> Result<SendProgress> {
        let receipt = self.send(conn_id, data)?;
        Ok(SendProgress { accepted: data.len(), receipt })
    }

    /// Whether `poll` also reports `conn_id` while it can take more bytes
    ///
    /// Set it while a [`Self::try_send`] left bytes unsent, and clear it
    /// once they are sent: a writable connection would otherwise be reported
    /// by every `poll`. The default does nothing, for groups whose
    /// `try_send` takes every byte.
    fn set_write_interest(&mut self, _conn_id: usize, _interested: bool) -> Result<()> {
        Ok(())
    }

    /// Put everything sent since the last `flush` or `poll` on the wire
    ///
    /// Groups whose `send` transmits at once (kernel sockets) need nothing.
    /// A user-space stack may only queue in `send` and transmit here, so that
    /// a round of sends to many connections costs one pass of the stack
    /// rather than one per send. `poll` flushes too. The default does
    /// nothing.
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    /// Read the bytes available on `conn_id` into `buf`
    ///
    /// Non-blocking. Datagram transports read at most one datagram, which the
    /// kernel truncates to `buf`'s length.
    ///
    /// Unknown connection IDs return `Error::Connection`.
    fn recv(&mut self, conn_id: usize, buf: &mut [u8]) -> Result<RecvOutcome>;

    /// Like [`Self::recv`], with the user-space sample taken as `poll` returned.
    /// Built-in groups use its cycles for the whole batch, retaining the read's
    /// own kernel or NIC timestamp. `None` samples at read completion. Groups
    /// that supply their own timestamps can keep the default.
    fn recv_at(
        &mut self,
        conn_id: usize,
        buf: &mut [u8],
        _ready_at: Option<&Timestamp>,
    ) -> Result<RecvOutcome> {
        self.recv(conn_id, buf)
    }

    /// Timestamp of the byte at absolute stream `offset` in the most recent
    /// successful read. Keep `read`'s cycles and replace its kernel timestamp
    /// where the stream reports timestamps by byte range, including gaps.
    /// The default uses the read's timestamp for every byte.
    #[inline]
    fn recv_timestamp_at(&mut self, read: Timestamp, _offset: u64) -> Timestamp {
        read
    }

    /// Whether the group's connections carry datagrams rather than a byte stream
    ///
    /// A datagram group's `recv` returns exactly one whole message, so its
    /// boundaries are meaningful: the connection pool then parses each
    /// received datagram on its own instead of appending it to earlier
    /// unparsed bytes. Byte-stream groups (the default) return `false`.
    fn is_datagram(&self) -> bool {
        false
    }

    /// Whether a positive [`Self::poll`] timeout always spins, without sleeping.
    /// The worker can leave the spin up to the group until the next send.
    fn spins_in_poll(&self) -> bool {
        false
    }

    /// Wait for readable connections
    ///
    /// Clears `ready`, waits up to `timeout` (zero means do not wait), and
    /// fills it with the IDs of connections that are readable: data, EOF, or
    /// an error to report, and of connections with write interest (see
    /// [`Self::set_write_interest`]) that can take more bytes. This is the
    /// key efficiency gain: one syscall checks all connections.
    ///
    /// A signal can end the wait early, with whatever is ready by then; the
    /// caller polls again for the time it has left.
    ///
    /// Level-triggered: a connection keeps being reported until a `recv`
    /// returns `RecvOutcome::WouldBlock`, or while it has write interest and
    /// can take more bytes.
    fn poll(&mut self, timeout: Duration, ready: &mut Vec<usize>) -> Result<()>;

    /// Poll for TX timestamps from all connections
    ///
    /// TX timestamps arrive asynchronously (via the socket's error queue on
    /// Linux) after the data has been transmitted. This method clears `out`
    /// and fills it with the TX timestamps available now. Connections whose
    /// sends are all stamped already, or that report no TX timestamps, cost
    /// nothing.
    ///
    /// The default implementation (no TX timestamp support) leaves `out` empty.
    fn poll_tx_timestamps(&mut self, out: &mut Vec<TxTimestampInfo>) -> Result<()> {
        out.clear();
        Ok(())
    }

    /// Poll pending TX timestamps for a single connection.
    ///
    /// Default falls back to [`Self::poll_tx_timestamps`].
    fn poll_tx_timestamps_for(
        &mut self,
        _conn_id: usize,
        out: &mut Vec<TxTimestampInfo>,
    ) -> Result<()> {
        self.poll_tx_timestamps(out)
    }

    /// Close `conn_id`, whose peer closes it too, now that its last response
    /// was read ([`Self::close`] otherwise)
    ///
    /// The slot is free for [`Self::start_reconnect`] at once. A group may
    /// send its own FIN only after the peer's, so that the peer keeps the
    /// TIME-WAIT; the default closes at once.
    fn close_after_peer(&mut self, conn_id: usize) -> Result<()> {
        self.close(conn_id)
    }

    /// Close any existing socket at `conn_id` and initiate a non-blocking TCP
    /// connect to `target` reusing slot `conn_id`.
    ///
    /// Returns `Ok(true)` if immediately connected and ready for I/O, or
    /// `Ok(false)` if the handshake is in progress (poll will wake when ready,
    /// then call [`Self::finish_reconnect`]).
    fn start_reconnect(&mut self, _conn_id: usize, _target: &SocketAddr) -> Result<bool> {
        Err(Error::Connection("Transport does not support reconnect".to_string()))
    }

    /// Complete an in-progress non-blocking reconnect once `poll()` reports
    /// `conn_id` ready.
    ///
    /// Returns `Ok(true)` when ready for I/O, `Ok(false)` if still connecting,
    /// or `Err(Error::Connection(_))` if the handshake failed.
    fn finish_reconnect(&mut self, _conn_id: usize) -> Result<bool> {
        Err(Error::Connection("Transport does not support reconnect".to_string()))
    }

    /// Silence readable/writable interest while keeping the socket open to
    /// drain pending kernel TX timestamps from `MSG_ERRQUEUE` (avoids epoll
    /// spin on peer FIN). Default is a no-op.
    fn pause_io(&mut self, _conn_id: usize) -> Result<()> {
        Ok(())
    }

    /// How the group converted NIC timestamps to the [`time_ns`] clock, for
    /// groups that report [`KernelClock::NicCalibrated`] timestamps
    ///
    /// The default implementation (no such timestamps) returns `None`.
    fn clock_calibration(&self) -> Option<ClockCalibrationReport> {
        None
    }

    /// Start a fresh report without losing the active clock fit.
    fn reset_calibration_report(&mut self) {}

    /// Start [`NtcpCounters::drive_maxima`] anew for a window from `start_ns` on.
    fn open_ntcp_window(&mut self, _start_ns: u64) {}

    /// Close the ntcp window; called when the worker's load loop ends, also
    /// when it failed.
    fn close_ntcp_window(&mut self) {}

    /// Cumulative counters at a measurement boundary, for an ntcp worker.
    fn ntcp_counters(&self) -> Option<NtcpCounters> {
        None
    }

    /// Settings in effect and cumulative counts, for an RDMA worker.
    fn rdma_counters(&self) -> Option<RdmaCounters> {
        None
    }

    /// Cumulative TX packets of the whole NIC port, for the worker that
    /// publishes them (see [`NtcpCounters::dpdk_port_tx`]); `None` for the
    /// others. A failed read keeps the port and leaves the value `None`.
    ///
    /// The read can block the thread for milliseconds (mlx5 queries its NIC
    /// firmware), so call it only while no request is due or in flight.
    fn nic_tx_packets(&self) -> Option<(u16, Option<u64>)> {
        None
    }

    /// Cumulative receive drops of the NIC, and what they count over
    /// (`"DPDK port 0"`), for the group that reads them: one group per
    /// port where they are the port's totals, every group where they are
    /// its own queue's; `None` for the others, and for groups whose device
    /// counts none. A failed read keeps the scope and leaves the value
    /// `None`.
    ///
    /// The read can block the thread for milliseconds (mlx5 serves
    /// `imissed` with a system call), so call it only while no request is
    /// due or in flight.
    fn nic_rx_drops(&self) -> Option<(String, Option<NicRxDrops>)> {
        None
    }

    /// The local socket address of `conn_id`, while it is open
    ///
    /// An unconnected socket reports the address it is bound to, which may
    /// have an unspecified IP. The default implementation (groups without
    /// IP sockets) returns `None`.
    fn local_addr(&self, _conn_id: usize) -> Option<SocketAddr> {
        None
    }

    /// The peer's socket address of `conn_id`, while it is open
    ///
    /// The default implementation (groups without IP sockets) returns `None`.
    fn peer_addr(&self, _conn_id: usize) -> Option<SocketAddr> {
        None
    }

    /// Where the group meets the network, for diagnostics: the NIC queue a
    /// user-space stack runs on, for instance (`"DPDK port 0 queue 3"`)
    ///
    /// Queried only on cold diagnostic paths. The default implementation
    /// (groups on the kernel's sockets) returns `None`.
    fn endpoint(&self) -> Option<String> {
        None
    }

    /// Point-in-time transport diagnostics for `conn_id`, while it is open.
    ///
    /// Queried only on cold diagnostic paths (such as drain timeout).
    /// The default returns `None`.
    fn transport_info(&self, _conn_id: usize) -> Option<ConnectionTransportInfo> {
        None
    }

    /// Bytes that arrived for `conn_id` and that the next receives would
    /// return, while it is open; of a datagram transport, those of the next
    /// datagram. `None` where the transport cannot tell.
    ///
    /// Queried only on cold diagnostic paths: a connection that waits for a
    /// response has none if its server is silent, and some if this side
    /// missed that it became readable. The default takes them from
    /// [`Self::transport_info`].
    fn readable_bytes(&self, conn_id: usize) -> Option<usize> {
        self.transport_info(conn_id).map(|info| info.receive_used)
    }

    /// Number of connections in the group
    fn len(&self) -> usize;

    /// Check if group is empty
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Close a specific connection
    fn close(&mut self, conn_id: usize) -> Result<()>;

    /// Close all connections
    fn close_all(&mut self) -> Result<()>;

    /// Keep the transport going until it owes its peers no acknowledgment of
    /// what they sent, for a caller that then leaves it alone for a while.
    ///
    /// The default implementation returns at once: the kernel and RDMA devices
    /// acknowledge without the caller.
    fn settle(&mut self) -> Result<()> {
        Ok(())
    }

    /// Log the group's cumulative counters as [`Self::close_all`] does, for
    /// a thread that fails and returns without closing its connections
    ///
    /// Called only on that error path. The default implementation (groups
    /// with no counters of their own to log) logs nothing.
    fn log_counters(&self) {}

    /// Number of connections still closing when the linger deadline expired.
    /// Read after [`Self::close_all`]. Groups without this counter return `None`.
    fn close_linger_timeouts(&self) -> Option<u64> {
        None
    }
}

/// Factory for creating connection groups
///
/// Typically one connection group is created per thread. The factory is
/// `Send + Sync` so it can be shared across threads, with each thread
/// creating its own group.
pub trait TransportFactory: Send + Sync {
    /// The connection group type created by this factory
    type Group: ConnectionGroup;

    /// Create a new connection group
    ///
    /// Each group has its own poll/epoll instance. Create one per thread
    /// for optimal performance.
    fn create_group(&self) -> Result<Self::Group>;
}

// =============================================================================
// Module declarations
// =============================================================================

pub mod drive_gaps;
pub(crate) mod full_rows;
pub mod stack_samples;
// Connection-group code shared by the tcp, udp, and unix modules
mod group;
mod mux;
pub mod tcp;
mod timestamp;
pub mod udp;

#[cfg(unix)]
pub mod unix;

// Hardware timestamping helpers (Linux only)
// Used internally by tcp/udp modules for kernel timestamp support
#[cfg(target_os = "linux")]
pub mod hw_timestamp;

// User-space TCP transport (Linux only, opt-in)
#[cfg(all(target_os = "linux", feature = "ntcp"))]
pub mod ntcp;

// Byte streams over RDMA (Linux only, opt-in)
#[cfg(all(target_os = "linux", feature = "rdma"))]
pub mod rdma;

// =============================================================================
// Re-exports
// =============================================================================

pub use timestamp::{time_ns, KernelClock, KernelTimestamp, Timestamp};

#[cfg(target_os = "linux")]
pub use group::TimestampSource;

#[cfg(all(target_os = "linux", feature = "ntcp-af-xdp"))]
pub use ntcp::af_xdp::{
    NtcpAfXdpConfig, NtcpAfXdpFactory, NtcpAfXdpMember, NtcpAfXdpPort, XdpMode,
};
#[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
pub use ntcp::dpdk::{NtcpDpdkConfig, NtcpDpdkFactory, NtcpDpdkMember, NtcpDpdkPort};
#[cfg(all(target_os = "linux", feature = "ntcp-mlx5"))]
pub use ntcp::mlx5::{NtcpMlx5Config, NtcpMlx5Factory, NtcpMlx5Member, NtcpMlx5Port};
#[cfg(all(target_os = "linux", feature = "ntcp"))]
pub use ntcp::{NtcpBackend, NtcpConnectionGroup, NtcpTunFactory};
#[cfg(all(target_os = "linux", feature = "rdma"))]
pub use rdma::{RdmaConnectionGroup, RdmaTransportFactory};
pub use tcp::{TcpConnectionGroup, TcpTransportFactory};
pub use udp::{UdpConnectionGroup, UdpTransportFactory};
#[cfg(unix)]
pub use unix::{UnixConnectionGroup, UnixTransportFactory};

// Timestamp configuration (Linux only)
#[cfg(target_os = "linux")]
pub use tcp::TcpTimestampConfig;
#[cfg(target_os = "linux")]
pub use udp::UdpTimestampConfig;

// Hardware timestamping utilities (Linux only)
#[cfg(target_os = "linux")]
pub use hw_timestamp::{
    disable_nic_timestamping, enable_nic_timestamping, nic_timestamping_enabled,
};
