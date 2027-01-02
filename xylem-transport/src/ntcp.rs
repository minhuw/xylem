//! User-space TCP transport over ntcp (Linux only, `ntcp` feature)
//!
//! `NtcpConnectionGroup` runs every connection of a group on one
//! caller-driven ntcp [`Network`], generic over its packet backend (`P`). The
//! group drives the network from its own calls: `add_connection`, `poll`
//! and `close_all` advance the stack. `send` writes into it and then pushes
//! the connection's output ([`Network::push`]), as Linux's sendmsg ends in
//! tcp_push, so `flush` has nothing to transmit. What a push leaves (output
//! autocorking held, frames waiting for backend room, all that is written
//! after a push of a full burst) goes out from the next `poll`'s first
//! drive on, before it can sleep. When the stack has nothing
//! left to do, `poll` blocks on the backend's file descriptor, or keeps
//! driving a backend that has none (DPDK, AF_XDP).
//!
//! `NtcpTunFactory` builds groups over an existing Linux TUN device,
//! [`dpdk::NtcpDpdkFactory`] (`ntcp-dpdk` feature) over one queue pair of a
//! DPDK port, [`af_xdp::NtcpAfXdpFactory`] (`ntcp-af-xdp` feature) over an
//! AF_XDP socket on one queue of a network interface, and
//! [`mlx5::NtcpMlx5Factory`] (`ntcp-mlx5` feature) over one queue pair of a
//! ConnectX port driven by ntcp's own mlx5 driver. The `Network` is not
//! `Send`: it is built by `create_group` on the calling (worker) thread and
//! stays there.
//!
//! TCP only. Timestamps are user-space ones unless the group enables NIC
//! timestamps ([`NtcpConnectionGroup::enable_nic_timestamps`]), which needs
//! a backend with a device clock: then receives carry the NIC's RX hardware
//! timestamps and sends get ntcp's Scheduled TX timestamps, both on the
//! [`crate::time_ns`] clock ([`KernelClock::NicCalibrated`]).
//!
//! Each group sizes its network's buffer memory for the configured
//! connections and their maximum buffer sizes ([`set_memory_limit`],
//! [`NetworkConfig::memory_for_config`]). Send buffers start small and grow
//! with the connection's writes, and received data is charged frame by
//! frame while it waits to be read. A write refused memory waits like a
//! write to a full socket, and `close_all` warns if any did, or if received
//! data was pruned, collapsed or dropped for memory.
//!
//! Received frames: on DPDK, AF_XDP and mlx5, ntcp holds each received frame by
//! reference until the data it carries is read, within the backend's frame
//! budget F; past 3/4 F it copies arrivals and collapses held frames into
//! copies, and `close_all` warns if it did. TUN copies every frame.
//!
//! ICMP: ntcp answers Echo Requests and sends ICMP errors itself, within
//! Linux's rate limits; `close_all` warns if any of them was not sent.

use crate::drive_gaps::hooks as drive_gaps;
use crate::full_rows::Tcp;
use crate::stack_samples::{self, Moves};
use crate::{
    ClockCalibrationReport, Closer, ConnectionGroup, ConnectionTransportInfo, Error, KernelClock,
    KernelTimestamp, NicCount, NicRxDrops, NtcpCounters, RecvOutcome, Result, SendProgress,
    SendReceipt, Timestamp, TransportFactory, TxRange, TxTimestampInfo,
};
use ntcp_io::{ClockDescriptor, DeviceCounters, Measurement, PacketIo};
use ntcp_io_dpdk::{bracketed_reading, ClockCalibration};
use ntcp_native::{
    BlockReason, CloseReason, ConnId, Counters, DriveReport, Event, FastPathExitReason,
    FastPathGraduateRejectReason, FastPathRxFallbackReason, FastPathTxFallbackReason,
    IcmpOutputCounters, Network, NetworkConfig, ReadOutcome, RxReadTimestamps, SharedNeighbors,
    State, TimestampClock, TimestampEvent, TxTimestampEvent, TxTimestampOutcome,
    TxTimestampRequest, TxTimestampSource, TxTimestampStage, WorkBudget, WriteOptions, PUSH_FRAMES,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::hash::Hash;
use std::io::{self, Read};
use std::net::{IpAddr, SocketAddr};
use std::os::fd::{AsRawFd, RawFd};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(feature = "ntcp-af-xdp")]
pub mod af_xdp;
#[cfg(feature = "ntcp-dpdk")]
pub mod dpdk;
#[cfg(feature = "ntcp-mlx5")]
pub mod mlx5;

/// Default work per category (received packets, transmitted packets, timers,
/// reclaimed buffers) in one `Network::drive` call
///
/// ntcp's own examples use 64 per category; revisit if ntcp recommends
/// other values. A drive that hits a limit reports `more_work`, so the group
/// drives again before it blocks.
const WORK_BUDGET: WorkBudget = WorkBudget::new(64, 64, 64, 64);

/// Number of events taken from the network per `drain_events` call
const EVENT_BATCH: usize = 64;

/// Number of TX timestamp records taken per `drain_timestamps` call
const TIMESTAMP_BATCH: usize = 16;

/// How long `add_connection` waits for the handshake, like the kernel TCP
/// group's effective connect timeout (50 polls of 100 ms)
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long `send` keeps retrying while ntcp's send buffer is full
pub const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// How long `close_all` waits for peer FINs and drives the final ACKs
pub const DEFAULT_CLOSE_LINGER: Duration = Duration::from_millis(200);

/// How long `close_after_peer` waits for the peer's FIN before the run
/// fails: a lost FIN comes again within it, after 200 ms, then 400 ms, ...
const FIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Connection limit of a TUN factory's stacks unless set with
/// [`NtcpTunFactory::with_max_connections`]
///
/// Kept small on purpose: at the pinned ntcp revision each `drive` scans
/// every connection slot, about 0.45 us per slot in a release build (ntcp's
/// default of 1024 costs ~460 us per drive).
pub const DEFAULT_MAX_CONNECTIONS: usize = 64;

/// Timebase of the ticks passed to ntcp: nanoseconds from [`crate::time_ns`]
const UNITS_PER_SECOND: u64 = 1_000_000_000;

/// RX timestamp ranges kept per connection with NIC timestamps
///
/// Each unread segment takes one: ntcp joins neighbours only if their
/// timestamps are equal, and a NIC's are not. With all taken, ntcp drops the
/// timestamp of the segment that arrives, so a response read late can lose
/// its last byte's timestamp. This many hold a response of
/// 128 KiB at an MTU of 1500, however late it is read: 91 full segments, or
/// 96 from a server that writes 4 KiB at a time. They take 10 KiB a
/// connection (80 bytes each) from its start, and ntcp compares each
/// arriving segment's timestamp with those held.
pub const NIC_RX_TIMESTAMP_RANGES: usize = 128;

/// TX timestamp records per connection with NIC timestamps beyond one per
/// request in flight: a send split over several writes requests one per
/// write, and records free only when the group drains them
pub const NIC_TX_TIMESTAMP_SPARE: usize = 4;

/// Paired clock readings in a NIC clock calibration's sliding window
const CALIBRATION_WINDOW: usize = 32;

/// Minimum time between paired clock readings after startup (ticks)
const CALIBRATION_PERIOD: u64 = UNITS_PER_SECOND;

/// Device clock reads per paired reading, of which the one bracketed most
/// tightly by the group's clock is kept
const CALIBRATION_READS: usize = 3;

/// Paired clock readings taken when NIC timestamps are enabled, and the
/// time between them, so that the first receives already have a fit
///
/// Three readings fit, but ntcp's fit rejects outliers only from four on:
/// a few more keep one disturbed reading out of the first fit.
const CALIBRATION_SEED_SAMPLES: usize = 8;
const CALIBRATION_SEED_SPACING: Duration = Duration::from_millis(15);

fn now_ticks() -> u64 {
    crate::time_ns()
}

fn ticks(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

// =============================================================================
// Packet backends
// =============================================================================

/// Reads the cumulative TX packets of a NIC port, keyed by port as
/// [`NtcpBackend::nic_tx_packets`] keys them
pub(crate) type NicTxReader = Box<dyn Fn() -> (u16, io::Result<u64>)>;

/// A packet backend an ntcp group can run on
pub trait NtcpBackend: PacketIo {
    /// Whether the receive counts of the backend's device counters
    /// (`rx_nombuf`, `rx_missed`) are its port's totals over every queue,
    /// as DPDK's are, rather than this queue's own (an AF_XDP socket's)
    const RX_COUNTERS_PER_PORT: bool = false;

    /// Whether every receive poll calls `drive_gaps::polled`
    const RX_POLLS_STAMPED: bool = false;

    /// A file descriptor that becomes readable when packets arrive (and
    /// writable when a blocked transmit can proceed), for `poll` to sleep
    /// on; `None` makes `poll` busy-poll the backend instead
    fn wait_fd(&self) -> Option<RawFd>;

    /// This queue's cumulative `tx_nombuf` from software alone, without a
    /// device query. `None` if the backend does not track it.
    fn queue_tx_nombuf(&self) -> Option<u64> {
        None
    }

    /// Cumulative device TX packets for the whole DPDK port, sampled by its
    /// queue 0 worker only. A read error is distinct from a successful zero.
    fn nic_tx_packets(&self) -> Option<(u16, io::Result<u64>)> {
        None
    }

    /// The receive drops of the backend's device counters, and what they
    /// count over, for one member per port where they are the port's
    /// ([`Self::RX_COUNTERS_PER_PORT`]: its queue 0) and for every member
    /// where they are its own; `None` for the others, and for a backend
    /// whose device counts none (TUN). A read error is distinct from a
    /// successful zero.
    fn nic_rx_drops(&self) -> Option<(String, io::Result<NicRxDrops>)> {
        None
    }

    /// Where the backend meets the network, for diagnostics (see
    /// [`ConnectionGroup::endpoint`]); `None` by default
    fn endpoint(&self) -> Option<String> {
        None
    }

    /// The clock of the backend's RX hardware timestamps, if it reports any
    fn device_clock(&self) -> Option<ClockDescriptor> {
        None
    }

    /// The current time of [`device_clock`](Self::device_clock), in its units
    fn read_device_clock(&self) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "the packet backend has no device clock",
        ))
    }
}

impl NtcpBackend for ntcp_io_tun::Tun {
    fn wait_fd(&self) -> Option<RawFd> {
        Some(self.as_raw_fd())
    }
}

/// The receive drops of a backend's device counters, for
/// [`NtcpBackend::nic_rx_drops`]
impl From<DeviceCounters> for NicRxDrops {
    fn from(counters: DeviceCounters) -> Self {
        Self {
            rx_missed: match counters.rx_missed {
                Measurement::Measured(count) => NicCount::Measured(count),
                Measurement::Unmeasured(reason) => NicCount::Unmeasured(reason.into_owned()),
            },
            rx_missed_source: None,
            rx_nombuf: counters.rx_nombuf,
        }
    }
}

// =============================================================================
// Slot table
// =============================================================================

/// What the group knows about one connection between calls
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct SlotState {
    /// The handshake completed (`Connected` event); only `add_connection`
    /// and `finish_reconnect` read it
    connected: bool,
    /// Data may be waiting: set by `Readable` events, cleared by a receive
    /// that found nothing (or that did not fill the caller's buffer)
    readable: bool,
    /// The peer's FIN has been read
    eof: bool,
    /// The connection ended (`Closed` event or network stopped); a receive
    /// reports what is left and then the error
    closed: bool,
    /// The caller waits to send more (`set_write_interest`)
    write_interest: bool,
    /// Writes may be accepted: set once the handshake completed, cleared by
    /// a write that would block, set again by the `Writable` event ntcp
    /// latches after one
    writable: bool,
}

impl SlotState {
    fn ready(&self) -> bool {
        self.readable || self.eof || self.closed || (self.write_interest && self.writable)
    }
}

struct Slot<H> {
    /// `None` once the connection was closed locally or failed to connect
    handle: Option<H>,
    state: SlotState,
    /// The id is on the table's ready list
    queued: bool,
}

/// Maps xylem connection ids to ntcp handles (`H`) and keeps each
/// connection's readiness
///
/// Ids are indices that start at 0 and are never given to another
/// `add_connection`, like the kernel groups' ids, even after a connection
/// closes or fails to connect. A reconnect opens a new connection under its
/// old id. Events name connections by handle, which ntcp never reuses, and a
/// closed connection's handle maps to no id: its late events reach nobody.
///
/// Readiness is kept like epoll's ready list: a connection that becomes
/// ready is appended once, and entries that stopped being ready (or whose
/// connection closed) leave the list when it is next read. Finding the ready
/// connections costs time per ready connection, not per connection.
struct SlotTable<H> {
    slots: Vec<Slot<H>>,
    by_handle: HashMap<H, usize>,
    live: usize,
    /// Ids that became ready, in that order, each at most once (`queued`)
    ready: Vec<usize>,
}

impl<H: Copy + Eq + Hash> SlotTable<H> {
    fn new() -> Self {
        Self {
            slots: Vec::new(),
            by_handle: HashMap::new(),
            live: 0,
            ready: Vec::new(),
        }
    }

    /// Reserve the next id for a connection that is not open yet
    fn reserve(&mut self) -> usize {
        self.slots.push(Slot {
            handle: None,
            state: SlotState::default(),
            queued: false,
        });
        self.slots.len() - 1
    }

    /// Attach the open connection `handle` to the id, which is reserved or
    /// whose connection closed; nothing of an earlier connection's state stays
    fn open(&mut self, id: usize, handle: H) {
        let slot = &mut self.slots[id];
        debug_assert!(slot.handle.is_none());
        slot.handle = Some(handle);
        slot.state = SlotState::default();
        self.by_handle.insert(handle, id);
        self.live += 1;
    }

    /// The handle of a live connection
    fn handle(&self, id: usize) -> Result<H> {
        match self.slots.get(id) {
            Some(Slot { handle: Some(handle), .. }) => Ok(*handle),
            Some(_) => Err(Error::Connection("Connection closed".to_string())),
            None => Err(Error::Connection("Connection not found".to_string())),
        }
    }

    /// The id of a live connection's handle
    fn id(&self, handle: &H) -> Option<usize> {
        self.by_handle.get(handle).copied()
    }

    fn state_mut(&mut self, id: usize) -> &mut SlotState {
        &mut self.slots[id].state
    }

    /// Put `id` on the ready list unless it is there already
    fn enqueue(&mut self, id: usize) {
        let slot = &mut self.slots[id];
        if !slot.queued {
            slot.queued = true;
            self.ready.push(id);
        }
    }

    /// Whether data may be waiting on `id`
    fn set_readable(&mut self, id: usize, readable: bool) {
        self.slots[id].state.readable = readable;
        if readable {
            self.enqueue(id);
        }
    }

    /// The peer's FIN has been read on `id`
    fn set_eof(&mut self, id: usize) {
        self.slots[id].state.eof = true;
        self.enqueue(id);
    }

    /// Forget a connection; returns its handle if it was live
    fn remove(&mut self, id: usize) -> Option<H> {
        let handle = self.slots.get_mut(id)?.handle.take()?;
        self.by_handle.remove(&handle);
        self.live -= 1;
        Some(handle)
    }

    /// The handshake completed; a reconnect waits for it with write
    /// interest, as for a kernel socket
    fn on_connected(&mut self, handle: H) {
        if let Some(&id) = self.by_handle.get(&handle) {
            self.slots[id].state.connected = true;
            self.set_writable(id, true);
        }
    }

    /// Returns whether the handle has an id: false once closed locally
    fn on_readable(&mut self, handle: H) -> bool {
        let Some(&id) = self.by_handle.get(&handle) else {
            return false;
        };
        self.set_readable(id, true);
        true
    }

    /// Whether writes on `id` may be accepted
    fn set_writable(&mut self, id: usize, writable: bool) {
        self.slots[id].state.writable = writable;
        if writable && self.slots[id].state.write_interest {
            self.enqueue(id);
        }
    }

    /// Whether `id` is reported while writes may be accepted
    fn set_write_interest(&mut self, id: usize, interested: bool) {
        self.slots[id].state.write_interest = interested;
        if interested && self.slots[id].state.writable {
            self.enqueue(id);
        }
    }

    fn on_writable(&mut self, handle: H) {
        if let Some(&id) = self.by_handle.get(&handle) {
            self.set_writable(id, true);
        }
    }

    /// The connection ended; bytes may still be buffered before its end.
    /// Returns whether the handle has an id: false once closed locally
    fn on_closed(&mut self, handle: H) -> bool {
        let Some(&id) = self.by_handle.get(&handle) else {
            return false;
        };
        let state = &mut self.slots[id].state;
        state.readable = true;
        state.closed = true;
        self.enqueue(id);
        true
    }

    /// The whole network stopped: every live connection has ended
    fn on_stopped(&mut self) {
        for id in 0..self.slots.len() {
            if self.slots[id].handle.is_some() {
                let state = &mut self.slots[id].state;
                state.readable = true;
                state.closed = true;
                self.enqueue(id);
            }
        }
    }

    /// Drop the ready list's entries that are no longer live and ready
    fn prune(&mut self) {
        let slots = &mut self.slots;
        self.ready.retain(|&id| {
            let slot = &mut slots[id];
            let keep = slot.handle.is_some() && slot.state.ready();
            slot.queued = keep;
            keep
        });
    }

    fn any_ready(&mut self) -> bool {
        self.prune();
        !self.ready.is_empty()
    }

    /// Clear `ready` and fill it with the ids of live connections to report,
    /// in the order they became ready
    fn collect_ready(&mut self, ready: &mut Vec<usize>) {
        self.prune();
        ready.clear();
        ready.extend_from_slice(&self.ready);
    }

    fn live_handles(&self) -> impl Iterator<Item = (usize, H)> + '_ {
        self.slots.iter().enumerate().filter_map(|(id, s)| s.handle.map(|h| (id, h)))
    }

    fn len(&self) -> usize {
        self.live
    }
}

// =============================================================================
// Closing connections
// =============================================================================

/// Connections without an id that still hold one of the stack's connection
/// slots, until their close handshake is done; one in TIME-WAIT holds only
/// its port
#[derive(Default)]
struct Closing {
    /// Closed locally, until their `Closed` event
    closed: HashSet<ConnId>,
    /// Open until the peer's FIN arrives (`close_after_peer`)
    awaiting_fin: HashSet<ConnId>,
    /// When each awaited FIN is overdue, earliest first; an entry outlives
    /// its wait until it is first
    fin_deadlines: VecDeque<(u64, ConnId)>,
}

impl Closing {
    /// Close `conn` once the peer's FIN arrived, due by `deadline`; returns
    /// whether it closed already
    fn await_fin<P: PacketIo>(
        &mut self,
        network: &mut Network<P>,
        conn: ConnId,
        deadline: u64,
    ) -> bool {
        self.awaiting_fin.insert(conn);
        self.fin_deadlines.push_back((deadline, conn));
        self.read_to_fin(network, conn)
    }

    /// Discard what arrived on `conn` if it awaits the peer's FIN, and close
    /// it if the FIN did; returns whether it closed
    fn read_to_fin<P: PacketIo>(&mut self, network: &mut Network<P>, conn: ConnId) -> bool {
        if !self.awaiting_fin.contains(&conn) {
            return false;
        }
        let mut surplus = [0; 256];
        loop {
            match network.try_read(conn, &mut surplus) {
                Ok(ReadOutcome::Data { .. } | ReadOutcome::EmptyBuffer) => {}
                // The refused read arms Readable, which the FIN raises
                Err(e) if e.is_would_block() => return false,
                Ok(ReadOutcome::Eof) | Err(_) => break,
            }
        }
        self.awaiting_fin.remove(&conn);
        // The FIN goes out on the next drive
        if network.close(conn).is_ok() {
            self.closed.insert(conn);
        }
        true
    }

    /// `conn` ended; the stack frees its slot only once it is closed locally
    fn on_closed<P: PacketIo>(&mut self, network: &mut Network<P>, conn: ConnId) {
        if self.awaiting_fin.remove(&conn) {
            let _ = network.close(conn);
        }
        self.closed.remove(&conn);
    }

    /// A connection whose FIN is overdue at `now`, if any
    fn overdue(&mut self, now: u64) -> Option<ConnId> {
        while let Some(&(deadline, conn)) = self.fin_deadlines.front() {
            if self.awaiting_fin.contains(&conn) {
                return (deadline <= now).then_some(conn);
            }
            self.fin_deadlines.pop_front();
        }
        None
    }

    /// Close every connection that awaits the peer's FIN
    fn give_up_fins<P: PacketIo>(&mut self, network: &mut Network<P>) {
        for conn in self.awaiting_fin.drain() {
            if network.close(conn).is_ok() {
                self.closed.insert(conn);
            }
        }
    }
}

// =============================================================================
// NIC timestamps
// =============================================================================

/// The NIC clock of a group with NIC timestamps, fitted to the group's ticks
struct NicClock {
    /// Clock of the backend's RX hardware timestamps
    clock: ClockDescriptor,
    calibration: ClockCalibration,
    /// Tick of the next paired reading
    next_sample: u64,
    /// Largest inlier residual of any fit so far, in ticks (nanoseconds)
    max_residual: Option<f64>,
    rejected_samples: u64,
    converted: u64,
    unconverted: u64,
    /// Sorted spans of the last read, shared by all connections in the group.
    rx_ranges: Box<[RxReadTimestamps]>,
    rx_count: usize,
    rx_end: u64,
    /// Last span converted for a message, keyed by its exclusive end.
    rx_cached: (u64, Option<KernelTimestamp>),
}

impl NicClock {
    /// Add one paired reading: the device clock and the group's clock at
    /// the same moment
    fn push(&mut self, caller: u64, device: u64) {
        if self.calibration.push(caller, device).is_err() {
            self.rejected_samples += 1;
            return;
        }
        if let Some(fit) = self.calibration.fit() {
            let residual = fit.max_residual();
            self.max_residual = Some(self.max_residual.map_or(residual, |max| max.max(residual)));
        }
    }

    /// A hardware timestamp on the group's clock, if it belongs to this NIC
    /// and a fit exists.
    fn convert<P: PacketIo>(
        &self,
        network: &Network<P>,
        stamps: Option<&RxReadTimestamps>,
    ) -> Option<KernelTimestamp> {
        let nanos = stamps
            .and_then(|stamps| stamps.timestamps.hardware)
            .filter(|stamp| network.backend_clock(stamp.clock) == Some(self.clock))
            .and_then(|stamp| self.calibration.to_caller(stamp.value))?;
        Some(KernelTimestamp { nanos, clock: KernelClock::NicCalibrated })
    }

    fn report(&self) -> ClockCalibrationReport {
        let fit = self.calibration.fit();
        ClockCalibrationReport {
            ns_per_tick: fit.map(|fit| fit.rate()),
            residual_rms_ns: fit.map(|fit| fit.residual_rms()),
            max_residual_ns: self.max_residual,
            inliers: fit.map_or(0, |fit| fit.inliers()),
            outliers: fit.map_or(0, |fit| fit.outliers()),
            rejected_samples: self.rejected_samples,
            converted: self.converted,
            unconverted: self.unconverted,
        }
    }
}

// =============================================================================
// Connection group
// =============================================================================

fn network_error(context: &str, e: ntcp_native::Error) -> Error {
    match e {
        ntcp_native::Error::Backend(e) => {
            Error::Io(io::Error::new(e.kind(), format!("{context}: ntcp packet backend: {e}")))
        }
        e @ ntcp_native::Error::LimitTooSmall { .. } => Error::Config(format!("{context}: {e}")),
        ntcp_native::Error::NoMemory => Error::Io(io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!("{context}: ntcp buffer memory exhausted (ENOMEM)"),
        )),
        ntcp_native::Error::AddressNotAvailable => Error::Io(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!("{context}: no ephemeral port is left for this destination (EADDRNOTAVAIL)"),
        )),
        ntcp_native::Error::ConnectionClosed(reason) => {
            closed_error(format!("{context}: connection closed ({})", reason_text(reason)), reason)
        }
        e => Error::Connection(format!("{context}: {e}")),
    }
}

fn reason_text(reason: Option<CloseReason>) -> String {
    reason.map_or_else(|| "no reason".to_string(), |r| format!("{r:?}"))
}

/// Who ended a connection that closed with `reason`, if the reason tells
///
/// The peer, for a reset (`Reset`), a close (`Normal`) or a timeout
/// (`TimedOut`): under xylem only the peer's silence times a connection out
/// (the retransmission or user timeout, R2, the SYN's limit, keepalive),
/// since ntcp-native sets no application timeout and never resumes a
/// suspended clock, the other causes of `TimedOut`. The client's own stack,
/// for an abort (`Aborted`), which only it makes: the fast path's, of a
/// connection whose sequence state contradicts itself
/// ([`FAST_PATH_ABORTS`]), an abort of its own, or abandoned output. Neither for a network error
/// (`NetworkError`, a hard ICMP error or the local neighbour's failure) or
/// no reason.
///
/// `TimedOut` is the peer's only while xylem sets neither
/// `Endpoint::set_application_timeout` nor `set_user_timeout`: ntcp's
/// application-deadline timeouts (connection.rs:6997,
/// connection_local_repair.rs:247/290/336 and the application half of
/// connection.rs:17564 at f51c6a52) are the client's own, so setting either
/// means this mapping must change.
fn closer(reason: Option<CloseReason>) -> Option<Closer> {
    match reason? {
        CloseReason::Reset | CloseReason::Normal | CloseReason::TimedOut => Some(Closer::Peer),
        CloseReason::Aborted => Some(Closer::Local),
        CloseReason::NetworkError => None,
    }
}

/// The error `message` of a connection that closed with `reason`,
/// attributed as [`closer`] tells
fn closed_error(message: String, reason: Option<CloseReason>) -> Error {
    match closer(reason) {
        Some(closer) => Error::Closed(closer, message),
        None => Error::Connection(message),
    }
}

/// Read 32 bytes from the kernel CSPRNG for ntcp's TCP secret
fn random_secret() -> Result<[u8; 32]> {
    let mut secret = [0; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut secret)?;
    Ok(secret)
}

/// Deadlines on the group's monotonic nanosecond clock. A zero interval disables logging.
struct CounterLog {
    interval_ns: u64,
    next_ns: Option<u64>,
}

impl CounterLog {
    fn new(interval: Duration) -> Self {
        Self {
            interval_ns: ticks(interval),
            next_ns: (!interval.is_zero()).then_some(0),
        }
    }

    fn due(&mut self, now: u64) -> bool {
        if self.next_ns.is_some_and(|next| now >= next) {
            self.next_ns = now.checked_add(self.interval_ns);
            true
        } else {
            false
        }
    }
}

/// A group of connections on one ntcp network
///
/// Generic over the packet backend: `poll` sleeps on the backend's file
/// descriptor, or busy-polls a backend that has none.
pub struct NtcpConnectionGroup<P: NtcpBackend> {
    network: Network<P>,
    receive_burst: usize,
    slots: SlotTable<ConnId>,
    /// Connections that gave up their id but not yet their stack slot
    closing: Closing,
    /// Cumulative number of connections still waiting for that handshake at the linger deadline
    close_linger_timeouts: u64,
    /// Discards a test counts in the network's at teardown, for those no
    /// test traffic reaches
    #[cfg(test)]
    test_drops: ntcp::DropCounts,
    /// Reused buffer for `drain_events`
    events: Vec<Event>,
    /// Reused buffer for `drain_timestamps`, created with the first
    /// connection (its placeholder records need a real `ConnId`)
    stamp_records: Vec<TimestampEvent>,
    /// TX timestamps drained from the network until `poll_tx_timestamps`
    /// takes them
    tx_stamps: Vec<TxTimestampInfo>,
    /// Present once NIC timestamps are enabled
    nic: Option<NicClock>,
    /// Reads the NIC port's TX packets in place of the backend's
    /// [`NtcpBackend::nic_tx_packets`], for a backend whose queue does not
    /// know its port's netdev (mlx5)
    nic_tx_reader: Option<NicTxReader>,
    /// RX descriptors of the member's queue, as its device granted them
    /// ([`NtcpCounters::rx_desc`])
    rx_desc: Option<u16>,
    /// A push since the last drive left work for a drive (`more_work`), or a
    /// close did, which the network's next deadline does not cover
    push_work: bool,
    /// Defer pushes on every connection until the next drive polls RX
    push_full: bool,
    /// The last drive left a frame waiting for backend room
    tx_blocked: bool,
    /// The last tick passed to ntcp, which rejects time going backwards
    last_tick: u64,
    /// Source of ticks; tests replace it
    clock: fn() -> u64,
    connect_timeout: Duration,
    send_timeout: Duration,
    close_linger: Duration,
    counter_log: CounterLog,
    /// Positive receipts from the native scalar try_write API, across all connections.
    tx_accepted_writes: u64,
    /// Connections the network opened, reconnects included
    opened: u64,
    /// Total `service()` iterations in `poll()`
    polls: u64,
    /// `poll()` iterations with no packet, reclaim, event, or readiness work
    empty_polls: u64,
    /// Cumulative nanoseconds spent in empty `poll()` iterations
    empty_poll_ns: u64,
    drive_maxima: crate::DriveMaxima,
    /// `last_tick` on first `poll()` entry
    first_poll_ns: Option<u64>,
    /// `last_tick` on most recent `poll()` exit
    last_poll_ns: u64,
}

impl<P: NtcpBackend> NtcpConnectionGroup<P> {
    /// Build the network on the calling thread
    ///
    /// Sets the config's timebase to nanoseconds, the unit of the ticks this
    /// group passes, replaces its limit for buffer memory with the one for
    /// its `tcp.max_connections` connections ([`set_memory_limit`]), and
    /// generates the TCP secret from `/dev/urandom`.
    pub fn new(mut config: NetworkConfig, io: P) -> Result<Self> {
        set_memory_limit(&mut config, &io)?;
        Self::build(config, io, None)
    }

    /// Build the network on the calling thread as a member of the shared
    /// neighbour table of an Ethernet port, like [`new`](Self::new)
    ///
    /// Every member's ticks come from [`crate::time_ns`], so `neighbors`
    /// must count nanoseconds.
    pub fn with_shared_neighbors(
        mut config: NetworkConfig,
        io: P,
        neighbors: &SharedNeighbors,
    ) -> Result<Self> {
        set_memory_limit(&mut config, &io)?;
        Self::build(config, io, Some(neighbors))
    }

    /// Build the network with the limit for buffer memory that `config` names
    fn build(
        mut config: NetworkConfig,
        io: P,
        neighbors: Option<&SharedNeighbors>,
    ) -> Result<Self> {
        config.tcp.connection.timebase.units_per_second = UNITS_PER_SECOND;
        let now = now_ticks();
        let secret = random_secret()?;
        let network = match neighbors {
            Some(neighbors) => Network::with_shared_neighbors(config, io, secret, now, neighbors),
            None => Network::new(config, io, secret, now),
        }
        .map_err(|e| network_error("ntcp network setup", e))?;
        tracing::info!("{}", stack_line(network.config()));
        let counters_interval = if std::env::var("XYLEM_NTCP_COUNTERS").as_deref() == Ok("1") {
            Duration::from_secs(1)
        } else {
            Duration::ZERO
        };
        Ok(Self {
            network,
            receive_burst: WORK_BUDGET.receive,
            slots: SlotTable::new(),
            closing: Closing::default(),
            close_linger_timeouts: 0,
            #[cfg(test)]
            test_drops: ntcp::DropCounts::default(),
            events: vec![Event::NetworkStopped; EVENT_BATCH],
            stamp_records: Vec::new(),
            tx_stamps: Vec::new(),
            nic: None,
            nic_tx_reader: None,
            rx_desc: None,
            push_work: false,
            push_full: false,
            tx_blocked: false,
            last_tick: now,
            clock: now_ticks,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            send_timeout: DEFAULT_SEND_TIMEOUT,
            close_linger: DEFAULT_CLOSE_LINGER,
            counter_log: CounterLog::new(counters_interval),
            tx_accepted_writes: 0,
            opened: 0,
            polls: 0,
            empty_polls: 0,
            empty_poll_ns: 0,
            drive_maxima: Default::default(),
            first_poll_ns: None,
            last_poll_ns: 0,
        })
    }

    /// Timestamp sends and receives with the NIC's clock
    ///
    /// Needs a backend with a device clock that reports RX hardware
    /// timestamps, and a network config with `rx_timestamp_ranges` (e.g.
    /// [`NIC_RX_TIMESTAMP_RANGES`]) and `tx_timestamp_phases` (a connection's
    /// most requests in flight plus [`NIC_TX_TIMESTAMP_SPARE`]). From then
    /// on each send requests ntcp's Scheduled TX timestamp, reported by
    /// `poll_tx_timestamps`. Reads and individual responses use the RX hardware
    /// timestamp of their own last byte, converted to the group's clock with
    /// a fit from paired clock readings. Takes the first readings before
    /// it returns (about 100 ms), so that receives right after it have a fit.
    pub fn enable_nic_timestamps(&mut self) -> Result<()> {
        let config = self.network.config();
        if config.rx_timestamp_ranges == 0 || config.tx_timestamp_phases == 0 {
            return Err(Error::Config(
                "NIC timestamps need rx_timestamp_ranges and tx_timestamp_phases in the ntcp \
                 network config"
                    .to_string(),
            ));
        }
        let clock = self.network.backend().device_clock().ok_or_else(|| {
            Error::Config(
                "NIC timestamps need a packet backend with RX hardware timestamps".to_string(),
            )
        })?;
        let calibration =
            ClockCalibration::new(CALIBRATION_WINDOW).expect("the window is within ntcp's bounds");
        let empty = RxReadTimestamps {
            start: 0,
            end: 0,
            timestamps: Default::default(),
        };
        let mut nic = NicClock {
            clock,
            calibration,
            next_sample: 0,
            max_residual: None,
            rejected_samples: 0,
            converted: 0,
            unconverted: 0,
            rx_ranges: vec![empty; config.rx_timestamp_ranges].into_boxed_slice(),
            rx_count: 0,
            rx_end: 0,
            rx_cached: (0, None),
        };
        for sample in 0..CALIBRATION_SEED_SAMPLES {
            if sample > 0 {
                std::thread::sleep(CALIBRATION_SEED_SPACING);
            }
            let (caller, device) = self.read_clocks()?;
            nic.push(caller, device);
        }
        nic.next_sample = self.now().saturating_add(CALIBRATION_PERIOD);
        self.nic = Some(nic);
        Ok(())
    }

    /// Read the NIC port's TX packets with `read`
    /// ([`ConnectionGroup::nic_tx_packets`]) rather than through the backend
    #[cfg(any(test, feature = "ntcp-mlx5"))]
    pub(crate) fn set_nic_tx_reader(&mut self, read: NicTxReader) {
        self.nic_tx_reader = Some(read);
    }

    /// Report `rx_desc` as the RX descriptors that the device granted
    /// ([`NtcpCounters::rx_desc`]); without a call the group reports none
    #[cfg(any(test, feature = "ntcp-dpdk", feature = "ntcp-mlx5"))]
    pub(crate) fn set_rx_desc(&mut self, rx_desc: Option<u16>) {
        self.rx_desc = rx_desc;
    }

    /// Set how long `add_connection` waits for the handshake
    pub fn set_connect_timeout(&mut self, timeout: Duration) {
        self.connect_timeout = timeout;
    }

    /// Set how long `send` retries while the send buffer is full
    pub fn set_send_timeout(&mut self, timeout: Duration) {
        self.send_timeout = timeout;
    }

    /// Set how long `close_all` drives the network after closing
    pub fn set_close_linger(&mut self, linger: Duration) {
        self.close_linger = linger;
    }

    /// Limit the packets received in one `Network::drive` call.
    pub fn set_receive_burst(&mut self, packets: usize) {
        self.receive_burst = packets;
    }

    /// Override the interval for logging cumulative network counters during polling.
    /// Zero disables the log. A positive interval starts with a baseline on the next poll.
    pub fn set_counters_interval(&mut self, interval: Duration) {
        self.counter_log = CounterLog::new(interval);
    }

    /// The underlying ntcp network
    pub fn network(&self) -> &Network<P> {
        &self.network
    }

    /// The tick to pass to ntcp: the clock, but never below the last tick
    /// passed, since ntcp fails a drive whose time went backwards (the TSC
    /// clock of `time_ns` may step back when the thread changes CPU)
    fn now(&mut self) -> u64 {
        self.last_tick = self.last_tick.max((self.clock)());
        self.last_tick
    }

    /// `network_error`, and for `Stopped` the failure that stopped the
    /// network: a drive that fails for anything else stops the network
    /// first, and every later call only says `Stopped`
    fn network_error(&self, context: &str, e: ntcp_native::Error) -> Error {
        match (&e, self.network.failure()) {
            (ntcp_native::Error::Stopped, Some(failure)) => {
                Error::Closed(Closer::Local, format!("{context}: {e}: {failure}"))
            }
            (ntcp_native::Error::Stopped, None) => {
                Error::Closed(Closer::Local, format!("{context}: {e}"))
            }
            _ => network_error(context, e),
        }
    }

    /// The tick `timeout` from now
    fn deadline_after(&mut self, timeout: Duration) -> u64 {
        self.now().saturating_add(ticks(timeout))
    }

    /// One paired reading of the group's clock and the device clock: the
    /// device clock read a few times between two reads of the group's
    /// clock, keeping the narrowest bracket and its midpoint (an interrupt
    /// or preemption between the reads widens one and moves its midpoint)
    fn read_clocks(&self) -> Result<(u64, u64)> {
        let backend = self.network.backend();
        bracketed_reading(CALIBRATION_READS, self.clock, || backend.read_device_clock())
            .map_err(|e| Error::Io(io::Error::new(e.kind(), format!("read the NIC clock: {e}"))))
    }

    /// Take a paired clock reading for the NIC clock calibration when one
    /// is due
    fn sample_clock(&mut self, now: u64) -> Result<()> {
        match &self.nic {
            Some(nic) if now >= nic.next_sample => {}
            _ => return Ok(()),
        }
        let (caller, device) = self.read_clocks()?;
        let nic = self.nic.as_mut().expect("checked above");
        nic.next_sample = now.saturating_add(CALIBRATION_PERIOD);
        nic.push(caller, device);
        Ok(())
    }

    /// Write `data` to `conn_id`'s stack buffer. If `spin`, drive the stack
    /// while it takes no more, until every byte is accepted or the send
    /// timeout passes; else stop there and wait for its `Writable` event.
    fn write(&mut self, conn_id: usize, data: &[u8], spin: bool) -> Result<SendProgress> {
        let conn = self.slots.handle(conn_id)?;
        let stamped = self.nic.is_some();
        let options = WriteOptions {
            timestamps: TxTimestampRequest {
                scheduled: stamped,
                ..TxTimestampRequest::default()
            },
        };
        let mut sent = 0;
        // Stream positions of the first and past the last byte written
        let mut range: Option<(u64, u64)> = None;
        let mut deadline = None;
        while sent < data.len() {
            // Whether ntcp refused the write, so it latches a Writable event
            // once it takes more: for a full send buffer, used-up TX
            // timestamp records, or buffer memory the cap refused (all
            // `WouldBlock`; the last can also cut a write short, and the
            // event comes once the cap has room for what the next write
            // needs to take a byte)
            let refused = match self.network.try_write(conn, &data[sent..], options) {
                Ok(receipt) => {
                    sent += receipt.accepted;
                    let start = range.map_or(receipt.range.start, |(start, _)| start);
                    range = Some((start, receipt.range.end));
                    if receipt.accepted > 0 {
                        self.tx_accepted_writes += 1;
                        continue;
                    }
                    false
                }
                Err(e) if e.is_would_block() => true,
                Err(e) => return Err(self.network_error("ntcp send", e)),
            };
            // A full buffer, used-up TX timestamp records or no memory
            if !spin {
                // Without a Writable event to come, stay reported as writable
                // so the caller tries again
                self.slots.set_writable(conn_id, !refused);
                break;
            }
            // Let the stack transmit and take ACKs, within the send timeout
            let deadline = match deadline {
                Some(deadline) => deadline,
                None => *deadline.insert(self.deadline_after(self.send_timeout)),
            };
            if self.now() >= deadline {
                return Err(Error::Connection(format!(
                    "Send timeout: {} of {} bytes accepted ({} ntcp writes of this group \
                     waited for buffer memory)",
                    sent,
                    data.len(),
                    self.network.stack_counters().memory_throttled_writes
                )));
            }
            // A full drive: send space frees only as received ACKs are
            // processed, TX timestamp records as they are drained. The report
            // says when a caller may sleep; this loop writes again at once
            let _ = self.drive()?;
            if stamped {
                self.drain_stamps();
            }
        }
        // Taken once the stack has the bytes, before the push transmits them
        let timestamp = Timestamp::now();
        if sent > 0 {
            self.push(conn)?;
            if stamped {
                // The push scheduled the bytes unless the peer's window,
                // autocorking or an earlier full push held them back: their
                // stamps are then ready
                self.drain_stamps();
            }
        }
        let tx = match range {
            Some((start, end)) if stamped => Some(TxRange { start: start as u32, end: end as u32 }),
            _ => None,
        };
        Ok(SendProgress {
            accepted: sent,
            receipt: SendReceipt { timestamp, tx },
        })
    }

    /// Push once at the end of a send. After a full burst, leave further
    /// sends to the next drive so the RX ring gets serviced too.
    ///
    /// Never drives: a drive between the sends of one round would end the
    /// autocorking holds of the round's earlier sends. What the pushes leave
    /// for a drive `wait` honours; the deadlines they arm it asks the network
    /// for before it sleeps.
    fn push(&mut self, conn: ConnId) -> Result<()> {
        if self.push_full {
            self.push_work = true;
            drive_gaps::push_deferred();
            return Ok(());
        }
        let now = self.now();
        let report = match self.network.push(conn, now) {
            Ok(report) => report,
            Err(e) => return Err(self.network_error("ntcp push", e)),
        };
        drive_gaps::push(now, report.transmitted);
        self.push_work |= report.more_work;
        // `more` misses an exactly full burst with no work left. With TSO,
        // `transmitted` counts wire segments and the budget counts aggregates,
        // so a single push can cross the threshold in fewer submissions.
        self.push_full = report.more || report.transmitted >= PUSH_FRAMES;
        Ok(())
    }

    /// Open a connection to `target`; its SYN leaves in the next push or drive
    fn connect(&mut self, target: &SocketAddr) -> Result<ConnId> {
        let conn = self.network.connect(*target).map_err(|e| match e {
            ntcp_native::Error::NoMemory => Error::Io(io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "ntcp connect to {target}: buffer memory exhausted (ENOMEM): {} of {} bytes \
                     charged with {} connections open",
                    self.network.stack_counters().buffer_bytes,
                    self.network.config().tcp.max_buffer_bytes,
                    self.slots.len()
                ),
            )),
            ntcp_native::Error::Capacity => Error::Connection(format!(
                "ntcp connect to {target}: all {} connection slots of the stack are taken: {} \
                 connections open, {} closed ones whose close handshake is not done, {} waiting \
                 for the server to close them after their last response",
                self.network.config().tcp.max_connections,
                self.slots.len(),
                self.closing.closed.len(),
                self.closing.awaiting_fin.len()
            )),
            ntcp_native::Error::AddressNotAvailable => Error::Connection(format!(
                "ntcp connect to {target}: no ephemeral port is left for this destination \
                 (EADDRNOTAVAIL): {} connections in TIME-WAIT, {} open and {} closing hold \
                 ports; a connection the client closes before the server's FIN arrives holds \
                 its port in TIME-WAIT for {} s",
                self.network.stack_counters().time_wait_connections,
                self.slots.len(),
                self.closing.closed.len() + self.closing.awaiting_fin.len(),
                self.network.config().tcp.connection.time_wait_us / 1_000_000
            )),
            e => self.network_error(&format!("ntcp connect to {target}"), e),
        })?;
        self.opened += 1;
        if self.stamp_records.is_empty() {
            self.stamp_records = stamp_records(conn);
        }
        Ok(conn)
    }

    /// Forget the drained TX timestamps of `id`, which a reconnect gives to
    /// another connection, whose stream positions start over
    fn drop_stamps(&mut self, id: usize) {
        self.tx_stamps.retain(|stamp| stamp.conn_id != id);
    }

    /// Set the options of `id`'s connection `conn` once it is connected; on
    /// an error the connection is gone
    fn set_options(&mut self, id: usize, conn: ConnId) -> Result<()> {
        // Requests are small and latency-bound: never hold them back (Nagle)
        if let Err(e) = self.network.set_nodelay(conn, true) {
            self.slots.remove(id);
            let _ = self.network.abort(conn);
            return Err(self.network_error("ntcp set_nodelay", e));
        }
        Ok(())
    }

    /// The error of a server that left a connection open past the FIN
    /// timeout after its last response, if any did
    fn overdue_fin(&mut self) -> Result<()> {
        let Some(conn) = self.closing.overdue(self.last_tick) else {
            return Ok(());
        };
        let ends = match self.network.connection_info(conn) {
            Ok(info) => format!("{} -> {}", info.local, info.peer),
            Err(_) => "?".to_string(),
        };
        Err(Error::Connection(format!(
            "ntcp: the server did not close connection {ends} within {FIN_TIMEOUT:?} of its last \
             response, as the protocol asks of it ({} connections wait for the server's FIN)",
            self.closing.awaiting_fin.len()
        )))
    }

    /// Fast-path graduations and exits so far
    ///
    /// The accessor builds all of ntcp's fast-path counters, but inlined only
    /// these are read.
    #[inline]
    fn fast_path_moves(&self) -> Moves {
        let stats = self.network.fast_path_stats();
        Moves {
            returns: stats.graduations,
            exits: stats.total_exits(),
        }
    }

    /// Drive the network once: receive, transmit, timers and reclaim
    fn drive(&mut self) -> Result<DriveReport> {
        let now = self.now();
        let budget = WorkBudget {
            receive: self.receive_burst,
            ..WORK_BUDGET
        };
        drive_gaps::begin(now, || self.fast_path_moves());
        let report = match self.network.drive(now, budget) {
            Ok(report) => report,
            Err(e) => return Err(self.network_error("ntcp drive", e)),
        };
        drive_gaps::end(
            report.received,
            report.transmitted,
            // mlx5's vectorized receive rounds the rest of a burst down to a multiple of 4, so it
            // can return up to 3 frames fewer while more wait (rxq_burst_v, mlx5_rxtx_vec.c)
            report.received + 3 >= self.receive_burst,
            || self.fast_path_moves(),
        );
        self.drive_maxima.count(now, report.received, self.receive_burst);
        // The drive sent what the pushes left; a drive that ran out of
        // budget reports more work, which the caller drives again
        self.push_work = false;
        self.push_full = false;
        self.tx_blocked = report.tx_blocked;
        Ok(report)
    }

    /// Drain every pending event into the slot table; returns whether the
    /// network still reports more
    fn drain(&mut self) -> bool {
        // Each round hands out at most one latch per connection, so a few
        // rounds cover every connection; the bound only guards a livelock
        for _ in 0..1024 {
            let report = self.network.drain_events(&mut self.events);
            for event in &self.events[..report.written] {
                let known = match *event {
                    Event::Connected(id) => {
                        self.slots.on_connected(id);
                        true
                    }
                    Event::Readable(id) => self.slots.on_readable(id),
                    Event::Closed { connection, .. } => self.slots.on_closed(connection),
                    Event::NetworkStopped => {
                        self.slots.on_stopped();
                        true
                    }
                    // Latched after a write would block
                    Event::Writable(id) => {
                        self.slots.on_writable(id);
                        true
                    }
                    _ => true,
                };
                if !known {
                    self.push_work |= on_closing_event(&mut self.closing, &mut self.network, event);
                }
            }
            if !report.more || report.written == 0 {
                return report.more;
            }
        }
        true
    }

    /// Drain every recorded TX timestamp; Scheduled ones of live
    /// connections are kept for `poll_tx_timestamps`
    ///
    /// ntcp frees a record only when it is drained: a connection's TX
    /// timestamp capacity, and a closed connection's slot, depend on it.
    fn drain_stamps(&mut self) {
        if self.stamp_records.is_empty() {
            // No connection yet, so no records
            return;
        }
        loop {
            let report = self.network.drain_timestamps(&mut self.stamp_records);
            for record in &self.stamp_records[..report.written] {
                let observation = record.observation;
                let TxTimestampOutcome::Recorded { value, clock } = observation.outcome else {
                    continue;
                };
                if observation.stage != TxTimestampStage::Scheduled
                    || !matches!(clock, TimestampClock::CallerTicks(_))
                {
                    continue;
                }
                let Some(conn_id) = self.slots.id(&record.connection) else {
                    continue;
                };
                // The target is the stream position of the write's last
                // byte; ntcp stamps a write's octets once all are scheduled
                self.tx_stamps.push(TxTimestampInfo {
                    conn_id,
                    tx_end: (observation.target as u32).wrapping_add(1),
                    cumulative: true,
                    timestamp: KernelTimestamp {
                        nanos: value,
                        clock: KernelClock::NicCalibrated,
                    },
                });
            }
            if !report.more || report.written == 0 {
                return;
            }
        }
    }

    /// Drive and drain once; returns the drive report and whether events remain
    fn service(&mut self) -> Result<(DriveReport, bool)> {
        let report = self.drive()?;
        let more_events = self.drain();
        if self.nic.is_some() {
            self.drain_stamps();
            let now = self.now();
            self.sample_clock(now)?;
        }
        Ok((report, more_events))
    }

    /// Wait on the backend fd until it is ready, the next ntcp timer, or
    /// `deadline` (ticks), whichever comes first; return at once for a
    /// backend without an fd, which the caller then drives again
    ///
    /// A push since the last drive that left work for a drive returns at
    /// once too. Otherwise, just before it sleeps, the wait asks the network
    /// for its next deadline, which covers the last drive and the pushes
    /// since, and ends no later than that, as ntcp asks of an embedding that
    /// sleeps. Busy-polling backends never ask.
    fn wait(&mut self, deadline: u64) -> Result<()> {
        if self.push_work {
            return Ok(());
        }
        let Some(fd) = self.network.backend().wait_fd() else {
            std::hint::spin_loop();
            return Ok(());
        };
        let now = self.now();
        let until = self.network.next_deadline().map_or(deadline, |wake| wake.min(deadline));
        let wait_ns = until.saturating_sub(now);
        if wait_ns == 0 {
            return Ok(());
        }
        let events = if self.tx_blocked {
            libc::POLLIN | libc::POLLOUT
        } else {
            libc::POLLIN
        };
        wait_fd(fd, events, wait_ns)
    }

    /// Cumulative ntcp TCP timeout and retransmission counts
    #[cold]
    fn tcp_counters(&self) -> Tcp {
        let stack = self.network.stack_counters();
        Tcp {
            timeouts: stack.timeouts,
            retransmitted: stack.retransmitted_segments,
        }
    }

    #[cold]
    fn snapshot_counters(&self) -> NtcpCounters {
        let stats = self.network.fast_path_stats();
        // The stack's counts alone: `counters` would query the device
        let stack = self.network.stack_counters();
        NtcpCounters {
            fast_path_supported: self.network.fast_path_supported(),
            fast_path_active: self.network.fast_path_active_flows() != 0,
            active_flows: stats.active_flows,
            sync_pending_flows: stats.sync_pending_flows,
            graduations: stats.graduations,
            exits: FastPathExitReason::ALL
                .into_iter()
                .map(|r| (r.name(), stats.exit_count(r)))
                .collect(),
            graduate_rejects: FastPathGraduateRejectReason::ALL
                .into_iter()
                .map(|r| (r.name(), stats.graduate_reject_count(r)))
                .collect(),
            tx_accepted_writes: self.tx_accepted_writes,
            tx_fast_writes: stats.tx_fast_writes,
            tx_fast_wire_packets: stats.tx_fast_wire_packets,
            tx_nombuf: self.network.backend().queue_tx_nombuf(),
            rx_fallbacks: FastPathRxFallbackReason::ALL
                .into_iter()
                .map(|r| (r.name(), stats.rx_fallback_count(r)))
                .collect(),
            tx_fallbacks: FastPathTxFallbackReason::ALL
                .into_iter()
                .map(|r| (r.name(), stats.tx_fallback_count(r)))
                .collect(),
            native_fallbacks: [
                ("rx_native_non_fast", stats.rx_native_non_fast),
                ("rx_slot_fallback", stats.rx_slot_fallback),
                ("tx_payload_too_large", stats.tx_payload_too_large),
                ("tx_egress_not_ready", stats.tx_egress_not_ready),
                ("tx_slow_queue_busy", stats.tx_slow_queue_busy),
                ("tx_ring_would_block", stats.tx_ring_would_block),
                ("tx_retx_ring_full", stats.tx_retx_ring_full),
            ]
            .into(),
            drops: stack.drops.iter().map(|(reason, count)| (reason.name(), count)).collect(),
            tcp: tcp_counts(&stack).into(),
            tcp_segmentation: match self.network.backend().tcp_segmentation_capabilities() {
                Some(_) => {
                    [("aggregates", stack.segmented), ("refused", stack.segmentation_refused)]
                        .into()
                }
                None => Default::default(),
            },
            polls: self.polls,
            empty_polls: self.empty_polls,
            empty_poll_ns: self.empty_poll_ns,
            drive_maxima: self.drive_maxima,
            rx_desc: self.rx_desc,
            receive_burst: self.receive_burst,
            retained_receive_packets: retained_receive_packets(self.network.config()),
            dpdk_port_tx: None,
        }
    }

    #[cold]
    fn poll_counter_line(&self) -> String {
        // Every field printed is a stack counter: skip the device counters'
        // port-wide read (rte_eth_stats, mlx5 imissed by system call), which
        // every worker would otherwise make once a second; close_all reports
        // the device counters
        let c = self.network.stack_counters();
        let epoch_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i128,
            Err(e) => -(e.duration().as_millis() as i128),
        };
        let mut line = format!(
            "ntcp_counters epoch_ms={epoch_ms} monotonic_ns={} thread={:?} local_ip={} \
             received={} transmitted={}",
            self.last_tick,
            std::thread::current().id(),
            self.network.config().local_address,
            c.received,
            c.transmitted,
        );
        for (name, count) in tcp_counts(&c) {
            write!(line, " {name}={count}").unwrap();
        }
        let fast = self.snapshot_counters();
        write!(
            line,
            " fast_path_supported={} fast_path_active={} tx_accepted_writes={} \
            tx_fast_writes={} tx_fast_wire_packets={} active_flows={} sync_pending_flows={} \
            graduations={}",
            fast.fast_path_supported,
            fast.fast_path_active,
            fast.tx_accepted_writes,
            fast.tx_fast_writes,
            fast.tx_fast_wire_packets,
            fast.active_flows,
            fast.sync_pending_flows,
            fast.graduations,
        )
        .unwrap();
        for (prefix, counts) in [
            ("rx_fallback_", fast.rx_fallbacks),
            ("tx_fallback_", fast.tx_fallbacks),
            ("", fast.native_fallbacks),
            ("exit_", fast.exits),
            ("graduate_reject_", fast.graduate_rejects),
        ] {
            for (name, count) in counts {
                write!(line, " {prefix}{name}={count}").unwrap();
            }
        }
        line
    }

    /// Close every connection and drive the network until their closes
    /// finish or the close linger passes, for `close_all`
    fn close_and_linger(&mut self) -> Result<()> {
        let ids: Vec<usize> = self.slots.live_handles().map(|(id, _)| id).collect();
        for id in ids {
            self.close(id)?;
        }
        self.closing.give_up_fins(&mut self.network);

        // Keep driving so the FINs, their retransmissions and the final
        // ACKs reach the peers; dropping the network sends nothing
        let deadline = self.deadline_after(self.close_linger);
        loop {
            let (report, more_events) = match self.service() {
                Ok(service) => service,
                // A stopped network cannot send anything more
                Err(_) if self.network.is_stopped() => return Ok(()),
                Err(e) => return Err(e),
            };
            // ntcp frees a closed connection's slot once its `Closed` event
            // and all its TX timestamp records were drained
            self.drain_stamps();
            // A final ACK can still be queued when its connection enters TIME-WAIT.
            let done = self.closes_done();
            if done && !report.tx_blocked && report.transmitted == 0 {
                return Ok(());
            }
            if self.now() >= deadline {
                let pending = self.closing.closed.len();
                self.close_linger_timeouts += pending as u64;
                self.closing.closed.clear();
                tracing::debug!(
                    "ntcp: {pending} connection(s) still closing after the {:?} linger",
                    self.close_linger
                );
                return Ok(());
            }
            // After sending the final ACK, drive once more to observe a quiet transmitter.
            if !report.more_work && !more_events && (!done || report.tx_blocked) {
                self.wait(deadline)?;
            }
        }
    }

    /// The stack's counters at teardown, without the device's, and with
    /// the discards a test counted
    fn teardown_counters(&self) -> Counters {
        #[cfg_attr(not(test), allow(unused_mut))]
        let mut counters = self.network.stack_counters();
        #[cfg(test)]
        {
            counters.drops += self.test_drops;
            counters.discarded = counters.drops.total();
        }
        counters
    }

    /// Log the run's counters, as `close_all` does before it closes the
    /// connections
    #[cold]
    fn report_counters(&self) {
        let counters = self.network.stack_counters();
        let busy_polls_pct = if self.polls > 0 {
            100.0 * (self.polls - self.empty_polls) as f64 / self.polls as f64
        } else {
            0.0
        };
        let poll_span_ns =
            self.first_poll_ns.map_or(0, |first| self.last_poll_ns.saturating_sub(first));
        let busy_time_pct = if poll_span_ns > 0 {
            100.0 * poll_span_ns.saturating_sub(self.empty_poll_ns) as f64 / poll_span_ns as f64
        } else {
            0.0
        };
        tracing::info!(
            "ntcp ({}): rx={} tx={} discarded={} arp_rx={} arp_tx={} time_wait={} opened={} \
             polls={} empty_polls={} busy_polls_pct={:.2} busy_time_pct={:.2}",
            self.network.config().local_address,
            counters.received,
            counters.transmitted,
            counters.discarded,
            counters.arp_received,
            counters.arp_sent,
            counters.time_wait_connections,
            self.opened,
            self.polls,
            self.empty_polls,
            busy_polls_pct,
            busy_time_pct,
        );
        self.report_memory(&counters);
        self.report_receive_memory(&counters);
        self.report_drops(&counters);
        // The window's checks read the device at its edges; this read
        // decides nothing, so neither error changes the run's outcome, and
        // no device count is printed for either
        match self.network.device_counters() {
            Ok(device) => self.report_device(&device),
            // A backend without device counters
            Err(e) if e.kind() == io::ErrorKind::Unsupported => tracing::info!(
                "ntcp ({}): device counters unread: the device counts none ({e})",
                self.network.config().local_address
            ),
            Err(e) => tracing::error!(
                "ntcp ({}): cannot read the device counters at close: {e}",
                self.network.config().local_address
            ),
        }
        self.report_frames(&counters);
        self.report_segmentation(&counters);
        self.report_icmp(&self.network.icmp_counters());
        tracing::debug!(
            "ntcp ({}): {} segments sent, {} pushes held by autocorking",
            self.network.config().local_address,
            counters.out_segments,
            counters.autocorked,
        );
    }

    /// Warn if the run met buffer memory limits: writes that waited for
    /// memory, opens it refused, or memory pressure
    ///
    /// The counters are this group's network's own; groups never share
    /// buffer memory, so none of them is a shared group's value.
    fn report_memory(&self, counters: &Counters) {
        if counters.memory_throttled_writes == 0
            && counters.memory_refused_opens == 0
            && counters.memory_pressures == 0
        {
            return;
        }
        let memory = self.network.buffer_memory();
        tracing::warn!(
            "ntcp ({}): buffer memory limited the run: {} writes waited for memory, {} opens \
             refused, {} entries into memory pressure ({} us), {} send buffer growths refused; \
             {} bytes charged now, thresholds low {} / pressure {} / max {} bytes",
            self.network.config().local_address,
            counters.memory_throttled_writes,
            counters.memory_refused_opens,
            counters.memory_pressures,
            counters.memory_pressure_us,
            counters.memory_refused_growths,
            counters.buffer_bytes,
            memory.low,
            memory.pressure,
            memory.high,
        );
    }

    /// Warn if received data met its memory limits: receive queues pruned
    /// or collapsed, out-of-order data dropped, or segments refused for
    /// memory (ntcp's counters by Linux's TcpExt names)
    ///
    /// The counters are this group's network's own, like `report_memory`'s.
    fn report_receive_memory(&self, counters: &Counters) {
        if counters.prune_called == 0
            && counters.rcv_pruned == 0
            && counters.ofo_pruned == 0
            && counters.rcv_collapsed == 0
            && counters.rcv_queue_drops == 0
            && counters.ofo_drops == 0
        {
            return;
        }
        tracing::warn!(
            "ntcp ({}): receive memory limited the run: {} prunes started (PruneCalled), {} \
             left the queue over its limit (RcvPruned), {} dropped out-of-order data \
             (OfoPruned); {} received frames collapsed (TCPRcvCollapsed); segments refused \
             for memory: {} in order (TCPRcvQDrop), {} out of order (TCPOFODrop)",
            self.network.config().local_address,
            counters.prune_called,
            counters.rcv_pruned,
            counters.ofo_pruned,
            counters.rcv_collapsed,
            counters.rcv_queue_drops,
            counters.ofo_drops,
        );
    }

    /// Warn if the network discarded packets, naming each reason that
    /// counted any (ntcp's per-reason counts, after Linux's kfree_skb drop
    /// reasons)
    ///
    /// The counts are this group's network's own, never summed over the
    /// members of shared flows.
    fn report_drops(&self, counters: &Counters) {
        if counters.discarded == 0 {
            return;
        }
        tracing::warn!(
            "ntcp ({}): discarded {} packets: {}",
            self.network.config().local_address,
            counters.discarded,
            drop_reasons(counters),
        );
    }

    /// Warn if the backend's device ran short of packet buffers (DPDK's mbuf
    /// pools, an AF_XDP socket's fill ring): transmits that found the pool
    /// empty and waited, receive buffer allocation failures, and packets the
    /// device dropped before the stack saw them
    ///
    /// `tx_nombuf` is this group's queue's own. On DPDK
    /// ([`NtcpBackend::RX_COUNTERS_PER_PORT`]) `rx_nombuf` and `rx_missed`
    /// are the port's totals, the same in every member's warning, so they
    /// must not be summed over the members; on AF_XDP they are the socket's.
    /// An unmeasured `rx_missed` reads "unmeasured (<reason>)", never 0.
    fn report_device(&self, counters: &DeviceCounters) {
        // An unmeasured rx_missed alone is no shortage: the window's start
        // read warns of it
        let missed_nothing =
            matches!(counters.rx_missed, Measurement::Measured(0) | Measurement::Unmeasured(_));
        if counters.rx_nombuf == 0 && counters.tx_nombuf == 0 && missed_nothing {
            return;
        }
        let missed = |dropped: &str| match &counters.rx_missed {
            Measurement::Measured(count) => format!("{count} packets {dropped} (rx_missed)"),
            Measurement::Unmeasured(reason) => format!("rx_missed unmeasured ({reason})"),
        };
        if !P::RX_COUNTERS_PER_PORT {
            tracing::warn!(
                "ntcp ({}): the device ran short of packet buffers: {} transmits found this \
                 queue's pool empty and waited (tx_nombuf); this queue's {} receives found no \
                 posted buffer (rx_nombuf), {}",
                self.network.config().local_address,
                counters.tx_nombuf,
                counters.rx_nombuf,
                missed("dropped before the stack saw them"),
            );
            return;
        }
        tracing::warn!(
            "ntcp ({}): the device ran short of packet buffers: {} transmits found this \
             queue's pool empty and waited (tx_nombuf); port totals over all queues: {} \
             receive buffer allocation failures (rx_nombuf), {}",
            self.network.config().local_address,
            counters.tx_nombuf,
            counters.rx_nombuf,
            missed("dropped by the device"),
        );
    }

    /// Warn if received frames were not held by reference (DPDK mbufs,
    /// AF_XDP UMEM frames): arrivals denied retention past 3/4 of the frame
    /// budget, even if their data needed no copy, or that the backend could
    /// not lend
    ///
    /// The counters are this group's network's own. A copying backend
    /// (TUN) holds no frames and counts none.
    fn report_frames(&self, counters: &Counters) {
        if counters.rx_frames_copied == 0 {
            return;
        }
        let budget = match self.network.backend().rx_frame_budget() {
            Some(budget) => budget.to_string(),
            None => "none".to_string(),
        };
        tracing::warn!(
            "ntcp ({}): received frames were not held by reference: {} arrivals \
             (rx_frames_copied: denied past 3/4 of the frame budget, or frames the backend \
             could not lend); frame budget {budget}, {} frames held now",
            self.network.config().local_address,
            counters.rx_frames_copied,
            counters.rx_frames_held,
        );
    }

    /// Warn if the device refused segments it was to split (TSO): ntcp sent
    /// their data in single frames instead
    ///
    /// The counters are this group's network's own, and stay 0 without TSO.
    fn report_segmentation(&self, counters: &Counters) {
        if counters.segmentation_refused == 0 {
            return;
        }
        tracing::warn!(
            "ntcp ({}): the device refused {} segments it was to split (TSO), whose data went \
             out in single frames, and took {}",
            self.network.config().local_address,
            counters.segmentation_refused,
            counters.segmented,
        );
    }

    /// Report the ICMP messages the network originated (Echo Replies and
    /// errors): a warning, naming each nonzero count, if any was lost
    /// (dropped at a full queue, unsent, refused by the rate limits or by an
    /// unauthorized return route), else a debug line if any was queued
    ///
    /// The counts are this group's network's own.
    fn report_icmp(&self, icmp: &IcmpOutputCounters) {
        let counts = icmp_counts(icmp);
        if counts.is_empty() {
            return;
        }
        let local = self.network.config().local_address;
        let lost = icmp.dropped
            + icmp.unsent
            + icmp.unauthorized_routes
            + icmp.rate_limited_global
            + icmp.rate_limited_host;
        if lost > 0 {
            tracing::warn!("ntcp ({local}): {lost} ICMP messages not sent: {counts}");
        } else {
            tracing::debug!("ntcp ({local}): ICMP messages sent: {counts}");
        }
    }

    /// Whether every locally closed connection has finished its close
    ///
    /// In FIN-WAIT-2 the peer has ACKed our FIN and can still send its own FIN.
    fn closes_done(&mut self) -> bool {
        let network = &self.network;
        self.closing.closed.retain(|&id| match network.connection_info(id) {
            Ok(info) => !matches!(info.state, State::Closed | State::TimeWait),
            Err(_) => false,
        });
        self.closing.closed.is_empty()
    }
}

/// The memory this host has for ntcp's buffers: `MemTotal` less the memory
/// reserved for huge pages, which buffers never use (`/proc/meminfo`)
pub fn host_buffer_memory() -> Result<usize> {
    let meminfo = std::fs::read_to_string("/proc/meminfo")
        .map_err(|e| Error::Io(io::Error::new(e.kind(), format!("read /proc/meminfo: {e}"))))?;
    buffer_memory(&meminfo)
}

/// `MemTotal` less the huge page reservation of a `/proc/meminfo` text:
/// `Hugetlb` (every page size), or `HugePages_Total` pages of
/// `Hugepagesize` on kernels without it, or none without huge pages
fn buffer_memory(meminfo: &str) -> Result<usize> {
    // A field's value, in bytes when given in kB
    let field = |name: &str| -> Result<Option<u64>> {
        let Some(line) = meminfo.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(':'))
        else {
            return Ok(None);
        };
        let mut words = line.split_whitespace();
        let value = words.next().and_then(|v| v.parse::<u64>().ok());
        let scale = match words.next() {
            None => 1,
            Some("kB") => 1024,
            Some(_) => 0,
        };
        match value {
            Some(value) if scale > 0 => Ok(Some(value.saturating_mul(scale))),
            _ => Err(Error::Config(format!("cannot parse /proc/meminfo's {name}: {line:?}"))),
        }
    };
    let total = field("MemTotal")?
        .ok_or_else(|| Error::Config("/proc/meminfo has no MemTotal".to_string()))?;
    let huge = match field("Hugetlb")? {
        Some(bytes) => bytes,
        None => match (field("HugePages_Total")?, field("Hugepagesize")?) {
            (Some(pages), Some(size)) => pages.saturating_mul(size),
            (None, _) => 0,
            (Some(_), None) => {
                return Err(Error::Config(
                    "/proc/meminfo has HugePages_Total but no Hugepagesize".to_string(),
                ))
            }
        },
    };
    let memory = total.checked_sub(huge).ok_or_else(|| {
        Error::Config(format!(
            "/proc/meminfo reserves {huge} bytes for huge pages of {total} bytes in all"
        ))
    })?;
    Ok(usize::try_from(memory).unwrap_or(usize::MAX))
}

/// Stack counts shared by the window snapshot and the periodic counter line.
fn tcp_counts(stack: &Counters) -> [(&'static str, u64); 14] {
    [
        ("out_segments", stack.out_segments),
        ("timeouts", stack.timeouts),
        ("reno_failures", stack.reno_failures),
        ("sack_failures", stack.sack_failures),
        ("reno_recovery_failures", stack.reno_recovery_failures),
        ("sack_recovery_failures", stack.sack_recovery_failures),
        ("loss_failures", stack.loss_failures),
        ("retransmitted_segments", stack.retransmitted_segments),
        ("timeout_retransmitted_segments", stack.timeout_retransmitted_segments),
        ("loss_probes", stack.loss_probes),
        ("loss_probe_recoveries", stack.loss_probe_recoveries),
        ("sack_recoveries", stack.sack_recoveries),
        ("reno_recoveries", stack.reno_recoveries),
        ("dsack_received", stack.dsack_received),
    ]
}

/// Each drop reason that counted any, with its count: "PKT_TOO_SMALL 2,
/// TCP_OLD_DATA 1"
fn drop_reasons(counters: &Counters) -> String {
    let reasons: Vec<String> = counters
        .drops
        .iter()
        .filter(|&(_, count)| count > 0)
        .map(|(reason, count)| format!("{reason} {count}"))
        .collect();
    reasons.join(", ")
}

/// The drop reasons ntcp counts once for each connection its fast path
/// aborts because the connection's sequence state contradicts itself, which
/// no retry mends: a sync that would have rewound RCV.NXT or unread data
/// that does not fit it (FAST_PATH_RX_REWIND), and segments in flight that
/// do not match SND.UNA to SND.NXT (FAST_PATH_FLIGHT_MISMATCH)
const FAST_PATH_ABORTS: [&str; 2] = ["FAST_PATH_RX_REWIND", "FAST_PATH_FLIGHT_MISMATCH"];

/// The run's error if the network counted one of [`FAST_PATH_ABORTS`]: the
/// client's stack failed. A read or write of the connection reports the
/// abort only if one came after it, and it may have come during the drain
/// or the close. FAST_PATH_SYNC_PENDING, input dropped while a connection
/// waited for its sync, fails nothing: the peer retransmits it.
fn fast_path_abort_failure(local: impl std::fmt::Display, counters: &Counters) -> Result<()> {
    let aborts: Vec<String> = counters
        .drops
        .iter()
        .filter(|(reason, count)| *count > 0 && FAST_PATH_ABORTS.contains(&reason.name()))
        .map(|(reason, count)| format!("{reason} {count}"))
        .collect();
    if aborts.is_empty() {
        return Ok(());
    }
    Err(Error::Closed(
        Closer::Local,
        format!(
            "ntcp ({local}) counted {}: its fast path aborted each connection whose sequence \
             state contradicted itself, so the client's stack failed (discarded {} packets: {})",
            aborts.join(", "),
            counters.discarded,
            drop_reasons(counters)
        ),
    ))
}

/// Each ICMP output count that is nonzero, by its `IcmpOutputCounters`
/// field: "echo_replies 3, rate_limited_global 1"
fn icmp_counts(icmp: &IcmpOutputCounters) -> String {
    let counts = [
        ("echo_replies", icmp.echo_replies),
        ("errors", icmp.errors),
        ("dropped", icmp.dropped),
        ("unauthorized_routes", icmp.unauthorized_routes),
        ("unsent", icmp.unsent),
        ("rate_limited_global", icmp.rate_limited_global),
        ("rate_limited_host", icmp.rate_limited_host),
    ];
    let counts: Vec<String> = counts
        .iter()
        .filter(|&&(_, count)| count > 0)
        .map(|(name, count)| format!("{name} {count}"))
        .collect();
    counts.join(", ")
}

/// A connect timeout's error: "Connection timeout", then every reason the
/// network at `local` discarded packets for, and a hint when that was a
/// TCP checksum, which a handshake reply left with a partial checksum
/// fails (a veth peer's TX checksum offload)
fn connect_timeout_text(local: IpAddr, counters: &Counters) -> String {
    let mut text = "Connection timeout".to_string();
    if counters.discarded == 0 {
        return text;
    }
    text.push_str(&format!(
        "; ntcp ({local}) discarded {} packets: {}",
        counters.discarded,
        drop_reasons(counters)
    ));
    let checksum_failed = counters
        .drops
        .iter()
        .any(|(reason, count)| reason.name() == "TCP_CSUM" && count > 0);
    if checksum_failed {
        text.push_str(
            "; TCP checksums failed: likely TX checksum offload on the peer side of a veth or \
             other virtual link, which leaves partial checksums; turn it off there with \
             `ethtool -K <dev> tx off`",
        );
    }
    text
}

/// Give `config` the buffer memory thresholds Linux's tcp_init_mem gives a
/// host with `memory_bytes` for buffers ([`NetworkConfig::memory_cap_for`]):
/// `tcp.buffer_low_bytes`, `tcp.buffer_pressure_bytes` and the cap
/// `tcp.max_buffer_bytes`. Fails unless the cap is at least the floor at
/// which a network on `io` admits `tcp.max_connections` connections
/// ([`NetworkConfig::buffer_budget`]).
///
/// The floor covers the network's stores, the open connections and their
/// first segments. Connection groups use [`set_memory_limit`] instead.
pub fn set_memory_cap(
    config: &mut NetworkConfig,
    io: &impl PacketIo,
    memory_bytes: usize,
) -> Result<()> {
    let connections = config.tcp.max_connections;
    let floor = config.buffer_budget(connections, io).ok_or_else(|| {
        Error::Config(format!("the ntcp buffer budget of {connections} connections overflows"))
    })?;
    let (low, pressure, max) = NetworkConfig::memory_cap_for(memory_bytes);
    if max < floor {
        return Err(Error::Config(format!(
            "ntcp buffer memory cap of {max} bytes (tcp_mem for {memory_bytes} bytes of host \
             memory) is below the {floor} bytes that {connections} connections take at open; \
             open fewer connections per thread"
        )));
    }
    config.tcp.max_buffer_bytes = max;
    config.tcp.buffer_pressure_bytes = Some(pressure);
    config.tcp.buffer_low_bytes = Some(low);
    Ok(())
}

/// Set `tcp.max_buffer_bytes` for `tcp.max_connections` connections with
/// full send and receive buffers on `io`. [`NetworkConfig::memory_for_config`]
/// accounts for this network's stores and address family. The assumptions
/// about writes, MTU and the device in [`NetworkConfig::memory_for`] apply.
///
/// Use ntcp's default thresholds for the new limit. An invalid MTU or a
/// size overflow leaves the limit and thresholds unchanged.
pub fn set_memory_limit(config: &mut NetworkConfig, io: &impl PacketIo) -> Result<()> {
    let connections = config.tcp.max_connections;
    let buffers = config.tcp.buffers();
    let (send, receive) = (buffers.send.max, buffers.receive.max);
    config.tcp.max_buffer_bytes = config.memory_for_config(send, receive, io).ok_or_else(|| {
        let (family, min) = if config.local_address.is_ipv4() {
            ("IPv4", 68)
        } else {
            ("IPv6", 1280)
        };
        if !(min..=65535).contains(&config.mtu) {
            return Error::Config(format!(
                "invalid ntcp MTU {} for {family}, expected {min} to 65535",
                config.mtu
            ));
        }
        Error::Config(format!(
            "ntcp has no limit for the buffer memory of {connections} connections with {send} \
             bytes to send and {receive} received at MTU {}: the sum overflows",
            config.mtu
        ))
    })?;
    config.tcp.buffer_pressure_bytes = None;
    config.tcp.buffer_low_bytes = None;
    Ok(())
}

/// The places for received packets that wait of a network with `config`: the
/// number set, or ntcp's own, one for each output owner, `max_connections` + 1
/// (the test `a_stack_has_the_places_set_or_ntcp_s_own` counts them)
fn retained_receive_packets(config: &NetworkConfig) -> usize {
    config
        .retained_receive_packets
        .unwrap_or(config.tcp.max_connections.saturating_add(1))
}

/// The log line of a stack's start: its places for received packets that
/// wait, and whether the profile asked for that number
fn stack_line(config: &NetworkConfig) -> String {
    format!(
        "ntcp ({}): retained_receive_packets={} ({}) max_connections={}",
        config.local_address,
        retained_receive_packets(config),
        if config.retained_receive_packets.is_some() {
            "requested"
        } else {
            "default"
        },
        config.tcp.max_connections,
    )
}

/// The network configuration that every backend's factory starts from: ntcp's
/// defaults for a stack of `max_connections` connections (at least 1) at
/// `local_ip`, with `rto_min` as the minimum of its connections' resend timer
/// (RTO) and `retained_receive_packets` places for received packets that wait
/// ([`NetworkConfig::retained_receive_packets`]), each if set
fn stack_config(
    local_ip: IpAddr,
    mtu: u32,
    max_connections: usize,
    rto_min: Option<Duration>,
    retained_receive_packets: Option<usize>,
) -> NetworkConfig {
    // No limit for buffer memory yet, which ntcp would refuse: it takes the
    // backend to work it out (`set_memory_limit`)
    let mut config = NetworkConfig::new(local_ip, mtu, 0);
    config.tcp.max_connections = max_connections.max(1);
    config.retained_receive_packets = retained_receive_packets;
    if let Some(rto_min) = rto_min {
        config.tcp.connection.rto_min_us = u64::try_from(rto_min.as_micros()).unwrap_or(u64::MAX);
    }
    config
}

/// Refuse a started port that does not split TCP segments (TSO), which the
/// profile's `setting` asks it to; `needs` says what ntcp needs of a port
#[cfg(any(test, feature = "ntcp-dpdk", feature = "ntcp-mlx5"))]
fn check_port_segmentation(offered: bool, setting: &str, port: &str, needs: &str) -> Result<()> {
    if offered {
        return Ok(());
    }
    Err(Error::Config(format!(
        "{setting} is true, but {port} offers ntcp no TCP segmentation offload (TSO): {needs}; \
         use another device, or leave {setting} out to send single frames"
    )))
}

/// Refuse a queue on which a network with `config` would never build a
/// segment for the device to split, though its port offers TSO
///
/// ntcp says nothing then and sends single frames: it builds them only if
/// the device takes two full segments at once (`NetworkConfig::gso` in
/// ntcp-native, which this repeats). An MTU above half of the 64 KiB that a
/// device takes, or a DPDK device without multi-segment transmits, rules
/// that out.
#[cfg(any(test, feature = "ntcp-dpdk", feature = "ntcp-mlx5"))]
fn check_queue_segmentation(
    config: &NetworkConfig,
    io: &impl PacketIo,
    setting: &str,
) -> Result<()> {
    let link = match config.link {
        ntcp_native::Link::Ip => 0,
        ntcp_native::Link::Ethernet { .. } => 14,
    };
    let headers = if config.local_address.is_ipv4() {
        40
    } else {
        60
    };
    let segment = (config.mtu as usize).saturating_sub(headers);
    let (longest, segments) = io
        .tcp_segmentation_capabilities()
        .map_or((0, 0), |cap| (cap.max_aggregate_len, cap.max_segments));
    let bytes = longest.saturating_sub(link + headers);
    if segments < 2 || bytes < 2 * segment {
        return Err(Error::Config(format!(
            "{setting} is true, but the device takes at most {bytes} bytes of TCP data in \
             {segments} segments at once, not two segments of the {segment} bytes that ntcp.mtu \
             {} allows, so ntcp would send single frames; lower ntcp.mtu, use another device, or \
             leave {setting} out",
            config.mtu
        )));
    }
    tracing::info!(
        "ntcp ({}): the device splits TCP segments (TSO, {setting}): up to {bytes} bytes and \
         {segments} segments at once",
        config.local_address
    );
    Ok(())
}

/// `ppoll` one fd for `events`, up to `wait_ns` nanoseconds
fn wait_fd(fd: RawFd, events: libc::c_short, wait_ns: u64) -> Result<()> {
    let mut pollfd = libc::pollfd { fd, events, revents: 0 };
    let timeout = libc::timespec {
        tv_sec: (wait_ns / 1_000_000_000).min(i64::MAX as u64) as libc::time_t,
        tv_nsec: (wait_ns % 1_000_000_000) as libc::c_long,
    };
    // SAFETY: one valid pollfd and a valid timespec, both live for the call
    let ret = unsafe { libc::ppoll(&mut pollfd, 1, &timeout, std::ptr::null()) };
    if ret < 0 {
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e.into());
        }
    }
    Ok(())
}

/// Apply an event of a connection without an id; returns whether it closed
/// the connection, which leaves work for a drive
#[cold]
fn on_closing_event<P: PacketIo>(
    closing: &mut Closing,
    network: &mut Network<P>,
    event: &Event,
) -> bool {
    match *event {
        Event::Readable(conn) => closing.read_to_fin(network, conn),
        Event::Closed { connection, .. } => {
            closing.on_closed(network, connection);
            true
        }
        _ => false,
    }
}

/// Scratch records for `drain_timestamps`, all naming `connection`
fn stamp_records(connection: ConnId) -> Vec<TimestampEvent> {
    let placeholder = TimestampEvent {
        connection,
        observation: TxTimestampEvent {
            cookie: 0,
            target: 0,
            stage: TxTimestampStage::Scheduled,
            source: TxTimestampSource::Software,
            outcome: TxTimestampOutcome::Cancelled,
        },
    };
    vec![placeholder; TIMESTAMP_BATCH]
}

impl<P: NtcpBackend> ConnectionGroup for NtcpConnectionGroup<P> {
    fn user_timestamped_stream(&self) -> bool {
        self.nic.is_none()
    }

    fn add_connection(&mut self, target: &SocketAddr) -> Result<usize> {
        // Take an id only once ntcp accepted the connection, so that a
        // refused `connect` leaves nothing behind
        let conn = self.connect(target)?;
        let id = self.slots.reserve();
        // Attach the handle right away: the drains below apply its
        // `Connected` or `Closed` event to the slot, just like other
        // connections' events
        self.slots.open(id, conn);
        let deadline = self.deadline_after(self.connect_timeout);

        // ntcp latches `Connected` once, when the handshake reaches
        // ESTABLISHED (or CLOSE-WAIT)
        loop {
            let (report, more_events) = match self.service() {
                Ok(service) => service,
                Err(e) => {
                    self.slots.remove(id);
                    let _ = self.network.abort(conn);
                    return Err(e);
                }
            };
            let state = self.slots.state_mut(id);
            if state.connected {
                break;
            }
            if state.closed {
                self.slots.remove(id);
                let reason = self.network.connection_info(conn).ok().and_then(|i| i.reason);
                let _ = self.network.close(conn);
                return Err(closed_error(
                    format!("Connection to {target} failed: {}", reason_text(reason)),
                    reason,
                ));
            }
            if self.now() >= deadline {
                self.slots.remove(id);
                let _ = self.network.abort(conn);
                return Err(Error::Connection(connect_timeout_text(
                    self.network.config().local_address,
                    &self.network.stack_counters(),
                )));
            }
            if !report.more_work && !more_events {
                self.wait(deadline)?;
            }
        }

        self.set_options(id, conn)?;
        Ok(id)
    }

    /// Never connects at once: `poll` reports the id once the handshake
    /// completed or failed. The SYN leaves here, as in a kernel connect.
    fn start_reconnect(&mut self, conn_id: usize, target: &SocketAddr) -> Result<bool> {
        self.close(conn_id)?;
        self.overdue_fin()?;
        let conn = self.connect(target)?;
        self.slots.open(conn_id, conn);
        self.slots.set_write_interest(conn_id, true);
        self.push(conn)?;
        Ok(false)
    }

    fn finish_reconnect(&mut self, conn_id: usize) -> Result<bool> {
        let conn = self.slots.handle(conn_id)?;
        let SlotState { connected, closed, .. } = *self.slots.state_mut(conn_id);
        if closed {
            let info = self.network.connection_info(conn).ok();
            self.close(conn_id)?;
            let reason = info.and_then(|info| info.reason);
            let target = info.map_or_else(|| "?".to_string(), |info| info.peer.to_string());
            return Err(closed_error(
                format!("Connection to {target} failed: {}", reason_text(reason)),
                reason,
            ));
        }
        if !connected {
            return Ok(false);
        }
        self.slots.set_write_interest(conn_id, false);
        self.set_options(conn_id, conn)?;
        Ok(true)
    }

    fn send(&mut self, conn_id: usize, data: &[u8]) -> Result<SendReceipt> {
        Ok(self.write(conn_id, data, true)?.receipt)
    }

    fn try_send(&mut self, conn_id: usize, data: &[u8]) -> Result<SendProgress> {
        self.write(conn_id, data, false)
    }

    fn set_write_interest(&mut self, conn_id: usize, interested: bool) -> Result<()> {
        self.slots.handle(conn_id)?;
        self.slots.set_write_interest(conn_id, interested);
        Ok(())
    }

    /// Nothing to do: each send pushed its connection's output, and what
    /// the pushes left goes out in the next `poll`'s first drive, before it
    /// can sleep. Driving here would end autocorking holds that later
    /// writes may still join.
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    fn recv(&mut self, conn_id: usize, buf: &mut [u8]) -> Result<RecvOutcome> {
        self.recv_at(conn_id, buf, None)
    }

    fn recv_at(
        &mut self,
        conn_id: usize,
        buf: &mut [u8],
        ready_at: Option<&Timestamp>,
    ) -> Result<RecvOutcome> {
        let conn = self.slots.handle(conn_id)?;
        let read = if let Some(nic) = &mut self.nic {
            let result = self.network.try_read_with_rx_ranges(conn, buf, &mut nic.rx_ranges);
            result.map(|(read, count)| {
                nic.rx_count = count;
                read
            })
        } else {
            self.network.try_read(conn, buf)
        };
        match read {
            Ok(ReadOutcome::Data { len, range, last_byte_timestamps }) => {
                drive_gaps::read(len);
                let mut timestamp = Timestamp::received(ready_at, None);
                // ntcp's `try_read` copies min(buf.len(), readable bytes) as
                // of the call (ntcp-native `Network::try_read`, confirmed by
                // the ntcp maintainer), so a read that did not fill the
                // buffer took every byte that was there; it also rearms the
                // Readable event for the next arrival
                self.slots.set_readable(conn_id, len == buf.len());
                if let Some(nic) = &mut self.nic {
                    nic.rx_end = range.end;
                    nic.rx_cached = (0, None);
                    // Calibration reports count reads, independent of message boundaries.
                    let stamp = nic.convert(&self.network, last_byte_timestamps.as_ref());
                    if let Some(stamp) = stamp {
                        nic.converted += 1;
                        timestamp = timestamp.with_kernel(stamp);
                    } else {
                        nic.unconverted += 1;
                    }
                }
                Ok(RecvOutcome::Data { len, timestamp })
            }
            Ok(ReadOutcome::Eof) => {
                self.slots.set_eof(conn_id);
                Ok(RecvOutcome::Eof)
            }
            Ok(ReadOutcome::EmptyBuffer) => Ok(RecvOutcome::WouldBlock),
            // Nothing to read yet: the refused read arms Readable, which
            // ntcp raises once data arrives
            Err(ntcp_native::Error::WouldBlock(BlockReason::Receive | BlockReason::Connecting)) => {
                self.slots.set_readable(conn_id, false);
                Ok(RecvOutcome::WouldBlock)
            }
            Err(e) => Err(self.network_error("ntcp recv", e)),
        }
    }

    fn recv_timestamp_at(&mut self, read: Timestamp, offset: u64) -> Timestamp {
        let Some(nic) = &mut self.nic else {
            return read;
        };
        let ranges = &nic.rx_ranges[..nic.rx_count];
        let index = ranges.partition_point(|span| span.end <= offset);
        let Some(span) = ranges.get(index).filter(|span| span.start <= offset) else {
            return Timestamp::received(Some(&read), None);
        };
        if span.end == nic.rx_end {
            return read;
        }
        if span.end != nic.rx_cached.0 {
            nic.rx_cached = (span.end, nic.convert(&self.network, Some(span)));
        }
        Timestamp::received(Some(&read), nic.rx_cached.1)
    }

    fn spins_in_poll(&self) -> bool {
        self.network.backend().wait_fd().is_none()
    }

    fn poll(&mut self, timeout: Duration, ready: &mut Vec<usize>) -> Result<()> {
        let deadline = self.deadline_after(timeout);
        if self.first_poll_ns.is_none() {
            self.first_poll_ns = Some(self.last_tick);
        }
        loop {
            let before = self.last_tick;
            let (report, more_events) = self.service()?;
            if self.counter_log.due(self.last_tick) {
                tracing::info!("{}", self.poll_counter_line());
            }
            self.polls += 1;
            let empty = report.received == 0
                && report.transmitted == 0
                && report.discarded == 0
                && report.reclaimed == 0
                && !report.tx_blocked
                && !report.more_work
                && !report.events_pending
                && !more_events
                && !self.slots.any_ready();
            if empty {
                self.empty_polls += 1;
                let after = self.now();
                self.empty_poll_ns =
                    self.empty_poll_ns.saturating_add(after.saturating_sub(before));
                if after >= deadline {
                    break;
                }
                self.wait(deadline)?;
            } else {
                if self.slots.any_ready() || self.now() >= deadline {
                    break;
                }
                if !report.more_work && !more_events {
                    self.wait(deadline)?;
                }
            }
        }
        self.last_poll_ns = self.last_tick;
        self.slots.collect_ready(ready);
        Ok(())
    }

    fn poll_tx_timestamps(&mut self, out: &mut Vec<TxTimestampInfo>) -> Result<()> {
        out.clear();
        std::mem::swap(out, &mut self.tx_stamps);
        Ok(())
    }

    fn reset_calibration_report(&mut self) {
        if let Some(nic) = &mut self.nic {
            nic.max_residual = None;
            nic.rejected_samples = 0;
            nic.converted = 0;
            nic.unconverted = 0;
        }
    }

    fn clock_calibration(&self) -> Option<ClockCalibrationReport> {
        self.nic.as_ref().map(NicClock::report)
    }

    fn open_ntcp_window(&mut self, start_ns: u64) {
        self.drive_maxima.open(start_ns);
        drive_gaps::open(start_ns, P::RX_POLLS_STAMPED);
        stack_samples::tcp_open(self.tcp_counters());
    }

    fn close_ntcp_window(&mut self) {
        stack_samples::tcp_close(self.tcp_counters());
    }

    fn ntcp_counters(&self) -> Option<NtcpCounters> {
        Some(self.snapshot_counters())
    }

    #[cold]
    fn nic_tx_packets(&self) -> Option<(u16, Option<u64>)> {
        let sample = match &self.nic_tx_reader {
            Some(read) => Some(read()),
            None => self.network.backend().nic_tx_packets(),
        };
        sample.map(|(port, sample)| {
            let packets = sample.inspect_err(|e| {
                if e.kind() != io::ErrorKind::Unsupported {
                    tracing::warn!("ntcp: reading the NIC's TX packets for port {port}: {e}");
                }
            });
            (port, packets.ok())
        })
    }

    #[cold]
    fn nic_rx_drops(&self) -> Option<(String, Option<NicRxDrops>)> {
        self.network.backend().nic_rx_drops().map(|(scope, sample)| {
            let drops = sample.inspect_err(|e| {
                tracing::warn!("ntcp: reading the receive drops of {scope}: {e}");
            });
            (scope, drops.ok())
        })
    }

    fn close_linger_timeouts(&self) -> Option<u64> {
        Some(self.close_linger_timeouts)
    }

    fn local_addr(&self, conn_id: usize) -> Option<SocketAddr> {
        let conn = self.slots.handle(conn_id).ok()?;
        Some(self.network.connection_info(conn).ok()?.local)
    }

    fn peer_addr(&self, conn_id: usize) -> Option<SocketAddr> {
        let conn = self.slots.handle(conn_id).ok()?;
        Some(self.network.connection_info(conn).ok()?.peer)
    }

    fn endpoint(&self) -> Option<String> {
        self.network.backend().endpoint()
    }

    fn transport_info(&self, conn_id: usize) -> Option<ConnectionTransportInfo> {
        let conn = self.slots.handle(conn_id).ok()?;
        let info = self.network.transport_info(conn).ok()?;
        let state = match info.state {
            State::Closed => "Closed",
            State::SynSent => "SynSent",
            State::SynReceived => "SynReceived",
            State::Established => "Established",
            State::FinWait1 => "FinWait1",
            State::FinWait2 => "FinWait2",
            State::CloseWait => "CloseWait",
            State::Closing => "Closing",
            State::LastAck => "LastAck",
            State::TimeWait => "TimeWait",
        };
        Some(ConnectionTransportInfo {
            state: Some(state),
            unacked: info.unacked,
            total_retrans: info.total_retrans,
            rto_backoff: info.rto_backoff,
            rto_us: info.rto_us,
            notsent_bytes: info.notsent_bytes,
            send_used: info.send_used,
            receive_used: info.receive_used,
            cwnd: info.cwnd,
            max_send_window: info.max_send_window,
            last_data_recv_ms: info.last_data_recv_ms,
        })
    }

    fn len(&self) -> usize {
        self.slots.len()
    }

    fn close(&mut self, conn_id: usize) -> Result<()> {
        // Its `Closed` event was drained already, and no other will come
        let ended = self.slots.slots.get(conn_id).is_some_and(|slot| slot.state.closed);
        if let Some(conn) = self.slots.remove(conn_id) {
            // The FIN goes out on a later drive (poll or close_all). A
            // connection that already ended may refuse; it is gone either way
            if self.network.close(conn).is_ok() && !ended {
                self.closing.closed.insert(conn);
            }
            self.drop_stamps(conn_id);
        }
        Ok(())
    }

    /// Closes once the peer's FIN was read, so that TIME-WAIT and its hold
    /// on the port are the peer's: ntcp gives a port in TIME-WAIT to no
    /// other connection. `poll` hears the FIN; one that does not come within
    /// [`FIN_TIMEOUT`] fails a later `start_reconnect` or `close_all`.
    fn close_after_peer(&mut self, conn_id: usize) -> Result<()> {
        let ended = self.slots.slots.get(conn_id).is_some_and(|slot| slot.state.closed);
        if ended {
            return self.close(conn_id);
        }
        if let Some(conn) = self.slots.remove(conn_id) {
            let deadline = self.last_tick.saturating_add(ticks(FIN_TIMEOUT));
            self.push_work |= self.closing.await_fin(&mut self.network, conn, deadline);
            self.drop_stamps(conn_id);
        }
        Ok(())
    }

    /// Drive the network until nothing is due within the longest time that it
    /// holds back an acknowledgment. At the deadline finish due work without
    /// waiting, or report that the network could not settle.
    ///
    /// The last responses have no next request to carry their acknowledgment.
    /// While nobody drives, a server may send them again and again, more than
    /// the receive queue holds.
    fn settle(&mut self) -> Result<()> {
        let tcp = &self.network.config().tcp;
        // Budget timer and transmit passes separately. A drive can run timers
        // without sending, and a full batch can leave work for the next drive.
        let mut passes = tcp.max_connections.div_ceil(WORK_BUDGET.timers)
            + tcp.max_connections.div_ceil(WORK_BUDGET.transmit);
        let deadline = self.deadline_after(Duration::from_micros(tcp.connection.delayed_ack_us));
        loop {
            let (report, more_events) = self.service()?;
            // Only the tick passed to drive has run its timers.
            let driven = self.network.now();
            let next = self.network.next_deadline();
            if driven < deadline {
                if report.more_work || more_events {
                    continue;
                }
                if !report.tx_blocked && next.is_none_or(|due| due > deadline) {
                    return Ok(());
                }
                self.wait(deadline)?;
                continue;
            }

            // A full receive batch alone also sets more_work. Only retry
            // blocked output or work the network says is due right now.
            if !report.tx_blocked && next.is_none_or(|due| due > driven) {
                return Ok(());
            }
            if passes == 0 {
                let reason = if report.tx_blocked {
                    "ntcp: transmit still blocked after settling"
                } else {
                    "ntcp: work still due after settling"
                };
                return Err(Error::Io(io::Error::new(io::ErrorKind::TimedOut, reason)));
            }
            passes -= 1;
        }
    }

    /// Close every connection, then fail if the fast path aborted any
    /// connection whose sequence state contradicted itself, at any time of
    /// the run, the drain and this close included: the network counted one
    /// of [`FAST_PATH_ABORTS`]. Fails too if a server never closed a
    /// connection it was to close (`close_after_peer`).
    fn close_all(&mut self) -> Result<()> {
        self.report_counters();
        let overdue = self.overdue_fin();
        let closed = self.close_and_linger().and(overdue);
        // Read after the linger, which drives the network too
        fast_path_abort_failure(self.network.config().local_address, &self.teardown_counters())
            .and(closed)
    }

    /// The run's counters, as `close_all` logs them, and the fast path's,
    /// as a `ntcp_counters` line: its exits and RX and TX fallbacks
    #[cold]
    fn log_counters(&self) {
        self.report_counters();
        tracing::info!("{}", self.poll_counter_line());
    }
}

// =============================================================================
// TUN factory
// =============================================================================

/// Factory for ntcp connection groups over an existing Linux TUN device
///
/// The device must exist (`ip tuntap add dev NAME mode tun`, which implies
/// `IFF_NO_PI`) and be up, with a kernel route towards the targets. `local_ip`
/// is ntcp's own address on that link, not an address the kernel owns.
#[derive(Debug, Clone)]
pub struct NtcpTunFactory {
    ifname: String,
    local_ip: IpAddr,
    mtu: u32,
    max_connections: usize,
    rto_min: Option<Duration>,
    retained_receive_packets: Option<usize>,
}

impl NtcpTunFactory {
    pub fn new(ifname: impl Into<String>, local_ip: IpAddr, mtu: u32) -> Self {
        Self {
            ifname: ifname.into(),
            local_ip,
            mtu,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            rto_min: None,
            retained_receive_packets: None,
        }
    }

    /// Size each group's stack for `max_connections` connections (at least 1)
    ///
    /// Give the number of connections the group will open: at the pinned
    /// ntcp revision every `drive` costs time in proportion to this limit,
    /// whether or not the connections exist.
    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections.max(1);
        self
    }

    /// Set the minimum of the connections' resend timer (RTO); `None` keeps
    /// ntcp's default ([`NetworkConfig::new`], 200 ms)
    pub fn with_rto_min(mut self, rto_min: Option<Duration>) -> Self {
        self.rto_min = rto_min;
        self
    }

    /// Set the stack's places for received packets that wait
    /// ([`NetworkConfig::retained_receive_packets`]); `None` keeps ntcp's
    /// own number, one more than its connections
    pub fn with_retained_receive_packets(mut self, places: Option<usize>) -> Self {
        self.retained_receive_packets = places;
        self
    }
}

impl TransportFactory for NtcpTunFactory {
    type Group = NtcpConnectionGroup<ntcp_io_tun::Tun>;

    fn create_group(&self) -> Result<Self::Group> {
        let tun = ntcp_io_tun::Tun::open(&self.ifname).map_err(|e| {
            Error::Io(io::Error::new(e.kind(), format!("open TUN '{}': {e}", self.ifname)))
        })?;
        let config = stack_config(
            self.local_ip,
            self.mtu,
            self.max_connections,
            self.rto_min,
            self.retained_receive_packets,
        );
        NtcpConnectionGroup::new(config, tun)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ntcp_io::{PacketLayer, TxOutcome};
    use ntcp_native::{ListenerId, ReadOutcome};
    use std::cell::{Cell, RefCell};
    use std::net::SocketAddrV6;
    use std::os::unix::net::UnixDatagram;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{mpsc, Arc};
    use std::time::Instant;

    // =========================================================================
    // Slot table
    // =========================================================================

    #[test]
    fn ids_are_never_reused() {
        let mut table = SlotTable::<u32>::new();
        let a = table.reserve();
        table.open(a, 10);
        let failed = table.reserve();
        let b = table.reserve();
        table.open(b, 11);
        assert_eq!((a, failed, b), (0, 1, 2));
        assert_eq!(table.len(), 2);

        assert_eq!(table.remove(a), Some(10));
        assert_eq!(table.remove(a), None);
        assert_eq!(table.reserve(), 3);
        assert_eq!(table.len(), 1);
    }

    #[test]
    fn handle_lookup_distinguishes_closed_and_unknown() {
        let mut table = SlotTable::<u32>::new();
        let a = table.reserve();
        table.open(a, 7);
        assert_eq!(table.handle(a).unwrap(), 7);
        let failed = table.reserve();
        assert!(matches!(table.handle(failed), Err(Error::Connection(m)) if m.contains("closed")));
        assert!(matches!(table.handle(99), Err(Error::Connection(m)) if m.contains("not found")));
        table.remove(a);
        assert!(matches!(table.handle(a), Err(Error::Connection(m)) if m.contains("closed")));
    }

    #[test]
    fn readiness_is_level_triggered() {
        let mut table = SlotTable::<u32>::new();
        let mut ready = vec![usize::MAX];
        for handle in 0..3 {
            let id = table.reserve();
            table.open(id, handle);
        }
        table.collect_ready(&mut ready);
        assert!(ready.is_empty());
        assert!(!table.any_ready());

        // Stays ready until a receive clears it
        table.on_readable(1);
        table.on_readable(42); // unknown handles are ignored
        table.collect_ready(&mut ready);
        assert_eq!(ready, [1]);
        table.collect_ready(&mut ready);
        assert_eq!(ready, [1]);
        table.state_mut(1).readable = false;
        table.collect_ready(&mut ready);
        assert!(ready.is_empty());

        // EOF and close stay ready: the worker closes the connection
        table.set_eof(0);
        assert!(table.on_closed(2));
        table.collect_ready(&mut ready);
        assert_eq!(ready, [0, 2]);
        table.state_mut(2).readable = false;
        table.collect_ready(&mut ready);
        assert_eq!(ready, [0, 2]);

        // Closed connections are never reported
        table.remove(0);
        table.remove(2);
        table.collect_ready(&mut ready);
        assert!(ready.is_empty());
        table.on_readable(2);
        assert!(!table.any_ready());
    }

    #[test]
    fn a_reused_id_sees_only_its_new_connection() {
        let mut table = SlotTable::<u32>::new();
        let id = table.reserve();
        table.open(id, 10);
        table.set_eof(id);
        assert!(table.on_closed(10));
        table.remove(id);
        // The id is still on the ready list from the old connection
        table.open(id, 11);
        table.set_write_interest(id, true);
        let mut ready = Vec::new();
        table.collect_ready(&mut ready);
        assert!(ready.is_empty());

        // Late events of the old connection reach nobody
        table.on_connected(10);
        table.on_readable(10);
        table.on_writable(10);
        assert!(!table.on_closed(10));
        assert!(!table.any_ready());
        let waiting = SlotState {
            write_interest: true,
            ..Default::default()
        };
        assert_eq!(*table.state_mut(id), waiting);

        // Its own handshake makes it ready
        table.on_connected(11);
        table.collect_ready(&mut ready);
        assert_eq!(ready, [id]);
        table.set_write_interest(id, false);
        assert!(!table.any_ready());
    }

    #[test]
    fn ready_list_holds_only_connections_that_became_ready() {
        let mut table = SlotTable::<u32>::new();
        for handle in 0..1000 {
            let id = table.reserve();
            table.open(id, handle);
        }
        let mut ready = Vec::new();
        // Reported in the order they became ready, each once
        table.on_readable(700);
        table.on_readable(3);
        table.on_readable(700);
        table.collect_ready(&mut ready);
        assert_eq!(ready, [700, 3]);
        assert_eq!(table.ready, [700, 3]);

        // An entry that stopped being ready leaves the list when it is read,
        // and comes back once it is ready again
        table.set_readable(700, false);
        assert!(table.any_ready());
        assert_eq!(table.ready, [3]);
        assert!(!table.slots[700].queued);
        table.set_readable(700, true);
        table.collect_ready(&mut ready);
        assert_eq!(ready, [3, 700]);
    }

    #[test]
    fn network_stop_ends_every_live_connection() {
        let mut table = SlotTable::<u32>::new();
        for handle in 0..3 {
            let id = table.reserve();
            table.open(id, handle);
        }
        table.remove(1);
        table.on_stopped();
        let mut ready = Vec::new();
        table.collect_ready(&mut ready);
        assert_eq!(ready, [0, 2]);
        assert!(table.state_mut(0).closed);
        assert!(!table.state_mut(1).closed);
    }

    // =========================================================================
    // Group over a simulated IP link
    // =========================================================================

    /// One end of a raw-IP link: a nonblocking Unix datagram socket pair
    struct Wire(UnixDatagram);

    fn link() -> (Wire, Wire) {
        let (a, b) = UnixDatagram::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        b.set_nonblocking(true).unwrap();
        (Wire(a), Wire(b))
    }

    impl PacketIo for Wire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            match self.0.recv(out) {
                Ok(len) => Ok(Some(len)),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(None),
                Err(e) => Err(e),
            }
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            match self.0.send(packet) {
                Ok(_) => Ok(TxOutcome::Submitted),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(TxOutcome::WouldBlock),
                Err(e) => Err(e),
            }
        }
    }

    impl NtcpBackend for Wire {
        fn wait_fd(&self) -> Option<RawFd> {
            Some(self.0.as_raw_fd())
        }
    }

    /// A link end like a DPDK queue: no file descriptor to sleep on, and a
    /// simulated NIC that stamps every received packet with its own clock
    /// (80 MHz, from an arbitrary origin), and whose port TX counter
    /// counts its reads in the second field
    struct NicWire(Wire, Arc<AtomicUsize>);

    const NIC_CLOCK: ClockDescriptor = ClockDescriptor {
        domain: ntcp_io::ClockDomain::Device(7),
        unit: ntcp_io::TimestampUnit::RawTicks { identity: 42 },
    };

    fn nic_ticks() -> u64 {
        (u128::from(now_ticks()) * 2 / 25) as u64 + 1_000_000_007
    }

    impl PacketIo for NicWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            self.0.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            self.0.transmit(packet)
        }
        fn timestamp_capabilities(&self) -> ntcp_io::TimestampCapabilities {
            ntcp_io::TimestampCapabilities { rx_hardware: true, ..Default::default() }
        }
        fn receive_with_metadata(
            &mut self,
            out: &mut [u8],
        ) -> io::Result<Option<ntcp_io::ReceivedPacket>> {
            Ok(self.0.receive(out)?.map(|len| ntcp_io::ReceivedPacket {
                len,
                timestamps: ntcp_io::PacketTimestamps {
                    software: None,
                    hardware: Some(ntcp_io::PacketTimestamp {
                        value: nic_ticks(),
                        source: ntcp_io::TimestampSource::Hardware,
                        point: ntcp_io::TimestampPoint::DeviceReceive,
                        clock: NIC_CLOCK,
                    }),
                },
                tcp_segment_size: None,
                l4_checksum: ntcp_io::RxChecksum::Unknown,
            }))
        }
    }

    impl NtcpBackend for NicWire {
        fn nic_tx_packets(&self) -> Option<(u16, io::Result<u64>)> {
            self.1.fetch_add(1, Ordering::Relaxed);
            Some((7, Ok(1234)))
        }
        fn wait_fd(&self) -> Option<RawFd> {
            None
        }
        fn device_clock(&self) -> Option<ClockDescriptor> {
            Some(NIC_CLOCK)
        }
        fn read_device_clock(&self) -> io::Result<u64> {
            Ok(nic_ticks())
        }
    }

    /// The Internet checksum (RFC 1071) of `bytes`
    fn checksum(bytes: &[u8]) -> [u8; 2] {
        let word = |w: &[u8]| u32::from(w[0]) << 8 | w.get(1).map_or(0, |&low| u32::from(low));
        let mut sum: u32 = bytes.chunks(2).map(word).sum();
        while sum > 0xffff {
            sum = (sum & 0xffff) + (sum >> 16);
        }
        (!(sum as u16)).to_be_bytes()
    }

    /// A [`NicWire`] that splits TCP segments (TSO) with `caps`, or refuses
    /// each one with `refuse`, and records the length of every packet and
    /// segment it was handed
    struct TsoWire {
        nic: NicWire,
        tx_nombuf: u64,
        caps: Option<ntcp_io::TcpSegmentationCapabilities>,
        refuse: bool,
        /// Packets of a split segment that the link had no room for yet
        backlog: std::collections::VecDeque<Vec<u8>>,
        packets: Arc<std::sync::Mutex<Vec<usize>>>,
        segments: Arc<std::sync::Mutex<Vec<usize>>>,
    }

    /// What a NIC with TSO takes: 64 KiB in up to 64 packets
    const TSO: ntcp_io::TcpSegmentationCapabilities = ntcp_io::TcpSegmentationCapabilities {
        max_aggregate_len: 65_535,
        max_segments: 64,
        max_wire_bytes: 65_535 + 63 * 100,
        local_ip_mtu: 1500,
        allow_psh: true,
        allow_cwr: false,
    };

    impl TsoWire {
        fn new(wire: Wire, caps: Option<ntcp_io::TcpSegmentationCapabilities>) -> Self {
            Self {
                nic: NicWire(wire, Arc::default()),
                tx_nombuf: 0,
                caps,
                refuse: false,
                backlog: Default::default(),
                packets: Arc::default(),
                segments: Arc::default(),
            }
        }

        /// The packets of an IPv4 TCP segment with `mss` bytes of data each,
        /// their lengths, sequence numbers and checksums filled in, and PSH
        /// and FIN only on the last, as a NIC does it
        fn split(segment: &[u8], mss: usize) -> Vec<Vec<u8>> {
            let headers = 20 + usize::from(segment[32] >> 4) * 4;
            let seq = u32::from_be_bytes(segment[24..28].try_into().unwrap());
            let count = segment[headers..].len().div_ceil(mss);
            let packet = |(i, data): (usize, &[u8])| {
                let mut packet = [&segment[..headers], data].concat();
                let len = packet.len() as u16;
                packet[2..4].copy_from_slice(&len.to_be_bytes());
                packet[24..28].copy_from_slice(&(seq.wrapping_add((i * mss) as u32)).to_be_bytes());
                if i + 1 < count {
                    packet[33] &= !0x09;
                }
                packet[10..12].fill(0);
                let ip = checksum(&packet[..20]);
                packet[10..12].copy_from_slice(&ip);
                packet[36..38].fill(0);
                let pseudo = [&packet[12..20], &[0, 6], &(len - 20).to_be_bytes()].concat();
                let tcp = checksum(&[&pseudo, &packet[20..]].concat());
                packet[36..38].copy_from_slice(&tcp);
                packet
            };
            segment[headers..].chunks(mss).enumerate().map(packet).collect()
        }

        /// Send the backlog; whether all of it went out
        fn flush(&mut self) -> io::Result<bool> {
            while let Some(packet) = self.backlog.front() {
                if self.nic.transmit(packet)? != TxOutcome::Submitted {
                    return Ok(false);
                }
                self.backlog.pop_front();
            }
            Ok(true)
        }
    }

    impl PacketIo for TsoWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            self.flush()?;
            self.nic.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            if !self.flush()? {
                return Ok(TxOutcome::WouldBlock);
            }
            let outcome = self.nic.transmit(packet)?;
            if outcome == TxOutcome::Submitted {
                self.packets.lock().unwrap().push(packet.len());
            }
            Ok(outcome)
        }
        fn tcp_segmentation_capabilities(&self) -> Option<ntcp_io::TcpSegmentationCapabilities> {
            self.caps
        }
        fn transmit_segmented(
            &mut self,
            segment: &[u8],
            request: ntcp_io::TcpSegmentationRequest,
        ) -> std::result::Result<TxOutcome, ntcp_io::TcpSegmentationError> {
            use ntcp_io::TcpSegmentationError::{Other, Unsupported};
            if self.refuse {
                return Err(Unsupported);
            }
            if !self.flush().map_err(Other)? {
                return Ok(TxOutcome::WouldBlock);
            }
            self.segments.lock().unwrap().push(segment.len());
            self.backlog.extend(Self::split(segment, request.segment_payload_len));
            self.flush().map_err(Other)?;
            Ok(TxOutcome::Submitted)
        }
        fn timestamp_capabilities(&self) -> ntcp_io::TimestampCapabilities {
            self.nic.timestamp_capabilities()
        }
        fn receive_with_metadata(
            &mut self,
            out: &mut [u8],
        ) -> io::Result<Option<ntcp_io::ReceivedPacket>> {
            self.flush()?;
            self.nic.receive_with_metadata(out)
        }
    }

    impl NtcpBackend for TsoWire {
        fn queue_tx_nombuf(&self) -> Option<u64> {
            Some(self.tx_nombuf)
        }
        fn wait_fd(&self) -> Option<RawFd> {
            None
        }
        fn device_clock(&self) -> Option<ClockDescriptor> {
            self.nic.device_clock()
        }
        fn read_device_clock(&self) -> io::Result<u64> {
            self.nic.read_device_clock()
        }
    }

    /// A link end whose transmits the test can hold back, as a full DPDK TX
    /// ring does: each transmit takes one of `allowance`, and with none left
    /// the backend pushes back
    struct GatedWire {
        wire: Wire,
        allowance: Arc<AtomicUsize>,
    }

    impl PacketIo for GatedWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            self.wire.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            let take = |n: usize| n.checked_sub(1);
            if self.allowance.try_update(Ordering::Relaxed, Ordering::Relaxed, take).is_err() {
                return Ok(TxOutcome::WouldBlock);
            }
            self.wire.transmit(packet)
        }
    }

    impl NtcpBackend for GatedWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.wire.wait_fd()
        }
    }

    /// A link end whose transmits fail once the test breaks it, as a
    /// device that went away does
    struct BrokenWire {
        wire: Wire,
        broken: Arc<AtomicBool>,
    }

    impl PacketIo for BrokenWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            self.wire.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            if self.broken.load(Ordering::Relaxed) {
                return Err(io::Error::other("the link broke"));
            }
            self.wire.transmit(packet)
        }
    }

    impl NtcpBackend for BrokenWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.wire.wait_fd()
        }
    }

    /// A link end whose device counts its own receive drops, as an AF_XDP
    /// socket does, and whose reads of them fail once the test breaks it
    struct DropsWire {
        wire: Wire,
        broken: Arc<AtomicBool>,
    }

    impl PacketIo for DropsWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            self.wire.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            self.wire.transmit(packet)
        }
        fn device_counters(&self) -> io::Result<DeviceCounters> {
            match self.broken.load(Ordering::Relaxed) {
                true => Err(io::Error::other("the device went away")),
                false => Ok(DeviceCounters {
                    rx_nombuf: 2,
                    rx_missed: Measurement::Measured(4),
                    tx_nombuf: 1,
                }),
            }
        }
    }

    impl NtcpBackend for DropsWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.wire.wait_fd()
        }
        fn nic_rx_drops(&self) -> Option<(String, io::Result<NicRxDrops>)> {
            let drops = self.device_counters().map(NicRxDrops::from);
            Some(("AF_XDP ifindex 3 queue 1".to_string(), drops))
        }
    }

    /// A link end whose device counts nothing, as ntcp's backends without
    /// device counters answer
    struct UncountedWire(Wire);

    impl PacketIo for UncountedWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            self.0.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            self.0.transmit(packet)
        }
        fn device_counters(&self) -> io::Result<DeviceCounters> {
            Err(io::Error::new(io::ErrorKind::Unsupported, "no device counters"))
        }
    }

    impl NtcpBackend for UncountedWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.0.wait_fd()
        }
    }

    /// A link end that, once muted, loses every packet both ways, as a path
    /// to a peer that stopped answering
    struct MuteWire {
        wire: Wire,
        mute: Arc<AtomicBool>,
    }

    impl PacketIo for MuteWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            while self.mute.load(Ordering::Relaxed) {
                if self.wire.receive(out)?.is_none() {
                    return Ok(None);
                }
            }
            self.wire.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            if self.mute.load(Ordering::Relaxed) {
                return Ok(TxOutcome::Submitted);
            }
            self.wire.transmit(packet)
        }
    }

    impl NtcpBackend for MuteWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.wire.wait_fd()
        }
    }

    /// A link end that corrupts the TCP checksum of each SYN-ACK it
    /// receives, as a peer's TX checksum offload leaves it partial on a veth
    struct SynAckCorruptingWire(Wire);

    impl PacketIo for SynAckCorruptingWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            let Some(len) = self.0.receive(out)? else {
                return Ok(None);
            };
            // IPv4 carrying TCP with SYN and ACK set: flip the checksum
            let packet = &mut out[..len];
            if len >= 20 && packet[0] >> 4 == 4 && packet[9] == 6 {
                let header = usize::from(packet[0] & 0x0f) * 4;
                if len >= header + 20 && packet[header + 13] & 0x12 == 0x12 {
                    packet[header + 16] ^= 0xff;
                }
            }
            Ok(Some(len))
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            self.0.transmit(packet)
        }
    }

    impl NtcpBackend for SynAckCorruptingWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.0.wait_fd()
        }
    }

    /// A link end whose device completes transmits only at the next drive,
    /// as a DPDK queue does, so that a push may autocork
    struct CorkWire(Wire);

    impl PacketIo for CorkWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            self.0.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            self.0.transmit(packet)
        }
        fn tx_completion(&self) -> ntcp_io::TxCompletion {
            ntcp_io::TxCompletion::NextPoll
        }
    }

    impl NtcpBackend for CorkWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.0.wait_fd()
        }
    }

    /// A link end whose transmits vanish once the test mutes it, as on a
    /// path that went silent: the backend takes them and nothing arrives
    struct MutedWire {
        wire: Wire,
        muted: Arc<AtomicBool>,
    }

    impl PacketIo for MutedWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            self.wire.receive(out)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            if self.muted.load(Ordering::Relaxed) {
                return Ok(TxOutcome::Submitted);
            }
            self.wire.transmit(packet)
        }
    }

    impl NtcpBackend for MutedWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.wire.wait_fd()
        }
    }

    const CLIENT: &str = "10.99.0.2";
    const SERVER: &str = "10.99.0.1";
    const PORT: u16 = 7000;

    fn network_config(address: &str) -> NetworkConfig {
        let mut config = NetworkConfig::new(address.parse().unwrap(), 1500, 0);
        config.tcp.max_connections = 16;
        config
    }

    /// When the echo server closes a connection
    enum ServerClose {
        /// When the client's FIN arrives
        OnEof,
        /// On a later drive after EOF, once the test releases the server's FIN
        DelayedFin {
            release: Arc<AtomicBool>,
            closed: mpsc::Sender<Option<CloseReason>>,
        },
        /// After echoing this many bytes
        After(usize),
        /// By a reset (RST), after echoing this many bytes
        ResetAfter(usize),
        /// On its own, by a reset if `reset`, once the test releases it
        Released { release: Arc<AtomicBool>, reset: bool },
        /// Never: the connection stays half-open after the client's FIN
        Never,
    }

    impl ServerClose {
        fn drive_delayed_fins(
            &self,
            network: &mut Network<Wire>,
            events: &[Event],
            deferred_fins: &mut Vec<ConnId>,
        ) {
            let Self::DelayedFin { release, closed } = self else {
                return;
            };
            for event in events {
                if let Event::Closed { reason, .. } = event {
                    closed.send(*reason).unwrap();
                }
            }
            if release.load(Ordering::Relaxed) {
                for id in deferred_fins.drain(..) {
                    network.close(id).unwrap();
                }
            }
        }
    }

    /// An ntcp echo server on its own thread
    struct EchoServer {
        stop: Arc<AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl EchoServer {
        fn start(wire: Wire, listen: bool, close: ServerClose) -> Self {
            let stop = Arc::new(AtomicBool::new(false));
            let stop_flag = stop.clone();
            let handle =
                std::thread::spawn(move || run_echo_server(wire, listen, close, &stop_flag));
            Self { stop, handle: Some(handle) }
        }
    }

    impl Drop for EchoServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    /// Connections an echo server holds at once: more than
    /// `write_refused_memory_waits_like_a_full_socket` opens
    const SERVER_CONNECTIONS: usize = 1024;

    fn run_echo_server(wire: Wire, listen: bool, close: ServerClose, stop: &AtomicBool) {
        let mut config = network_config(SERVER);
        config.tcp.connection.timebase.units_per_second = UNITS_PER_SECOND;
        config.tcp.max_connections = SERVER_CONNECTIONS;
        set_memory_limit(&mut config, &wire).unwrap();
        let mut network =
            Network::new(config, wire, random_secret().unwrap(), now_ticks()).unwrap();
        let listener: Option<ListenerId> = listen.then(|| network.listen(PORT, 16).unwrap());
        let mut conns: Vec<(ConnId, usize)> = Vec::new();
        let mut deferred_fins = Vec::new();
        let mut events = [Event::NetworkStopped; 16];
        let mut buf = [0u8; 4096];
        while !stop.load(Ordering::Relaxed) {
            let driven = network.drive(now_ticks(), WORK_BUDGET).unwrap();
            let report = network.drain_events(&mut events);
            close.drive_delayed_fins(&mut network, &events[..report.written], &mut deferred_fins);
            if let Some(listener) = listener {
                while let Ok(id) = network.accept(listener) {
                    conns.push((id, 0));
                }
            }
            conns.retain_mut(|(id, echoed)| {
                let open = echo_once(&mut network, *id, &mut buf, echoed);
                let close_now = match &close {
                    ServerClose::OnEof => !open,
                    ServerClose::DelayedFin { .. } if !open => {
                        deferred_fins.push(*id);
                        false
                    }
                    ServerClose::After(n) | ServerClose::ResetAfter(n) => !open || *echoed >= *n,
                    ServerClose::Released { release, .. } => {
                        !open || release.load(Ordering::Relaxed)
                    }
                    ServerClose::DelayedFin { .. } | ServerClose::Never => false,
                };
                let reset = matches!(
                    close,
                    ServerClose::ResetAfter(_) | ServerClose::Released { reset: true, .. }
                );
                if close_now && reset {
                    let _ = network.abort(*id);
                } else if close_now {
                    let _ = network.close(*id);
                }
                open && !close_now
            });
            if !driven.more_work {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }

    /// Echo what one read returns; false once the connection ended
    fn echo_once(
        network: &mut Network<Wire>,
        id: ConnId,
        buf: &mut [u8],
        echoed: &mut usize,
    ) -> bool {
        let len = match network.try_read(id, buf) {
            Ok(ReadOutcome::Data { len, .. }) => len,
            Ok(ReadOutcome::Eof) | Err(ntcp_native::Error::ConnectionClosed(_)) => return false,
            _ => return true,
        };
        let mut sent = 0;
        while sent < len {
            match network.try_write(id, &buf[sent..len], WriteOptions::default()) {
                Ok(receipt) => sent += receipt.accepted,
                // The report says when a caller may sleep; this loop writes
                // again at once
                Err(_) => {
                    let _ = network.drive(now_ticks(), WORK_BUDGET).unwrap();
                }
            }
        }
        *echoed += len;
        true
    }

    fn client(wire: Wire) -> NtcpConnectionGroup<Wire> {
        NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap()
    }

    fn server_addr() -> SocketAddr {
        SocketAddr::new(SERVER.parse().unwrap(), PORT)
    }

    /// Poll until `id` is ready, then receive until `want` bytes arrived
    fn recv_exact<P: NtcpBackend>(
        group: &mut NtcpConnectionGroup<P>,
        id: usize,
        want: usize,
    ) -> Vec<u8> {
        recv_stamped(group, id, want).0
    }

    /// `recv_exact`, with the timestamp of the last receive
    fn recv_stamped<P: NtcpBackend>(
        group: &mut NtcpConnectionGroup<P>,
        id: usize,
        want: usize,
    ) -> (Vec<u8>, Option<Timestamp>) {
        let mut last = None;
        let mut out = Vec::new();
        let mut ready = Vec::new();
        let mut buf = [0u8; 1024];
        let deadline = Instant::now() + Duration::from_secs(5);
        while out.len() < want {
            assert!(Instant::now() < deadline, "timed out with {} of {want} bytes", out.len());
            group.poll(Duration::from_millis(100), &mut ready).unwrap();
            if !ready.contains(&id) {
                continue;
            }
            if let RecvOutcome::Data { len, timestamp } = group.recv(id, &mut buf).unwrap() {
                out.extend_from_slice(&buf[..len]);
                last = Some(timestamp);
            }
        }
        (out, last)
    }

    #[test]
    fn echo_round_trips_and_readiness() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);

        let first = group.add_connection(&server_addr()).unwrap();
        let second = group.add_connection(&server_addr()).unwrap();
        assert_eq!((first, second), (0, 1));
        assert_eq!(group.len(), 2);

        let receipt = group.send(first, b"hello ntcp").unwrap();
        assert!(receipt.tx.is_none());
        assert_eq!(recv_exact(&mut group, first, 10), b"hello ntcp");

        // Drained: the next receive finds nothing and clears the readiness
        let mut buf = [0u8; 64];
        assert!(matches!(group.recv(first, &mut buf).unwrap(), RecvOutcome::WouldBlock));
        let mut ready = vec![usize::MAX];
        group.poll(Duration::ZERO, &mut ready).unwrap();
        assert!(ready.is_empty());

        // Larger than the 64 KiB initial send limit: send drives until accepted
        let big: Vec<u8> = (0..200_000).map(|i| (i % 251) as u8).collect();
        group.send(second, &big).unwrap();
        assert_eq!(recv_exact(&mut group, second, big.len()), big);

        group.close(first).unwrap();
        assert_eq!(group.len(), 1);
        assert!(matches!(group.send(first, b"x"), Err(Error::Connection(_))));
        assert!(matches!(group.recv(99, &mut buf), Err(Error::Connection(_))));
        group.close_all().unwrap();
        assert_eq!(group.len(), 0);
    }

    /// A link end that records the IP packets it sends and receives
    struct RecordingWire {
        wire: Wire,
        sent: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
        received: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    }

    impl PacketIo for RecordingWire {
        fn layer(&self) -> PacketLayer {
            PacketLayer::Ip
        }
        fn receive(&mut self, out: &mut [u8]) -> io::Result<Option<usize>> {
            let len = self.wire.receive(out)?;
            if let Some(len) = len {
                self.received.lock().unwrap().push(out[..len].to_vec());
            }
            Ok(len)
        }
        fn transmit(&mut self, packet: &[u8]) -> io::Result<TxOutcome> {
            let outcome = self.wire.transmit(packet)?;
            if matches!(outcome, TxOutcome::Submitted) {
                self.sent.lock().unwrap().push(packet.to_vec());
            }
            Ok(outcome)
        }
    }

    impl NtcpBackend for RecordingWire {
        fn wait_fd(&self) -> Option<RawFd> {
            self.wire.wait_fd()
        }
    }

    /// The TCP payload length of each IPv4 packet that carries data, once
    /// per sequence number: a retransmission (a loss probe or an RTO when
    /// the test threads are descheduled) repeats one already counted
    fn tcp_payloads(packets: &[Vec<u8>]) -> Vec<usize> {
        let mut seen = std::collections::HashSet::new();
        packets
            .iter()
            .filter(|p| p[0] >> 4 == 4 && p[9] == 6)
            .filter_map(|p| {
                let ip = usize::from(p[0] & 0xf) * 4;
                let total = usize::from(u16::from_be_bytes([p[2], p[3]]));
                let len = total - ip - usize::from(p[ip + 12] >> 4) * 4;
                let seq = u32::from_be_bytes([p[ip + 4], p[ip + 5], p[ip + 6], p[ip + 7]]);
                (len > 0 && seen.insert(seq)).then_some(len)
            })
            .collect()
    }

    /// Payload lengths and how many segments carried each, largest first
    fn histogram(payloads: &[usize]) -> Vec<(usize, usize)> {
        let mut counts = HashMap::new();
        for &len in payloads {
            *counts.entry(len).or_insert(0) += 1;
        }
        let mut counts: Vec<_> = counts.into_iter().collect();
        counts.sort_unstable_by(|a, b| b.cmp(a));
        counts
    }

    /// An ntcp echo server on links of IP MTU `mtu`, reading up to `read`
    /// bytes at a time, until `stop`
    fn run_echo_server_at(wire: Wire, mtu: u32, read: usize, stop: &AtomicBool) {
        let mut config = NetworkConfig::new(SERVER.parse().unwrap(), mtu, 0);
        config.tcp.connection.timebase.units_per_second = UNITS_PER_SECOND;
        config.tcp.max_connections = 4;
        set_memory_limit(&mut config, &wire).unwrap();
        let mut network =
            Network::new(config, wire, random_secret().unwrap(), now_ticks()).unwrap();
        let listener = network.listen(PORT, 4).unwrap();
        let mut conns = Vec::new();
        let mut buf = vec![0u8; read];
        while !stop.load(Ordering::Relaxed) {
            let driven = network.drive(now_ticks(), WORK_BUDGET).unwrap();
            while let Ok(id) = network.accept(listener) {
                conns.push((id, 0));
            }
            conns.retain_mut(|(id, echoed)| echo_once(&mut network, *id, &mut buf, echoed));
            if !driven.more_work {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }

    #[test]
    fn jumbo_mtu_carries_full_size_segments_both_ways() {
        const MTU: u32 = 9000;
        // MTU less IPv4 and TCP base headers and the timestamp option
        const PAYLOAD: usize = 9000 - 40 - 12;
        const WRITE: usize = 64 << 10;
        const WRITES: usize = 8;
        let (a, b) = link();
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let wire = RecordingWire {
            wire: a,
            sent: sent.clone(),
            received: received.clone(),
        };

        // An ntcp echo server on the same MTU
        let stop = Arc::new(AtomicBool::new(false));
        let server = {
            let stop = stop.clone();
            std::thread::spawn(move || run_echo_server_at(b, MTU, WRITE, &stop))
        };

        let mut config = NetworkConfig::new(CLIENT.parse().unwrap(), MTU, 0);
        config.tcp.max_connections = 4;
        let mut group = NtcpConnectionGroup::new(config, wire).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let block: Vec<u8> = (0..WRITE).map(|i| (i % 253) as u8).collect();
        for _ in 0..WRITES {
            group.send(id, &block).unwrap();
            assert_eq!(recv_exact(&mut group, id, WRITE), block);
        }
        group.close_all().unwrap();
        stop.store(true, Ordering::Relaxed);
        server.join().unwrap();

        // Each 64 KiB write leaves as 7 full segments and a short one, or
        // fewer where writes share segments; 1448-byte segments (a 1460
        // MSS) would take 46 a write
        for (direction, packets) in [("sent", &sent), ("received", &received)] {
            let payloads = tcp_payloads(&packets.lock().unwrap());
            let bytes: usize = payloads.iter().sum();
            assert!(bytes >= WRITES * WRITE, "{direction} {bytes} bytes");
            assert_eq!(
                payloads.iter().max(),
                Some(&PAYLOAD),
                "client data segments {direction} at MTU {MTU}: (payload, count) {:?}",
                histogram(&payloads)
            );
            assert!(
                payloads.len() <= WRITES * WRITE.div_ceil(PAYLOAD),
                "client data segments {direction} at MTU {MTU}: (payload, count) {:?}",
                histogram(&payloads)
            );
        }
    }

    /// Send 200,000 bytes over `wire` to an echo server that checks every
    /// packet's checksums, and take them back; returns the group's TSO and
    /// TCP counts
    fn echo_over(
        wire: TsoWire,
        server: Wire,
    ) -> [std::collections::BTreeMap<&'static str, u64>; 2] {
        let _server = EchoServer::start(server, true, ServerClose::OnEof);
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let data: Vec<u8> = (0..200_000).map(|i| (i % 251) as u8).collect();
        group.send(id, &data).unwrap();
        assert!(recv_exact(&mut group, id, data.len()) == data, "the echo differs");
        let counters = group.ntcp_counters().unwrap();
        group.close_all().unwrap();
        [counters.tcp_segmentation, counters.tcp]
    }

    #[test]
    fn tso_hands_the_device_long_segments_and_delivers_the_same_bytes() {
        for (caps, refuse) in [(None, false), (Some(TSO), false), (Some(TSO), true)] {
            let (a, b) = link();
            let mut wire = TsoWire::new(a, caps);
            wire.refuse = refuse;
            let (packets, segments) = (wire.packets.clone(), wire.segments.clone());
            let [tso, tcp] = echo_over(wire, b);

            let (packets, segments) = (packets.lock().unwrap(), segments.lock().unwrap());
            assert!(packets.iter().all(|&len| len <= 1500), "{packets:?}");
            // Counted in frames, however they left
            assert!(tcp["out_segments"] >= 200_000 / 1448, "{tcp:?}");
            if caps.is_none() {
                assert!(tso.is_empty() && segments.is_empty(), "{tso:?} {segments:?}");
            } else if refuse {
                assert!(tso["refused"] > 0 && tso["aggregates"] == 0, "{tso:?}");
            } else {
                assert_eq!(tso, [("aggregates", segments.len() as u64), ("refused", 0)].into());
                assert!(segments.iter().any(|&len| len > 4 * 1500), "{segments:?}");
            }
        }
    }

    /// The check repeats a rule private to ntcp, so hold it against what ntcp
    /// does with the shortest segments that the rule allows and forbids
    #[test]
    fn the_segmentation_check_refuses_what_ntcp_would_not_segment() {
        // Two full segments of 1460 bytes and the headers
        let enough = 2 * 1460 + 40;
        for (max_aggregate_len, max_segments, segments) in [
            (enough, 64, true),
            (enough - 1, 64, false),
            (65_535, 2, true),
            (65_535, 1, false),
        ] {
            let caps =
                ntcp_io::TcpSegmentationCapabilities { max_aggregate_len, max_segments, ..TSO };
            let (a, b) = link();
            let wire = TsoWire::new(a, Some(caps));
            let checked = check_queue_segmentation(&network_config(CLIENT), &wire, "the.key");
            let [tso, _] = echo_over(wire, b);
            assert_eq!(checked.is_ok(), segments, "{caps:?}: {checked:?}");
            assert_eq!(tso["aggregates"] > 0, segments, "{caps:?}: {tso:?}");
        }

        // An MTU of which 64 KiB hold no two segments, and no TSO at all
        let (a, _b) = link();
        let mut wire = TsoWire::new(a, Some(TSO));
        let mut config = network_config(CLIENT);
        config.mtu = 40_000;
        let error = check_queue_segmentation(&config, &wire, "the.key").unwrap_err().to_string();
        assert_eq!(
            error,
            "Configuration error: the.key is true, but the device takes at most 65495 bytes of \
             TCP data in 64 segments at once, not two segments of the 39960 bytes that ntcp.mtu \
             40000 allows, so ntcp would send single frames; lower ntcp.mtu, use another device, \
             or leave the.key out"
        );
        wire.caps = None;
        assert!(check_queue_segmentation(&network_config(CLIENT), &wire, "the.key").is_err());
    }

    #[test]
    fn a_port_without_tso_is_refused_naming_the_key() {
        check_port_segmentation(true, "ntcp.mlx5.tcp_segmentation", "mlx5 port data1", "").unwrap();
        let needs = "the NIC must support large sends";
        let error =
            check_port_segmentation(false, "ntcp.mlx5.tcp_segmentation", "mlx5 port data1", needs)
                .unwrap_err()
                .to_string();
        assert_eq!(
            error,
            "Configuration error: ntcp.mlx5.tcp_segmentation is true, but mlx5 port data1 offers \
             ntcp no TCP segmentation offload (TSO): the NIC must support large sends; use \
             another device, or leave ntcp.mlx5.tcp_segmentation out to send single frames"
        );
    }

    #[test]
    fn local_addr_is_each_connections_own_end_while_open() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        let first = group.add_connection(&server_addr()).unwrap();
        let second = group.add_connection(&server_addr()).unwrap();
        let ends = [group.local_addr(first).unwrap(), group.local_addr(second).unwrap()];
        for end in ends {
            assert_eq!(end.ip(), CLIENT.parse::<IpAddr>().unwrap());
            assert_ne!(end.port(), 0);
        }
        assert_ne!(ends[0].port(), ends[1].port());
        assert_eq!(group.peer_addr(second), Some(server_addr()));
        group.close(first).unwrap();
        assert_eq!(group.local_addr(first), None);
        assert_eq!(group.peer_addr(first), None);
        assert_eq!(group.local_addr(99), None);
        group.close_all().unwrap();
    }

    #[test]
    fn transport_info_reflects_in_flight_bytes_and_none_after_close() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();

        let idle = group.transport_info(id).unwrap();
        assert_eq!(idle.state, Some("Established"));
        assert!(idle.rto_us > 0, "{idle:?}");
        assert_eq!(idle.unacked, 0, "{idle:?}");
        assert_eq!(idle.send_used, 0, "{idle:?}");

        // `send` transmits without polling for the peer's ACK, leaving bytes in flight.
        group.send(id, b"ping").unwrap();
        let in_flight = group.transport_info(id).unwrap();
        assert_eq!(in_flight.state, Some("Established"));
        assert!(in_flight.rto_us > 0, "{in_flight:?}");
        assert!(
            in_flight.unacked > 0 || in_flight.send_used > 0,
            "expected in-flight bytes before ACK: {in_flight:?}"
        );

        // Receiving the echo drives the peer's ACK into the stack, clearing in-flight state.
        assert_eq!(recv_exact(&mut group, id, 4), b"ping");
        let acked = group.transport_info(id).unwrap();
        assert_eq!(acked.state, Some("Established"));
        assert_eq!(acked.unacked, 0, "{acked:?}");
        assert_eq!(acked.send_used, 0, "{acked:?}");

        group.close(id).unwrap();
        assert_eq!(group.transport_info(id), None);
        assert_eq!(group.transport_info(99), None);
        group.close_all().unwrap();
    }

    /// Counted, not read back from the configuration: the received packets
    /// that wait at once in a stack whose device refuses every frame, while
    /// more arrive than it has places for
    #[test]
    fn a_stack_has_the_places_set_or_ntcp_s_own() {
        let count_places = |places: Option<usize>| {
            let (a, b) = link();
            let _server = EchoServer::start(b, true, ServerClose::Never);
            let config = stack_config(CLIENT.parse().unwrap(), 1500, 3, None, places);
            assert_eq!(config.retained_receive_packets, places);
            let allowance = Arc::new(AtomicUsize::new(usize::MAX));
            let wire = GatedWire { wire: a, allowance: allowance.clone() };
            let mut group = NtcpConnectionGroup::new(config, wire).unwrap();
            let id = group.add_connection(&server_addr()).unwrap();

            // As much as the first congestion window lets out, about ten
            // segments. The device refuses the last of them, so that the
            // whole echo needs places: a drive takes in all that has arrived
            // before it offers an ACK, and until a frame is refused none waits
            group.send(id, &[7; 13_000]).unwrap();
            allowance.store(0, Ordering::Relaxed);
            group.send(id, &[7; 1_000]).unwrap();
            assert_eq!(group.network().stack_counters().backend_backpressure, 1);
            let reported = group.ntcp_counters().unwrap().retained_receive_packets;
            let waiting = |group: &NtcpConnectionGroup<GatedWire>| {
                group.network().stack_counters().retained_input
            };
            let mut ready = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(5);
            while waiting(&group) < reported {
                assert!(Instant::now() < deadline, "{} of {reported} wait", waiting(&group));
                group.poll(Duration::from_millis(1), &mut ready).unwrap();
            }
            // What else arrives finds no place
            for _ in 0..20 {
                group.poll(Duration::from_millis(1), &mut ready).unwrap();
                assert_eq!(waiting(&group), reported);
            }

            // None is lost for good: the whole echo comes
            allowance.store(usize::MAX, Ordering::Relaxed);
            assert_eq!(recv_exact(&mut group, id, 14_000), [7; 14_000]);
            group.close_all().unwrap();
            reported
        };
        // ntcp's own: one for each connection and one more
        assert_eq!(count_places(None), 4);
        assert_eq!(count_places(Some(6)), 6);
    }

    #[test]
    fn a_stack_s_log_line_says_its_places_and_whether_they_were_asked_for() {
        let line = |connections, places| {
            stack_line(&stack_config(CLIENT.parse().unwrap(), 1500, connections, None, places))
        };
        assert_eq!(
            line(4, Some(256)),
            format!("ntcp ({CLIENT}): retained_receive_packets=256 (requested) max_connections=4")
        );
        assert_eq!(
            line(4, None),
            format!("ntcp ({CLIENT}): retained_receive_packets=5 (default) max_connections=4")
        );
    }

    #[test]
    fn snapshot_distinguishes_queue_tx_nombuf_from_an_unmeasured_count() {
        let (a, _b) = link();
        assert_eq!(client(a).ntcp_counters().unwrap().tx_nombuf, None);

        for count in [0, 17] {
            let (a, _b) = link();
            let mut wire = TsoWire::new(a, None);
            wire.tx_nombuf = count;
            let group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
            assert_eq!(group.ntcp_counters().unwrap().tx_nombuf, Some(count));
        }
    }

    #[test]
    fn only_a_backend_that_says_so_reports_rx_descriptors() {
        let (a, _b) = link();
        let mut group = client(a);
        assert_eq!(group.ntcp_counters().unwrap().rx_desc, None);
        group.set_rx_desc(Some(4096));
        assert_eq!(group.ntcp_counters().unwrap().rx_desc, Some(4096));
    }

    /// What every backend's factory starts from: with a minimum the timer of
    /// a sampled connection falls below ntcp's own 200 ms, without one never
    #[test]
    fn the_minimum_resend_timer_reaches_the_connections() {
        let sampled_rto_us = |rto_min: Option<Duration>| {
            let (a, b) = link();
            let _server = EchoServer::start(b, true, ServerClose::OnEof);
            let config = stack_config(CLIENT.parse().unwrap(), 1500, 16, rto_min, None);
            let mut group = NtcpConnectionGroup::new(config, a).unwrap();
            let id = group.add_connection(&server_addr()).unwrap();
            // Enough round trips for the timer to settle on its minimum
            for _ in 0..50 {
                group.send(id, b"ping").unwrap();
                assert_eq!(recv_exact(&mut group, id, 4), b"ping");
            }
            let configured = group.network().config().tcp.connection.rto_min_us;
            let rto_us = group.transport_info(id).unwrap().rto_us;
            group.close_all().unwrap();
            (configured, rto_us)
        };

        let (configured, rto_us) = sampled_rto_us(None);
        assert_eq!(configured, 200_000);
        assert!(rto_us >= 200_000, "{rto_us}");
        let (configured, rto_us) = sampled_rto_us(Some(Duration::from_millis(20)));
        assert_eq!(configured, 20_000);
        assert!((20_000..200_000).contains(&rto_us), "{rto_us}");
    }

    #[test]
    fn peer_close_reports_eof() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::After(4));
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        group.send(id, b"ping").unwrap();
        assert_eq!(recv_exact(&mut group, id, 4), b"ping");

        let mut ready = Vec::new();
        let mut buf = [0u8; 64];
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(Instant::now() < deadline, "no EOF");
            group.poll(Duration::from_millis(100), &mut ready).unwrap();
            if ready.contains(&id) && matches!(group.recv(id, &mut buf).unwrap(), RecvOutcome::Eof)
            {
                break;
            }
        }
        // EOF stays reported until the connection is closed
        group.poll(Duration::ZERO, &mut ready).unwrap();
        assert_eq!(ready, [id]);
        group.close(id).unwrap();
        group.poll(Duration::ZERO, &mut ready).unwrap();
        assert!(ready.is_empty());
    }

    #[test]
    fn refused_connection_fails_and_burns_its_id() {
        let (a, b) = link();
        // No listener: the server stack answers the SYN with a RST
        let _server = EchoServer::start(b, false, ServerClose::OnEof);
        let mut group = client(a);
        let err = group.add_connection(&server_addr()).unwrap_err();
        // The peer's RST ended it
        assert!(matches!(&err, Error::Closed(Closer::Peer, m) if m.ends_with("Reset")), "{err}");
        assert_eq!(group.len(), 0);
        assert!(matches!(group.send(0, b"x"), Err(Error::Connection(_))));
    }

    #[test]
    fn unanswered_connect_times_out() {
        // Nobody reads the other end of the link
        let (a, _b) = link();
        let mut group = client(a);
        group.set_connect_timeout(Duration::from_millis(300));
        let started = Instant::now();
        let err = group.add_connection(&server_addr()).unwrap_err();
        // Nothing was discarded: no drop reasons, no hint
        assert!(matches!(&err, Error::Connection(m) if m == "Connection timeout"), "{err}");
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn connect_timeout_names_a_failed_syn_ack_checksum() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group =
            NtcpConnectionGroup::new(network_config(CLIENT), SynAckCorruptingWire(a)).unwrap();
        group.set_connect_timeout(Duration::from_millis(300));
        let err = group.add_connection(&server_addr()).unwrap_err();
        let Error::Connection(text) = &err else {
            panic!("{err}")
        };
        let failed = group
            .network()
            .stack_counters()
            .drops
            .iter()
            .find(|(reason, _)| reason.name() == "TCP_CSUM")
            .map(|(_, count)| count)
            .unwrap();
        assert!(failed > 0, "{text}");
        let reasons = format!("discarded {failed} packets: TCP_CSUM {failed};");
        assert!(text.starts_with(&format!("Connection timeout; ntcp ({CLIENT}) {reasons}")));
        assert!(text.contains("TCP checksums failed"), "{text}");
        assert!(text.contains("`ethtool -K <dev> tx off`"), "{text}");
    }

    #[test]
    fn poll_waits_for_its_timeout_when_idle() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        group.add_connection(&server_addr()).unwrap();
        let mut ready = Vec::new();
        let started = Instant::now();
        group.poll(Duration::from_millis(50), &mut ready).unwrap();
        assert!(ready.is_empty());
        assert!(started.elapsed() >= Duration::from_millis(50));
    }

    #[test]
    fn sixty_four_connections_open_and_echo() {
        const CONNECTIONS: usize = 64;
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut config = network_config(CLIENT);
        config.tcp.max_connections = CONNECTIONS;
        let mut group = NtcpConnectionGroup::new(config, a).unwrap();
        let ids: Vec<usize> = (0..CONNECTIONS)
            .map(|_| group.add_connection(&server_addr()).unwrap())
            .collect();
        assert_eq!(group.len(), CONNECTIONS);
        for &id in &ids {
            group.send(id, &(id as u32).to_le_bytes()).unwrap();
        }
        group.flush().unwrap();
        for &id in &ids {
            assert_eq!(recv_exact(&mut group, id, 4), (id as u32).to_le_bytes());
        }
        group.close_all().unwrap();
    }

    #[test]
    fn rejected_connect_takes_no_id() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        // ntcp refuses OS scope ids before opening anything
        let scoped = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), PORT, 0, 1));
        for _ in 0..3 {
            assert!(group.add_connection(&scoped).is_err());
        }
        assert_eq!(group.len(), 0);
        assert_eq!(group.add_connection(&server_addr()).unwrap(), 0);
        assert_eq!(group.slots.slots.len(), 1);
    }

    #[test]
    fn connect_completes_on_its_event_and_keeps_other_events() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        let first = group.add_connection(&server_addr()).unwrap();
        assert!(group.slots.state_mut(first).connected);

        // The echo arrives while the next connect drives and drains the
        // network: its Readable event must reach the first slot
        group.send(first, b"early").unwrap();
        group.flush().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let second = group.add_connection(&server_addr()).unwrap();
        assert!(group.slots.state_mut(second).connected);
        assert!(group.slots.state_mut(first).readable);
        let mut ready = Vec::new();
        group.poll(Duration::ZERO, &mut ready).unwrap();
        assert_eq!(ready, [first]);
        assert_eq!(recv_exact(&mut group, first, 5), b"early");
    }

    #[test]
    fn close_all_acks_a_peer_fin_sent_after_eof() {
        let (a, b) = link();
        let release = Arc::new(AtomicBool::new(false));
        let (closed, peer_closed) = mpsc::channel();
        let _server = EchoServer::start(
            b,
            true,
            ServerClose::DelayedFin { release: release.clone(), closed },
        );
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        let conn = group.slots.handle(id).unwrap();
        group.close(id).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while group.network().connection_info(conn).unwrap().state != State::FinWait2 {
            assert!(Instant::now() < deadline, "peer did not ACK the client's FIN");
            // The state above tells when the ACK came; this loop never sleeps
            let _ = group.service().unwrap();
        }
        assert!(!group.closes_done());
        release.store(true, Ordering::Relaxed);
        group.close_all().unwrap();
        assert_eq!(group.close_linger_timeouts(), Some(0));
        // The passive closer can leave LAST-ACK normally only after receiving our final ACK.
        assert_eq!(
            peer_closed.recv_timeout(Duration::from_secs(2)).unwrap(),
            Some(CloseReason::Normal)
        );
    }

    #[test]
    fn close_all_counts_each_unfinished_connection_once_at_the_linger_deadline() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::Never);
        let mut group = client(a);
        for _ in 0..3 {
            group.add_connection(&server_addr()).unwrap();
        }
        assert_eq!(group.close_linger_timeouts(), Some(0));
        let started = Instant::now();
        let start_tick = group.now();
        group.close_all().unwrap();
        assert!(group.last_tick - start_tick >= ticks(DEFAULT_CLOSE_LINGER));
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        assert_eq!(group.close_linger_timeouts(), Some(3));

        group.close_all().unwrap();
        assert_eq!(group.close_linger_timeouts(), Some(3));
        group.add_connection(&server_addr()).unwrap();
        group.set_close_linger(Duration::ZERO);
        group.close_all().unwrap();
        assert_eq!(group.close_linger_timeouts(), Some(4));
    }

    /// Reconnect `id` to `target` and poll until the handshake ended
    fn reconnect<P: NtcpBackend>(
        group: &mut NtcpConnectionGroup<P>,
        id: usize,
        target: SocketAddr,
    ) -> Result<()> {
        assert!(!group.start_reconnect(id, &target)?);
        let mut ready = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(Instant::now() < deadline, "the handshake did not end");
            group.poll(Duration::from_millis(100), &mut ready).unwrap();
            if ready.contains(&id) && group.finish_reconnect(id)? {
                return Ok(());
            }
        }
    }

    #[test]
    fn reconnects_reuse_the_id_and_give_their_stack_slots_back() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::After(6));
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        // More connections than the stack has slots
        for _ in 0..3 * group.network().config().tcp.max_connections {
            let old = group.slots.handle(id).unwrap();
            let port = group.local_addr(id).unwrap().port();
            // Two writes with no ACK between them: TCP_NODELAY sends both
            group.send(id, b"one").unwrap();
            group.send(id, b"two").unwrap();
            assert_eq!(group.transport_info(id).unwrap().notsent_bytes, 0);
            assert_eq!(recv_exact(&mut group, id, 6), b"onetwo");
            reconnect(&mut group, id, server_addr()).unwrap();
            assert_ne!(group.slots.handle(id).unwrap(), old);
            assert_ne!(group.local_addr(id).unwrap().port(), port);
            assert_eq!(group.len(), 1);
        }
        assert_eq!(group.slots.slots.len(), 1);
        group.close_all().unwrap();
        assert_eq!(group.close_linger_timeouts(), Some(0));
    }

    #[test]
    fn a_late_fin_of_the_old_connection_leaves_the_new_one_alone() {
        let (a, b) = link();
        let release = Arc::new(AtomicBool::new(false));
        let (closed, _peer_closed) = mpsc::channel();
        let _server = EchoServer::start(
            b,
            true,
            ServerClose::DelayedFin { release: release.clone(), closed },
        );
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        let old = group.slots.handle(id).unwrap();
        reconnect(&mut group, id, server_addr()).unwrap();
        assert!(group.closing.closed.contains(&old));

        // The server's FIN ends the old connection: only the close hears it
        release.store(true, Ordering::Relaxed);
        let mut ready = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while group.closing.closed.contains(&old) {
            assert!(Instant::now() < deadline, "the old connection did not end");
            group.poll(Duration::from_millis(10), &mut ready).unwrap();
            assert!(ready.is_empty(), "{ready:?}");
        }
        group.send(id, b"ping").unwrap();
        assert_eq!(recv_exact(&mut group, id, 4), b"ping");
        group.close_all().unwrap();
    }

    /// Poll until every connection without an id has given its slot back
    fn finish_closes<P: NtcpBackend>(group: &mut NtcpConnectionGroup<P>) {
        let mut ready = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !group.closing.awaiting_fin.is_empty() || !group.closing.closed.is_empty() {
            assert!(Instant::now() < deadline, "the closes did not finish");
            group.poll(Duration::from_millis(1), &mut ready).unwrap();
        }
    }

    #[test]
    fn a_connection_its_peer_closes_leaves_its_port_free() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::After(4));
        let mut config = network_config(CLIENT);
        config.ephemeral_ports = 40_000..=40_001;
        let mut group = NtcpConnectionGroup::new(config, a).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        for _ in 0..10 {
            group.send(id, b"ping").unwrap();
            assert_eq!(recv_exact(&mut group, id, 4), b"ping");
            group.close_after_peer(id).unwrap();
            assert_eq!(group.len(), 0);
            reconnect(&mut group, id, server_addr()).unwrap();
            finish_closes(&mut group);
            assert_eq!(group.network().stack_counters().time_wait_connections, 0);
        }
        group.close_all().unwrap();
    }

    #[test]
    fn the_next_connection_opens_while_the_last_one_waits_for_its_peer() {
        for reset in [false, true] {
            let (a, b) = link();
            let release = Arc::new(AtomicBool::new(false));
            let _server = EchoServer::start(
                b,
                true,
                ServerClose::Released { release: release.clone(), reset },
            );
            let mut group = client(a);
            let id = group.add_connection(&server_addr()).unwrap();
            let old = group.slots.handle(id).unwrap();
            group.send(id, b"last").unwrap();
            assert_eq!(recv_exact(&mut group, id, 4), b"last");
            group.close_after_peer(id).unwrap();
            reconnect(&mut group, id, server_addr()).unwrap();
            group.send(id, b"next").unwrap();
            assert_eq!(recv_exact(&mut group, id, 4), b"next");
            // Its own FIN waits for the server's
            assert!(group.closing.awaiting_fin.contains(&old));
            let info = group.network().connection_info(old).unwrap();
            assert_eq!(info.state, State::Established);

            // Once the delayed ACK of "next" is out, waiting is no work
            group.poll(Duration::from_millis(100), &mut Vec::new()).unwrap();
            let busy = group.polls - group.empty_polls;
            group.poll(Duration::from_millis(20), &mut Vec::new()).unwrap();
            assert_eq!(group.polls - group.empty_polls, busy);

            release.store(true, Ordering::Relaxed);
            finish_closes(&mut group);
            assert!(group.polls - group.empty_polls > busy);
            // The drive after its `Closed` event frees the slot
            group.poll(Duration::ZERO, &mut Vec::new()).unwrap();
            assert!(group.network().connection_info(old).is_err());
            assert_eq!(group.network().stack_counters().time_wait_connections, 0);
            group.close_all().unwrap();
        }
    }

    #[test]
    fn a_server_that_never_closes_its_connection_fails_the_run() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::Never);
        let mut group = client(a);
        group.set_close_linger(Duration::ZERO);
        let id = group.add_connection(&server_addr()).unwrap();
        let local = group.local_addr(id).unwrap();
        group.close_after_peer(id).unwrap();
        reconnect(&mut group, id, server_addr()).unwrap();
        // Its time is up
        group.closing.fin_deadlines[0].0 = 0;
        let overdue = format!("the server did not close connection {local} -> {}", server_addr());
        for err in [group.start_reconnect(id, &server_addr()), group.close_all().map(|()| false)] {
            let err = err.unwrap_err();
            assert!(matches!(&err, Error::Connection(m) if m.contains(&overdue)), "{err}");
        }
    }

    #[test]
    fn a_refused_reconnect_is_the_peer_s_end() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        // Nobody listens there: the server's stack answers with a RST
        let closed_port = SocketAddr::new(SERVER.parse().unwrap(), PORT + 1);
        let err = reconnect(&mut group, id, closed_port).unwrap_err();
        assert!(matches!(&err, Error::Closed(Closer::Peer, m) if m.ends_with("Reset")), "{err}");
        assert_eq!(group.len(), 0);
        assert!(matches!(group.finish_reconnect(id), Err(Error::Connection(_))));
        group.close_all().unwrap();
    }

    #[test]
    fn an_unanswered_reconnect_stays_unready_until_closed() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let muted = Arc::new(AtomicBool::new(false));
        let wire = MutedWire { wire: a, muted: muted.clone() };
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        muted.store(true, Ordering::Relaxed);
        assert!(!group.start_reconnect(id, &server_addr()).unwrap());
        let mut ready = vec![usize::MAX];
        group.poll(Duration::from_millis(50), &mut ready).unwrap();
        assert!(ready.is_empty(), "{ready:?}");
        assert!(!group.finish_reconnect(id).unwrap());

        // The worker closes it at its connect timeout
        group.close(id).unwrap();
        assert_eq!(group.len(), 0);
        muted.store(false, Ordering::Relaxed);
        reconnect(&mut group, id, server_addr()).unwrap();
        group.send(id, b"ping").unwrap();
        assert_eq!(recv_exact(&mut group, id, 4), b"ping");
    }

    #[test]
    fn a_reconnect_without_a_stack_slot_or_a_port_names_what_ran_out() {
        // The server never closes, so the closed connection keeps its slot
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::Never);
        let mut config = network_config(CLIENT);
        config.tcp.max_connections = 1;
        let mut group = NtcpConnectionGroup::new(config, a).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let err = group.start_reconnect(id, &server_addr()).unwrap_err();
        assert!(
            matches!(&err, Error::Connection(m) if m.contains("all 1 connection slots")
                && m.contains("0 connections open, 1 closed ones")),
            "{err}"
        );

        // Nor does its port come free, closing or in TIME-WAIT
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut config = network_config(CLIENT);
        config.ephemeral_ports = 40_000..=40_001;
        let mut group = NtcpConnectionGroup::new(config, a).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        reconnect(&mut group, id, server_addr()).unwrap();
        let err = group.start_reconnect(id, &server_addr()).unwrap_err();
        assert!(
            matches!(&err, Error::Connection(m) if m.contains("EADDRNOTAVAIL")
                && m.contains("TIME-WAIT for 60 s")),
            "{err}"
        );
    }

    /// Poll and receive on `id` until a receive fails, and return the error
    fn recv_error<P: NtcpBackend>(group: &mut NtcpConnectionGroup<P>, id: usize) -> Error {
        let mut ready = Vec::new();
        let mut buf = [0u8; 1024];
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(Instant::now() < deadline, "no receive failed");
            group.poll(Duration::from_millis(100), &mut ready).unwrap();
            if ready.contains(&id) {
                if let Err(e) = group.recv(id, &mut buf) {
                    return e;
                }
            }
        }
    }

    #[test]
    fn each_close_reason_names_who_ended_the_connection() {
        for (reason, closer) in [
            (Some(CloseReason::Reset), Some(Closer::Peer)),
            (Some(CloseReason::Normal), Some(Closer::Peer)),
            (Some(CloseReason::TimedOut), Some(Closer::Peer)),
            (Some(CloseReason::Aborted), Some(Closer::Local)),
            (Some(CloseReason::NetworkError), None),
            (None, None),
        ] {
            let error = network_error("ntcp recv", ntcp_native::Error::ConnectionClosed(reason));
            let text = format!("ntcp recv: connection closed ({})", reason_text(reason));
            match closer {
                Some(closer) => assert!(
                    matches!(&error, Error::Closed(c, m) if *c == closer && *m == text),
                    "{reason:?}: {error}"
                ),
                None => assert!(
                    matches!(&error, Error::Connection(m) if *m == text),
                    "{reason:?}: {error}"
                ),
            }
        }
        // Anything else ntcp refuses names no closer either
        let error = network_error("ntcp recv", ntcp_native::Error::InvalidHandle);
        assert!(matches!(error, Error::Connection(_)), "{error}");
    }

    #[test]
    fn a_peer_reset_ends_the_connection_as_the_peer_s() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::ResetAfter(4));
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        group.send(id, b"ping").unwrap();
        let err = recv_error(&mut group, id);
        assert_eq!(err.to_string(), "Connection error: ntcp recv: connection closed (Reset)");
        assert!(matches!(err, Error::Closed(Closer::Peer, _)), "{err}");
    }

    #[test]
    fn a_peer_that_stops_answering_times_out_as_the_peer_s_end() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::Never);
        let mute = Arc::new(AtomicBool::new(false));
        let mut config = network_config(CLIENT);
        // R2 after 300 ms without progress, instead of 300 s
        config.tcp.connection.user_timeout_us = 300_000;
        let wire = MuteWire { wire: a, mute: mute.clone() };
        let mut group = NtcpConnectionGroup::new(config, wire).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        group.send(id, b"ping").unwrap();
        assert_eq!(recv_exact(&mut group, id, 4), b"ping");
        // Nothing reaches the peer or comes back from now on: the stack
        // retransmits the request until R2 gives up on the connection
        mute.store(true, Ordering::Relaxed);
        group.send(id, b"lost").unwrap();
        let err = recv_error(&mut group, id);
        assert_eq!(err.to_string(), "Connection error: ntcp recv: connection closed (TimedOut)");
        assert!(matches!(err, Error::Closed(Closer::Peer, _)), "{err}");
    }

    /// A group whose network counts one discard of each of `reasons`, as
    /// ntcp's Endpoint does, by the time it closes, with its link's other end
    fn group_counting(reasons: &[ntcp::DropReason]) -> (NtcpConnectionGroup<Wire>, Wire) {
        let (a, b) = link();
        let mut group = client(a);
        let mut recorder = ntcp::DropRecorder::new();
        for &reason in reasons {
            recorder.record(reason, group.network().now(), 0, || ntcp::DropSubject::Unknown);
        }
        group.test_drops = recorder.counts();
        (group, b)
    }

    #[test]
    fn close_all_fails_once_the_fast_path_aborted_a_contradictory_connection() {
        // Counted at any time before or during the close: no read or write
        // need have seen the connection it aborted
        let (mut group, _peer) = group_counting(&[
            ntcp::DropReason::FastPathSyncPending,
            ntcp::DropReason::FastPathRxRewind,
            ntcp::DropReason::FastPathRxRewind,
        ]);
        let err = group.close_all().unwrap_err();
        assert!(matches!(err, Error::Closed(Closer::Local, _)), "{err}");
        assert_eq!(
            err.to_string(),
            "Connection error: ntcp (10.99.0.2) counted FAST_PATH_RX_REWIND 2: its fast path \
             aborted each connection whose sequence state contradicted itself, so the client's \
             stack failed (discarded 3 packets: FAST_PATH_SYNC_PENDING 1, FAST_PATH_RX_REWIND 2)"
        );
        // Either reason alone fails the run, and both are named
        let (mut group, _peer) = group_counting(&[ntcp::DropReason::FastPathFlightMismatch]);
        let err = group.close_all().unwrap_err();
        assert!(matches!(err, Error::Closed(Closer::Local, _)), "{err}");
        assert!(err.to_string().contains("counted FAST_PATH_FLIGHT_MISMATCH 1: "), "{err}");
        let (mut group, _peer) = group_counting(&[
            ntcp::DropReason::FastPathFlightMismatch,
            ntcp::DropReason::FastPathRxRewind,
        ]);
        let err = group.close_all().unwrap_err().to_string();
        assert!(
            err.contains("counted FAST_PATH_RX_REWIND 1, FAST_PATH_FLIGHT_MISMATCH 1: "),
            "{err}"
        );
    }

    #[test]
    fn close_all_passes_a_sync_pending_drop_which_the_peer_retransmits() {
        let (mut group, _peer) = group_counting(&[ntcp::DropReason::FastPathSyncPending]);
        group.close_all().unwrap();
        let (mut group, _peer) = group_counting(&[]);
        group.close_all().unwrap();
    }

    #[test]
    fn drop_reasons_name_each_reason_that_counted() {
        let (a, b) = link();
        let mut group = client(a);
        assert_eq!(drop_reasons(&group.network().stack_counters()), "");
        // Shorter than an IPv4 header, and an IPv4 header whose checksum is
        // wrong
        b.0.send(&[0x45, 0, 0]).unwrap();
        let mut header = [0x45, 0, 0, 20, 0, 0, 0, 0, 64, 6, 0xde, 0xad, 0, 0, 0, 0, 0, 0, 0, 0];
        header[12..16].copy_from_slice(&SERVER.parse::<std::net::Ipv4Addr>().unwrap().octets());
        header[16..20].copy_from_slice(&CLIENT.parse::<std::net::Ipv4Addr>().unwrap().octets());
        b.0.send(&header).unwrap();
        let report = group.drive().unwrap();
        assert_eq!((report.received, report.discarded), (2, 2));
        let mut counters = group.network().stack_counters();
        assert_eq!(counters.discarded, 2);
        assert_eq!(drop_reasons(&counters), "PKT_TOO_SMALL 1, IP_CSUM 1");
        // The window's snapshot carries every reason, from the stack's counts
        let drops = group.ntcp_counters().unwrap().drops;
        assert_eq!(drops.len(), counters.drops.iter().count());
        assert_eq!((drops["PKT_TOO_SMALL"], drops["IP_CSUM"]), (1, 1));
        assert_eq!(drops.values().sum::<u64>(), 2);
        // A connect timeout names them, with no TCP checksum hint
        assert_eq!(
            connect_timeout_text(CLIENT.parse().unwrap(), &counters),
            "Connection timeout; ntcp (10.99.0.2) discarded 2 packets: PKT_TOO_SMALL 1, IP_CSUM 1"
        );
        // The fast path's discards: an arrival on the cold path for a
        // connection parked for its fast-to-cold sync, and a sync that
        // refused to rewind RCV.NXT and aborted the connection. No traffic
        // here reaches either, so count one of each as ntcp's Endpoint does
        let mut fast_path = ntcp::DropRecorder::new();
        for reason in [ntcp::DropReason::FastPathSyncPending, ntcp::DropReason::FastPathRxRewind] {
            fast_path.record(reason, group.network().now(), 0, || ntcp::DropSubject::Unknown);
        }
        counters.drops += fast_path.counts();
        counters.discarded = counters.drops.total();
        assert_eq!(counters.discarded, 4);
        assert_eq!(
            drop_reasons(&counters),
            "PKT_TOO_SMALL 1, IP_CSUM 1, FAST_PATH_SYNC_PENDING 1, FAST_PATH_RX_REWIND 1"
        );
    }

    #[test]
    fn icmp_counts_name_each_count_that_is_nonzero() {
        let (a, b) = link();
        let mut group = client(a);
        assert_eq!(icmp_counts(&group.network().icmp_counters()), "");
        // An Echo Request to the client, which ntcp answers
        let mut packet = [0u8; 28];
        packet[..12].copy_from_slice(&[0x45, 0, 0, 28, 0, 1, 0, 0, 64, 1, 0, 0]);
        packet[12..16].copy_from_slice(&SERVER.parse::<std::net::Ipv4Addr>().unwrap().octets());
        packet[16..20].copy_from_slice(&CLIENT.parse::<std::net::Ipv4Addr>().unwrap().octets());
        let header = checksum(&packet[..20]);
        packet[10..12].copy_from_slice(&header);
        packet[20..28].copy_from_slice(&[8, 0, 0, 0, 0x12, 0x34, 0, 1]);
        let icmp = checksum(&packet[20..]);
        packet[22..24].copy_from_slice(&icmp);
        b.0.send(&packet).unwrap();
        let report = group.drive().unwrap();
        assert_eq!((report.received, report.transmitted, report.discarded), (1, 1, 0));
        let mut reply = [0u8; 64];
        let len = b.0.recv(&mut reply).unwrap();
        assert_eq!((len, reply[9], reply[20]), (28, 1, 0), "an ICMP Echo Reply");
        assert_eq!(icmp_counts(&group.network().icmp_counters()), "echo_replies 1");
        let icmp = IcmpOutputCounters {
            errors: 2,
            rate_limited_global: 3,
            ..Default::default()
        };
        assert_eq!(icmp_counts(&icmp), "errors 2, rate_limited_global 3");
    }

    // =========================================================================
    // Output reservations
    // =========================================================================

    /// A client whose backend takes every transmit, and the handle that sets
    /// how many more it takes
    fn gated_client(wire: Wire) -> (NtcpConnectionGroup<GatedWire>, Arc<AtomicUsize>) {
        let allowance = Arc::new(AtomicUsize::new(usize::MAX));
        let wire = GatedWire { wire, allowance: allowance.clone() };
        (NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap(), allowance)
    }

    #[test]
    fn a_read_takes_effect_while_the_backend_pushes_back() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::Never);
        let (mut group, allowance) = gated_client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        group.send(id, b"ping").unwrap();
        let mut ready = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready.contains(&id) {
            assert!(Instant::now() < deadline, "no echo");
            group.poll(Duration::from_millis(100), &mut ready).unwrap();
        }

        // The echo waits unread when the backend starts pushing back: the
        // "pong" it refuses holds the connection's output reserved
        allowance.store(0, Ordering::Relaxed);
        assert_eq!(group.try_send(id, b"pong").unwrap().accepted, 4);
        group.flush().unwrap();
        let pushed_back = group.network().stack_counters().backend_backpressure;
        assert!(pushed_back > 0);
        assert!(group.drive().unwrap().tx_blocked);

        // The read takes effect all the same: it returns the echo
        let mut buf = [0u8; 64];
        let RecvOutcome::Data { len, .. } = group.recv(id, &mut buf).unwrap() else {
            panic!("no data while the backend pushes back");
        };
        assert_eq!(&buf[..len], b"ping");

        // "pong" stays held while the backend refuses it, so no echo of it
        // arrives
        for _ in 0..5 {
            group.poll(Duration::from_millis(5), &mut ready).unwrap();
            assert!(ready.is_empty(), "{ready:?}");
        }
        assert!(group.network().stack_counters().backend_backpressure > pushed_back);

        // Once the backend takes packets again, the held "pong" leaves and
        // its echo comes back
        allowance.store(usize::MAX, Ordering::Relaxed);
        assert_eq!(recv_exact(&mut group, id, 4), b"pong");
        group.close_all().unwrap();
    }

    #[test]
    fn calls_after_a_failed_drive_name_its_failure() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::Never);
        let broken = Arc::new(AtomicBool::new(false));
        let wire = BrokenWire { wire: a, broken: broken.clone() };
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();

        // The send's push meets the backend's failure and stops the network
        broken.store(true, Ordering::Relaxed);
        let err = group.try_send(id, b"lost").unwrap_err();
        assert!(err.to_string().contains("the link broke"), "{err}");
        assert!(group.network().is_stopped());

        // Later calls only get Stopped from ntcp; the error says why
        for err in [
            group.try_send(id, b"x").unwrap_err(),
            group.recv(id, &mut [0u8; 8]).unwrap_err(),
            group.add_connection(&server_addr()).unwrap_err(),
        ] {
            // The client's own network stopped
            assert!(
                matches!(&err, Error::Closed(Closer::Local, m) if m.contains("stopped")
                && m.contains("the link broke")),
                "{err}"
            );
        }
        let mut ready = Vec::new();
        let err = group.poll(Duration::ZERO, &mut ready).unwrap_err();
        assert!(err.to_string().contains("the link broke"), "{err}");
    }

    // =========================================================================
    // Pushes
    // =========================================================================

    #[test]
    fn a_send_puts_its_request_on_the_wire_without_a_flush() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        let conn = group.slots.handle(id).unwrap();
        for (round, request) in [&b"ping"[..], b"pong"].into_iter().enumerate() {
            let before = group.network().stack_counters().out_segments;
            if round == 0 {
                group.send(id, request).unwrap();
            } else {
                assert_eq!(group.try_send(id, request).unwrap().accepted, 4);
            }
            // Sent in the call, before any drive, flush or poll
            assert!(group.network().stack_counters().out_segments > before);
            assert_eq!(group.network().transport_info(conn).unwrap().notsent_bytes, 0);
            assert!(!group.push_work);
            assert_eq!(recv_exact(&mut group, id, 4), request);
        }
        group.close_all().unwrap();
    }

    #[test]
    fn a_push_autocorking_held_is_sent_before_poll_sleeps() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), CorkWire(a)).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let conn = group.slots.handle(id).unwrap();
        let info = |group: &NtcpConnectionGroup<CorkWire>| {
            group.network().transport_info(conn).unwrap().notsent_bytes
        };

        // The first request leaves in its send; the second, written while
        // the first is still in the device, is held
        group.send(id, b"one").unwrap();
        assert_eq!(info(&group), 0);
        assert_eq!(group.network().stack_counters().autocorked, 0);
        group.send(id, b"two").unwrap();
        group.flush().unwrap();
        assert_eq!(group.network().stack_counters().autocorked, 1);
        assert_eq!(info(&group), 3);
        assert!(group.push_work);

        // A wait after the hold returns at once rather than sleep on it
        let started = Instant::now();
        let deadline = group.deadline_after(Duration::from_secs(1));
        group.wait(deadline).unwrap();
        assert!(started.elapsed() < Duration::from_millis(100), "{:?}", started.elapsed());

        // poll drives before it can sleep, and the drive sends the hold
        let mut ready = Vec::new();
        group.poll(Duration::ZERO, &mut ready).unwrap();
        assert_eq!(info(&group), 0);
        assert!(!group.push_work);
        assert_eq!(recv_exact(&mut group, id, 6), b"onetwo");
        group.close_all().unwrap();
    }

    #[test]
    fn a_full_push_defers_every_push_until_a_drive() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        // Small frames, so that the link and the peer's window take a full
        // burst, and a slow start that no delay ends early
        let mut config = NetworkConfig::new(CLIENT.parse().unwrap(), 576, 0);
        config.tcp.max_connections = 2;
        config.tcp.connection.cubic_hystart = false;
        let mut group = NtcpConnectionGroup::new(config, a).unwrap();
        let bulk = group.add_connection(&server_addr()).unwrap();
        let small = group.add_connection(&server_addr()).unwrap();
        let info = |group: &NtcpConnectionGroup<Wire>, id| {
            group.network().transport_info(group.slots.handle(id).unwrap()).unwrap()
        };
        let sent =
            |group: &NtcpConnectionGroup<Wire>| group.network().stack_counters().out_segments;

        // A send of more than one burst, and one of exactly one
        for frames in [PUSH_FRAMES + 10, PUSH_FRAMES] {
            let len = frames * info(&group, bulk).mss as usize;
            let mut data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            // Slow start adds one segment per ACK, and a round may bring only
            // one: the bound leaves room for three times as many as needed
            for _ in 0..200 {
                if info(&group, bulk).cwnd as usize >= len {
                    break;
                }
                group.send(bulk, &data).unwrap();
                assert_eq!(recv_exact(&mut group, bulk, len), data);
            }
            assert!(info(&group, bulk).cwnd as usize >= len, "cwnd too small for a full burst");

            // No idle time passes that would close the congestion window
            group.clock = || 0;
            let before = sent(&group);
            assert_eq!(group.try_send(bulk, &data).unwrap().accepted, len);
            assert_eq!(sent(&group) - before, PUSH_FRAMES as u64);
            // Neither connection sends more, and a wait would not sleep on it
            assert_eq!(group.try_send(small, b"ping").unwrap().accepted, 4);
            assert_eq!(group.try_send(bulk, b"tail").unwrap().accepted, 4);
            assert_eq!(sent(&group) - before, PUSH_FRAMES as u64);
            assert_eq!(info(&group, small).notsent_bytes, 4);
            assert!(group.push_work);

            // The drive sends what waited, and small sends leave at once again
            let _ = group.drive().unwrap();
            assert_eq!(info(&group, small).notsent_bytes, 0);
            let before = sent(&group);
            group.send(small, b"pong").unwrap();
            assert_eq!(sent(&group) - before, 1);

            group.clock = now_ticks;
            data.extend_from_slice(b"tail");
            assert_eq!(recv_exact(&mut group, bulk, data.len()), data);
            assert_eq!(recv_exact(&mut group, small, 8), b"pingpong");
        }
        group.close_all().unwrap();
    }

    #[test]
    fn a_wait_ends_by_the_network_deadline_after_a_push_or_a_drive() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let muted = Arc::new(AtomicBool::new(false));
        let wire = MutedWire { wire: a, muted: muted.clone() };
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let idle = group.network().next_deadline();

        // The request vanishes: its push arms the connection's
        // retransmission timers, which no drive has seen yet
        muted.store(true, Ordering::Relaxed);
        group.send(id, b"lost").unwrap();
        let pushed = group.network().next_deadline().unwrap();
        assert!(pushed > group.network().now(), "{pushed}");
        assert!(idle.is_none_or(|idle| pushed < idle), "{idle:?} {pushed}");
        let started = Instant::now();
        let deadline = group.deadline_after(Duration::from_secs(10));
        group.wait(deadline).unwrap();
        assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
        assert!(group.now() >= pushed);

        // A drive runs the timer that came due, retransmits into the void
        // and arms the next; a wait then ends by that deadline
        let mut retransmitted = 0;
        loop {
            let report = group.drive().unwrap();
            retransmitted += report.transmitted;
            if !report.more_work {
                break;
            }
        }
        assert!(retransmitted > 0);
        let driven = group.network().next_deadline().unwrap();
        assert!(driven > group.network().now(), "{driven}");
        let started = Instant::now();
        let deadline = group.deadline_after(Duration::from_secs(10));
        group.wait(deadline).unwrap();
        assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
        assert!(group.now() >= driven);
    }

    // =========================================================================
    // Buffer memory
    // =========================================================================

    const MEMINFO: &str = "MemTotal:       263728800 kB\nMemFree:        1000 kB\n\
                           HugePages_Total:     144\nHugepagesize:    1048576 kB\n\
                           Hugetlb:        167772160 kB\n";

    #[test]
    fn buffer_memory_leaves_out_huge_pages() {
        let expected = (263_728_800 - 167_772_160) * 1024;
        assert_eq!(buffer_memory(MEMINFO).unwrap(), expected);
        // Without Hugetlb, the default size's pages only (here 16 GiB of
        // other sizes go uncounted)
        let old = MEMINFO.replace("Hugetlb:        167772160 kB\n", "");
        assert_eq!(buffer_memory(&old).unwrap(), (263_728_800 - 144 * 1_048_576) * 1024);
        // Without huge pages
        assert_eq!(buffer_memory("MemTotal: 2048 kB\n").unwrap(), 2048 * 1024);

        for bad in ["MemFree: 1 kB\n", "MemTotal: lots kB\n", "MemTotal: 1 MB\n"] {
            assert!(matches!(buffer_memory(bad), Err(Error::Config(_))), "{bad}");
        }
        let err = buffer_memory("MemTotal: 1 kB\nHugetlb: 2 kB\n").unwrap_err();
        assert!(matches!(&err, Error::Config(m) if m.contains("huge pages")), "{err}");
    }

    #[test]
    fn memory_cap_is_tcp_mem_and_at_least_the_floor() {
        let (a, _b) = link();
        let mut config = network_config(CLIENT);
        let memory = 64 << 30;
        set_memory_cap(&mut config, &a, memory).unwrap();
        let (low, pressure, max) = NetworkConfig::memory_cap_for(memory);
        assert_eq!(config.tcp.max_buffer_bytes, max);
        assert_eq!(config.tcp.buffer_pressure_bytes, Some(pressure));
        assert_eq!(config.tcp.buffer_low_bytes, Some(low));
        assert!(max >= config.buffer_budget(config.tcp.max_connections, &a).unwrap());

        // The smallest cap tcp_init_mem gives (768 KiB) holds no 4096
        let mut config = network_config(CLIENT);
        config.tcp.max_connections = 4096;
        let floor = config.buffer_budget(4096, &a).unwrap();
        let err = set_memory_cap(&mut config, &a, 1 << 20).unwrap_err();
        let (_, _, max) = NetworkConfig::memory_cap_for(1 << 20);
        assert!(
            matches!(&err, Error::Config(m) if m.contains(&max.to_string())
                && m.contains(&floor.to_string()) && m.contains("4096 connections")),
            "{err}"
        );
        config.tcp.max_buffer_bytes = max;
        let err = NtcpConnectionGroup::build(config, a, None).err().unwrap();
        assert!(matches!(err, Error::Config(_)), "{err}");
    }

    #[test]
    fn the_memory_limit_is_ntcp_s_for_every_connection_with_full_buffers() {
        const MIB: usize = 1 << 20;
        let (a, _b) = link();
        let limit = |config: &NetworkConfig| {
            let mut config = config.clone();
            set_memory_limit(&mut config, &a).unwrap();
            config.tcp.max_buffer_bytes
        };
        // The 4 MiB to send and 32 MiB received that ntcp tunes up to
        let mut config = network_config(CLIENT);
        let full = NetworkConfig::memory_for(1500, 16, 4 * MIB, 32 * MIB, &a).unwrap();
        assert_eq!(limit(&config), full);
        // A configuration with old thresholds must use the new limit's.
        set_memory_cap(&mut config, &a, 64 << 30).unwrap();
        set_memory_limit(&mut config, &a).unwrap();
        assert_eq!(config.tcp.max_buffer_bytes, full);
        assert_eq!(config.tcp.buffer_pressure_bytes, None);
        assert_eq!(config.tcp.buffer_low_bytes, None);
        // Fixed sizes, where a config names them
        config.tcp.connection.receive_capacity = 64 << 10;
        config.tcp.connection.receive_capacity_max = 0;
        let fixed = NetworkConfig::memory_for(1500, 16, 4 * MIB, 64 << 10, &a).unwrap();
        assert_eq!(limit(&config), fixed);

        // More places for packets that wait than ntcp's own 17, of an MTU each
        let mut config = network_config(CLIENT);
        config.retained_receive_packets = Some(4096);
        assert_eq!(limit(&config), full + 2 * (4096 - 17) * 1500);
        config.retained_receive_packets = Some(1);
        assert_eq!(limit(&config), full - 2 * 16 * 1500);
        // Timestamp records of each connection
        let config = nic_config();
        let records = config
            .tcp
            .connection_charge(config.tx_timestamp_phases, config.rx_timestamp_ranges)
            .unwrap()
            - config.tcp.connection_charge(0, 0).unwrap();
        assert!(records > 0);
        assert_eq!(limit(&config), full + 2 * 16 * records);
    }

    #[test]
    fn a_group_sizes_its_configured_reassembly_store() {
        for (datagrams, expected) in [(512, 4_666_752), (2048, 9_299_328)] {
            let (a, _b) = link();
            let mut config = network_config(CLIENT);
            config.tcp.max_connections = 1;
            let c = &mut config.tcp.connection;
            c.send_capacity = 64 << 10;
            c.send_capacity_max = 0;
            c.receive_capacity = 64 << 10;
            c.receive_capacity_max = 0;
            config.reassembly_datagrams = datagrams;
            let group = NtcpConnectionGroup::new(config, a).unwrap();
            assert_eq!(group.network().config().tcp.max_buffer_bytes, expected, "{datagrams}");
        }
    }

    #[test]
    fn the_memory_limit_includes_icmp_payloads_beyond_the_queue_slots() {
        let (a, _b) = link();
        for (address, payload) in [(CLIENT, 1480), ("fd00::1", 1460)] {
            let beyond_budget = |messages| {
                let mut config = network_config(address);
                config.icmp_output_messages = messages;
                set_memory_limit(&mut config, &a).unwrap();
                let floor = config.buffer_budget(config.tcp.max_connections, &a).unwrap();
                config.tcp.max_buffer_bytes - 2 * floor
            };
            let tcp = beyond_budget(0);
            for messages in [1, 64, 128] {
                assert_eq!(beyond_budget(messages), tcp + 2 * messages * payload, "{address}");
            }
        }
    }

    #[test]
    fn a_shared_neighbour_group_sizes_its_own_waiting_places_and_timestamp_records() {
        use ntcp_native::{EthernetNextHop, Link, SharedNeighborLimits};

        struct Queue;
        impl PacketIo for Queue {
            fn layer(&self) -> PacketLayer {
                PacketLayer::Ethernet
            }
            fn receive(&mut self, _: &mut [u8]) -> io::Result<Option<usize>> {
                unreachable!()
            }
            fn transmit(&mut self, _: &[u8]) -> io::Result<TxOutcome> {
                unreachable!()
            }
            fn fast_path_burst_supported(&self) -> bool {
                true
            }
            fn rx_frame_truesize(&self) -> Option<u32> {
                Some(4096)
            }
        }
        impl NtcpBackend for Queue {
            fn wait_fd(&self) -> Option<RawFd> {
                None
            }
        }

        let mac = [2, 0, 0, 0, 0, 1];
        let neighbors = SharedNeighbors::new(
            mac,
            UNITS_PER_SECOND,
            SharedNeighborLimits {
                members: 1,
                entries: 16,
                held: 17,
                replies: 8,
            },
        )
        .unwrap();
        let mut config = nic_config();
        config.link = Link::Ethernet {
            local_mac: mac,
            next_hop: EthernetNextHop::Arp { prefix_len: 24, gateway: None },
        };
        config.retained_receive_packets = Some(100);
        set_memory_cap(&mut config, &Queue, 1 << 30).unwrap();
        let expected = config.memory_for_config(4 << 20, 32 << 20, &Queue).unwrap();
        let group = NtcpConnectionGroup::with_shared_neighbors(config, Queue, &neighbors).unwrap();
        let tcp = &group.network().config().tcp;
        assert_eq!(tcp.max_buffer_bytes, expected);
        assert_eq!((tcp.buffer_low_bytes, tcp.buffer_pressure_bytes), (None, None));
    }

    #[test]
    fn an_invalid_mtu_is_distinct_from_a_memory_limit_overflow() {
        let (a, _b) = link();
        for (address, mtu) in [(CLIENT, 67), ("fd00::1", 1279), (CLIENT, 65536)] {
            let mut config = network_config(address);
            config.mtu = mtu;
            let err = set_memory_limit(&mut config, &a).unwrap_err();
            assert!(
                matches!(&err, Error::Config(m)
                    if m.contains(&format!("MTU {mtu}")) && !m.contains("overflow")),
                "{err}"
            );
        }
    }

    #[test]
    fn a_memory_limit_that_overflows_fails_and_says_of_what() {
        let (a, _b) = link();
        let mut config = network_config(CLIENT);
        config.tcp.max_connections = usize::MAX / 2;
        let err = NtcpConnectionGroup::new(config, a).err().unwrap();
        assert!(
            matches!(&err, Error::Config(m)
                if m.contains(&format!("{} connections", usize::MAX / 2)) && m.contains("overflows")),
            "{err}"
        );
    }

    #[test]
    fn a_memory_limit_below_the_stack_s_own_buffers_fails_and_names_the_need() {
        let (a, _b) = link();
        let mut config = network_config(CLIENT);
        let needed = config.buffer_budget(1, &a).unwrap();
        config.tcp.max_buffer_bytes = needed - 1;
        let err = NtcpConnectionGroup::build(config, a, None).err().unwrap().to_string();
        assert!(
            err.contains(&(needed - 1).to_string()) && err.contains(&needed.to_string()),
            "{err}"
        );
    }

    #[test]
    fn write_refused_memory_waits_like_a_full_socket() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        // A limit that the open connections fill: all that is left are their
        // reserves, each for its first segment
        let connections = 448;
        assert!(connections < SERVER_CONNECTIONS, "{connections}");
        let mut config = network_config(CLIENT);
        config.tcp.max_connections = connections;
        config.tcp.max_buffer_bytes = config.buffer_budget(connections, &a).unwrap();
        let mut group = NtcpConnectionGroup::build(config, a, None).unwrap();
        for _ in 0..connections {
            group.add_connection(&server_addr()).unwrap();
        }

        let id = 0;
        let data: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
        let progress = group.try_send(id, &data).unwrap();
        assert!(progress.accepted < data.len(), "{}", progress.accepted);
        assert!(group.network().stack_counters().memory_throttled_writes > 0);
        // Not an error: like a full socket, the rest waits for ntcp's
        // Writable event, which comes once memory returns: here when the
        // ACK of what it accepted frees its send ring, or once the other
        // connections, which hold theirs, close. A Writable event lets
        // the next write take more
        assert!(!group.slots.state_mut(id).writable);
        group.set_write_interest(id, true).unwrap();
        let mut ready = Vec::new();
        let mut sent = progress.accepted;
        group.poll(Duration::from_millis(20), &mut ready).unwrap();
        if group.slots.state_mut(id).writable {
            let more = group.try_send(id, &data[sent..]).unwrap().accepted;
            assert!(more > 0, "{ready:?}");
            sent += more;
        }
        for other in 1..connections {
            group.close(other).unwrap();
        }
        let mut echo = Vec::new();
        let mut buf = [0u8; 4096];
        let deadline = Instant::now() + Duration::from_secs(10);
        while echo.len() < data.len() {
            assert!(Instant::now() < deadline, "sent {sent}, echoed {}", echo.len());
            group.flush().unwrap();
            group.poll(Duration::from_millis(100), &mut ready).unwrap();
            if !ready.contains(&id) {
                continue;
            }
            if sent < data.len() && group.slots.state_mut(id).writable {
                sent += group.try_send(id, &data[sent..]).unwrap().accepted;
                group.set_write_interest(id, sent < data.len()).unwrap();
            }
            while let RecvOutcome::Data { len, .. } = group.recv(id, &mut buf).unwrap() {
                echo.extend_from_slice(&buf[..len]);
            }
        }
        assert!(echo == data);
        group.close_all().unwrap();
    }

    thread_local! {
        /// How far `stepped_clock` runs ahead of the real clock
        static CLOCK_AHEAD: Cell<u64> = const { Cell::new(0) };
    }

    fn stepped_clock() -> u64 {
        now_ticks() + CLOCK_AHEAD.with(Cell::get)
    }

    #[test]
    fn ticks_never_go_backwards() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        CLOCK_AHEAD.with(|c| c.set(50_000_000));
        group.clock = stepped_clock;
        let id = group.add_connection(&server_addr()).unwrap();
        let before = group.network().now();

        // The clock steps back 50 ms: ntcp keeps getting the last tick
        CLOCK_AHEAD.with(|c| c.set(0));
        group.send(id, b"tick").unwrap();
        let mut ready = Vec::new();
        group.poll(Duration::ZERO, &mut ready).unwrap();
        assert!(group.network().now() >= before);
        assert_eq!(recv_exact(&mut group, id, 4), b"tick");
        group.close_all().unwrap();
    }

    #[test]
    fn drive_maxima_are_the_longest_gap_and_largest_backlog_of_their_window() {
        let (a, b) = link();
        let mut group = client(a);
        group.set_receive_burst(4);
        let start = group.last_tick;
        group.clock = || CLOCK_AHEAD.with(Cell::get);
        let mut window = None;
        // A window opens every 10,000 us. When a drive starts and how many
        // frames came since the last; then the longest gap's start and length,
        // and the largest backlog with its row's start and length
        for (us, frames, gap, backlog) in [
            (9_000, 4, (0, 9_000), (4, 9_000, 0)),
            // Neither that gap nor that full drive counts in the next window
            (10_100, 3, (10_000, 100), (3, 10_100, 0)),
            (10_200, 4, (10_000, 100), (4, 10_200, 0)),
            (10_300, 1, (10_000, 100), (5, 10_200, 100)),
            // Full drives with a shorter one between them don't add up
            (10_400, 4, (10_000, 100), (5, 10_200, 100)),
            (10_500, 0, (10_000, 100), (5, 10_200, 100)),
            // 10 frames came in 5 ms without a drive, which takes 4, 4 and 2
            (15_500, 10, (10_500, 5_000), (5, 10_200, 100)),
            (15_600, 0, (10_500, 5_000), (8, 15_500, 100)),
            (15_700, 0, (10_500, 5_000), (10, 15_500, 200)),
            (20_050, 1, (20_000, 50), (1, 20_050, 0)),
        ] {
            if window.replace(us / 10_000) != Some(us / 10_000) {
                group.open_ntcp_window(start + us / 10_000 * 10_000_000);
            }
            (0..frames).for_each(|_| assert_eq!(b.0.send(&[0; 20]).unwrap(), 20));
            CLOCK_AHEAD.with(|c| c.set(start + us * 1_000));
            group.poll(Duration::ZERO, &mut Vec::new()).unwrap();
            let max = group.ntcp_counters().unwrap().drive_maxima;
            let at = |ns: u64| (ns - start) / 1_000;
            assert_eq!((at(max.gap_start_ns), max.gap_ns / 1_000), gap, "{us}");
            let row = (max.backlog, at(max.backlog_start_ns), max.backlog_ns / 1_000);
            assert_eq!(row, backlog, "{us}");
        }
    }

    fn hold_ack<P: NtcpBackend>(group: &mut NtcpConnectionGroup<P>) -> usize {
        let id = group.add_connection(&server_addr()).unwrap();
        // A new connection acknowledges its first segments at once
        for _ in 0..100 {
            group.send(id, b"last").unwrap();
            assert_eq!(recv_exact(group, id, 4), b"last");
            if group.network.next_deadline().is_some_and(|due| due > group.last_tick) {
                return id;
            }
        }
        panic!("no acknowledgment was held back");
    }

    #[test]
    fn settling_sends_the_acknowledgments_held_back() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        hold_ack(&mut group);
        let sent = |group: &NtcpConnectionGroup<Wire>| group.network.stack_counters().transmitted;
        let before = sent(&group);
        group.settle().unwrap();
        assert_eq!(sent(&group), before + 1);
        assert_eq!(group.network.next_deadline(), None);
        // With nothing left to acknowledge it sends nothing
        group.settle().unwrap();
        assert_eq!(sent(&group), before + 1);
        group.close_all().unwrap();
    }

    /// Give settle a bounded sequence of clock readings, even under backpressure.
    fn settle_at<P: NtcpBackend>(group: &mut NtcpConnectionGroup<P>, ticks: &[u64]) -> Result<()> {
        thread_local! {
            static TICKS: RefCell<VecDeque<u64>> = const { RefCell::new(VecDeque::new()) };
        }
        TICKS.with_borrow_mut(|clock| *clock = ticks.iter().copied().collect());
        let previous = group.clock;
        group.clock = || TICKS.with_borrow_mut(|clock| clock.pop_front().expect("settle ran on"));
        let result = group.settle();
        group.clock = previous;
        result
    }

    #[test]
    fn settling_drives_the_full_adaptive_ack_delay() {
        let (a, b) = link();
        let _peer = b.0.try_clone().unwrap();
        let server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        let id = hold_ack(&mut group);
        // Space the replies just inside each hold to raise the adaptive delay
        // from 40 ms to the default 200 ms ceiling.
        group.clock = || CLOCK_AHEAD.with(Cell::get);
        let mut now = group.network.now();
        for gap_ms in [39, 58, 86, 125, 185] {
            now += gap_ms * 1_000_000;
            CLOCK_AHEAD.with(|clock| clock.set(now));
            group.send(id, b"last").unwrap();
            assert_eq!(recv_exact(&mut group, id, 4), b"last");
        }
        drop(server);
        let due = now + 200_000_000;
        assert!(group.network.config().tcp.connection.adaptive_ack);
        assert_eq!(group.network.next_deadline(), Some(due));
        let before = group.network.stack_counters().transmitted;
        // The first drive misses the timer. The very next clock read crosses it.
        settle_at(&mut group, &[now, due - 1, due, due]).unwrap();
        assert_eq!(group.network.stack_counters().transmitted, before + 1);
        assert_eq!(group.network.next_deadline(), None);
    }

    #[test]
    fn settling_reports_a_stopped_backend() {
        let (a, _b) = link();
        let wire = BrokenWire {
            wire: a,
            broken: Arc::new(AtomicBool::new(true)),
        };
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
        group.connect(&server_addr()).unwrap();
        let err = group.settle().unwrap_err();
        assert!(group.network.is_stopped());
        assert!(
            matches!(&err, Error::Io(e) if e.to_string().contains("the link broke")),
            "{err}"
        );
    }

    #[test]
    fn settling_reports_an_ack_still_blocked_at_the_deadline() {
        let (a, b) = link();
        let _peer = b.0.try_clone().unwrap();
        let server = EchoServer::start(b, true, ServerClose::OnEof);
        let (mut group, allowance) = gated_client(a);
        hold_ack(&mut group);
        drop(server);
        allowance.store(0, Ordering::Relaxed);
        let now = group.network.now();
        let end = now + 200_000_000;
        let before = group.network.stack_counters().transmitted;
        let due = group.network.next_deadline().unwrap();
        let err = settle_at(&mut group, &[now, due, end, end, end]).unwrap_err();
        assert!(matches!(&err, Error::Io(e) if e.kind() == io::ErrorKind::TimedOut), "{err}");
        assert!(group.tx_blocked && !group.network.is_stopped());
        assert_eq!(group.network.stack_counters().transmitted, before);
        allowance.store(1, Ordering::Relaxed);
        settle_at(&mut group, &[end, end, end]).unwrap();
        assert_eq!(group.network.stack_counters().transmitted, before + 1);
        assert_eq!(group.network.next_deadline(), None);
    }

    #[test]
    fn settling_drains_several_timer_and_transmit_budgets_at_the_deadline() {
        let (a, _b) = link();
        let wire = MutedWire {
            wire: a,
            muted: Arc::new(AtomicBool::new(true)),
        };
        let mut config = network_config(CLIENT);
        let count = 2 * WORK_BUDGET.timers.max(WORK_BUDGET.transmit) + 1;
        config.tcp.max_connections = count;
        let mut group = NtcpConnectionGroup::new(config, wire).unwrap();
        // A batch of unanswered SYNs arms all the retry timers at the same tick.
        CLOCK_AHEAD.with(|clock| clock.set(group.last_tick));
        group.clock = || CLOCK_AHEAD.with(Cell::get);
        for _ in 0..count {
            let conn = group.connect(&server_addr()).unwrap();
            group.push(conn).unwrap();
        }
        let due = group.network.next_deadline().unwrap();
        let before = group.network.stack_counters().transmitted;
        let mut ticks = [due + 1; 8];
        ticks[0] = due - 200_000_000;
        settle_at(&mut group, &ticks).unwrap();
        assert_eq!(group.network.stack_counters().transmitted, before + count as u64);
        // The next round of retries is beyond the cutoff.
        assert!(group.network.next_deadline().unwrap() > group.network.now());
    }

    #[test]
    fn settling_leaves_later_timers_alone_even_with_a_full_receive_batch() {
        let (a, b) = link();
        let mut group = client(a);
        let conn = group.connect(&server_addr()).unwrap();
        group.push(conn).unwrap();
        let now = group.network.now();
        let end = now + 200_000_000;
        let retry = group.network.next_deadline().unwrap();
        assert!(retry > end);
        group.set_receive_burst(1);
        for _ in 0..4 {
            b.0.send(&[0; 20]).unwrap();
        }
        settle_at(&mut group, &[now, now, end]).unwrap();
        assert_eq!(group.network.stack_counters().received, 2);
        assert_eq!(group.network.next_deadline(), Some(retry));
    }

    // =========================================================================
    // NIC timestamps
    // =========================================================================

    fn nic_config() -> NetworkConfig {
        let mut config = network_config(CLIENT);
        config.rx_timestamp_ranges = NIC_RX_TIMESTAMP_RANGES;
        config.tx_timestamp_phases = 1 + NIC_TX_TIMESTAMP_SPARE;
        config
    }

    #[test]
    fn nic_clock_samples_once_a_second_after_startup() {
        let (a, _b) = link();
        let mut group = NtcpConnectionGroup::new(nic_config(), NicWire(a, Arc::default())).unwrap();
        group.enable_nic_timestamps().unwrap();
        let start = group.last_tick;
        thread_local! {
            static NOW: Cell<u64> = const { Cell::new(0) };
        }
        group.clock = || NOW.get();
        let late = 4 * UNITS_PER_SECOND + UNITS_PER_SECOND / 2;
        for (elapsed, samples) in [
            (UNITS_PER_SECOND - 1, 8),
            (UNITS_PER_SECOND, 9),
            // A late service takes one reading and starts a fresh interval.
            (late, 10),
            (late + UNITS_PER_SECOND - 1, 10),
            (late + UNITS_PER_SECOND, 11),
        ] {
            NOW.set(start + elapsed);
            let _ = group.service().unwrap();
            // NicWire's clock runs in real time, so count even a repeated device tick.
            let nic = group.nic.as_ref().unwrap();
            let readings = nic.calibration.len() as u64 + nic.rejected_samples;
            assert_eq!(readings, samples, "{elapsed} ns");
        }
    }

    #[test]
    fn nic_timestamps_split_the_round_trip() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = NtcpConnectionGroup::new(nic_config(), NicWire(a, Arc::default())).unwrap();
        group.enable_nic_timestamps().unwrap();
        let id = group.add_connection(&server_addr()).unwrap();

        // More requests than TX timestamp records: drained records free
        let mut stamps = Vec::new();
        for round in 0..20u32 {
            let receipt = group.send(id, &round.to_le_bytes()).unwrap();
            let tx = receipt.tx.expect("a TX range with NIC timestamps");
            assert_eq!(tx, TxRange { start: round * 4, end: round * 4 + 4 });
            let (echo, rx) = recv_stamped(&mut group, id, 4);
            assert_eq!(echo, round.to_le_bytes());

            group.poll_tx_timestamps(&mut stamps).unwrap();
            let sent = stamps.iter().find(|s| s.tx_end == tx.end).expect("the Scheduled stamp");
            assert_eq!(sent.conn_id, id);
            assert!(sent.cumulative);
            assert_eq!(sent.timestamp.clock, KernelClock::NicCalibrated);
            let received = rx.unwrap().kernel().expect("a converted RX stamp");
            assert_eq!(received.clock, KernelClock::NicCalibrated);
            // Both on the time_ns clock: the echo reached the simulated NIC
            // after the request was scheduled and before recv returned
            // (with a tick of rounding)
            assert!(received.nanos + 100 >= sent.timestamp.nanos, "{received:?} {sent:?}");
            assert!(received.nanos <= now_ticks() + 100, "{received:?}");
        }

        let report = group.clock_calibration().unwrap();
        assert!(report.converted >= 20, "{report:?}");
        assert_eq!(report.rejected_samples, 0, "{report:?}");
        let rate = report.ns_per_tick.unwrap();
        assert!((rate - 12.5).abs() < 0.01, "{report:?}");
        // Loose: preemption between a pair's reads moves it (busy hosts)
        assert!(report.max_residual_ns.unwrap() < 1_000.0, "{report:?}");
        group.close_all().unwrap();
    }

    /// A response of 128 KiB that is read only once all of it arrived: each
    /// segment took a range of its own, and the last byte's is still there
    #[test]
    fn nic_timestamps_cover_a_long_response_that_is_read_late() {
        const RESPONSE: usize = 128 * 1024;
        let (a, b) = link();
        let stop = Arc::new(AtomicBool::new(false));
        let server_stop = stop.clone();
        let server =
            std::thread::spawn(move || run_echo_server_at(b, 1500, RESPONSE, &server_stop));
        let mut config = nic_config();
        // Room for the response from the start, which autotuning would make
        config.tcp.connection.receive_capacity = 4 * RESPONSE;
        let mut group = NtcpConnectionGroup::new(config, NicWire(a, Arc::default())).unwrap();
        group.enable_nic_timestamps().unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let conn = group.slots.handle(id).unwrap();
        let data: Vec<u8> = (0..RESPONSE).map(|i| (i % 251) as u8).collect();
        let mut buf = vec![0; RESPONSE];
        let mut ready = Vec::new();
        for round in 0..5 {
            group.send(id, &data).unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let unread = group.transport_info(id).unwrap().receive_used;
                if unread == RESPONSE {
                    break;
                }
                assert!(Instant::now() < deadline, "round {round}: only {unread} bytes arrived");
                group.poll(Duration::from_millis(1), &mut ready).unwrap();
            }
            // 1448 bytes a segment: 90.5 of them
            let held = group.network().rx_timestamp_status(conn).unwrap();
            assert!(held.retained_ranges >= 91 || held.lost_bytes > 0, "{held:?}");
            let RecvOutcome::Data { len, timestamp } = group.recv(id, &mut buf).unwrap() else {
                panic!("round {round}: nothing to read");
            };
            assert!(buf[..len] == data[..], "round {round}: another echo");
            assert!(timestamp.kernel().is_some(), "round {round}: no stamp, {held:?}");
            let nic = group.nic.as_mut().unwrap();
            assert_eq!(nic.rx_count, held.retained_ranges);
            let first = nic.rx_ranges[0];
            let last = nic.rx_ranges[nic.rx_count - 1];
            // Leave one byte uncovered and one span without hardware metadata.
            nic.rx_ranges[1].start += 1;
            let third = nic.rx_ranges[2].start;
            nic.rx_ranges[2].timestamps.hardware = None;
            let start = group.recv_timestamp_at(timestamp, first.start);
            assert_eq!(start.cycles(), timestamp.cycles());
            assert!(start.kernel().unwrap().nanos < timestamp.kernel().unwrap().nanos);
            assert_eq!(group.recv_timestamp_at(timestamp, first.end - 1).kernel(), start.kernel());
            assert_eq!(group.recv_timestamp_at(timestamp, first.end).kernel(), None);
            assert!(group.recv_timestamp_at(timestamp, first.end + 1).kernel().is_some());
            assert_eq!(group.recv_timestamp_at(timestamp, third).kernel(), None);
            assert_eq!(group.recv_timestamp_at(timestamp, last.start).kernel(), timestamp.kernel());
        }
        assert_eq!(group.clock_calibration().unwrap().converted, 5);
        assert_eq!(group.clock_calibration().unwrap().unconverted, 0);
        group.close_all().unwrap();
        stop.store(true, Ordering::Relaxed);
        server.join().unwrap();
    }

    /// A segment for the device to split is scheduled as a whole: the write's
    /// last byte has its stamp, between the send and its echo, whose last
    /// byte has one too
    #[test]
    fn nic_timestamps_stamp_writes_that_the_device_splits() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let wire = TsoWire::new(a, Some(TSO));
        let segments = wire.segments.clone();
        let mut group = NtcpConnectionGroup::new(nic_config(), wire).unwrap();
        group.enable_nic_timestamps().unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let data: Vec<u8> = (0..10_000).map(|i| (i % 251) as u8).collect();
        let mut stamps = Vec::new();
        for round in 1..=20u32 {
            let before = now_ticks();
            let tx = group.send(id, &data).unwrap().tx.expect("a TX range with NIC timestamps");
            assert_eq!(tx.end, round * 10_000);
            let (echo, rx) = recv_stamped(&mut group, id, data.len());
            assert!(echo == data, "round {round}: another echo");
            let after = now_ticks();
            group.poll_tx_timestamps(&mut stamps).unwrap();
            let sent = stamps.iter().find(|s| s.tx_end == tx.end).expect("the Scheduled stamp");
            assert!((before..=after).contains(&sent.timestamp.nanos), "{before} {sent:?} {after}");
            assert!(rx.unwrap().kernel().is_some(), "round {round}: the echo has no stamp");
        }
        assert!(segments.lock().unwrap().len() >= 20, "{:?}", segments.lock().unwrap());
        group.close_all().unwrap();
    }

    #[test]
    fn a_reconnect_drops_the_old_connection_s_tx_stamps() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = NtcpConnectionGroup::new(nic_config(), NicWire(a, Arc::default())).unwrap();
        group.enable_nic_timestamps().unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        group.send(id, b"old connection").unwrap();
        assert_eq!(recv_exact(&mut group, id, 14), b"old connection");
        assert!(!group.tx_stamps.is_empty());
        reconnect(&mut group, id, server_addr()).unwrap();
        let mut stamps = Vec::new();
        group.poll_tx_timestamps(&mut stamps).unwrap();
        assert!(stamps.is_empty(), "{stamps:?}");

        // The new connection's own positions start at 0, and it is stamped
        let receipt = group.send(id, b"new").unwrap();
        assert_eq!(receipt.tx, Some(TxRange { start: 0, end: 3 }));
        let (_, rx) = recv_stamped(&mut group, id, 3);
        assert!(rx.unwrap().kernel().is_some());
        group.poll_tx_timestamps(&mut stamps).unwrap();
        assert_eq!(stamps.iter().map(|s| (s.conn_id, s.tx_end)).collect::<Vec<_>>(), [(id, 3)]);
        group.close_all().unwrap();
    }

    #[test]
    fn nic_timestamps_need_records_and_a_device_clock() {
        let (a, _b) = link();
        let mut group =
            NtcpConnectionGroup::new(network_config(CLIENT), NicWire(a, Arc::default())).unwrap();
        let err = group.enable_nic_timestamps().unwrap_err();
        assert!(matches!(&err, Error::Config(m) if m.contains("rx_timestamp_ranges")), "{err}");

        let (a, _b) = link();
        let mut group = NtcpConnectionGroup::new(nic_config(), a).unwrap();
        let err = group.enable_nic_timestamps().unwrap_err();
        assert!(matches!(&err, Error::Config(m) if m.contains("RX hardware")), "{err}");
        assert!(group.clock_calibration().is_none());
    }

    #[test]
    fn spinning_poll_counts_the_whole_idle_interval() {
        let (a, b) = link();
        let sleeping = client(a);
        assert!(!sleeping.spins_in_poll());
        let mut group =
            NtcpConnectionGroup::new(network_config(CLIENT), NicWire(b, Arc::default())).unwrap();
        assert!(group.spins_in_poll());
        CLOCK_AHEAD.with(|c| c.set(group.last_tick));
        group.clock = || CLOCK_AHEAD.with(|c| c.replace(c.get() + 1_000));
        group.poll(Duration::from_micros(50), &mut Vec::new()).unwrap();
        let counters = group.ntcp_counters().unwrap();
        assert!(counters.polls > 1);
        assert_eq!(counters.empty_polls, counters.polls);
        assert_eq!(counters.empty_poll_ns, 50_000);
    }

    #[test]
    fn busy_polled_backend_waits_for_its_timeout() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group =
            NtcpConnectionGroup::new(network_config(CLIENT), NicWire(a, Arc::default())).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let mut ready = Vec::new();
        let started = Instant::now();
        group.poll(Duration::from_millis(50), &mut ready).unwrap();
        assert!(ready.is_empty());
        assert!(started.elapsed() >= Duration::from_millis(50));

        // Without NIC timestamps, sends report no TX range
        let receipt = group.send(id, b"busy").unwrap();
        assert!(receipt.tx.is_none());
        assert_eq!(recv_exact(&mut group, id, 4), b"busy");
        group.close_all().unwrap();
    }

    fn roundtrip_try_send_payload(
        group: &mut NtcpConnectionGroup<Wire>,
        id: usize,
        data: &[u8],
    ) -> bool {
        let mut sent = group.try_send(id, data).unwrap().accepted;
        let saw_partial = sent < data.len();
        let mut write_blocked = saw_partial;
        if write_blocked {
            group.set_write_interest(id, true).unwrap();
        }

        let mut echo = Vec::with_capacity(data.len());
        let mut buf = [0u8; 16_384];
        let mut ready = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);

        while echo.len() < data.len() {
            assert!(
                Instant::now() < deadline,
                "timed out for {}B: sent={sent}, echoed={}",
                data.len(),
                echo.len()
            );
            group.poll(Duration::from_millis(50), &mut ready).unwrap();
            if !ready.contains(&id) {
                continue;
            }
            if sent < data.len() {
                sent += group.try_send(id, &data[sent..]).unwrap().accepted;
                let now_blocked = sent < data.len();
                if now_blocked != write_blocked {
                    write_blocked = now_blocked;
                    group.set_write_interest(id, now_blocked).unwrap();
                }
            }
            while let RecvOutcome::Data { len, .. } = group.recv(id, &mut buf).unwrap() {
                echo.extend_from_slice(&buf[..len]);
            }
        }
        assert_eq!(sent, data.len());
        assert!(!write_blocked);
        assert!(echo == data, "echo mismatch for {}B payload", data.len());
        saw_partial
    }

    #[test]
    fn try_send_over_64kib_resumes_via_writable_and_echoes_all_bytes() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();

        let mut saw_partial = false;
        for payload_len in [65_600usize, 131_100usize, 524_288usize] {
            let data: Vec<u8> = (0..payload_len).map(|i| ((i * 31 + 7) % 251) as u8).collect();
            saw_partial |= roundtrip_try_send_payload(&mut group, id, &data);
        }
        assert!(saw_partial, "expected at least one payload to split across Writable resume");
        assert!(group.ntcp_counters().unwrap().tx_accepted_writes > 3);
        group.close_all().unwrap();
    }

    #[test]
    fn counter_log_starts_on_first_poll_and_skips_missed_intervals() {
        let mut off = CounterLog::new(Duration::ZERO);
        assert!(!off.due(0));
        assert!(!off.due(u64::MAX));

        let mut log = CounterLog::new(Duration::from_secs(1));
        let start = 42;
        assert!(log.due(start));
        assert!(!log.due(start + UNITS_PER_SECOND - 1));
        assert!(log.due(start + UNITS_PER_SECOND));
        let late = start + 7 * UNITS_PER_SECOND;
        assert!(log.due(late));
        assert!(!log.due(late));
        assert!(!log.due(late + UNITS_PER_SECOND - 1));

        let mut huge = CounterLog::new(Duration::from_millis(u64::MAX));
        assert!(huge.due(start));
        assert!(!huge.due(u64::MAX));
    }

    #[test]
    fn tcp_counts_distinguish_timeout_states() {
        let stack = Counters {
            timeouts: 18,
            reno_failures: 1,
            sack_failures: 2,
            reno_recovery_failures: 3,
            sack_recovery_failures: 4,
            loss_failures: 5,
            ..Default::default()
        };
        let tcp = std::collections::BTreeMap::from(tcp_counts(&stack));
        assert_eq!(tcp["timeouts"], 18);
        assert_eq!(tcp["reno_failures"], 1);
        assert_eq!(tcp["sack_failures"], 2);
        assert_eq!(tcp["reno_recovery_failures"], 3);
        assert_eq!(tcp["sack_recovery_failures"], 4);
        assert_eq!(tcp["loss_failures"], 5);
    }

    #[test]
    fn idle_network_counter_line_includes_zero_counts() {
        let (a, _b) = link();
        let group = client(a);
        let line = group.poll_counter_line();
        let snapshot = group.ntcp_counters().unwrap();
        assert_eq!(snapshot.polls, 0);
        assert_eq!(snapshot.tcp.len(), 14);
        assert!(snapshot.tcp.values().all(|&count| count == 0));
        let (epoch_ms, fields) =
            line.strip_prefix("ntcp_counters epoch_ms=").unwrap().split_once(' ').unwrap();
        assert!(epoch_ms.parse::<i128>().is_ok());
        let expected = format!(
            "monotonic_ns={} thread={:?} local_ip={CLIENT} received=0 transmitted=0 out_segments=0 \
             timeouts=0 reno_failures=0 sack_failures=0 reno_recovery_failures=0 \
             sack_recovery_failures=0 loss_failures=0 retransmitted_segments=0 \
             timeout_retransmitted_segments=0 loss_probes=0 \
             loss_probe_recoveries=0 sack_recoveries=0 reno_recoveries=0 dsack_received=0",
            group.last_tick,
            std::thread::current().id(),
        );
        let extra = fields.strip_prefix(&expected).unwrap();
        let counts: HashMap<_, _> =
            extra.split_whitespace().map(|s| s.split_once('=').unwrap()).collect();
        assert!(!counts.keys().any(|key| key.starts_with("rpc_")));
        for key in ["fast_path_supported", "fast_path_active"] {
            assert_eq!(counts[key], "false");
        }
        for key in [
            "active_flows",
            "sync_pending_flows",
            "graduations",
            "tx_fast_writes",
            "tx_fast_wire_packets",
            "tx_accepted_writes",
            "rx_native_non_fast",
            "rx_slot_fallback",
            "tx_payload_too_large",
            "tx_egress_not_ready",
            "tx_slow_queue_busy",
            "tx_ring_would_block",
            "tx_retx_ring_full",
        ] {
            assert_eq!(counts[key], "0");
        }
        for r in FastPathRxFallbackReason::ALL {
            assert_eq!(counts[format!("rx_fallback_{}", r.name()).as_str()], "0");
        }
        for r in FastPathTxFallbackReason::ALL {
            assert_eq!(counts[format!("tx_fallback_{}", r.name()).as_str()], "0");
        }
        for r in FastPathExitReason::ALL {
            assert_eq!(counts[format!("exit_{}", r.name()).as_str()], "0");
        }
        for r in FastPathGraduateRejectReason::ALL {
            assert_eq!(counts[format!("graduate_reject_{}", r.name()).as_str()], "0");
        }
        assert!(!counts.contains_key("dpdk_port_id"));
        assert!(!counts.contains_key("dpdk_port_tx_packets"));
    }

    #[test]
    fn native_write_admissions_and_device_packets_are_independent() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let nic_reads = Arc::new(AtomicUsize::new(0));
        let mut group =
            NtcpConnectionGroup::new(network_config(CLIENT), NicWire(a, Arc::clone(&nic_reads)))
                .unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        group.send(id, b"").unwrap();
        assert_eq!(group.ntcp_counters().unwrap().tx_accepted_writes, 0);
        group.send(id, b"first").unwrap();
        assert_eq!(group.try_send(id, b"second").unwrap().accepted, 6);
        let counters = group.ntcp_counters().unwrap();
        let stats = group.network.fast_path_stats();
        assert_eq!(counters.fast_path_active, group.network.fast_path_active_flows() != 0);
        assert_eq!(counters.active_flows, stats.active_flows);
        assert_eq!(counters.sync_pending_flows, stats.sync_pending_flows);
        assert_eq!(counters.graduations, stats.graduations);
        assert_eq!(counters.tx_accepted_writes, 2);
        assert_eq!(counters.tx_fast_writes, 0);
        assert_eq!(recv_exact(&mut group, id, 11), b"firstsecond");
        // Neither the window snapshot nor the periodic counter line reads
        // the port counter; only its own call does
        assert_eq!(counters.dpdk_port_tx, None);
        let line = group.poll_counter_line();
        assert!(!line.contains("dpdk_port"), "{line}");
        assert_eq!(nic_reads.load(Ordering::Relaxed), 0);
        assert_eq!(group.nic_tx_packets(), Some((7, Some(1234))));
        assert_eq!(nic_reads.load(Ordering::Relaxed), 1);
        group.close_all().unwrap();
    }

    #[test]
    fn a_factory_s_tx_packet_reader_replaces_the_backend_s() {
        let (a, _b) = link();
        let nic_reads = Arc::new(AtomicUsize::new(0));
        let mut group =
            NtcpConnectionGroup::new(network_config(CLIENT), NicWire(a, Arc::clone(&nic_reads)))
                .unwrap();
        let reads = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&reads);
        group.set_nic_tx_reader(Box::new(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            (0, Ok(99))
        }));
        assert_eq!(group.nic_tx_packets(), Some((0, Some(99))));
        assert_eq!((reads.load(Ordering::Relaxed), nic_reads.load(Ordering::Relaxed)), (1, 0));
        // A failed read keeps the port and leaves the count unavailable
        group.set_nic_tx_reader(Box::new(|| (0, Err(io::Error::from_raw_os_error(libc::EIO)))));
        assert_eq!(group.nic_tx_packets(), Some((0, None)));
        assert_eq!(nic_reads.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn nic_rx_drops_keep_the_scope_of_a_failed_read_and_none_without_counters() {
        // TUN's device counts no receive drops
        let (a, _b) = link();
        let group = NtcpConnectionGroup::new(network_config(CLIENT), a).unwrap();
        assert_eq!(group.nic_rx_drops(), None);

        let (a, _b) = link();
        let broken = Arc::new(AtomicBool::new(false));
        let wire = DropsWire { wire: a, broken: Arc::clone(&broken) };
        let group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
        let scope = "AF_XDP ifindex 3 queue 1".to_string();
        let drops = NicRxDrops {
            rx_missed: NicCount::Measured(4),
            rx_missed_source: None,
            rx_nombuf: 2,
        };
        assert_eq!(group.nic_rx_drops(), Some((scope.clone(), Some(drops))));
        // A failed read is no zero
        broken.store(true, Ordering::Relaxed);
        assert_eq!(group.nic_rx_drops(), Some((scope, None)));
    }

    #[test]
    fn close_all_succeeds_whatever_the_device_counters_read_returns() {
        // A device without counters: the close logs them unread
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), UncountedWire(a)).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        group.send(id, b"ping").unwrap();
        assert_eq!(recv_exact(&mut group, id, 4), b"ping");
        let err = group.network().device_counters().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
        group.report_counters();
        group.close_all().unwrap();

        // A device whose read fails: the close logs the failure
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let broken = Arc::new(AtomicBool::new(true));
        let wire = DropsWire { wire: a, broken };
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        assert!(group.network().device_counters().is_err());
        group.close(id).unwrap();
        group.close_all().unwrap();
    }

    #[test]
    fn the_window_snapshot_counts_a_lost_requests_retransmits() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let muted = Arc::new(AtomicBool::new(false));
        let wire = MutedWire { wire: a, muted: muted.clone() };
        let mut group = NtcpConnectionGroup::new(network_config(CLIENT), wire).unwrap();
        let id = group.add_connection(&server_addr()).unwrap();
        let before = group.ntcp_counters().unwrap().tcp;
        muted.store(true, Ordering::Relaxed);
        group.send(id, b"lost").unwrap();
        let mut ready = Vec::new();
        let started = Instant::now();
        while group.network().stack_counters().retransmitted_segments
            == before["retransmitted_segments"]
        {
            assert!(started.elapsed() < Duration::from_secs(5), "no retransmit");
            group.poll(Duration::from_millis(10), &mut ready).unwrap();
        }
        // The snapshot carries each stack count the counter line prints
        let tcp = group.ntcp_counters().unwrap().tcp;
        let stack = group.network().stack_counters();
        assert_eq!(
            tcp,
            [
                ("out_segments", stack.out_segments),
                ("retransmitted_segments", stack.retransmitted_segments),
                ("timeout_retransmitted_segments", stack.timeout_retransmitted_segments),
                ("timeouts", stack.timeouts),
                ("reno_failures", stack.reno_failures),
                ("sack_failures", stack.sack_failures),
                ("reno_recovery_failures", stack.reno_recovery_failures),
                ("sack_recovery_failures", stack.sack_recovery_failures),
                ("loss_failures", stack.loss_failures),
                ("loss_probes", stack.loss_probes),
                ("loss_probe_recoveries", stack.loss_probe_recoveries),
                ("sack_recoveries", stack.sack_recoveries),
                ("reno_recoveries", stack.reno_recoveries),
                ("dsack_received", stack.dsack_received),
            ]
            .into()
        );
        assert!(tcp["out_segments"] > before["out_segments"], "{before:?} {tcp:?}");
        assert!(tcp["retransmitted_segments"] > before["retransmitted_segments"]);
    }

    #[test]
    fn poll_counters_exclude_blocked_tx_without_progress() {
        let (a, b) = link();
        let (mut group, allowance) = gated_client(a);
        allowance.store(0, Ordering::Relaxed);
        group.set_receive_burst(1);
        CLOCK_AHEAD.with(|c| c.set(group.last_tick));
        group.clock = || CLOCK_AHEAD.with(|c| c.replace(c.get() + 1));
        let poll = |group: &mut NtcpConnectionGroup<GatedWire>| {
            group.poll(Duration::ZERO, &mut Vec::new()).unwrap();
            (group.polls, group.empty_polls, group.empty_poll_ns)
        };

        // An ICMP Echo Request fills the receive budget (more_work), and
        // the backend refuses its reply.
        let mut packet = [0u8; 28];
        packet[..12].copy_from_slice(&[0x45, 0, 0, 28, 0, 1, 0, 0, 64, 1, 0, 0]);
        packet[12..16].copy_from_slice(&SERVER.parse::<std::net::Ipv4Addr>().unwrap().octets());
        packet[16..20].copy_from_slice(&CLIENT.parse::<std::net::Ipv4Addr>().unwrap().octets());
        let header = checksum(&packet[..20]);
        packet[10..12].copy_from_slice(&header);
        packet[20] = 8;
        let icmp = checksum(&packet[20..]);
        packet[22..24].copy_from_slice(&icmp);
        b.0.send(&packet).unwrap();
        assert_eq!(poll(&mut group), (1, 0, 0));
        assert_eq!(group.network.stack_counters().received, 1);
        assert!(group.tx_blocked);

        // Only the queued reply remains. The same retry in poll is busy.
        let (r, more_events) = group.service().unwrap();
        assert!(r.tx_blocked && !r.more_work && !r.events_pending && !more_events);
        assert_eq!((r.received, r.transmitted, r.discarded, r.reclaimed), (0, 0, 0, 0));
        assert_eq!(poll(&mut group), (2, 0, 0));
        assert!(group.tx_blocked);

        // Sending the reply is progress. Only the following pass is empty,
        // two clock ticks from poll entry to the end of the pass.
        allowance.store(1, Ordering::Relaxed);
        assert_eq!(poll(&mut group), (3, 0, 0));
        assert_eq!(group.network.stack_counters().transmitted, 1);
        assert_eq!(poll(&mut group), (4, 1, 2));
    }

    #[test]
    fn poll_counters_track_empty_and_busy_iterations() {
        let (a, b) = link();
        let _server = EchoServer::start(b, true, ServerClose::OnEof);
        let mut group = client(a);
        let id = group.add_connection(&server_addr()).unwrap();
        let polls = |group: &NtcpConnectionGroup<Wire>| {
            let counters = group.ntcp_counters().unwrap();
            (counters.polls, counters.empty_polls, counters.empty_poll_ns)
        };
        // Connecting services the stack without polling
        assert_eq!(polls(&group), (0, 0, 0));

        let mut ready = Vec::new();
        group.poll(Duration::from_millis(20), &mut ready).unwrap();
        assert!(ready.is_empty());

        group.send(id, b"ping").unwrap();
        assert_eq!(recv_exact(&mut group, id, 4), b"ping");

        assert!(group.empty_polls > 0, "expected empty polls, got {}", group.empty_polls);
        assert!(
            group.polls > group.empty_polls,
            "expected busy polls: polls={} empty_polls={}",
            group.polls,
            group.empty_polls
        );
        let first = group.first_poll_ns.expect("first_poll_ns should be set after poll()");
        let span = group.last_poll_ns.saturating_sub(first);
        assert!(group.empty_poll_ns > 0, "expected nonzero empty_poll_ns");
        assert!(
            group.empty_poll_ns <= span,
            "empty_poll_ns ({}) exceeded poll span ({})",
            group.empty_poll_ns,
            span
        );
        // The window's snapshot carries the counts as they are
        assert_eq!(polls(&group), (group.polls, group.empty_polls, group.empty_poll_ns));
        group.close_all().unwrap();
    }
}
