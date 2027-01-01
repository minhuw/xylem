//! Worker implementation with connection pooling and request pipelining
//!
//! This implements Lancet's symmetric agent model, allowing multiple outstanding
//! requests per connection for maximum throughput with accurate latency tracking.
//!
//! The worker can operate in different modes based on configuration:
//! - Single connection, single pending request: Simple closed-loop latency measurement
//! - Multiple connections with pipelining: High-throughput load testing

use crate::connection::{
    ConnectionPool, ConnectionReport, DeferredSample, ParseFailure, Pick, PickedArrival,
    QueueError, QueueResult, ReadBatch, SentRequest, TrafficGroupConfig, Unfinished,
};
use crate::request_dump::RequestDumper;
use crate::stats::{
    project_unix_us, ReceivedAt, StatsRecorder, TupleStatsCollector, UnblockedLateSends,
    LATE_SEND_THRESHOLD, MAX_SAFE_INTEGER, UNSENT_WALK_CAP,
};
use crate::threading::failure::{
    FailedConnection, FailureSource, LostConnections, ParseFailureReport, WorkerFailure,
};
use crate::threading::{
    DrainTicket, IdleHoldBarrier, IdleHoldGuard, MeasurementHook, PreloadTicket, PreloadWait,
    RunAbort, StartTicket,
};
use crate::timing;
use crate::traffic_group::OnError;
use crate::Result;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use xylem_common::{ConnectionRole, FastHashMap, Outbox, Parsed, Protocol, Rest};
use xylem_transport::{
    drive_gaps, Closer, ConnectionGroup, NicCount, NicRxDrops, NtcpCounters, RdmaCounters,
    TransportFactory,
};

/// Set in a scan load's shared `deadline` once the controller stops the load;
/// the other bits then hold the last bucket (see `Worker::enter_scan_bucket`)
pub const SCAN_STOP: u64 = 1 << 63;

/// One completed bucket of a scan. HDR with two significant digits uses
/// integer indexing and at most 7424 counters for the full nanosecond range.
pub struct ScanBucket {
    /// One pooled histogram when `operations` is empty, otherwise one per operation in order.
    pub histograms: Vec<hdrhistogram::Histogram<u64>>,
    pub operations: &'static [&'static str],
    pub backlog: u64,
    /// A pending-cap wait overlapped measurement by this boundary, even if it began in warmup.
    pub cap_blocked: bool,
}

impl Default for ScanBucket {
    fn default() -> Self {
        Self::new(&[])
    }
}

impl ScanBucket {
    pub fn new(operations: &'static [&'static str]) -> Self {
        let histograms = (0..operations.len().max(1))
            .map(|_| hdrhistogram::Histogram::new_with_max(u64::MAX, 2).unwrap())
            .collect();
        Self {
            histograms,
            operations,
            backlog: 0,
            cap_blocked: false,
        }
    }
}

type Publish = Box<dyn Fn(usize, ScanBucket) -> bool + Send>;

pub fn unix_time_us() -> Option<u64> {
    SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_micros().try_into().ok()
}

/// The calling thread's scheduler times from `/proc/thread-self/schedstat`,
/// or their delta over a window
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadSchedstat {
    /// Time on CPU, ns (field 1)
    pub run_ns: u64,
    /// Time waiting on a run queue, ns (field 2)
    pub wait_ns: u64,
}

#[cfg(target_os = "linux")]
const THREAD_SCHEDSTAT: &str = "/proc/thread-self/schedstat";

/// The first two fields of a schedstat line, or `None` if they are not u64s
#[cfg(target_os = "linux")]
fn parse_schedstat(line: &str) -> Option<ThreadSchedstat> {
    let mut fields = line.split_whitespace().map(str::parse::<u64>);
    let run_ns = fields.next()?.ok()?;
    let wait_ns = fields.next()?.ok()?;
    Some(ThreadSchedstat { run_ns, wait_ns })
}

#[cfg(target_os = "linux")]
fn read_thread_schedstat() -> Result<ThreadSchedstat> {
    let line = std::fs::read_to_string(THREAD_SCHEDSTAT)
        .map_err(|e| crate::Error::Other(format!("reading {THREAD_SCHEDSTAT}: {e}")))?;
    parse_schedstat(&line).ok_or_else(|| {
        crate::Error::Other(format!("unparsable {THREAD_SCHEDSTAT}: {:?}", line.trim_end()))
    })
}

/// Configuration for worker
pub struct WorkerConfig {
    /// Target server address
    pub target: SocketAddr,
    /// Experiment duration
    pub duration: Duration,
    /// Number of connections per worker
    pub conn_count: usize,
    /// Maximum pending requests per connection
    pub max_pending_per_conn: usize,
    /// Longest wait for pending responses after the measurement window;
    /// requests still pending then count as timed out
    pub drain_timeout: Duration,
}

/// Default for [`WorkerConfig::drain_timeout`]
pub const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

/// Default for [`Worker::set_setup_timeout`]
pub const DEFAULT_SETUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Time to the next send that lets the stats do work ahead of recording
/// ([`StatsRecorder::prepare`]): making the next time bucket's map of
/// entries for 1000 connections takes up to 30 us in a release build
const PREPARE_SLACK_NS: u64 = 200_000;

/// How long a thread that finished preloading, or its warmup, waits in a
/// poll for the others to finish
const PRELOAD_BARRIER_POLL: Duration = Duration::from_millis(1);

/// How long a worker waiting at the start gate polls its transport before
/// re-checking whether every thread has finished opening connections
const START_BARRIER_POLL: Duration = Duration::from_millis(1);

/// How long after a worker that runs alone finished preloading its
/// measured run starts, so its schedules are anchored before their start
const ALONE_START_DELAY_NS: u64 = 1_000_000;

/// Longest wait in a poll of a worker whose run can be aborted (see
/// [`RunAbort`]): it stops this soon after another thread failed
pub const ABORT_POLL: Duration = Duration::from_millis(100);

/// Requests a parse failure's log names among those sent longest ago
const LOGGED_OLDEST: usize = 8;

/// Most bytes of protocols' large driven messages (an NVMe/TCP H2CData PDU,
/// ...) sent between two looks for due requests, headers aside: a request
/// that falls due while a thread sends many of them waits for this much
const DRIVEN_PIECE_BYTES: usize = 32 * 1024;

// A 64 KiB read can carry hundreds of replies. In archive 902a0784 #12,
// 7 of the 8 worst lag peaks aligned with 339–505 µs drive gaps. All work
// except empty polls (including TX) averaged 2.49 µs per completion. At
// that conservative proxy, 16 take ~40 µs of the 100 µs late threshold.
const REPLIES_BETWEEN_SENDS: usize = 16;

/// Where a worker that preloads (see [`Protocol::preload_pending`]) waits
/// until it may measure
enum PreloadBarrier {
    /// The worker runs alone: it measures shortly after its own preload is
    /// done
    Alone(Option<u64>),
    /// The worker's thread waits for the run's other threads
    Shared(PreloadTicket),
}

impl PreloadBarrier {
    fn arrive(&mut self) {
        match self {
            Self::Alone(start_ns) => {
                *start_ns = Some(timing::time_ns().saturating_add(ALONE_START_DELAY_NS));
            }
            Self::Shared(ticket) => ticket.arrive(),
        }
    }

    fn poll(&self) -> PreloadWait {
        match self {
            Self::Alone(start_ns) => start_ns.map_or(PreloadWait::Waiting, PreloadWait::Start),
            Self::Shared(ticket) => ticket.poll(),
        }
    }
}

/// The client NIC's receive drops through drain, including continuous warmup, of a thread
/// that reads them (see [`ConnectionGroup::nic_rx_drops`])
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NicRxDropsWindow {
    /// What the counters count over (`"DPDK port 0"`)
    pub scope: String,
    /// How far `rx_missed` rose in the window, or why it is not measured
    pub rx_missed: NicCount,
    /// The sysfs file `rx_missed` was read from, if one was used
    pub rx_missed_source: Option<String>,
    /// How far `rx_nombuf` rose in the window
    pub rx_nombuf: u64,
}

/// The window's receive drops, from the NIC readings at its start and end
/// (see [`ConnectionGroup::nic_rx_drops`])
///
/// - `Ok(None)` if the group's NIC counts none.
/// - An error if the whole reading is missing at an edge, a counter went
///   down (a reset, or a read that failed as zeros), or `rx_nombuf` rose.
/// - An `rx_missed` that rose is an error in a standalone run. A scan
///   reports the count with its load, whose verdict judges it.
/// - An `rx_missed` unmeasured at both edges is reported with its reason. So
///   is one read from the optional sysfs file at only one edge.
/// - A device `rx_missed` measured at only one edge is an error, as are two
///   counts from different sources.
fn nic_rx_drops_verdict(
    start: Option<(String, Option<NicRxDrops>)>,
    end: Option<(String, Option<NicRxDrops>)>,
    scanning: bool,
) -> std::result::Result<Option<NicRxDropsWindow>, String> {
    let unknown = "so the run cannot show that the instrument lost no received frames";
    let (scope, start, end) = match (start, end) {
        (None, None) => return Ok(None),
        (Some((scope, start)), Some((_, end))) => (scope, start, end),
        (Some((scope, _)), None) | (None, Some((scope, _))) => {
            return Err(format!(
                "the client NIC's receive drops on {scope} were read at only one edge of the \
                 NIC counter interval, {unknown}"
            ))
        }
    };
    let (start, end) = match (start, end) {
        (Some(start), Some(end)) => (start, end),
        (start, end) => {
            let edges = match (start, end) {
                (None, None) => "start and end",
                (None, _) => "start",
                _ => "end",
            };
            return Err(format!(
                "cannot read the client NIC's receive drops (rx_missed, rx_nombuf) on {scope} \
                 at the NIC counter interval's {edges}, {unknown}"
            ));
        }
    };
    let (start_source, end_source) = (start.rx_missed_source, end.rx_missed_source);
    // The rx_missed counts and their source, or why they are unmeasured
    let (missed, rx_missed_source) = match (start.rx_missed, end.rx_missed) {
        (NicCount::Measured(start), NicCount::Measured(end)) => {
            if start_source != end_source {
                return Err(format!(
                    "the client NIC's rx_missed on {scope} was read from {} at the start of the \
                     NIC counter interval and from {} at its end, {unknown}",
                    start_source.as_deref().unwrap_or("the device"),
                    end_source.as_deref().unwrap_or("the device")
                ));
            }
            (Ok((start, end)), start_source)
        }
        (NicCount::Unmeasured(reason), NicCount::Unmeasured(_)) => (Err(reason), None),
        (NicCount::Unmeasured(reason), NicCount::Measured(_))
        | (NicCount::Measured(_), NicCount::Unmeasured(reason))
            if start_source.is_some() || end_source.is_some() =>
        {
            (Err(reason), None)
        }
        (NicCount::Unmeasured(reason), NicCount::Measured(_))
        | (NicCount::Measured(_), NicCount::Unmeasured(reason)) => {
            return Err(format!(
                "the client NIC's rx_missed on {scope} was measured at only one edge of the \
                 NIC counter interval (the other: {reason}), {unknown}"
            ));
        }
    };
    if end.rx_nombuf < start.rx_nombuf || matches!(missed, Ok((start, end)) if end < start) {
        let missed = match &missed {
            Ok((start, end)) => format!("rx_missed {start} to {end}"),
            Err(_) => "rx_missed not measured".to_string(),
        };
        return Err(format!(
            "the client NIC's receive drop counters on {scope} went down during the \
             NIC counter interval ({missed}, rx_nombuf {} to {}): a read failed or they were \
             reset, {unknown}",
            start.rx_nombuf, end.rx_nombuf
        ));
    }
    let rx_nombuf = end.rx_nombuf - start.rx_nombuf;
    let rx_missed = match missed {
        Ok((start, end)) => NicCount::Measured(end - start),
        Err(reason) => NicCount::Unmeasured(reason),
    };
    match rx_missed {
        NicCount::Measured(missed) if rx_nombuf > 0 || (missed > 0 && !scanning) => Err(format!(
            "client NIC dropped {missed} received frames (rx_missed) and found no receive buffer \
             {rx_nombuf} times (rx_nombuf) during the NIC counter interval on {scope}: the \
             instrument, not the server, lost them"
        )),
        NicCount::Unmeasured(_) if rx_nombuf > 0 => Err(format!(
            "client NIC found no receive buffer {rx_nombuf} times (rx_nombuf) during the \
             NIC counter interval on {scope}, whose rx_missed is not measured: the instrument, \
             not the server, lost frames"
        )),
        rx_missed => Ok(Some(NicRxDropsWindow {
            scope,
            rx_missed,
            rx_missed_source,
            rx_nombuf,
        })),
    }
}

/// Outcome of initiating a reconnect on a picked connection
enum ReconnectStep {
    /// Connected immediately; send the request right away with this connect start timestamp
    Immediate(xylem_transport::Timestamp),
    /// Non-blocking handshake in progress; wait for `poll()` + `finish_reconnect`
    InProgress,
    /// Connect failed and the connection was closed cleanly
    Closed,
}

/// Keep the request kind with the pick. An accepted one-way write can
/// still have earlier two-way requests awaiting replies on the same socket.
struct DeferredPick {
    pick: Pick,
    one_way: bool,
}

/// Per-worker-thread open-loop send-lag diagnostics over the measurement window
#[derive(Default)]
struct ThreadSendLagTracker {
    /// Monotonic start of the measurement window (`timing::time_ns()`)
    measure_start_ns: u64,
    /// Validated `(actual_start_us, anchor_mono_ns)` wall-clock anchor for
    /// converting monotonic timestamps inside the measurement window to Unix µs
    wall_anchor: Option<(u64, u64)>,
    /// Number of open-loop measured sends observed on this thread
    count: u64,
    /// Maximum send lag observed on this thread, in nanoseconds
    max_ns: u64,
    /// Monotonic timestamp (`timing::time_ns()`) when `max_ns` occurred
    max_at_ns: Option<u64>,
    /// Count of late sends (`lag > LATE_SEND_THRESHOLD`) in each 1-second
    /// bucket from `measure_start_ns`
    late_sends_per_sec: Vec<u64>,
    unblocked_late: UnblockedLateSends,
    /// Number of 1-second buckets covering the measurement window
    measure_window_secs: usize,
}

impl ThreadSendLagTracker {
    fn start(&mut self, measure_start_ns: u64, duration: Option<Duration>) {
        self.measure_start_ns = measure_start_ns;
        self.wall_anchor = None;
        self.count = 0;
        self.max_ns = 0;
        self.max_at_ns = None;
        self.measure_window_secs = 0;
        self.late_sends_per_sec.clear();
        self.unblocked_late = UnblockedLateSends::default();
        if let Some(duration) = duration {
            let initial_secs = (duration.as_nanos().saturating_add(999_999_999) / 1_000_000_000)
                .min(86_400) as usize;
            self.late_sends_per_sec.resize(initial_secs, 0);
        }
    }

    fn set_wall_anchor(&mut self, wall_anchor_raw: Option<(u64, u64)>, actual_end_us: Option<u64>) {
        self.wall_anchor = match (wall_anchor_raw, actual_end_us) {
            (Some((start_us, anchor_ns)), Some(end_us))
                if start_us <= end_us && end_us <= MAX_SAFE_INTEGER =>
            {
                Some((start_us, anchor_ns))
            }
            _ => None,
        };
    }

    fn set_measure_window_end(&mut self, actual_end_ns: u64) {
        self.measure_window_secs = ((actual_end_ns.saturating_sub(self.measure_start_ns))
            .saturating_add(999_999_999)
            / 1_000_000_000)
            .max(1) as usize;
    }

    /// Returns true only when this send increments `pdu_wait_upper_estimate`.
    #[inline]
    fn record(
        &mut self,
        lag: Option<Duration>,
        sent_ns: Option<u64>,
        write_blocked: bool,
        last_pdu_release_ns: u64,
    ) -> bool {
        let Some(lag) = lag else {
            return false;
        };
        let lag_ns = lag.as_nanos().min(u64::MAX as u128) as u64;
        if self.count == 0 || lag_ns > self.max_ns {
            self.max_ns = lag_ns;
            self.max_at_ns = sent_ns;
        }
        self.count += 1;
        if lag > LATE_SEND_THRESHOLD {
            let sent_ns = sent_ns.expect("send lag requires a send timestamp");
            let sec = sent_ns.saturating_sub(self.measure_start_ns) / 1_000_000_000;
            let sec = sec as usize;
            if sec >= self.late_sends_per_sec.len() {
                self.late_sends_per_sec.resize(sec + 1, 0);
            }
            self.late_sends_per_sec[sec] += 1;
            if !write_blocked {
                let counts = &mut self.unblocked_late;
                let intended_ns = sent_ns - lag_ns;
                if last_pdu_release_ns <= intended_ns || last_pdu_release_ns > sent_ns {
                    counts.no_pdu_overlap += 1;
                } else if sent_ns - last_pdu_release_ns <= LATE_SEND_THRESHOLD.as_nanos() as u64 {
                    counts.pdu_wait_upper_estimate += 1;
                    return true;
                } else {
                    counts.late_after_pdu_release += 1;
                }
            }
        }
        false
    }

    fn summary(&self) -> Option<crate::stats::WorkerSendLagSummary> {
        if self.count == 0 {
            return None;
        }
        let max_at_unix_us = self.max_at_ns.and_then(|ns| project_unix_us(self.wall_anchor?, ns));
        let mut late_sends_per_sec = self.late_sends_per_sec.clone();
        if late_sends_per_sec.len() < self.measure_window_secs {
            late_sends_per_sec.resize(self.measure_window_secs, 0);
        } else {
            while late_sends_per_sec.len() > self.measure_window_secs
                && late_sends_per_sec.last() == Some(&0)
            {
                late_sends_per_sec.pop();
            }
        }
        Some(crate::stats::WorkerSendLagSummary {
            max: Duration::from_nanos(self.max_ns),
            max_at_unix_us,
            late_sends_per_sec,
            unblocked_late: self.unblocked_late,
        })
    }
}

/// Worker with connection pooling and request pipelining
///
/// Uses `ConnectionGroup` internally for efficient I/O multiplexing.
///
/// The worker is generic over the stats collector type `S` which must implement
/// `StatsRecorder`. The default, `TupleStatsCollector`, aggregates by
/// (time_bucket, group_id, connection_id).
pub struct Worker<G: ConnectionGroup, P: Protocol, S: StatsRecorder = TupleStatsCollector> {
    pool: ConnectionPool<G, P::RequestId>,
    /// All policies ignore scheduling timestamps and there is no group dispatcher.
    closed_loop: bool,
    /// All groups in the run share one open-loop schedule through warmup.
    continuous_load: bool,
    /// Connections still setting up or finishing a write at the measurement boundary.
    awaiting_steady: u64,
    /// Map of traffic group ID to protocol instance
    protocols: crate::slots::Slots<P>,
    /// Storage from the last frame copied into a connection's send queue.
    request_storage: Vec<u8>,
    stats: S,
    config: WorkerConfig,
    /// Optional request dumper for recording all requests
    request_dumper: Option<Arc<RequestDumper>>,
    /// Thread ID for request dumping
    thread_id: usize,
    /// The connections whose peer ended them after setup, by traffic group
    lost: BTreeMap<usize, LostConnections>,
    /// Where and why this worker failed, once it did at a connection
    failure: Option<WorkerFailure>,
    /// Coarse maintenance deadline for stale TX timestamp correlation entries.
    next_tx_cleanup_ns: u64,
    /// Reused buffer for the connection IDs each poll reports ready.
    ready_ids: Vec<usize>,
    /// Reused buffer the protocols drain their driven sends and wakeups into
    outbox: Outbox,
    /// Completions of the last successful read, reused for the next connection.
    responses: ReadBatch<P::RequestId>,
    /// Reused buffer for the requests the transport took
    sent: Vec<SentRequest>,
    /// Picks whose availability depends on a write or its retirement.
    deferred_picks: Vec<DeferredPick>,
    /// One-way completions awaiting the outcome of the write pass.
    completed_one_way: Vec<usize>,
    /// Reused buffer for the samples of responses that waited for their TX
    /// timestamps
    deferred: Vec<DeferredSample>,
    /// When the measurement window opened (a `timing::time_ns` value), with
    /// the connections' byte counts at its start
    window_opened_ns: Option<u64>,
    /// When the measurement window closed (a `timing::time_ns` value), just
    /// before [`StatsRecorder::end_measurement`]: responses received from
    /// then on were drained
    window_closed_ns: Option<u64>,
    /// Cumulative ntcp counters bracketing this worker's load loop.
    ntcp_window: Option<(NtcpCounters, NtcpCounters)>,
    /// An RDMA group's settings, and its writes over this worker's load loop
    rdma_window: Option<RdmaCounters>,
    /// This thread's run and run-queue wait over its load loop; Linux only
    window_schedstat: Option<ThreadSchedstat>,
    /// The NIC port's TX counter read before the window opened (see
    /// [`Self::read_nic_tx_start`]), until the read after the drain pairs it
    nic_tx_start: Option<(u16, Option<u64>)>,
    /// The NIC's receive drops read with its TX counter before the window
    /// opened, until the read after the drain checks them (see
    /// [`Self::read_nic_rx_drops_end`])
    nic_rx_start: Option<(String, Option<NicRxDrops>)>,
    /// Whether this thread warned that its NIC does not measure `rx_missed`
    /// (see [`Self::read_nic_rx_drops_start`])
    nic_rx_unmeasured_warned: bool,
    /// The NIC's receive drops over the window, from [`nic_rx_drops_verdict`]
    nic_rx_window: Option<NicRxDropsWindow>,
    /// The error from [`nic_rx_drops_verdict`], returned once the
    /// connections closed
    nic_rx_failure: Option<crate::Error>,
    /// How long after the last I/O polls do not wait, in nanoseconds; `None`
    /// (the default) lets every poll wait (see [`Self::set_busy_poll`])
    busy_poll_ns: Option<u64>,
    /// When the worker last sent or a poll reported a ready connection (a
    /// `timing::time_ns` value)
    last_io_ns: u64,
    /// See [`Self::set_setup_timeout`]
    setup_timeout: Duration,
    /// `(deadline_ns, connection_id)` of the connections in setup at the
    /// start of the run, in deadline order. Entries of connections whose
    /// setup finished are pruned once their deadline passes.
    setup_deadlines: VecDeque<(u64, usize)>,
    /// Optional time-based warm-up before the measurement window starts
    warmup: Duration,
    /// Successful timed warmup replies less setup requests issued. Incomplete
    /// or failed setup can only reduce this reservation hint.
    warmup_responses: i64,
    /// Successful replies accounted for outside the measured requests, by group.
    verification_baseline: BTreeMap<usize, u64>,
    warmup_preparation: Option<PreloadTicket>,
    /// This worker's part in the load's drain, until it settled; `None` if
    /// it runs without a start gate (see [`Self::finish_drain`])
    draining: Option<DrainTicket>,
    /// Whether this pass precedes measurement, including waits at the gate.
    in_warmup: bool,
    /// Optional quiescent hold after the last response is drained, before closing
    idle_hold: Duration,
    /// Optional barrier synchronizing all worker threads entering `idle_hold`
    idle_hold_barrier: Option<Arc<IdleHoldBarrier>>,
    /// Optional hook invoked when all worker threads enter and leave the timed
    /// measurement window
    measurement_hook: Option<Arc<MeasurementHook>>,
    /// True when no fixed duration bounds the measurement loop (stops once
    /// every protocol reports `is_done()` and all writes/responses are drained)
    unbounded_duration: bool,
    /// Per-thread open-loop send-lag tracker over the measurement window
    send_lag: ThreadSendLagTracker,
    /// Open-loop arrivals that found no connection with a free pipeline slot
    /// when due; 0 for closed-loop
    cap_blocked_sends: u64,
    /// Measured requests that hit transport write backpressure (`WouldBlock` or
    /// a partial write leaving bytes waiting for `Writable`)
    write_blocked_sends: u64,
    /// Highest `pending_count()` observed on any connection of this thread
    /// during the measurement window
    max_pending_depth: usize,
    /// The run's stop signal, set once another thread failed; see
    /// [`Self::run_with_start`]
    run_abort: Option<RunAbort>,
    deadline: Arc<AtomicU64>,
    /// Leave the pool open until the controller ends the scan.
    pub scanning: bool,
    pub drain_exhausted: bool,
    pub warmup_start_unix_us: Option<u64>,
    pub drain_end_unix_us: Option<u64>,
    publish: Option<Publish>,
    live: Option<ScanBucket>,
    next_bucket: u64,
    /// End of the current live scan bucket or, without a publisher, the measurement window.
    scan_end_ns: u64,
    backlog_width: Option<u64>,
}

impl<G: ConnectionGroup, P: Protocol, S: StatsRecorder> Worker<G, P, S> {
    /// Create a new pipelined worker with per-connection policies
    pub fn new<F: TransportFactory<Group = G>>(
        factory: &F,
        protocol: P,
        stats: S,
        config: WorkerConfig,
        policy_scheduler: Box<dyn crate::scheduler::PolicyScheduler>,
    ) -> Result<Self> {
        let mut protocols = HashMap::new();
        protocols.insert(0, protocol);
        // Default group_id 0 for legacy single-pool workers
        let groups = vec![(
            0,
            config.target,
            config.conn_count,
            config.max_pending_per_conn,
            policy_scheduler,
        )];
        let roles = connection_roles(&protocols, groups.iter().map(|g| (g.0, g.2)));
        let pool = ConnectionPool::new_multi_group_with_roles(factory, groups, &roles)?;

        Ok(Self::from_pool(pool, protocols, stats, config))
    }

    /// Create a new pipelined worker with closed-loop policy (max throughput)
    pub fn with_closed_loop<F: TransportFactory<Group = G>>(
        factory: &F,
        protocol: P,
        stats: S,
        config: WorkerConfig,
    ) -> Result<Self> {
        let policy_scheduler = Box::new(crate::scheduler::UniformPolicyScheduler::closed_loop());
        Self::new(factory, protocol, stats, config, policy_scheduler)
    }

    /// Create a new pipelined worker with multiple traffic groups
    pub fn new_multi_group<F: TransportFactory<Group = G>>(
        factory: &F,
        protocols: HashMap<usize, P>,
        stats: S,
        config: WorkerConfig,
        groups: Vec<(usize, usize, usize, Box<dyn crate::scheduler::PolicyScheduler>)>,
    ) -> Result<Self> {
        let target = config.target;
        let groups = groups
            .into_iter()
            .map(|(group_id, count, max_pending, scheduler)| {
                (group_id, target, count, max_pending, scheduler)
            })
            .collect();
        Self::new_multi_group_with_targets(factory, protocols, stats, config, groups)
    }

    /// Create a new pipelined worker with multiple traffic groups, each with its own target
    pub fn new_multi_group_with_targets<F: TransportFactory<Group = G>>(
        factory: &F,
        protocols: HashMap<usize, P>,
        stats: S,
        config: WorkerConfig,
        groups: Vec<TrafficGroupConfig>,
    ) -> Result<Self> {
        let roles = connection_roles(&protocols, groups.iter().map(|g| (g.0, g.2)));
        let pool = ConnectionPool::new_multi_group_with_roles(factory, groups, &roles)?;

        Ok(Self::from_pool(pool, protocols, stats, config))
    }

    /// Create a worker around an already built connection pool, telling each
    /// group's protocol the connections it got, and `stats` each group's
    /// operations
    fn from_pool(
        mut pool: ConnectionPool<G, P::RequestId>,
        protocols: HashMap<usize, P>,
        mut stats: S,
        config: WorkerConfig,
    ) -> Self {
        let mut bound = crate::slots::Slots::with_capacity(protocols.len());
        let protocols: FastHashMap<usize, P> = protocols.into_iter().collect();
        for (group_id, mut protocol) in protocols {
            stats.register_operations(group_id, protocol.operations());
            let ids = pool.group_connection_ids(group_id);
            protocol.bind_connections(&ids);
            for id in ids {
                pool.get_state_mut(id).unwrap().protocol_slot = bound.len();
            }
            bound.insert(group_id, protocol);
        }
        let closed_loop = pool.is_closed_loop();
        Self {
            closed_loop,
            continuous_load: !closed_loop && bound.len() == 1,
            awaiting_steady: 0,
            deferred_picks: Vec::with_capacity(pool.connection_count()),
            pool,
            protocols: bound,
            request_storage: Vec::new(),
            stats,
            config,
            request_dumper: None,
            thread_id: 0,
            lost: BTreeMap::new(),
            failure: None,
            next_tx_cleanup_ns: timing::time_ns().saturating_add(1_000_000_000),
            ready_ids: Vec::new(),
            outbox: Outbox::default(),
            responses: ReadBatch::new(),
            sent: Vec::new(),
            completed_one_way: Vec::new(),
            deferred: Vec::new(),
            window_opened_ns: None,
            window_closed_ns: None,
            ntcp_window: None,
            rdma_window: None,
            window_schedstat: None,
            nic_tx_start: None,
            nic_rx_start: None,
            nic_rx_unmeasured_warned: false,
            nic_rx_window: None,
            nic_rx_failure: None,
            busy_poll_ns: None,
            last_io_ns: 0,
            setup_timeout: DEFAULT_SETUP_TIMEOUT,
            setup_deadlines: VecDeque::new(),
            warmup: Duration::ZERO,
            warmup_responses: 0,
            verification_baseline: BTreeMap::new(),
            warmup_preparation: None,
            draining: None,
            in_warmup: false,
            idle_hold: Duration::ZERO,
            idle_hold_barrier: None,
            measurement_hook: None,
            unbounded_duration: false,
            send_lag: ThreadSendLagTracker::default(),
            cap_blocked_sends: 0,
            write_blocked_sends: 0,
            max_pending_depth: 0,
            run_abort: None,
            deadline: Arc::default(),
            scanning: false,
            drain_exhausted: false,
            warmup_start_unix_us: None,
            drain_end_unix_us: None,
            publish: None,
            live: None,
            next_bucket: u64::MAX,
            scan_end_ns: u64::MAX,
            backlog_width: None,
        }
    }

    /// Get mapping of connection ID to target address
    pub fn connection_targets(&self) -> Vec<(usize, SocketAddr)> {
        self.pool.connection_targets()
    }

    /// See [`ConnectionPool::connection_reports`]; each connection's window
    /// bytes are those of [`Self::run_at`]'s load loop
    pub fn connection_reports(&self) -> Vec<ConnectionReport> {
        self.pool.connection_reports()
    }

    /// Set the request timeout of traffic group `group_id`; see
    /// [`ConnectionPool::set_request_timeout`]
    ///
    /// A request that times out frees its pipeline slot and counts in
    /// `timed_out` without a latency; a response that still arrives counts in
    /// `late_responses` and is dropped. The timeout runs from the send, so it
    /// excludes an open-loop request's send lag.
    pub fn set_request_timeout(&mut self, group_id: usize, timeout: Option<Duration>) {
        self.pool.set_request_timeout(group_id, timeout);
    }

    /// Set what error replies on traffic group `group_id` do; see
    /// [`ConnectionPool::set_on_error`]
    ///
    /// Counted error replies (the default) complete their request: they
    /// count in `completed` and `errors`, by kind, and their latency is
    /// recorded apart from the latency of successful responses. With
    /// [`OnError::Abort`], the run fails at the first one, warmup included.
    pub fn set_on_error(&mut self, group_id: usize, on_error: OnError) {
        self.pool.set_on_error(group_id, on_error);
    }

    /// Set the maximum requests per connection for traffic group `group_id`
    /// before closing and reconnecting (`None` keeps connections persistent)
    pub fn set_max_requests_per_connection(&mut self, group_id: usize, limit: Option<u64>) {
        self.pool.set_max_requests_per_connection(group_id, limit);
    }

    /// Set the timeout for non-blocking reconnect handshakes
    pub fn set_connect_timeout(&mut self, timeout: Duration) {
        self.pool.set_connect_timeout(timeout);
    }

    /// Fail the run when a connection's setup (see [`Protocol::setup_pending`])
    /// has not finished `timeout` after the pool started to open the
    /// connection; [`DEFAULT_SETUP_TIMEOUT`] by default
    ///
    /// The timeout includes the connect and the wait for the run's start,
    /// before which no setup request goes out. It also fails the run when
    /// the worker, preloading (see [`Protocol::preload_pending`]), receives
    /// nothing for `timeout`: preload takes as long as there is data to
    /// load, but no reply should take that long.
    pub fn set_setup_timeout(&mut self, timeout: Duration) {
        self.setup_timeout = timeout;
    }

    /// Let the latency sample of a response that came before its request's
    /// kernel TX timestamp wait up to `timeout` for the stamp, counted from
    /// the receive; see [`ConnectionPool::set_tx_timestamp_timeout`]
    ///
    /// The request completes at once: its pipeline slot is freed and the
    /// traffic policy gets the latency measured so far, in cycles. Only its
    /// sample waits, and counts once recorded where a sample recorded at
    /// the receive would. A sample whose stamp did not arrive in time, or by
    /// the end of the drain, is measured in cycles and counts in
    /// `kernel_split_missing.tx`.
    pub fn set_tx_timestamp_timeout(&mut self, timeout: Duration) {
        self.pool.set_tx_timestamp_timeout(timeout);
    }

    /// Busy-poll for up to `budget` after the last I/O; `None` (the default)
    /// turns busy polling off
    ///
    /// For `budget` after the worker last sent or a poll reported a ready
    /// connection, from the start of the run on, the worker polls the
    /// transport with a zero timeout instead of waiting in it, so it sees a
    /// response without a wakeup; then its polls wait as without busy
    /// polling, until the next send or event. The thread's core stays busy
    /// while it spins. Deadlines are kept as without busy polling, since
    /// every loop pass checks them, and timestamps are taken where they are
    /// without it.
    pub fn set_busy_poll(&mut self, budget: Option<Duration>) {
        self.busy_poll_ns = budget.map(|budget| budget.as_nanos().min(u64::MAX as u128) as u64);
    }

    /// Set time-based warmup before measurement starts (default `0s`).
    /// Continuous loads share one generator and schedule across both phases.
    pub fn set_warmup(&mut self, warmup: Duration) {
        self.warmup = warmup;
    }

    /// Use the run-wide decision when groups are split across workers.
    pub fn set_continuous_load(&mut self, continuous: bool) {
        self.continuous_load = continuous;
    }

    fn continuous_load(&self) -> bool {
        self.continuous_load && !self.unbounded_duration
    }

    /// Synchronize the shared start before continuous traffic or after legacy warmup.
    pub fn set_warmup_preparation(&mut self, ticket: Option<PreloadTicket>) {
        self.warmup_preparation = ticket;
    }

    /// Set quiescent hold duration after draining responses and before closing
    /// connections (default `0s`). When `barrier` is provided, all worker
    /// threads wait on it before starting the hold timer; if any peer aborts
    /// the barrier (e.g., on error), waiting workers skip the hold and close
    /// immediately.
    pub fn set_idle_hold(&mut self, idle_hold: Duration, barrier: Option<Arc<IdleHoldBarrier>>) {
        self.idle_hold = idle_hold;
        self.idle_hold_barrier = barrier;
    }

    /// Set a hook invoked once all worker threads enter the timed measurement
    /// window (after preload and warm-up) and once all leave it (before
    /// draining responses, `idle_hold`, and closing connections).
    pub fn set_measurement_hook(&mut self, hook: Option<Arc<MeasurementHook>>) {
        self.measurement_hook = hook;
    }

    /// Disable the fixed experiment duration timer (for byte-limited runs that
    /// terminate once every protocol reports [`Protocol::is_done`]).
    pub fn set_unbounded_duration(&mut self, unbounded: bool) {
        self.unbounded_duration = unbounded;
    }

    /// `timeout`, or no wait while busy polling at `now_ns`
    fn busy_poll_timeout(&self, timeout: Duration, now_ns: u64) -> Duration {
        match self.busy_poll_ns {
            Some(budget) if now_ns.saturating_sub(self.last_io_ns) < budget => Duration::ZERO,
            _ => timeout,
        }
    }

    /// Set the thread ID for this worker (used in diagnostic logs and request dumps)
    pub fn set_thread_id(&mut self, thread_id: usize) {
        self.thread_id = thread_id;
    }

    /// Set the request dumper for recording all requests
    ///
    /// # Arguments
    /// * `dumper` - The request dumper instance (shared across threads)
    /// * `thread_id` - The thread ID for this worker (used in dump records)
    pub fn set_request_dumper(&mut self, dumper: Arc<RequestDumper>, thread_id: usize) {
        self.request_dumper = Some(dumper);
        self.thread_id = thread_id;
    }

    /// Record a request to the dump file (helper to reduce nesting)
    fn record_request(
        &self,
        dumper: &RequestDumper,
        group_id: usize,
        conn_id: usize,
        data: &[u8],
        req_id_str: &str,
    ) {
        if let Err(e) = dumper.record(self.thread_id, group_id, conn_id, data, req_id_str) {
            tracing::warn!("Failed to record request to dump: {}", e);
        }
    }

    /// Run the pipelined measurement loop from now; see [`Self::run_at`]
    pub fn run(&mut self) -> Result<()> {
        self.run_at(timing::time_ns())
    }

    /// Run from `start_ns` (a `timing::time_ns` value), preloading first if needed.
    /// Continuous open-loop traffic starts after setup and preload. All threads
    /// anchor their schedules at the shared traffic start and their measurement
    /// buckets one warmup duration later. A standalone NIC read takes time from
    /// the supplied start delay. [`Self::run_with_start`] reads before setting it.
    pub fn run_at(&mut self, start_ns: u64) -> Result<()> {
        let preload = self.has_preload().then_some(PreloadBarrier::Alone(None));
        if self.warmup_preparation.is_none() {
            self.warmup_preparation = self
                .start_hook()
                .and_then(|hook| hook.standalone.clone())
                .map(|gate| PreloadTicket { gate, arrived: false });
        }
        if (self.continuous_load() || self.warmup.is_zero())
            && preload.is_none()
            && self.warmup_preparation.is_none()
        {
            self.read_nic_tx_start();
            self.read_nic_rx_drops_start();
        }
        self.run_at_with_clock(start_ns, preload, unix_time_us)
    }

    /// Wait at the start gate with the run's other threads, then run from
    /// the start time they share; see [`Self::run_at`]
    ///
    /// If a connection of any thread has preload work (see
    /// [`Protocol::preload_pending`]), every thread preloads from the shared
    /// start on, and the measured run starts at one time shortly after the
    /// last thread finished: its schedules, its time buckets and
    /// `experiment.duration` count from there. If another thread fails
    /// first, this one returns without measuring, and the run's error is
    /// the other thread's.
    ///
    /// Once another thread failed (see [`StartTicket::run_abort`]), this one
    /// stops within a pass of its loops, wherever it is in the run, closes
    /// its connections and returns `Ok`. If this one fails, it stops the
    /// others, then logs its transport's counters (see
    /// [`ConnectionGroup::log_counters`]), which closing its connections
    /// would have, before it returns its error.
    pub fn run_with_start(&mut self, start: StartTicket) -> Result<()> {
        self.deadline = start.deadline();
        let abort = start.run_abort();
        self.run_abort = Some(abort.clone());
        let result = self.run_from_gate(start);
        if result.is_err() {
            abort.set();
            self.pool.log_counters();
        }
        // Still held if the run ended early. Released after the abort, so a
        // port's owner stops instead of reading the end of a failed load.
        self.draining = None;
        result
    }

    fn run_from_gate(&mut self, start: StartTicket) -> Result<()> {
        let preload = self.has_preload();
        // Register before arrival. Every worker, including one without warmup,
        // learns whether it needs to rendezvous once the gate opens.
        let required =
            self.continuous_load() || !self.warmup.is_zero() || self.start_hook().is_some();
        let window =
            self.warmup_preparation.take().unwrap_or_else(|| start.window_ticket(required));
        self.draining = Some(start.drain_ticket());
        if !required && !preload {
            self.read_nic_tx_start();
            self.read_nic_rx_drops_start();
        }
        let mut wait = start.arrive_for_run(preload);
        let (start_ns, preload) = loop {
            if let Some(ready) = wait.poll() {
                break ready;
            }
            if self.aborted() {
                return self.stop_for_abort();
            }
            self.pool.poll(START_BARRIER_POLL, &mut self.ready_ids)?;
        };
        if required || window.gate.lock().window_required {
            self.warmup_preparation = Some(window);
        }
        self.run_at_with_clock(start_ns, preload.map(PreloadBarrier::Shared), unix_time_us)
    }

    // A supplied wall clock lets tests exercise unusable samples at loop exit.
    fn run_at_with_clock(
        &mut self,
        start_ns: u64,
        preload: Option<PreloadBarrier>,
        mut wall_clock_us: impl FnMut() -> Option<u64>,
    ) -> Result<()> {
        let idle_hold_guard = (!self.scanning && !self.idle_hold.is_zero())
            .then(|| self.idle_hold_barrier.as_ref().map(IdleHoldBarrier::guard))
            .flatten();
        self.window_closed_ns = None;
        let window = self.warmup_preparation.take();
        let continuous = self.continuous_load();
        let legacy_warmup = !continuous && !self.warmup.is_zero();
        let defer_schedule = continuous
            || (self.warmup.is_zero() && (window.is_some() || self.start_hook().is_some()));
        self.pool.set_preloading(preload.is_some());
        if preload.is_some() || !defer_schedule {
            self.anchor_schedules(start_ns);
        }
        self.arm_setup_deadlines();
        if !continuous || preload.is_some() {
            wait_until(start_ns);
            self.last_io_ns = start_ns;
        }
        let start_ns = match preload {
            None => start_ns,
            Some(barrier) => {
                let preloaded = self.preload(barrier, window.is_none() && !legacy_warmup);
                self.pool.set_preloading(false);
                let Some(measure_ns) = preloaded? else {
                    // Another thread failed; its error is the run's
                    self.pool.close_all()?;
                    return Ok(());
                };
                if !defer_schedule {
                    self.anchor_schedules(measure_ns);
                }
                if !continuous {
                    wait_until(measure_ns);
                    self.last_io_ns = measure_ns;
                }
                measure_ns
            }
        };
        if self.scanning && !continuous {
            self.warmup_start_unix_us = wall_clock_us();
        }
        let warmup_ns = self.warmup.as_nanos().min(u64::MAX as u128) as u64;
        if legacy_warmup {
            let warmup_end_ns = start_ns.saturating_add(warmup_ns);
            self.warmup_responses = 0;
            self.in_warmup = true;
            let warmup_result = loop {
                let now_ns = timing::time_ns();
                if now_ns >= warmup_end_ns || self.aborted() {
                    break Ok(());
                }
                if self.unbounded_duration && self.all_connections_closed() {
                    break Err(crate::Error::Connection(
                        "All connections closed during warm-up".to_string(),
                    ));
                }
                match self.send_requests_before(now_ns, warmup_end_ns) {
                    Ok(0) => {}
                    Ok(_) => self.last_io_ns = now_ns,
                    Err(error) => break Err(error),
                }
                let now_ns = timing::time_ns();
                let poll_timeout = self.poll_timeout(now_ns, warmup_end_ns);
                if let Err(error) = self.process_responses(poll_timeout) {
                    break Err(error);
                }
                if !self.ready_ids.is_empty() {
                    self.last_io_ns = now_ns;
                }
                let now_ns = timing::time_ns();
                if let Err(error) = self.expire_requests(now_ns) {
                    break Err(error);
                }
                if let Err(error) = self.check_setup_deadlines(now_ns) {
                    break Err(error);
                }
            };
            self.in_warmup = false;
            warmup_result?;
            if self.aborted() {
                return self.stop_for_abort();
            }
        }
        let start_ns = if let Some(ticket) = window {
            ticket.finish_warmup();
            if legacy_warmup {
                let elapsed = Duration::from_nanos(timing::time_ns().saturating_sub(start_ns));
                self.stats.prepare_after_warmup(
                    self.warmup_responses.max(0) as u64,
                    elapsed,
                    self.config.duration,
                );
            }
            let Some(ns) = self.wait_for_window(ticket)? else {
                return self.stop_for_abort();
            };
            ns
        } else if continuous {
            start_ns
        } else {
            // A standalone run keeps its supplied schedule unless a NIC read
            // or start callback can delay the window.
            if warmup_ns > 0 {
                self.read_nic_tx_start();
                self.read_nic_rx_drops_start();
            }
            if let Some(hook) = self.start_hook() {
                hook.notify_start()?;
                timing::time_ns()
            } else if warmup_ns > 0 && (self.nic_tx_start.is_some() || self.nic_rx_start.is_some())
            {
                timing::time_ns()
            } else {
                start_ns.saturating_add(warmup_ns)
            }
        };

        if legacy_warmup && !self.closed_loop {
            self.pool.finish_warmup(start_ns);
        } else if defer_schedule {
            self.anchor_schedules(start_ns);
            self.last_io_ns = start_ns;
        }
        let measure_start_ns = if continuous {
            let boundary = start_ns.saturating_add(warmup_ns);
            self.pool.set_measurement_start(boundary);
            boundary
        } else {
            start_ns
        };
        for protocol in self.protocols.values_mut() {
            protocol.on_measurement_start();
        }
        // Successful warmup replies after this snapshot also advance the baseline.
        self.verification_baseline = self
            .protocols
            .iter()
            .filter_map(|(&id, p)| {
                Some((id, p.verification_report()?.verified + p.verification_exempt()))
            })
            .collect();
        self.reschedule_all_connections();
        self.bind_steady();

        if continuous {
            self.stats.start_open_loop_measurement(measure_start_ns);
        } else {
            self.stats.start_measurement(measure_start_ns);
        }
        if let Some(width) = self.backlog_width {
            self.next_bucket = measure_start_ns.saturating_add(width);
        }

        self.send_lag
            .start(measure_start_ns, (!self.unbounded_duration).then_some(self.config.duration));
        self.cap_blocked_sends = 0;
        self.write_blocked_sends = 0;
        self.max_pending_depth = 0;

        if self.publish.is_some() {
            self.scan_end_ns = measure_start_ns;
            self.advance_scan(measure_start_ns)?;
        } else if !self.unbounded_duration {
            let duration_ns = self.config.duration.as_nanos().min(u64::MAX as u128) as u64;
            self.scan_end_ns = measure_start_ns.saturating_add(duration_ns);
        }

        if continuous {
            wait_until(start_ns);
            if self.scanning {
                self.warmup_start_unix_us = wall_clock_us();
            }
            self.in_warmup = warmup_ns > 0;
        }
        let mut baseline = None;
        let mut stopped_early = false;
        // Logs the window on every way out, before this thread's error or abort
        let gaps_log = drive_gaps::LogOnDrop(self.thread_id);
        let loop_result = loop {
            let mut now_ns = timing::time_ns();
            if self.aborted() {
                break Ok(());
            }
            // Observe the boundary on the worker without stopping the schedule.
            if baseline.is_none() && now_ns >= measure_start_ns {
                self.open_measurement(now_ns)?;
                self.in_warmup = false;
                self.pool.open_ntcp_window(measure_start_ns);
                let ntcp = self.pool.ntcp_counters();
                let rdma = self.pool.rdma_counters();
                let t0 = timing::time_ns();
                let actual_start_us = wall_clock_us();
                let t1 = timing::time_ns();
                baseline = Some((ntcp, rdma, t0, actual_start_us, t1));
                #[cfg(target_os = "linux")]
                {
                    self.window_schedstat = Some(read_thread_schedstat()?);
                }
                now_ns = timing::time_ns();
            }
            if let Err(error) = self.advance_buckets(now_ns) {
                break Err(error);
            }
            if now_ns >= self.scan_end_ns {
                break Ok(());
            }
            if baseline.is_some() && self.all_protocols_done() {
                stopped_early = true;
                break Ok(());
            }
            if self.unbounded_duration && self.all_connections_closed() {
                break Err(crate::Error::Connection(
                    "All connections closed before work completed".to_string(),
                ));
            }

            let end_ns = self.scan_end_ns.min(self.next_bucket);
            let send_start_ns = timing::time_ns();
            match self.send_requests_before(now_ns, end_ns) {
                Ok(0) => {}
                Ok(_) => self.last_io_ns = now_ns,
                Err(error) => break Err(error),
            }

            if baseline.is_some() && self.all_protocols_done() {
                stopped_early = true;
                break Ok(());
            }

            // RECEIVE PHASE: Poll all connections for responses (single syscall)
            // Derive sleep duration from the ready heap (when next connection will be ready)
            let now_ns = timing::time_ns();
            drive_gaps::send(send_start_ns, now_ns.saturating_sub(send_start_ns));

            // Wake for local counter reads even when no arrival is due at B.
            let wake_ns = if baseline.is_none() {
                measure_start_ns
            } else {
                end_ns
            };
            let poll_timeout = self.poll_timeout(now_ns, wake_ns);
            if let Err(error) = self.poll_responses(poll_timeout, !self.closed_loop) {
                break Err(error);
            }
            if !self.ready_ids.is_empty() {
                self.last_io_ns = now_ns;
            }
            if baseline.is_some() && self.all_protocols_done() {
                stopped_early = true;
                break Ok(());
            }
            let now_ns = timing::time_ns();
            if let Err(error) = self.expire_requests(now_ns) {
                break Err(error);
            }
            if let Err(error) = self.check_setup_deadlines(now_ns) {
                break Err(error);
            }
            if self.ready_ids.is_empty()
                && !self.pool.has_owing()
                && !self.pool.has_ready(now_ns)
                && self
                    .pool
                    .peek_next_ready_time()
                    .is_none_or(|next| next > now_ns.saturating_add(PREPARE_SLACK_NS))
            {
                self.stats.prepare(now_ns);
            }
        };
        let Some((ntcp_start, rdma_start, t0, actual_start_us, t1)) = baseline else {
            loop_result?;
            return self.stop_for_abort();
        };
        drive_gaps::stop();
        // Brackets the load loop: read as soon as it ends, before the drain
        #[cfg(target_os = "linux")]
        let schedstat_end = read_thread_schedstat();
        let actual_end_us = wall_clock_us();
        self.stats.record_actual_load_loop_samples(actual_start_us, actual_end_us);
        let anchor_mono_ns = t0 + t1.saturating_sub(t0) / 2;
        let wall_anchor_raw = actual_start_us.map(|start_us| (start_us, anchor_mono_ns));
        self.send_lag.set_wall_anchor(wall_anchor_raw, actual_end_us);
        if let (Some(anchor), Some(width_ns)) = (self.send_lag.wall_anchor, t1.checked_sub(t0)) {
            self.stats.record_measurement_anchor(anchor, width_ns);
        }
        loop_result?;
        #[cfg(target_os = "linux")]
        {
            let end = schedstat_end?;
            let schedstat_start = self.window_schedstat.unwrap();
            self.window_schedstat = Some(ThreadSchedstat {
                run_ns: end.run_ns - schedstat_start.run_ns,
                wait_ns: end.wait_ns - schedstat_start.wait_ns,
            });
        }
        if self.aborted() {
            return self.stop_for_abort();
        }
        let now_closed_ns = timing::time_ns();
        let actual_end_ns = if stopped_early {
            now_closed_ns
        } else {
            self.scan_end_ns
        };
        self.send_lag.set_measure_window_end(actual_end_ns);
        self.window_closed_ns = Some(now_closed_ns);
        self.stats.end_measurement(actual_end_ns);
        self.publish_until(actual_end_ns)?;
        self.live = None;
        self.next_bucket = u64::MAX;
        self.scan_end_ns = u64::MAX;
        self.ntcp_window = ntcp_start.zip(self.pool.ntcp_counters());
        self.rdma_window =
            rdma_start.zip(self.pool.rdma_counters()).map(|(start, end)| RdmaCounters {
                joined_writes: end.joined_writes - start.joined_writes,
                refused_writes: end.refused_writes - start.refused_writes,
                ..end
            });
        self.record_unsent(actual_end_ns);
        // Where the stats' window ends: the load loop's end, before the drain
        self.pool.snapshot_window_end();

        if let Some(hook) = self.measurement_hook.as_ref().filter(|_| !self.scanning) {
            hook.notify_end();
        }

        // Stop sending and wait for the responses still pending, and for the
        // TX timestamps of those that came first
        self.drain_responses()?;
        if self.scanning {
            self.drain_end_unix_us = wall_clock_us();
        }
        if self.aborted() {
            return self.stop_for_abort();
        }
        // The reads below, and a scan's next load, leave the transport alone
        // for milliseconds
        self.pool.settle()?;
        self.pool.poll_tx_timestamps()?;
        if !self.finish_drain()? {
            return self.stop_for_abort();
        }
        self.read_nic_tx_end();
        self.read_nic_rx_drops_end();
        // A receive drop found above fails the run only once this returns
        drop(gaps_log);
        self.pool.give_up_deferred();
        self.record_deferred();
        self.check_setup_done()?;

        if !self.scanning {
            self.run_idle_hold(idle_hold_guard)?;
            self.pool.close_all()?;
        }

        self.nic_rx_failure.take().map_or(Ok(()), Err)
    }

    /// Opt in to capturing per-group bucket-boundary backlog samples
    /// (`sent - received`) every `width` during the measurement window.
    pub fn enable_backlog_sampling(&mut self, width: Duration) {
        assert!(!width.is_zero());
        self.backlog_width = Some(width.as_nanos() as u64);
    }

    pub fn stream_buckets(
        &mut self,
        width: Duration,
        cap: Duration,
        latency_per_operation: bool,
        publish: Publish,
    ) -> Result<()> {
        let operations = if latency_per_operation {
            let protocol = self.protocols.at(0);
            let operations = protocol.operations();
            if operations.is_empty() {
                return Err(crate::Error::Config(format!(
                    "[scan] latency_per_operation requires operation tags, but {} declares none",
                    protocol.name()
                )));
            }
            operations
        } else {
            &[]
        };
        self.enable_backlog_sampling(width);
        self.config.duration = cap;
        self.publish = Some(publish);
        self.live = Some(ScanBucket::new(operations));
        Ok(())
    }

    /// Advance scan or backlog bucket boundaries completed by `now_ns`.
    fn advance_buckets(&mut self, now_ns: u64) -> Result<()> {
        if now_ns < self.next_bucket {
            return Ok(());
        }
        if self.publish.is_some() {
            self.advance_scan(now_ns)
        } else {
            self.publish_until(now_ns.min(self.scan_end_ns))
        }
    }

    /// Publish every scan bucket finished by `now_ns` and enter the next one:
    /// a reply counts in the bucket in which the pass that reads it began.
    /// Once the last bucket ends, `scan_end_ns` stays at that boundary.
    fn advance_scan(&mut self, now_ns: u64) -> Result<()> {
        while now_ns >= self.scan_end_ns {
            self.publish_until(self.scan_end_ns)?;
            let width = self.backlog_width.unwrap();
            let done = (self.scan_end_ns - self.send_lag.measure_start_ns) / width;
            if !self.enter_scan_bucket(done + 1, self.config.duration.as_nanos() as u64 / width) {
                break;
            }
            self.scan_end_ns += width;
        }
        Ok(())
    }

    /// Whether this worker may measure bucket `bucket`, counted from 1. Until
    /// the controller stops the load, `deadline` is the highest bucket that
    /// any worker has entered, so the stop can't fall before it; from then on
    /// it is the last bucket, which every worker measures to its end.
    fn enter_scan_bucket(&self, bucket: u64, cap: u64) -> bool {
        let entered =
            |seen: u64| (bucket <= cap && seen & SCAN_STOP == 0).then_some(seen.max(bucket));
        match self.deadline.try_update(Ordering::AcqRel, Ordering::Acquire, entered) {
            Ok(_) => true,
            Err(seen) => seen & SCAN_STOP != 0 && bucket <= seen & !SCAN_STOP,
        }
    }

    fn publish_until(&mut self, now: u64) -> Result<()> {
        while now >= self.next_bucket {
            let width = self.backlog_width.unwrap();
            let mut scan_backlog = 0;
            for (&group_id, _) in self.protocols.iter() {
                scan_backlog += self.stats.sample_backlog(group_id);
            }
            if let Some(send) = &self.publish {
                let epoch = self.send_lag.measure_start_ns;
                let live = self.live.as_mut().unwrap();
                let next = ScanBucket::new(live.operations);
                let mut bucket = std::mem::replace(live, next);
                bucket.backlog = scan_backlog;
                let active = |id| !self.protocols[&id].is_done();
                bucket.cap_blocked |= self.cap_blocked_sends > 0
                    || self.pool.has_scan_cap_wait(epoch..self.next_bucket, active);
                if !send(((self.next_bucket - epoch) / width) as usize, bucket) {
                    return Err(crate::Error::Other("Scan controller stopped".into()));
                }
            }
            self.next_bucket += width;
        }
        Ok(())
    }

    /// Poll the transport without generating traffic while the controller writes results.
    pub fn poll_between_loads(&mut self) -> Result<()> {
        self.pool.poll(START_BARRIER_POLL, &mut self.ready_ids)
    }

    pub fn finish_scan(&mut self) -> Result<()> {
        if let Some(hook) = &self.measurement_hook {
            hook.notify_end();
        }
        self.run_idle_hold(self.idle_hold_barrier.as_ref().map(IdleHoldBarrier::guard))?;
        self.pool.close_all()
    }

    pub fn replace_stats(&mut self, mut stats: S) -> S {
        for (&id, protocol) in self.protocols.iter() {
            stats.register_operations(id, protocol.operations());
        }
        std::mem::replace(&mut self.stats, stats)
    }

    /// Access a group's live protocol to prepare the next load between runs.
    pub fn protocol_mut(&mut self, group_id: usize) -> Option<&mut P> {
        self.protocols.get_mut(&group_id)
    }

    pub fn next_load(
        &mut self,
        groups: &[(usize, crate::traffic_group::TrafficGroup)],
        policy: &crate::traffic_group::PolicyConfig,
        seed: Option<u64>,
    ) -> Result<()> {
        self.lost.clear();
        self.nic_rx_window = None;
        for protocol in self.protocols.values_mut() {
            protocol.reset_verification();
        }
        self.pool.next_load(groups, policy, seed)
    }

    fn start_hook(&self) -> Option<&MeasurementHook> {
        self.measurement_hook.as_deref().filter(|_| self.window_opened_ns.is_none())
    }

    /// Snapshot once per load. An interleaved send can reach the boundary
    /// during a warmup receive pass without changing that pass's receipt time.
    fn open_measurement(&mut self, now_ns: u64) -> Result<()> {
        if self.window_opened_ns.is_some_and(|t| t >= self.send_lag.measure_start_ns) {
            return Ok(());
        }
        if let Some(hook) = self.start_hook().filter(|_| self.continuous_load()) {
            hook.notify_start()?;
        }
        self.window_opened_ns = Some(now_ns);
        self.pool.snapshot_window_start();
        self.max_pending_depth = self.pool.max_current_pending_count();
        Ok(())
    }

    /// Read shared NIC counters after all participants finish setup and preload
    /// (or legacy warmup). Continuous loads need the start as soon as it is
    /// set, to anchor the schedule before traffic is due.
    fn wait_for_window(&mut self, mut ticket: PreloadTicket) -> Result<Option<u64>> {
        // Data that answers no request is not the window's either
        self.in_warmup = true;
        let continuous = self.continuous_load();
        let mut preparing = !continuous && !self.warmup.is_zero();
        let mut start_ns = None;
        let start_ns = loop {
            if self.aborted() {
                break None;
            }
            if preparing {
                preparing = self.stats.prepare_after_warmup_step();
            }
            if !preparing && !ticket.arrived && ticket.gate.lock().warming_up == 0 {
                self.read_nic_tx_start();
                self.read_nic_rx_drops_start();
                // The last notifier cannot arrive until the callback returns.
                if let Some(hook) = self.start_hook().filter(|_| !continuous) {
                    hook.notify_start()?;
                }
                ticket.arrive();
            }
            if start_ns.is_none() {
                start_ns = match ticket.poll() {
                    PreloadWait::Start(start_ns) => Some(start_ns),
                    PreloadWait::Waiting => None,
                    PreloadWait::Abandoned => break None,
                };
            }
            let now_ns = timing::time_ns();
            let wait_ns = match start_ns {
                _ if preparing => 0,
                Some(start_ns) if continuous || now_ns >= start_ns => break Some(start_ns),
                // Wake a millisecond early and spin, to start on time
                Some(start_ns) => (start_ns - now_ns).saturating_sub(1_000_000),
                None => PRELOAD_BARRIER_POLL.as_nanos() as u64,
            };
            let poll_timeout = self.busy_poll_timeout(Duration::from_nanos(wait_ns), now_ns);
            self.process_responses(poll_timeout)?;
            let now_ns = timing::time_ns();
            if !self.ready_ids.is_empty() {
                self.last_io_ns = now_ns;
            }
            self.expire_requests(now_ns)?;
            self.check_setup_deadlines(now_ns)?;
        };
        self.in_warmup = false;
        Ok(start_ns)
    }

    /// Whether another thread of the run failed; one relaxed load
    #[inline]
    fn aborted(&self) -> bool {
        self.run_abort.as_ref().is_some_and(RunAbort::is_set)
    }

    /// Stop because another thread of the run failed: close the
    /// connections, and leave the run's error to that thread
    ///
    /// A failure to close is logged, not returned: the run failed already,
    /// and its error is the other thread's.
    #[cold]
    fn stop_for_abort(&mut self) -> Result<()> {
        if let Err(error) = self.pool.close_all() {
            tracing::warn!(
                thread_id = self.thread_id,
                "Closing connections after another thread failed: {error}"
            );
        }
        Ok(())
    }

    /// Read the NIC port's TX counter before continuous traffic or after
    /// legacy warmup, before the shared start is set.
    ///
    /// The read can take milliseconds (see
    /// [`ConnectionGroup::nic_tx_packets`]). It delays only this worker's
    /// arrival: the shared start is set once the last thread arrived, so no
    /// request is due yet.
    fn read_nic_tx_start(&mut self) {
        self.nic_tx_start = self.pool.nic_tx_packets();
    }

    /// End this worker's part in the load's drain. One that reads NIC counters
    /// then polls its transport, and sends no request, until every worker of
    /// the load has settled: a port's counters include the other queues'
    /// frames. Returns `false` if another thread failed meanwhile.
    ///
    /// A worker run without a start gate has no peers to wait for.
    fn finish_drain(&mut self) -> Result<bool> {
        let Some(gate) = self.draining.take().map(DrainTicket::finish) else {
            return Ok(true);
        };
        if self.nic_tx_start.is_none() && self.nic_rx_start.is_none() {
            return Ok(true);
        }
        let mut polled = false;
        while gate.lock().draining > 0 && !self.aborted() {
            self.pool.poll(START_BARRIER_POLL, &mut self.ready_ids)?;
            polled = true;
        }
        if self.aborted() {
            return Ok(false);
        }
        if polled {
            self.pool.settle()?;
        }
        Ok(true)
    }

    /// Read the NIC port's TX counter again once the window's responses are
    /// drained and acknowledged on every worker (see [`Self::finish_drain`])
    /// and their TX timestamps drained, and give both readings to the ntcp
    /// window
    fn read_nic_tx_end(&mut self) {
        let (Some(start), Some((start_counters, end_counters))) =
            (self.nic_tx_start.take(), &mut self.ntcp_window)
        else {
            return;
        };
        start_counters.dpdk_port_tx = Some(start);
        end_counters.dpdk_port_tx = self.pool.nic_tx_packets();
    }

    /// Read the NIC's receive drops for the window's start, with its TX
    /// counter (see [`Self::read_nic_tx_start`]), and warn, once per
    /// thread, if the NIC does not measure `rx_missed`
    fn read_nic_rx_drops_start(&mut self) {
        self.nic_rx_start = self.pool.nic_rx_drops();
        if let Some((
            scope,
            Some(NicRxDrops {
                rx_missed: NicCount::Unmeasured(reason), ..
            }),
        )) = &self.nic_rx_start
        {
            if !self.nic_rx_unmeasured_warned {
                self.nic_rx_unmeasured_warned = true;
                tracing::warn!(
                    thread_id = self.thread_id,
                    "The client NIC does not measure rx_missed (received frames it dropped) on \
                     {scope}: {reason}. The NIC counter interval's receive-drop check counts only \
                     rx_nombuf, so it cannot show that the NIC dropped no received frames"
                );
            }
        }
    }

    /// Read the NIC's receive drops again with its TX counter (see
    /// [`Self::read_nic_tx_end`]), and fail the run if they rose in the
    /// window (see [`nic_rx_drops_verdict`]): the client lost frames the
    /// server sent, whose retransmits would make the server look slow. A
    /// scan reports an `rx_missed` that rose alone with its load, whose
    /// verdict judges it.
    ///
    /// The run fails once the connections closed, as a completed run would
    /// close them, and whether or not validity checks are enabled.
    fn read_nic_rx_drops_end(&mut self) {
        let end = self.pool.nic_rx_drops();
        match nic_rx_drops_verdict(self.nic_rx_start.take(), end, self.scanning) {
            Ok(None) => {}
            Ok(Some(window)) => {
                let scope = &window.scope;
                match &window.rx_missed {
                    NicCount::Measured(0) => tracing::info!(
                        thread_id = self.thread_id,
                        "The client NIC lost no received frames on {scope} during the \
                         NIC counter interval (rx_missed and rx_nombuf unchanged)"
                    ),
                    NicCount::Measured(missed) => tracing::warn!(
                        thread_id = self.thread_id,
                        "The client NIC dropped {missed} received frames (rx_missed) on {scope} \
                         during the NIC counter interval. The load's verdict judges them"
                    ),
                    NicCount::Unmeasured(reason) => tracing::info!(
                        thread_id = self.thread_id,
                        "The client NIC's receive drops on {scope} during the NIC counter \
                         interval: rx_nombuf unchanged, rx_missed unmeasured ({reason}), so \
                         frames the NIC dropped are not counted"
                    ),
                }
                self.nic_rx_window = Some(window);
            }
            Err(message) => {
                tracing::error!(thread_id = self.thread_id, "{message}");
                let error = crate::Error::Io(std::io::Error::other(message));
                self.nic_rx_failure =
                    Some(error.context(format_args!("Thread {}", self.thread_id)));
            }
        }
    }

    fn bind_steady(&mut self) {
        if self.protocols.len() == 1 && self.request_dumper.is_none() {
            let (&group, protocol) = self.protocols.iter().next().unwrap();
            if self.stats.unlimited_totals(group) {
                self.awaiting_steady = self.pool.bind_steady(protocol);
            }
        }
    }

    /// Reschedule every connection whose pool state and protocol allow sending
    fn reschedule_all_connections(&mut self) {
        for connection_id in self.pool.connection_ids().to_vec() {
            let Some(state) = self.pool.get_state(connection_id) else {
                continue;
            };
            let protocol =
                self.protocols.get(&state.group_id()).expect("Protocol not found for group_id");
            self.pool.try_schedule_connection(connection_id, protocol);
        }
    }

    /// True when every protocol has completed its configured work quota and no
    /// connection still has queued writes or pending responses.
    fn all_protocols_done(&self) -> bool {
        !self.pool.steady()
            && !self.protocols.is_empty()
            && self.protocols.values().all(Protocol::is_done)
            && self.pool.connection_ids().iter().all(|&id| {
                self.pool.get_state(id).is_none_or(|s| {
                    s.pending_count() == 0 && !s.has_queued_writes() && s.rest() == Rest::Nothing
                })
            })
    }

    /// True when every connection in the pool has been closed.
    fn all_connections_closed(&self) -> bool {
        self.pool.connection_ids().is_empty()
    }

    /// Quiescent post-run hold: keeps connections open while polling the
    /// transport and discarding any inbound bytes until `idle_hold` elapses.
    fn run_idle_hold(&mut self, barrier_guard: Option<IdleHoldGuard>) -> Result<()> {
        if self.idle_hold.is_zero() {
            if let Some(mut guard) = barrier_guard {
                guard.disarm();
            }
            return Ok(());
        }
        self.pool.clear_write_interest_all();
        if let Some(guard) = barrier_guard {
            if !guard.arrive() {
                return Ok(());
            }
        }
        let hold_ns = self.idle_hold.as_nanos().min(u64::MAX as u128) as u64;
        let hold_end_ns = timing::time_ns().saturating_add(hold_ns);
        let mut ready_ids = std::mem::take(&mut self.ready_ids);
        let result = loop {
            let now_ns = timing::time_ns();
            if now_ns >= hold_end_ns || self.aborted() {
                break Ok(());
            }
            let remaining_ns = hold_end_ns.saturating_sub(now_ns);
            let poll_timeout = Duration::from_nanos(remaining_ns.min(10_000_000));
            if let Err(err) = self.pool.poll(poll_timeout, &mut ready_ids) {
                break Err(err);
            }
            for &connection_id in &ready_ids {
                if let Err(err) = self.pool.discard_inbound(connection_id) {
                    ready_ids.clear();
                    self.ready_ids = ready_ids;
                    return Err(err);
                }
            }
        };
        ready_ids.clear();
        self.ready_ids = ready_ids;
        result
    }

    /// Complete setup before anchoring a continuous load, even without a preload.
    fn has_preload(&self) -> bool {
        self.pool.connection_ids().iter().any(|&connection_id| {
            self.pool.get_state(connection_id).is_some_and(|state| {
                let protocol =
                    self.protocols.get(&state.group_id()).expect("Protocol not found for group_id");
                protocol.preload_pending(connection_id)
                    || (self.continuous_load() && protocol.setup_pending(connection_id))
            })
        })
    }

    /// Whether every connection is done with setup and preload, with no
    /// reply pending
    fn preload_done(&self) -> bool {
        self.preloading_connection().is_none()
    }

    /// The first connection still in setup or preload, or with a reply
    /// pending, and its group
    fn preloading_connection(&self) -> Option<(usize, usize)> {
        self.pool.connection_ids().iter().find_map(|&connection_id| {
            let state = self.pool.get_state(connection_id)?;
            let group_id = state.group_id();
            let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
            let busy = state.pending_count() > 0
                || protocol.setup_pending(connection_id)
                || protocol.preload_pending(connection_id);
            busy.then_some((connection_id, group_id))
        })
    }

    /// Preload: send every connection's setup and preload requests, off its
    /// schedule, and hold every other request, until this worker has none of
    /// them left nor a reply pending and `barrier` lets it measure
    ///
    /// Returns the start of the measured run, or `None` if another thread
    /// failed first. Receiving nothing for the setup timeout while preload
    /// is left fails the run.
    fn preload(&mut self, mut barrier: PreloadBarrier, read_nic: bool) -> Result<Option<u64>> {
        let stall_ns = self.setup_timeout.as_nanos().min(u64::MAX as u128) as u64;
        let mut last_data_ns = timing::time_ns();
        let mut arrived = false;
        loop {
            if self.aborted() {
                return Ok(None);
            }
            let now_ns = timing::time_ns();
            if !arrived && self.preload_done() {
                if read_nic {
                    self.read_nic_tx_start();
                    self.read_nic_rx_drops_start();
                }
                barrier.arrive();
                arrived = true;
            }
            let wait_end_ns = if arrived {
                match barrier.poll() {
                    PreloadWait::Start(start_ns) => return Ok(Some(start_ns)),
                    PreloadWait::Abandoned => return Ok(None),
                    PreloadWait::Waiting => {}
                }
                now_ns.saturating_add(PRELOAD_BARRIER_POLL.as_nanos() as u64)
            } else {
                let stall_end_ns = last_data_ns.saturating_add(stall_ns);
                if now_ns >= stall_end_ns {
                    return Err(self.preload_stalled());
                }
                stall_end_ns
            };

            if self.send_requests_before(now_ns, u64::MAX)? > 0 {
                self.last_io_ns = now_ns;
            }
            let poll_timeout = self.poll_timeout(now_ns, wait_end_ns);
            self.process_responses(poll_timeout)?;
            let now_ns = timing::time_ns();
            if !self.ready_ids.is_empty() {
                self.last_io_ns = now_ns;
                last_data_ns = now_ns;
            }
            self.expire_requests(now_ns)?;
            self.check_setup_deadlines(now_ns)?;
        }
    }

    /// The run's error for a preload that received nothing for the setup
    /// timeout, naming a connection still in it
    fn preload_stalled(&self) -> crate::Error {
        let (connection_id, group_id) =
            self.preloading_connection().expect("a connection is still preloading");
        let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
        crate::Error::Connection(format!(
            "Traffic group {group_id}, connection {connection_id} ({}): preload received nothing \
             within the setup timeout ({:?})",
            protocol.name(),
            self.setup_timeout
        ))
    }

    /// Anchor every connection's schedule at `start_ns` and reschedule the
    /// connections that can send, as of `start_ns`
    fn anchor_schedules(&mut self, start_ns: u64) {
        self.pool.anchor_schedules(start_ns);
        for connection_id in self.pool.connection_ids().to_vec() {
            let Some(state) = self.pool.get_state(connection_id) else {
                continue;
            };
            let protocol =
                self.protocols.get(&state.group_id()).expect("Protocol not found for group_id");
            self.pool
                .try_schedule_connection_with_time(connection_id, protocol, Some(start_ns));
        }
    }

    /// Send the requests due now; see [`Self::send_requests_before`]
    #[cfg(test)]
    fn send_requests(&mut self) -> Result<usize> {
        self.send_requests_before(timing::time_ns(), u64::MAX)
    }

    /// Returns the number of requests it picked, setup requests included
    ///
    /// Picks no arrival intended at or after `end_ns`, the end of the
    /// measurement window, even once the clock passed it: the window's
    /// arrivals are those intended before its end, each counted once as
    /// sent or unsent.
    fn send_requests_before(&mut self, now_ns: u64, end_ns: u64) -> Result<usize> {
        // The current pick can span a flush. Deferred picks can outlive
        // subsequent picks too. Always release both on an aborted round.
        let mut active = None;
        let result = self.send_round(now_ns, end_ns, &mut active);
        if let Some(pick) = active {
            self.pool.finish_pick(pick);
        }
        if result.is_err() {
            self.cancel_deferred_picks();
        }
        result
    }

    fn send_round(&mut self, now_ns: u64, end_ns: u64, active: &mut Option<Pick>) -> Result<usize> {
        // SEND PHASE: Send requests to ready connections
        // Rate limiting is handled by connection-level policies via pool's
        // ready_heap, or for group dispatch, by each group's arrival process
        //
        // Safety limit: Cap the number of consecutive sends to prevent infinite loops
        // For closed-loop with pipelining, we want to fill all pipelines, but not spin forever
        // With N connections and depth D, we should need at most N*D sends to fill all pipelines
        let max_sends_per_iteration = self.pool.connection_count() * 16; // Allow generous headroom
        let mut sends_this_iteration = 0;
        let mut saw_one_way = false;
        // The round's first connection, until its requests went out
        let mut first_connection = None;

        let last_ns = end_ns.saturating_sub(1);
        let pass_ns = self.closed_loop.then_some(now_ns);
        let continuous = self.continuous_load();
        let boundary = self.send_lag.measure_start_ns;
        loop {
            if let Some(pick) = active.take() {
                self.pool.finish_pick(pick);
            }
            let pick_ns = pass_ns.unwrap_or_else(timing::time_ns);
            if self.in_warmup && continuous && pick_ns >= boundary {
                self.open_measurement(pick_ns)?;
            }
            let Some(pick) = self.pool.pick_send_at(pick_ns.min(last_ns)) else {
                break;
            };
            self.pool.begin_pick(pick);
            *active = Some(pick);
            let connection_id = pick.connection_id;
            // The round's first connection sends at once when the round
            // moves on, as a kernel socket would have sent its first request;
            // its requests picked until then share that write
            match first_connection {
                None if sends_this_iteration == 0 => first_connection = Some(connection_id),
                Some(first) if first != connection_id => {
                    self.flush()?;
                    first_connection = None;
                }
                _ => {}
            }
            let state = self.pool.get_state(connection_id).expect("Connection state not found");
            let group_id = state.group_id();
            let protocol_slot = state.protocol_slot;
            let needs_reconnect = state.needs_reconnect();
            let preloading = self.pool.is_preloading();
            if !self.pool.steady() {
                let protocol = self.protocols.at(protocol_slot);
                if protocol.is_done() {
                    continue;
                }
                if preloading
                    && !protocol.setup_pending(connection_id)
                    && !protocol.preload_pending(connection_id)
                {
                    // Held until the measured run starts
                    continue;
                }
            }

            let scheduled = !preloading && !state.in_setup();
            let intended_ns = if !scheduled || self.pool.steady() {
                None
            } else {
                self.pool.intended_send_time(pick)
            };
            // A blocked warmup arrival can still be due well into measurement.
            let timed_warmup = if continuous {
                intended_ns.is_some_and(|t| t < boundary)
            } else {
                self.in_warmup
            };
            // The cap may recover before the first scan bucket is published.
            if let Some(bucket) = self.live.as_mut().filter(|_| continuous && timed_warmup) {
                bucket.cap_blocked |= self.pool.is_pick_cap_blocked(pick, boundary);
            }
            let arrival = PickedArrival {
                intended_ns,
                timed_warmup,
                cap_blocked: !timed_warmup
                    && intended_ns.is_some_and(|t| self.pool.is_pick_cap_blocked(pick, t)),
            };

            let mut connect_start_ts = None;
            if needs_reconnect {
                match self.initiate_reconnect(connection_id, group_id, pick, arrival, scheduled)? {
                    ReconnectStep::Immediate(ts) => connect_start_ts = Some(ts),
                    ReconnectStep::InProgress => {
                        // The opening request may still turn out to be setup or warmup.
                        sends_this_iteration += 1;
                        continue;
                    }
                    ReconnectStep::Closed => continue,
                }
            }

            let queued =
                self.queue_next_request(connection_id, group_id, arrival, connect_start_ts);
            let (was_setup, is_one_way, is_measured) = match queued {
                Ok(queued) => queued,
                Err(QueueError { error: e, consumed }) => {
                    // An immediate write can fail even after accepting every byte.
                    self.record_sent();
                    if !matches!(e, crate::Error::Connection(_) | crate::Error::Closed(..)) {
                        return Err(e);
                    }
                    if let Some(measured) = consumed {
                        self.cap_blocked_sends += u64::from(measured && arrival.cap_blocked);
                        self.pool.on_request_sent(pick, timing::time_ns());
                        sends_this_iteration += 1;
                    }
                    self.close_failed(connection_id, group_id, e)?;
                    continue;
                }
            };
            saw_one_way |= is_one_way;
            if is_measured && arrival.cap_blocked {
                self.cap_blocked_sends += 1;
            }

            if !self.pool.steady() {
                if !was_setup && scheduled {
                    self.pool.on_request_sent(pick, pass_ns.unwrap_or_else(timing::time_ns));
                }
                if self.pool.get_state(connection_id).unwrap().defer_scheduling(is_one_way) {
                    self.deferred_picks.push(DeferredPick {
                        pick: active.take().unwrap(),
                        one_way: is_one_way,
                    });
                } else {
                    self.pool.try_schedule_connection_with_time(
                        connection_id,
                        self.protocols.at(protocol_slot),
                        pass_ns,
                    );
                }
            }

            sends_this_iteration += 1;
            if saw_one_way && end_ns != u64::MAX && timing::time_ns() >= end_ns {
                break;
            }
            if sends_this_iteration >= max_sends_per_iteration {
                if !saw_one_way {
                    eprintln!(
                        "[WARN] Hit send limit ({}) in one iteration - forcing receive phase",
                        max_sends_per_iteration
                    );
                }
                break;
            }
        }
        if let Some(pick) = active.take() {
            self.pool.finish_pick(pick);
        }
        // One write per connection and one transmit pass for the rest of
        // the round: requests pipelined on a connection share a write and
        // its packets, and a user-space stack's pass costs time per
        // connection, so one per send would grow with the square of the
        // connections that send together
        if sends_this_iteration > 0 {
            self.flush()?;
        }
        Ok(sends_this_iteration)
    }

    /// Start a reconnect on `connection_id` for `pick`.
    fn initiate_reconnect(
        &mut self,
        connection_id: usize,
        group_id: usize,
        pick: crate::connection::Pick,
        arrival: PickedArrival,
        scheduled: bool,
    ) -> Result<ReconnectStep> {
        match self.pool.start_reconnect_for_pick(connection_id, arrival) {
            Ok(Some(connect_start_ts)) => Ok(ReconnectStep::Immediate(connect_start_ts)),
            Ok(None) => {
                if scheduled {
                    self.pool.on_request_sent(pick, timing::time_ns());
                }
                Ok(ReconnectStep::InProgress)
            }
            Err(e @ (crate::Error::Connection(_) | crate::Error::Closed(..))) => {
                self.close_failed(connection_id, group_id, e)?;
                Ok(ReconnectStep::Closed)
            }
            Err(e) => Err(e),
        }
    }

    /// Ask `group_id`'s protocol for its next request on `connection_id` and
    /// queue it on the pool. Returns `(was_setup, is_one_way, is_measured)`.
    fn queue_next_request(
        &mut self,
        connection_id: usize,
        group_id: usize,
        arrival: PickedArrival,
        connect_start_ts: Option<xylem_transport::Timestamp>,
    ) -> QueueResult<(bool, bool, bool)> {
        let steady = self.pool.steady();
        let state = self.pool.get_state_mut(connection_id).expect("Connection state not found");
        let is_control = state.is_control();
        let protocol = self.protocols.at_mut(state.protocol_slot);
        let storage = if steady {
            state.take_steady_request_storage()
        } else {
            std::mem::take(&mut self.request_storage)
        };
        let request = protocol.next_request_in(connection_id, storage);
        let preloading = self.pool.is_preloading();
        if steady {
            if request.metadata.expects_response
                && !request.metadata.is_setup
                && !request.metadata.is_warmup
            {
                self.pool.queue_steady(
                    connection_id,
                    request.data,
                    request.request_id,
                    request.metadata.operation,
                )?;
                self.max_pending_depth = 1;
                return Ok((false, false, true));
            }
            // Keep the pick, generated bytes and the round's flush position.
            self.pool.leave_steady();
        }
        if is_control && !request.metadata.is_setup {
            return Err(crate::Error::Protocol(format!(
                "Traffic group {group_id}, connection {connection_id}: the protocol sent a \
                 request that is no setup request on a control connection"
            ))
            .into());
        }
        if preloading && !request.metadata.is_warmup {
            return Err(crate::Error::Protocol(format!(
                "Traffic group {group_id}, connection {connection_id}: the protocol sent a \
                 measurement request during preload"
            ))
            .into());
        }

        let outcome = if request.metadata.is_setup {
            if self.in_warmup {
                self.warmup_responses -= 1;
            }
            // Connection setup (a handshake, AUTH, ...) may carry
            // credentials: it is never dumped, measured or scheduled.
            self.pool.queue_setup(connection_id, &request.data, request.request_id)?;
            (true, false, false)
        } else {
            // Record request to dump file if enabled
            if let Some(ref dumper) = self.request_dumper {
                let req_id_str = format!("{:?}", request.request_id);
                self.record_request(dumper, group_id, connection_id, &request.data, &req_id_str);
            }

            let is_warmup = request.metadata.is_warmup || arrival.timed_warmup;
            let is_measured = !is_warmup;
            let is_one_way = !request.metadata.expects_response;
            // Attach the pick before an immediate write can fail. The transport's
            // acceptance of the last byte still determines sent and late counts.
            let queued = self.pool.queue_picked_request(
                connection_id,
                &request.data,
                request.request_id,
                xylem_common::RequestMeta { is_warmup, ..request.metadata },
                arrival,
                connect_start_ts,
            );
            // Immediate and asynchronous openings can both fail after queueing.
            let entered = matches!(queued, Ok(()) | Err(QueueError { consumed: Some(_), .. }));
            if entered && !preloading && (is_measured || !self.in_warmup) {
                let state = self.pool.get_state(connection_id).unwrap();
                self.max_pending_depth = self.max_pending_depth.max(state.pending_count());
            }
            queued?;
            (false, is_one_way, is_measured)
        };
        self.request_storage = request.data;
        self.request_storage.clear();
        Ok(outcome)
    }

    /// Write what was queued since the last flush and put it on the wire,
    /// recording the requests the transport took
    fn flush(&mut self) -> Result<()> {
        let stats = &mut self.stats;
        let flushed = self.pool.flush_reporting(Some(|group, id, bytes| {
            stats.record_tx_bytes(group, id, bytes);
            stats.record_sent(group, id, None, false);
        }));
        self.finish_writes(flushed)
    }

    fn cancel_deferred_picks(&mut self) {
        for deferred in self.deferred_picks.drain(..) {
            self.pool.finish_pick(deferred.pick);
        }
        self.completed_one_way.clear();
    }

    /// Account for the accepted prefix even on error. Close failed members
    /// before a completion can restore idle or a staged request can count at cap.
    fn finish_writes(&mut self, flushed: Result<()>) -> Result<()> {
        self.record_sent();
        let closed = self.close_write_failures();
        flushed?;
        closed?;
        for i in 0..self.completed_one_way.len() {
            let id = self.completed_one_way[i];
            let state = self.pool.get_state(id).unwrap();
            if state.is_closed() || state.is_draining_for_reconnect() {
                continue;
            }
            let slot = state.protocol_slot;
            if state.reached_request_limit() && !self.retire_completed(id, slot)? {
                continue;
            }
            self.pool.try_schedule_connection(id, self.protocols.at(slot));
        }
        self.completed_one_way.clear();
        for DeferredPick { pick, one_way } in self.deferred_picks.drain(..) {
            let id = pick.connection_id;
            let state = self.pool.get_state(id).unwrap();
            // Both accepted and blocked two-way writes keep their slot.
            // A one-way write needs scheduling here only if it blocked
            // before acceptance. Completions were handled above.
            if !state.is_closed()
                && (!one_way || (state.is_write_blocked() && state.has_unsent_one_way()))
            {
                self.pool.try_schedule_connection(id, self.protocols.at(state.protocol_slot));
            }
            self.pool.finish_pick(pick);
        }
        Ok(())
    }

    /// Close each connection a flush could not write to, as
    /// [`Self::close_failed`] does
    fn close_write_failures(&mut self) -> Result<()> {
        if !self.pool.has_write_failures() {
            return Ok(());
        }
        for (connection_id, error) in self.pool.take_write_failures() {
            let Some(state) = self.pool.get_state(connection_id) else {
                continue;
            };
            if state.is_closed() {
                continue;
            }
            let group_id = state.group_id();
            self.close_failed(connection_id, group_id, error)?;
        }
        Ok(())
    }

    /// Record accepted requests now, deferring one-way scheduling until
    /// write failures have been handled.
    fn record_sent(&mut self) {
        if !self.pool.has_sent_events() {
            return;
        }
        self.pool.take_sent(&mut self.sent);
        drive_gaps::sent(self.sent.len());
        for sent in &self.sent {
            if sent.expects_response {
                if sent.timed_warmup
                    && self.continuous_load()
                    && self.backlog_width.is_some()
                    && self.window_closed_ns.is_none()
                {
                    self.stats.record_warmup_sent(sent.group_id);
                }
                if !sent.measured {
                    continue;
                }
                self.stats.record_tx_bytes(sent.group_id, sent.connection_id, sent.bytes);
                self.stats.record_sent(
                    sent.group_id,
                    sent.connection_id,
                    sent.lag,
                    sent.write_blocked,
                );
                if self.send_lag.record(
                    sent.lag,
                    sent.sent_ns,
                    sent.write_blocked,
                    sent.last_pdu_release_ns,
                ) {
                    self.stats.record_pdu_wait_upper_estimate(sent.group_id);
                }
                self.write_blocked_sends += u64::from(sent.write_blocked);
                continue;
            }
            if self.window_closed_ns.is_some() {
                continue;
            }
            if sent.measured {
                self.stats.record_tx_bytes(sent.group_id, sent.connection_id, sent.bytes);
                if let Some(lag) = sent.lag {
                    self.stats.record_one_way_sent(
                        sent.group_id,
                        sent.connection_id,
                        lag,
                        sent.write_blocked,
                    );
                }
                self.write_blocked_sends += u64::from(sent.write_blocked);
            }
            self.completed_one_way.push(sent.connection_id);
        }
    }

    /// Write the bytes queued on `connection_id` that the transport takes
    /// now; on a connection error, close the connection
    fn write_queued(&mut self, connection_id: usize, group_id: usize) -> Result<()> {
        match self.pool.write_queued(connection_id) {
            Ok(()) => Ok(()),
            Err(e) => {
                self.record_sent();
                match e {
                    crate::Error::Connection(_) | crate::Error::Closed(..) => {
                        self.close_failed(connection_id, group_id, e)
                    }
                    _ => Err(e),
                }
            }
        }
    }

    /// Bound every receive wait by the experiment deadline, the next
    /// request timeout, the next connect timeout, TX timestamp deadlines
    /// when spinning or draining for reconnect, and the next setup deadline.
    /// A closed-loop entry has no timestamp, so test readiness before
    /// interpreting an empty peek.
    fn poll_timeout(&self, now_ns: u64, end_ns: u64) -> Duration {
        let end_ns = self.pool.next_request_deadline().map_or(end_ns, |next| next.min(end_ns));
        let end_ns = self.pool.next_connect_deadline().map_or(end_ns, |next| next.min(end_ns));
        let end_ns = if self.pool.spins_in_poll() || self.pool.draining_for_reconnect_count() > 0 {
            self.pool.next_deferred_deadline().map_or(end_ns, |next| next.min(end_ns))
        } else {
            end_ns
        };
        let end_ns = self.setup_deadlines.front().map_or(end_ns, |&(next, _)| next.min(end_ns));
        let remaining_ns = if end_ns == u64::MAX {
            100_000_000
        } else {
            end_ns.saturating_sub(now_ns)
        };
        // Let a spinning group drive the transport continuously until the next
        // send. The preload barrier and deferred TX stamps need worker polls:
        // neither wakes the transport when it becomes ready.
        let spin_in_poll =
            self.pool.spins_in_poll() && !self.pool.is_preloading() && !self.pool.has_deferred();
        let wait_ns = if self.pool.has_ready(now_ns) {
            0
        } else {
            let early_ns = if spin_in_poll { 0 } else { 1_000_000 };
            self.pool
                .peek_next_ready_time()
                .map_or(remaining_ns, |next| next.saturating_sub(now_ns).saturating_sub(early_ns))
        };
        let wait = Duration::from_nanos(wait_ns.min(remaining_ns));
        // Notice in time that another thread failed
        let wait = match self.run_abort {
            Some(_) => wait.min(ABORT_POLL),
            None => wait,
        };
        if spin_in_poll {
            wait
        } else {
            self.busy_poll_timeout(wait, now_ns)
        }
    }

    /// Process responses from all connections
    ///
    /// Then sends the next piece of the driven bytes that protocols hold back
    /// (see [`Self::send_pieces`]); while there are any, it does not wait.
    fn process_responses(&mut self, timeout: Duration) -> Result<()> {
        self.poll_responses(timeout, false)
    }

    fn poll_responses(&mut self, timeout: Duration, interleave: bool) -> Result<()> {
        self.process_ready(timeout, interleave)
            .inspect_err(|_| self.cancel_deferred_picks())
    }

    fn process_ready(&mut self, timeout: Duration, interleave: bool) -> Result<()> {
        let timeout = if self.pool.has_owing() {
            Duration::ZERO
        } else {
            timeout
        };
        let snapshot = self.pool.poll_snapshot(timeout, &mut self.ready_ids)?;
        // Later IDs must not pay for TX lookup or parsing earlier replies.
        let ready_at = (!self.ready_ids.is_empty()).then(xylem_transport::Timestamp::now);

        // Poll for TX timestamps from error queue (non-blocking)
        // Must be called AFTER poll() because TX timestamps arrive asynchronously
        // and may not be available until after the NIC has transmitted the data.
        // A failed read fails the run: its requests would lose their kernel split.
        self.pool.poll_tx_timestamps()?;

        // Samples of responses that came before their TX timestamps: those
        // whose stamps just arrived, and those that waited long enough
        let now_ns = timing::time_ns();
        // Use the same receipt pass as the scan buckets, even when this poll
        // crossed the measurement boundary before the outer loop noticed.
        if interleave && self.in_warmup && now_ns >= self.send_lag.measure_start_ns {
            self.open_measurement(now_ns)?;
            self.in_warmup = false;
        }
        self.advance_buckets(now_ns)?;
        self.pool.expire_deferred_at(now_ns);
        self.record_deferred();
        self.finish_draining_for_reconnect()?;

        // Clean up stale TX queue entries (entries older than 1 minute)
        // This prevents memory leaks when TX timestamps are never received
        self.maintain_tx_queues(now_ns);

        let mut driven_sends = false;
        let pass_ns = self.closed_loop.then_some(now_ns);
        // Write retries and due sends inside the receive pass count as sending
        let mut inner_send_ns = 0;
        let mut saw_live = false;
        let limit = if interleave {
            REPLIES_BETWEEN_SENDS
        } else {
            usize::MAX
        };
        let receive_start_ns = (!self.ready_ids.is_empty()).then(timing::time_ns);
        'ready: for index in 0..self.ready_ids.len() {
            if interleave && index > 0 {
                inner_send_ns += self.send_due(&mut driven_sends)?;
            }
            let connection_id = self.ready_ids[index];
            let state = match self.pool.polled_state(connection_id, snapshot) {
                Some(s) => s,
                None => continue,
            };

            saw_live = true;

            // In-progress non-blocking reconnect became ready
            if state.is_connecting() {
                let group_id = state.group_id();
                driven_sends |= self.handle_connecting_ready(connection_id, group_id)?;
                continue;
            }

            // Draining deferred TX timestamps before closing: already polled
            // above; never call recv() on a draining socket.
            if state.is_draining_for_reconnect() {
                continue;
            }

            // Queued bytes waited for the connection to become writable
            let state = if state.is_write_blocked() {
                let one_way = state.has_unsent_one_way();
                let group_id = state.group_id();
                let retry_start_ns = timing::time_ns();
                self.write_queued(connection_id, group_id)?;
                inner_send_ns += timing::time_ns().saturating_sub(retry_start_ns);
                let Some(state) = self.pool.polled_state(connection_id, snapshot) else {
                    continue;
                };
                if one_way && !state.has_unsent_one_way() && self.window_closed_ns.is_none() {
                    self.deferred_picks.push(DeferredPick {
                        pick: self.pool.defer_completion(connection_id),
                        one_way: true,
                    });
                    self.pool.get_state(connection_id).unwrap()
                } else {
                    state
                }
            } else {
                state
            };

            // Skip connections with no pending requests unless the protocol
            // accepts unsolicited server payloads (e.g. receive-only stream)
            // or is still in setup. A datagram connection is always read so
            // late or stray datagrams do not keep it ready.
            let group_id = state.group_id();
            let protocol_slot = state.protocol_slot;
            let steady = self.pool.steady();
            let (accepts_unsolicited, setup_pending) = if steady {
                (false, false)
            } else {
                let protocol = self.protocols.at(protocol_slot);
                (protocol.accepts_unsolicited_responses(), protocol.setup_pending(connection_id))
            };
            if state.pending_count() == 0
                && !setup_pending
                && !accepts_unsolicited
                && !self.pool.is_datagram()
            {
                continue;
            }

            self.responses.start_read(limit);
            loop {
                if !self.receive_batch(
                    connection_id,
                    group_id,
                    protocol_slot,
                    ready_at.as_ref(),
                    accepts_unsolicited,
                    steady,
                )? {
                    continue 'ready;
                }
                let late = self.pool.take_late_responses(connection_id);
                if late > 0 {
                    self.stats.record_late_responses(group_id, connection_id, late);
                }

                // What the parsed data made the protocol send or unblock
                match self.drain_outbox(connection_id, group_id, 0) {
                    Ok(sent) => driven_sends |= sent,
                    Err(e @ (crate::Error::Connection(_) | crate::Error::Closed(..))) => {
                        self.close_failed(connection_id, group_id, e)?;
                        continue 'ready;
                    }
                    Err(e) => return Err(e),
                }

                if !self.responses.has_more() {
                    break;
                }
                // The batch may have freed a full pipeline. Keep this socket's
                // read and RX timestamp ranges until its last batch is done.
                self.pool
                    .try_schedule_connection(connection_id, self.protocols.at(protocol_slot));
                inner_send_ns += self.send_due(&mut driven_sends)?;
                if self.pool.polled_state(connection_id, snapshot).is_none() {
                    continue 'ready;
                }
            }

            // If the connection reached `max_requests_per_connection` and has
            // no pending requests left, drain any deferred TX timestamps or
            // close now so the next scheduled send initiates a fresh TCP connect.
            if self.pool.get_state(connection_id).is_some_and(|s| s.reached_request_limit())
                && !self.retire_completed(connection_id, protocol_slot)?
            {
                continue;
            }

            // Reschedule connection if it can send but isn't on heap
            // This handles two cases:
            // 1. Pipeline transitioned from full to available
            // 2. Protocol became ready (e.g., handshake completed)
            let protocol = self.protocols.at(protocol_slot);
            let scheduled =
                self.pool.try_schedule_connection_with_time(connection_id, protocol, pass_ns);
            if self.awaiting_steady == 0 || !scheduled {
                continue;
            }
            let bit = 1u64 << connection_id;
            if self.awaiting_steady & bit != 0 && !protocol.setup_pending(connection_id) {
                self.awaiting_steady &= !bit;
                if self.awaiting_steady == 0 {
                    self.bind_steady();
                }
            }
        }
        if !saw_live {
            self.ready_ids.clear();
        }
        let owing = self.pool.has_owing();
        let writes_start_ns = (owing || driven_sends).then(timing::time_ns);
        if owing {
            driven_sends |= self.send_pieces()?;
            self.last_io_ns = now_ns;
        }
        // Driven sends answer the peer at once, like the first send of a round
        self.finish_driven_writes(driven_sends)?;
        let done_ns = timing::time_ns();
        let received_ns = writes_start_ns.unwrap_or(done_ns);
        let start_ns = receive_start_ns.unwrap_or(received_ns);
        let receive_ns = received_ns.saturating_sub(start_ns).saturating_sub(inner_send_ns);
        if receive_start_ns.is_some() {
            drive_gaps::receive(start_ns, receive_ns);
        }
        let send_ns = inner_send_ns + done_ns.saturating_sub(received_ns);
        if send_ns > 0 {
            drive_gaps::send(start_ns, send_ns);
        }
        self.expire_connects(done_ns)?;

        Ok(())
    }

    /// Receive and record one batch. A closed socket or a steady connection
    /// handled here needs no further work in this poll.
    fn receive_batch(
        &mut self,
        connection_id: usize,
        group_id: usize,
        protocol_slot: usize,
        ready_at: Option<&xylem_transport::Timestamp>,
        accepts_unsolicited: bool,
        steady: bool,
    ) -> Result<bool> {
        let protocol = self.protocols.at_mut(protocol_slot);
        let preloading = self.pool.is_preloading();
        let outcome = self.pool.recv_responses_with_buffer(
            connection_id,
            ready_at,
            accepts_unsolicited,
            &mut self.responses,
            |data| {
                let parsed = protocol.parse_response(connection_id, data);
                if preloading {
                    reject_preload_error(parsed, group_id, connection_id, protocol.name())
                } else {
                    Ok(parsed?)
                }
            },
        );
        let done = accepts_unsolicited && protocol.is_done();
        match outcome {
            Ok(()) => (),
            // A receiver that took its quota expects its peer to stop;
            // an abort of the client's own stack still fails the run
            Err(crate::Error::Closed(Closer::Peer, _)) if done => {
                let _ = self.pool.close(connection_id);
                return Ok(false);
            }
            Err(e @ (crate::Error::Connection(_) | crate::Error::Closed(..))) => {
                self.close_failed(connection_id, group_id, e)?;
                return Ok(false);
            }
            Err(e) => {
                let parse_failure = self.pool.take_parse_failure(connection_id);
                let source = match &parse_failure {
                    Some(failure) => {
                        self.log_parse_failure(connection_id, group_id, failure, &e);
                        FailureSource::Parse
                    }
                    None => FailureSource::of(&e),
                };
                self.fail_at(connection_id, group_id, source, parse_failure.as_deref());
                return Err(self.setup_failure(connection_id, group_id, &e).unwrap_or(e));
            }
        }

        self.record_responses(connection_id, group_id);
        if steady {
            if !self.responses.is_empty() {
                self.pool.rearm_completed(connection_id);
            }
            return Ok(false);
        }
        Ok(true)
    }

    /// Open-loop passes interleave sends throughout the load. Finish the poll's
    /// writes first: their picks and one-way completions share the send round's
    /// bookkeeping, and can put a connection back on the schedule.
    ///
    /// Returns the nanoseconds it spent on both, for `drive_gaps`.
    fn send_due(&mut self, driven_sends: &mut bool) -> Result<u64> {
        let mut start_ns = None;
        if *driven_sends
            || !self.deferred_picks.is_empty()
            || !self.completed_one_way.is_empty()
            || self.pool.has_sent_events()
        {
            start_ns = Some(timing::time_ns());
            self.finish_driven_writes(std::mem::take(driven_sends))?;
        }
        // An immediate heap entry is setup or closed-loop work. Leave it
        // in its normal send phase, ahead of any scheduled arrivals.
        let Some(next_ns) = self.pool.peek_next_ready_time() else {
            return Ok(start_ns.map_or(0, |start_ns| timing::time_ns().saturating_sub(start_ns)));
        };
        let now_ns = timing::time_ns();
        let mut done_ns = now_ns;
        let end_ns = self.scan_end_ns.min(self.next_bucket);
        if next_ns <= now_ns && now_ns < end_ns && !self.aborted() {
            self.send_requests_before(now_ns, end_ns)?;
            done_ns = timing::time_ns();
        }
        Ok(done_ns.saturating_sub(start_ns.unwrap_or(now_ns)))
    }

    fn finish_driven_writes(&mut self, driven_sends: bool) -> Result<()> {
        let flushed = if driven_sends {
            self.pool.flush_reporting(None::<fn(usize, usize, usize)>)
        } else {
            Ok(())
        };
        self.finish_writes(flushed)
    }

    /// Log where `connection_id`'s response stream failed with `error`, in
    /// one line: the thread and the transport's endpoint, the connection's
    /// addresses, the cursor's stream offset, the requests the connection
    /// matched and awaits, the last request each connection of the pool
    /// matched, and last, the bytes around the cursor in hex (`|` marks it):
    /// up to 512 before it and every unparsed byte after it
    #[cold]
    fn log_parse_failure(
        &self,
        connection_id: usize,
        group_id: usize,
        failure: &ParseFailure,
        error: &crate::Error,
    ) {
        let (local, peer) = self.pool.connection_ends(connection_id);
        let addr =
            |addr: Option<SocketAddr>| addr.map_or_else(|| "?".to_string(), |a| a.to_string());
        let protocol = self.protocols.get(&group_id).map_or("?", |protocol| protocol.name());
        let mut oldest = failure
            .oldest_outstanding
            .iter()
            .take(LOGGED_OLDEST)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        if failure.oldest_outstanding.len() > LOGGED_OLDEST {
            oldest += &format!(", +{} more", failure.oldest_outstanding.len() - LOGGED_OLDEST);
        }
        // `connection_id@local port=last matched` of each connection
        let pool_last_matched = self
            .pool
            .last_matched_by_connection()
            .into_iter()
            .map(|(id, port, last)| {
                let port = port.map_or_else(|| "?".to_string(), |port| port.to_string());
                format!("{id}@{port}={}", last.as_deref().unwrap_or("none"))
            })
            .collect::<Vec<_>>()
            .join("; ");
        tracing::error!(
            thread_id = self.thread_id,
            endpoint = ?self.pool.endpoint().unwrap_or_else(|| "-".to_string()),
            group_id,
            connection_id,
            protocol,
            local = %addr(local),
            peer = %addr(peer),
            stream_offset = failure.consumed,
            unparsed = failure.unparsed,
            before_bytes = failure.before.len(),
            after_bytes = failure.after.len(),
            last_matched = failure.last_matched.as_deref().unwrap_or("none"),
            oldest_outstanding = %format_args!("[{oldest}]"),
            outstanding = failure.outstanding,
            queued = failure.queued,
            pool_last_matched = %format_args!("[{pool_last_matched}]"),
            window = %format_args!("{}|{}", hex::encode(&failure.before), hex::encode(&failure.after)),
            "Response stream failed at stream offset {}: {error}",
            failure.consumed
        );
    }

    fn record_responses(&mut self, connection_id: usize, group_id: usize) {
        let mut matched = 0;
        for response in self.responses.iter() {
            if response.unsolicited {
                if self.in_warmup || self.window_closed_ns.is_some() {
                    continue;
                }
                self.stats.record_rx_bytes(group_id, connection_id, response.bytes_consumed);
                if let Some(kind) = response.error {
                    // It answers no request, so it has no latency
                    let kind = self.pool.error_kind(connection_id, kind);
                    self.stats.record_error_reply(group_id, connection_id, None, kind, None);
                }
                continue;
            }
            if response.is_warmup {
                let timed = response.timed_warmup
                    && self.continuous_load()
                    && self.window_closed_ns.is_none();
                matched += u64::from(timed);
                if timed && !self.in_warmup {
                    self.stats.record_warmup_response(
                        group_id,
                        connection_id,
                        response.operation,
                        response.bytes_consumed,
                    );
                }
                if response.error.is_some() {
                    continue;
                }
                if self.in_warmup && !self.continuous_load() {
                    self.warmup_responses += 1;
                } else if let Some(offset) = self.verification_baseline.get_mut(&group_id) {
                    // Pending warmup, setup or an abandoned write answered
                    // during measurement or drain. No measured sample.
                    *offset += 1;
                }
                continue;
            }
            // Error replies and replies still waiting for a TX timestamp both
            // retired a measured request in this read pass.
            matched += 1;
            if response.miss {
                self.stats.record_miss(group_id);
            }
            if response.deferred {
                continue;
            }
            if let Some(bucket) = self.live.as_mut().filter(|_| response.error.is_none()) {
                let ns = response.latency.as_nanos() as u64;
                let index = if bucket.operations.is_empty() {
                    0
                } else {
                    usize::from(response.operation.expect("missing scan operation tag"))
                };
                bucket.histograms[index].record(ns).unwrap();
            }
            match response.error {
                // An error reply's latency stays out of the latency
                // distribution and of the breakdown alike
                None => self.stats.record_response(
                    group_id,
                    connection_id,
                    response.operation,
                    response.bytes_consumed,
                    response.latency,
                    &response.breakdown,
                ),
                Some(kind) => {
                    self.stats.record_rx_bytes(group_id, connection_id, response.bytes_consumed);
                    let kind = self.pool.error_kind(connection_id, kind);
                    self.stats.record_error_reply(
                        group_id,
                        connection_id,
                        response.operation,
                        kind,
                        Some(response.latency),
                    );
                }
            }
        }
        if matched > 0 && self.backlog_width.is_some() && self.window_closed_ns.is_none() {
            self.stats.record_receipts(group_id, matched);
        }
    }

    /// Complete an in-progress non-blocking reconnect once `poll()` reports it ready.
    /// Returns `true` if a request was queued and needs a flush.
    fn handle_connecting_ready(&mut self, connection_id: usize, group_id: usize) -> Result<bool> {
        let Some((connect_start_ts, arrival, abandoned)) =
            (match self.pool.finish_reconnect_for_pick(connection_id) {
                Ok(outcome) => outcome,
                Err(e @ (crate::Error::Connection(_) | crate::Error::Closed(..))) => {
                    self.close_failed(connection_id, group_id, e)?;
                    return Ok(false);
                }
                Err(e) => return Err(e),
            })
        else {
            return Ok(false);
        };
        if self.window_closed_ns.is_some() || abandoned {
            self.pool.close_for_reconnect(connection_id)?;
            return Ok(false);
        }
        let queued =
            self.queue_next_request(connection_id, group_id, arrival, Some(connect_start_ts));
        let one_way = match queued {
            Ok((_, one_way, is_measured)) => {
                self.cap_blocked_sends += u64::from(is_measured && arrival.cap_blocked);
                one_way
            }
            Err(QueueError { error: e, consumed }) => {
                self.record_sent();
                if !matches!(e, crate::Error::Connection(_) | crate::Error::Closed(..)) {
                    return Err(e);
                }
                if arrival.cap_blocked && consumed == Some(true) {
                    self.cap_blocked_sends += 1;
                }
                self.close_failed(connection_id, group_id, e)?;
                return Ok(false);
            }
        };
        // A threshold write may already have exhausted the socket's capacity.
        if !self.pool.get_state(connection_id).unwrap().is_write_blocked() {
            self.write_queued(connection_id, group_id)?;
        }
        let state = self.pool.get_state(connection_id).unwrap();
        // An accepted one-way opening is rescheduled by its completion event.
        if !state.is_closed() {
            if one_way && !state.is_write_blocked() {
                self.deferred_picks.push(DeferredPick {
                    pick: self.pool.defer_completion(connection_id),
                    one_way: true,
                });
            } else {
                self.pool
                    .try_schedule_connection(connection_id, self.protocols.at(state.protocol_slot));
            }
        }
        Ok(true)
    }

    /// A final reply or accepted one-way write ends the socket's lifetime.
    /// Return whether the next pick can initiate its replacement now.
    fn retire_completed(&mut self, connection_id: usize, protocol_slot: usize) -> Result<bool> {
        if self.pool.get_state(connection_id).is_some_and(|s| s.has_deferred()) {
            self.pool.poll_tx_timestamps_for(connection_id)?;
            self.record_deferred();
            if self.pool.get_state(connection_id).is_some_and(|s| s.has_deferred()) {
                self.pool.begin_drain_for_reconnect(connection_id)?;
                return Ok(false);
            }
        }
        let peer_closes = self.protocols.at(protocol_slot).peer_closes();
        self.pool.retire_for_reconnect(connection_id, peer_closes)?;
        Ok(self.window_closed_ns.is_none())
    }

    /// Close and reschedule any `DrainingForReconnect` connections whose last
    /// deferred TX timestamp just resolved or expired.
    fn finish_draining_for_reconnect(&mut self) -> Result<()> {
        if !self.pool.has_ready_to_close_for_reconnect() {
            return Ok(());
        }
        let mut ready = Vec::new();
        self.pool.take_ready_to_close_for_reconnect(&mut ready);
        for connection_id in ready {
            let Some(state) = self.pool.get_state(connection_id) else {
                continue;
            };
            if state.is_closed() || !state.is_draining_for_reconnect() || state.has_deferred() {
                continue;
            }
            let group_id = state.group_id();
            let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
            self.pool.retire_for_reconnect(connection_id, protocol.peer_closes())?;
            if self.window_closed_ns.is_none() {
                self.pool.try_schedule_connection(connection_id, protocol);
            }
        }
        Ok(())
    }

    /// Close any in-flight non-blocking reconnect that exceeded its connect timeout.
    fn expire_connects(&mut self, now_ns: u64) -> Result<()> {
        let mut expired = Vec::new();
        self.pool.expire_connects_at(now_ns, |connection_id, group_id| {
            expired.push((connection_id, group_id));
        });
        for (connection_id, group_id) in expired {
            self.close_failed(
                connection_id,
                group_id,
                // The peer did not answer within the connect timeout
                crate::Error::Closed(Closer::Peer, "Connection timeout".to_string()),
            )?;
        }
        Ok(())
    }

    /// Record the samples of the responses that waited for their TX
    /// timestamps, each where a sample recorded at its receive would count
    fn record_deferred(&mut self) {
        self.pool.take_deferred(&mut self.deferred);
        for sample in &self.deferred {
            let received = ReceivedAt {
                ns: sample.received_ns,
                drained: self.window_closed_ns.is_some_and(|closed| sample.received_ns >= closed),
            };
            self.stats.record_response_at(
                sample.group_id,
                sample.connection_id,
                sample.operation,
                sample.bytes,
                sample.latency,
                &sample.breakdown,
                received,
            );
        }
    }

    /// Take what the protocol asks for after parsing data received on
    /// `connection_id`: reschedule the connections it woke, and send its
    /// driven bytes on the connection before its next request. What the
    /// transport does not take now waits in the connection's send queue for
    /// the connection to become writable, while reads go on. Returns whether
    /// it sent any; on a load connection they count as sent bytes.
    ///
    /// After a read, `room` is 0: a protocol that gives large messages in
    /// pieces only says what it holds back, for [`Self::send_pieces`].
    fn drain_outbox(&mut self, connection_id: usize, group_id: usize, room: usize) -> Result<bool> {
        self.outbox.room = room;
        let protocol = self.protocols.get_mut(&group_id).expect("Protocol not found for group_id");
        protocol.drain_outbox(connection_id, &mut self.outbox);
        if room == 0 && self.outbox.is_empty() {
            return Ok(false);
        }
        let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
        for woken in self.outbox.wake.drain(..) {
            self.pool.try_schedule_connection(woken, protocol);
        }
        let rest = std::mem::take(&mut self.outbox.rest);
        let len = self.outbox.data.len();
        let sent = if room > 0 {
            self.pool.send_piece(connection_id, &self.outbox.data, rest)
        } else if len > 0 {
            self.pool.send_driven(connection_id, &self.outbox.data)
        } else {
            Ok(())
        };
        self.outbox.data.clear();
        sent?;
        if room == 0 && rest != Rest::Nothing {
            self.pool.hold_back(connection_id, rest);
        }
        if len == 0 {
            return Ok(false);
        }
        // Before the measured run, nothing is recorded
        if !self.pool.is_preloading()
            && !self.in_warmup
            && self.pool.get_state(connection_id).is_some_and(|state| !state.is_control())
        {
            self.stats.record_tx_bytes(group_id, connection_id, len);
        }
        Ok(true)
    }

    /// Send up to [`DRIVEN_PIECE_BYTES`] of the driven bytes that protocols
    /// hold back, and return whether it sent any
    ///
    /// The caller sends the requests that are due before it comes back, so
    /// one that falls due waits for no more than that. A request on a
    /// connection with a message open waits for the message's end, so a
    /// connection's open message goes before other connections' bytes, and
    /// nothing follows its last piece before the caller looked again.
    fn send_pieces(&mut self) -> Result<bool> {
        let mut room = DRIVEN_PIECE_BYTES;
        let mut sent = false;
        while room > 0 {
            let Some((connection_id, group_id, was_open)) = self.pool.next_owing() else {
                break;
            };
            match self.drain_outbox(connection_id, group_id, room) {
                Ok(piece) => sent |= piece,
                Err(e @ (crate::Error::Connection(_) | crate::Error::Closed(..))) => {
                    self.close_failed(connection_id, group_id, e)?;
                }
                Err(e) => return Err(e),
            }
            room = self.outbox.room;
            if was_open {
                break;
            }
        }
        Ok(sent)
    }

    /// Time out the requests whose request timeout passed by `now_ns`, count
    /// the measurement ones, and reschedule the connections they freed.
    /// Returns whether any timed out; during preload, one timing out fails
    /// the run, since its data may not have arrived.
    fn expire_requests(&mut self, now_ns: u64) -> Result<bool> {
        let mut freed = Vec::new();
        let stats = &mut self.stats;
        self.pool
            .expire_requests_at(now_ns, |connection_id, group_id, expired, measured| {
                if measured > 0 {
                    stats.record_timed_out(group_id, connection_id, measured);
                }
                tracing::debug!(connection_id, group_id, expired, "Requests timed out");
                freed.push((connection_id, group_id, expired));
            });
        if let (true, Some(&(connection_id, group_id, expired))) =
            (self.pool.is_preloading(), freed.first())
        {
            let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
            return Err(crate::Error::Connection(format!(
                "Traffic group {group_id}, connection {connection_id} ({}): {expired} \
                 request(s) timed out during preload",
                protocol.name()
            )));
        }
        let expired = !freed.is_empty();
        for (connection_id, group_id, _) in freed {
            let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
            self.pool.try_schedule_connection(connection_id, protocol);
        }
        Ok(expired)
    }

    fn maintain_tx_queues(&mut self, now_ns: u64) {
        if now_ns >= self.next_tx_cleanup_ns {
            self.pool.cleanup_stale_tx_queues_at(now_ns);
            self.next_tx_cleanup_ns = now_ns.saturating_add(1_000_000_000);
        }
    }

    /// Close a connection that failed with `error` after setup, if its peer
    /// ended it, counting its pending measurement requests as failed and
    /// the connection as lost, which makes the run invalid: it measured
    /// fewer connections than configured. A connection still in setup fails
    /// the run instead, since it never applied its load, and so does one
    /// that the client's own transport ended, or whose end it cannot
    /// attribute (see [`Self::client_failure`]).
    fn close_failed(
        &mut self,
        connection_id: usize,
        group_id: usize,
        error: crate::Error,
    ) -> Result<()> {
        if let Some(failure) = self.setup_failure(connection_id, group_id, &error) {
            self.fail_at(connection_id, group_id, FailureSource::of(&error), None);
            let _ = self.pool.close(connection_id);
            return Err(failure);
        }
        let crate::Error::Closed(Closer::Peer, cause) = &error else {
            return Err(self.client_failure(connection_id, group_id, error));
        };
        self.lost.entry(group_id).or_default().record(cause);
        let close_error = self
            .protocols
            .get_mut(&group_id)
            .and_then(|protocol| protocol.on_connection_closed(connection_id));
        tracing::warn!(connection_id, "Connection disconnected: {}", error);
        if let Some(state) = self.pool.get_state_mut(connection_id) {
            let mut failed = state.measured_pending_count() as u64;
            // The protocol's error reply completes the request whose answer
            // was cut short, so that one did not fail as well. Its answer
            // never arrived whole, so like a failed one it has no latency
            if let Some(reply) = close_error.filter(|_| state.oldest_pending_is_measured()) {
                self.stats.record_error_reply(group_id, connection_id, None, reply.kind, None);
                failed -= 1;
            }
            if failed > 0 {
                self.stats.record_failed(group_id, connection_id, failed);
            }
            // Requests it had not sent yet never go out
            let abandoned = state.abandon_unsent_with_write_blocked(true);
            if abandoned.count > 0 {
                self.cap_blocked_sends += u64::from(abandoned.reconnect_cap_blocked);
                self.stats.record_unsent_with_write_blocked(
                    group_id,
                    connection_id,
                    abandoned.count,
                    false,
                    abandoned.write_blocked_unsent,
                );
            }
        }
        let _ = self.pool.close(connection_id);
        Ok(())
    }

    /// The run's error for `connection_id`, which failed after setup with
    /// `error`, a connection error that is not its peer's end: its own
    /// transport ended it (an abort of the client's stack, such as ntcp's
    /// fail-closed sync), or cannot tell who did. The measuring client
    /// failed, not the server, so the run fails at once, as for a parse
    /// failure; the error and an ERROR line name the connection and the
    /// cause. The connection is closed.
    #[cold]
    fn client_failure(
        &mut self,
        connection_id: usize,
        group_id: usize,
        error: crate::Error,
    ) -> crate::Error {
        let source = FailureSource::of(&error);
        self.fail_at(connection_id, group_id, source, None);
        let (local, peer) = self.pool.connection_ends(connection_id);
        let _ = self.pool.close(connection_id);
        let addr =
            |addr: Option<SocketAddr>| addr.map_or_else(|| "?".to_string(), |a| a.to_string());
        let ended = match source {
            FailureSource::Local => "the client's transport ended it",
            _ => "who ended it is undetermined",
        };
        tracing::error!(
            thread_id = self.thread_id,
            group_id,
            connection_id,
            local = %addr(local),
            peer = %addr(peer),
            "Connection failed after setup, {ended}: {error}"
        );
        error.context(format_args!(
            "Thread {}, traffic group {group_id}, connection {connection_id} (local {}, peer {}) \
             failed after setup, {ended}",
            self.thread_id,
            addr(local),
            addr(peer)
        ))
    }

    /// Record that this worker fails at `connection_id`, for `source`, with
    /// where its response stream failed to parse, if it did
    #[cold]
    fn fail_at(
        &mut self,
        connection_id: usize,
        group_id: usize,
        source: FailureSource,
        parse_failure: Option<&ParseFailure>,
    ) {
        let (local_addr, peer_addr) = self.pool.connection_ends(connection_id);
        self.failure = Some(WorkerFailure {
            thread_id: self.thread_id,
            source,
            connection: Some(FailedConnection {
                group_id,
                connection_id,
                local_addr,
                peer_addr,
            }),
            parse_failure: parse_failure.map(ParseFailureReport::new),
        });
    }

    /// The run's error for the connection or I/O `error` of `connection_id`
    /// if the connection is still in setup, naming it; none otherwise
    fn setup_failure(
        &self,
        connection_id: usize,
        group_id: usize,
        error: &crate::Error,
    ) -> Option<crate::Error> {
        let cause = match error {
            crate::Error::Connection(cause) | crate::Error::Closed(_, cause) => cause.clone(),
            crate::Error::Io(e) => e.to_string(),
            _ => return None,
        };
        let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
        let phase = if protocol.setup_pending(connection_id) {
            "setup"
        } else if self.pool.is_preloading() {
            "preload"
        } else {
            return None;
        };
        Some(crate::Error::Connection(format!(
            "Traffic group {group_id}, connection {connection_id} ({}): connection closed during \
             {phase}: {cause}",
            protocol.name()
        )))
    }

    /// Give every connection in setup its setup deadline: the setup timeout
    /// after the pool started to open it
    fn arm_setup_deadlines(&mut self) {
        self.setup_deadlines.clear();
        let timeout_ns = self.setup_timeout.as_nanos().min(u64::MAX as u128) as u64;
        for &connection_id in self.pool.connection_ids() {
            let Some(state) = self.pool.get_state(connection_id) else {
                continue;
            };
            let protocol =
                self.protocols.get(&state.group_id()).expect("Protocol not found for group_id");
            if protocol.setup_pending(connection_id) {
                let deadline_ns = state.opened_ns().saturating_add(timeout_ns);
                self.setup_deadlines.push_back((deadline_ns, connection_id));
            }
        }
        // The pool opens its connections in ID order, one after the other
        debug_assert!(self.setup_deadlines.iter().is_sorted_by_key(|&(deadline, _)| deadline));
    }

    /// Fail the run if a connection whose setup deadline passed by `now_ns`
    /// is still in setup
    fn check_setup_deadlines(&mut self, now_ns: u64) -> Result<()> {
        while let Some(&(deadline_ns, connection_id)) = self.setup_deadlines.front() {
            if deadline_ns > now_ns {
                break;
            }
            self.setup_deadlines.pop_front();
            let Some(state) = self.pool.get_state(connection_id) else {
                continue;
            };
            let group_id = state.group_id();
            let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
            if protocol.setup_pending(connection_id) {
                return Err(crate::Error::Connection(format!(
                    "Traffic group {group_id}, connection {connection_id} ({}): connection setup \
                     did not finish within the setup timeout ({:?})",
                    protocol.name(),
                    self.setup_timeout
                )));
            }
        }
        Ok(())
    }

    /// Fail the run if a connection is still in setup: the server never
    /// finished it, so the connection never applied its load
    fn check_setup_done(&self) -> Result<()> {
        for &connection_id in self.pool.connection_ids() {
            let Some(state) = self.pool.get_state(connection_id) else {
                continue;
            };
            let group_id = state.group_id();
            let protocol = self.protocols.get(&group_id).expect("Protocol not found for group_id");
            if protocol.setup_pending(connection_id) {
                return Err(crate::Error::Connection(format!(
                    "Traffic group {group_id}, connection {connection_id} ({}): connection setup \
                     did not finish by the end of the run",
                    protocol.name()
                )));
            }
        }
        Ok(())
    }

    /// Count the intended sends of every connection scheduled before the end
    /// of the window that were never sent: those its schedule had not
    /// reached, and those still queued behind bytes the transport did not
    /// take, which stop counting as sent if they go out later
    fn record_unsent(&mut self, end_ns: u64) {
        // Check what prevents the next pick before abandonment marks the
        // queued measurement requests as warmup.
        let scheduled = self.pool.count_unsent_with_cap(end_ns, UNSENT_WALK_CAP, |state| {
            let protocol = self.protocols.at(state.protocol_slot);
            !protocol.is_done()
                && !protocol.setup_pending(state.connection_id())
                && protocol.can_send(state.connection_id())
        });
        let stats = &mut self.stats;
        let write_blocked_sends = &mut self.write_blocked_sends;
        self.pool
            .abandon_unsent_with_write_blocked(|connection_id, group_id, abandoned| {
                stats.record_unsent_with_write_blocked(
                    group_id,
                    connection_id,
                    abandoned.count,
                    false,
                    abandoned.write_blocked_unsent,
                );
                *write_blocked_sends += abandoned.write_blocked;
                self.cap_blocked_sends += u64::from(abandoned.reconnect_cap_blocked);
            });
        for unsent in scheduled {
            if unsent.capped {
                tracing::warn!(
                    connection_id = unsent.connection_id,
                    cap = UNSENT_WALK_CAP,
                    "Unsent request count stopped at its cap; it is a lower bound"
                );
            }
            // A full pipeline draining after quota cannot delay another request.
            let protocol =
                self.protocols.get(&unsent.group_id).expect("Protocol not found for group_id");
            let write_blocked = if protocol.is_done() {
                0
            } else {
                self.cap_blocked_sends = self.cap_blocked_sends.saturating_add(unsent.cap_blocked);
                unsent.write_blocked
            };
            stats.record_unsent_with_write_blocked(
                unsent.group_id,
                unsent.connection_id,
                unsent.count,
                unsent.capped,
                write_blocked,
            );
        }
    }

    /// Wait for pending responses after the measurement window, and for the
    /// TX timestamps of responses that came before them, until none is
    /// pending or waiting or `drain_timeout` passes. Sends nothing.
    /// Measurement requests still pending then are counted as timed out,
    /// without a latency, and those the transport never took in full, a
    /// closed loop's, as unsent. Connections that stand still are marked
    /// (see [`ConnectionReport::stalled`]).
    fn drain_responses(&mut self) -> Result<()> {
        // Never wait on an unsent in-flight reconnect during post-window drain;
        // pending responses and DrainingForReconnect TX timestamps still drain.
        self.pool.abort_connecting_for_drain()?;
        let timeout_ns = self.config.drain_timeout.as_nanos().min(u64::MAX as u128) as u64;
        let deadline_ns = timing::time_ns().saturating_add(timeout_ns);
        // Only ready connections and timeouts end pending requests, so a
        // poll that reports neither leaves them pending: a busy-polling
        // drain checks every connection only when one may have finished
        let mut pending = self.has_pending();
        while pending || self.pool.has_deferred() {
            let now_ns = timing::time_ns();
            if now_ns >= deadline_ns || self.aborted() {
                break;
            }
            // Short waits keep TX timestamp polling and the deadline responsive.
            let wait_ns = (deadline_ns - now_ns).min(10_000_000);
            let wait_ns = [self.pool.next_request_deadline(), self.pool.next_deferred_deadline()]
                .into_iter()
                .flatten()
                .fold(wait_ns, |wait_ns, next| wait_ns.min(next.saturating_sub(now_ns)));
            // A piece sent may have been the last thing to wait for, too
            let owing = self.pool.has_owing();
            self.process_responses(self.busy_poll_timeout(Duration::from_nanos(wait_ns), now_ns))?;
            let ready = !self.ready_ids.is_empty();
            if ready {
                self.last_io_ns = now_ns;
            }
            if self.expire_requests(timing::time_ns())? || ready || owing {
                pending = self.has_pending();
            }
        }

        self.drain_exhausted = pending || self.pool.has_deferred();
        let (mut timed_out, mut unsent) = (0, 0);
        let window_ns = self.window_opened_ns.zip(self.window_closed_ns);
        for left in self.pool.give_up_unfinished(timing::time_ns(), window_ns) {
            if left.unanswered > 0 {
                self.stats.record_timed_out(left.group_id, left.connection_id, left.unanswered);
                timed_out += left.unanswered;
            }
            if left.unsent > 0 {
                self.stats.record_unsent_with_write_blocked(
                    left.group_id,
                    left.connection_id,
                    left.unsent,
                    false,
                    left.write_blocked_unsent,
                );
                self.write_blocked_sends += left.write_blocked;
                unsent += left.unsent;
            }
            self.log_unfinished(&left);
        }
        // The verifier saw these replies before the pool dropped them.
        if !self.verification_baseline.is_empty() {
            for (group_id, dropped) in self.pool.take_dropped_successes() {
                if let Some(offset) = self.verification_baseline.get_mut(&group_id) {
                    *offset += dropped;
                }
            }
        }
        if timed_out > 0 {
            tracing::warn!(
                thread_id = self.thread_id,
                timed_out_requests = timed_out,
                drain_timeout = ?self.config.drain_timeout,
                "Requests still pending after the drain timeout count as timed out"
            );
        }
        if unsent > 0 {
            tracing::warn!(
                thread_id = self.thread_id,
                unsent_requests = unsent,
                drain_timeout = ?self.config.drain_timeout,
                "Requests still not written in full after the drain timeout count as unsent"
            );
        }
        Ok(())
    }

    /// Log the requests a connection had left after the drain timeout, with
    /// what its transport tells about it: `readable_bytes` is 0 if the server
    /// is silent, and more if this side missed that a response arrived
    #[cold]
    fn log_unfinished(&self, left: &Unfinished) {
        let info = self.pool.transport_info(left.connection_id);
        let info = info.as_ref();
        // Fields without a value are left out of the line
        tracing::warn!(
            thread_id = self.thread_id,
            group_id = left.group_id,
            connection_id = left.connection_id,
            local_addr = ?left.local_addr,
            pending = left.unanswered,
            unsent = (left.unsent > 0).then_some(left.unsent),
            unmeasured = (left.unmeasured > 0).then_some(left.unmeasured),
            stalled = left.stalled.then_some(true),
            readable_bytes = self.pool.readable_bytes(left.connection_id),
            state = info.map(|info| info.state.unwrap_or("unknown")),
            unacked = info.map(|info| info.unacked),
            total_retrans = info.map(|info| info.total_retrans),
            rto_backoff = info.map(|info| info.rto_backoff),
            rto_us = info.map(|info| info.rto_us),
            notsent_bytes = info.map(|info| info.notsent_bytes),
            send_used = info.map(|info| info.send_used),
            receive_used = info.map(|info| info.receive_used),
            cwnd = info.map(|info| info.cwnd),
            max_send_window = info.map(|info| info.max_send_window),
            last_data_recv_ms = info.map(|info| info.last_data_recv_ms),
            "Connection still has pending requests after drain timeout"
        );
    }

    /// Whether a connection waits for a response, or its protocol holds
    /// driven bytes back, even if the connection takes none now
    fn has_pending(&self) -> bool {
        self.pool.connection_ids().iter().any(|&id| {
            self.pool.get_state(id).is_some_and(|state| {
                state.pending_count() > 0
                    || state.rest() != Rest::Nothing
                    || (self.scanning && state.has_queued_writes())
            })
        })
    }

    /// Get the stats collector
    pub fn stats(&self) -> &S {
        &self.stats
    }

    /// Consume the worker and return stats
    pub fn into_stats(self) -> S {
        self.stats
    }

    /// How the worker's connection group converted NIC timestamps, if it
    /// did (see [`ConnectionGroup::clock_calibration`])
    pub fn clock_calibration(&self) -> Option<xylem_transport::ClockCalibrationReport> {
        self.pool.clock_calibration()
    }

    /// Take the ntcp snapshots from the start and end of the load loop.
    ///
    /// Their `dpdk_port_tx` readings include continuous warmup and drain.
    pub fn take_ntcp_window(&mut self) -> Option<(NtcpCounters, NtcpCounters)> {
        self.ntcp_window.take()
    }

    /// An RDMA worker's settings, its writes over the load loop, and its
    /// connections' ends so far, most of which come after the loop; none for
    /// other transports
    pub fn rdma_window(&self) -> Option<RdmaCounters> {
        let window = self.rdma_window?;
        let now = self.pool.rdma_counters()?;
        Some(RdmaCounters {
            ended_data_unconfirmed: now.ended_data_unconfirmed,
            ended_control_unconfirmed: now.ended_control_unconfirmed,
            ..window
        })
    }

    /// The connections whose peer ended them after setup, by traffic group
    pub fn lost_connections(&self) -> &BTreeMap<usize, LostConnections> {
        &self.lost
    }

    /// Where and why the run failed with `error`, this worker's error: at
    /// the connection it recorded, if it failed at one, else by the
    /// error's kind
    pub fn failure(&self, error: &crate::Error) -> WorkerFailure {
        self.failure.clone().unwrap_or_else(|| WorkerFailure {
            thread_id: self.thread_id,
            source: FailureSource::of(error),
            connection: None,
            parse_failure: None,
        })
    }

    /// The packets the worker's ntcp network discarded so far, over its
    /// whole run, by drop reason; only the reasons that counted any, and
    /// none for other transports
    pub fn ntcp_drops(&self) -> BTreeMap<String, u64> {
        self.pool.ntcp_counters().map_or_else(BTreeMap::new, |counters| {
            counters
                .drops
                .into_iter()
                .filter(|&(_, count)| count > 0)
                .map(|(reason, count)| (reason.to_string(), count))
                .collect()
        })
    }

    /// Number of connections whose close linger expired, read after the run.
    pub fn close_linger_timeouts(&self) -> Option<u64> {
        self.pool.close_linger_timeouts()
    }

    /// Payload verification reports for traffic groups on this worker that
    /// have opt-in verification enabled
    pub fn verification_reports(&self) -> Vec<(usize, xylem_common::VerificationReport)> {
        let mut reports: Vec<_> = self
            .protocols
            .iter()
            .filter_map(|(&group_id, proto)| {
                proto.verification_report().map(|report| (group_id, report))
            })
            .collect();
        reports.sort_by_key(|(group_id, _)| *group_id);
        reports
    }

    /// Successful measured replies accounted for by a reply verifier through
    /// drain, including legitimate non-payload replies. `None` for a missing
    /// baseline or inconsistent counters. Byte-stream reports count bytes
    /// instead and must not be compared to request counts.
    ///
    /// Call this after the drain finalizes the counts, using the group's
    /// `verified` count from [`Self::verification_reports`].
    pub fn verification_coverage(&self, group_id: usize, verified: u64) -> Option<u64> {
        let offset = *self.verification_baseline.get(&group_id)?;
        (verified + self.protocols[&group_id].verification_exempt()).checked_sub(offset)
    }

    /// Per-worker-thread open-loop send-lag diagnostics over the measurement
    /// window; `None` when no open-loop measurement request was sent
    pub fn send_lag_summary(&self) -> Option<crate::stats::WorkerSendLagSummary> {
        self.send_lag.summary()
    }

    /// Open-loop arrivals that found no connection with a free pipeline slot
    /// (`pending_count == max_pending_per_connection`) when due; 0 for closed-loop
    pub fn cap_blocked_sends(&self) -> u64 {
        self.cap_blocked_sends
    }

    /// Measured requests that hit transport write backpressure (`WouldBlock` or
    /// a partial write leaving bytes waiting for `Writable`)
    pub fn write_blocked_sends(&self) -> u64 {
        self.write_blocked_sends
    }

    /// Highest `pending_count()` observed on any connection of this thread
    /// during the measurement window
    pub fn max_pending_depth(&self) -> usize {
        self.max_pending_depth
    }

    /// NIC receive drops through drain, including continuous warmup, when
    /// this worker read the counters and they passed their check.
    pub fn nic_rx_drops_window(&self) -> Option<&NicRxDropsWindow> {
        self.nic_rx_window.as_ref()
    }

    /// This thread's run and run-queue wait over its load loop, from
    /// `/proc/thread-self/schedstat`; `None` off Linux
    pub fn window_schedstat(&self) -> Option<ThreadSchedstat> {
        self.window_schedstat
    }
}

/// Specialized implementation for Unix domain sockets
impl<P: Protocol, S: StatsRecorder> Worker<xylem_transport::UnixConnectionGroup, P, S> {
    /// Create a new pipelined worker for Unix domain sockets
    ///
    /// This constructor handles Unix socket paths instead of SocketAddr targets.
    pub fn new_multi_group_unix(
        factory: &xylem_transport::UnixTransportFactory,
        protocols: HashMap<usize, P>,
        stats: S,
        config: WorkerConfig,
        groups: Vec<crate::connection::UnixTrafficGroupConfig>,
    ) -> Result<Self> {
        let roles = connection_roles(&protocols, groups.iter().map(|g| (g.0, g.2)));
        let pool = ConnectionPool::new_multi_group_unix_with_roles(factory, groups, &roles)?;

        Ok(Self::from_pool(pool, protocols, stats, config))
    }
}

/// `parsed`, or the run's error if it is an error reply during preload:
/// preload must fill the server, so an error reply to it fails the run,
/// whatever `on_error` says
fn reject_preload_error<'a, Id>(
    parsed: anyhow::Result<Parsed<'a, Id>>,
    group_id: usize,
    connection_id: usize,
    protocol: &str,
) -> Result<Parsed<'a, Id>> {
    match parsed? {
        Parsed::Complete { error: Some(error), .. } => Err(crate::Error::Protocol(format!(
            "Traffic group {group_id}, connection {connection_id} ({protocol}): error reply \
                 {} during preload: {}",
            error.kind.escape_debug(),
            error.message.escape_debug()
        ))),
        parsed => Ok(parsed),
    }
}

/// Wait until `time_ns` (a `timing::time_ns` value): sleep until shortly
/// before it, then spin to it
fn wait_until(time_ns: u64) {
    let now_ns = timing::time_ns();
    if time_ns.saturating_sub(now_ns) > 2_000_000 {
        std::thread::sleep(Duration::from_nanos(time_ns - now_ns - 1_000_000));
    }
    timing::busy_wait_until(time_ns);
}

/// The connection roles each group's protocol asks for, by group ID, given
/// `(group_id, load connections)` for every group of the worker
fn connection_roles<P: Protocol>(
    protocols: &HashMap<usize, P>,
    groups: impl Iterator<Item = (usize, usize)>,
) -> HashMap<usize, Vec<ConnectionRole>> {
    groups
        .filter_map(|(group_id, load)| {
            let protocol = protocols.get(&group_id)?;
            Some((group_id, protocol.connection_roles(load)))
        })
        .collect()
}

#[cfg(test)]
mod split_fuzz;

#[cfg(test)]
mod piece_tests;

#[cfg(test)]
mod backpressure_matrix {
    use super::*;
    use crate::scheduler::{
        FixedRatePolicy, GroupDispatchScheduler, PolicyScheduler, UniformPolicyScheduler,
    };
    use crate::stats::SamplingPolicy;
    use xylem_transport::{RecvOutcome, Result as IoResult, SendProgress, SendReceipt, Timestamp};

    #[derive(Clone, Copy, Debug)]
    pub enum Case {
        Cap,
        GroupCap,
        Staggered,
        First,
        Slow,
        Boundary,
        PauseThenBlock,
        Recovered,
        Pause,
        WarmupReblock,
        GroupWarmupReblock,
        WarmupCleanReblock,
        GroupWarmupCleanReblock,
        WarmupCap,
        WarmupRecoveredPause,
    }
    use Case::*;

    // The peer controls only I/O readiness and the clock. The worker runs its
    // normal scheduler, pending queue, measurement cutoff and drain.
    pub struct Peer {
        case: Case,
        start: Option<u64>,
        replies: Vec<Option<Vec<u8>>>,
        sent: usize,
        writable: bool,
        draining: bool,
    }

    impl TransportFactory for Case {
        type Group = Peer;

        fn create_group(&self) -> IoResult<Peer> {
            Ok(Peer {
                case: *self,
                start: None,
                replies: vec![],
                sent: 0,
                writable: false,
                draining: false,
            })
        }
    }

    impl Case {
        pub fn duration(self) -> Duration {
            Duration::from_millis(match self {
                Cap | GroupCap => 50,
                Staggered => 8,
                Slow => 16_000,
                _ if !self.warmup().is_zero() => 4_000,
                _ => 2_000,
            })
        }

        fn warmup_release_us(self) -> Option<u64> {
            match self {
                WarmupReblock
                | GroupWarmupReblock
                | WarmupCleanReblock
                | GroupWarmupCleanReblock
                | WarmupCap => Some(3_998_500),
                WarmupRecoveredPause => Some(500),
                _ => None,
            }
        }

        pub fn warmup(self) -> Duration {
            Duration::from_secs(u64::from(self.warmup_release_us().is_some()))
        }

        pub fn depth(self) -> usize {
            if matches!(self, WarmupCap) {
                1
            } else {
                2
            }
        }

        pub fn group(self) -> bool {
            matches!(self, GroupCap | Staggered | GroupWarmupReblock | GroupWarmupCleanReblock)
        }

        pub fn echo(self) -> bool {
            matches!(self, Cap | GroupCap | Staggered)
        }
    }

    impl ConnectionGroup for Peer {
        fn add_connection(&mut self, _: &SocketAddr) -> IoResult<usize> {
            self.replies.push(None);
            Ok(self.len() - 1)
        }

        fn len(&self) -> usize {
            self.replies.len()
        }

        fn open_ntcp_window(&mut self, start: u64) {
            self.start = Some(start);
            self.sent = 0;
        }

        fn send(&mut self, _: usize, _: &[u8]) -> IoResult<SendReceipt> {
            unreachable!("stream writes use try_send")
        }

        fn try_send(&mut self, id: usize, data: &[u8]) -> IoResult<SendProgress> {
            // Hold the final warmup chunk so the next arrival is measured.
            let accept = self.draining
                || (self.start.is_none() && self.sent < 999)
                || match self.case {
                    Cap | GroupCap => self.sent == 0,
                    Staggered => self.sent < 2,
                    First => false,
                    Slow => std::mem::take(&mut self.writable),
                    Boundary => self.sent < 1999,
                    PauseThenBlock => self.sent < 1500,
                    Recovered => self.writable,
                    Pause => true,
                    // The first accepted chunk finishes warmup. Allow zero,
                    // one or 3000 clean measured chunks before blocking again.
                    WarmupReblock | GroupWarmupReblock | WarmupCap => {
                        self.writable && self.sent == 0
                    }
                    WarmupCleanReblock | GroupWarmupCleanReblock => self.writable && self.sent < 2,
                    WarmupRecoveredPause => self.writable && self.sent < 3001,
                };
            if accept {
                self.sent += 1;
                if self.case.echo() {
                    assert!(self.replies[id].replace(data.to_vec()).is_none());
                }
            }
            let receipt = SendReceipt { timestamp: Timestamp::now(), tx: None };
            Ok(SendProgress {
                accepted: if accept { data.len() } else { 0 },
                receipt,
            })
        }

        fn recv(&mut self, id: usize, buf: &mut [u8]) -> IoResult<RecvOutcome> {
            let Some(bytes) = self.replies[id].take() else {
                return Ok(RecvOutcome::WouldBlock);
            };
            buf[..bytes.len()].copy_from_slice(&bytes);
            Ok(RecvOutcome::Data {
                len: bytes.len(),
                timestamp: Timestamp::now(),
            })
        }

        fn spins_in_poll(&self) -> bool {
            true
        }

        fn poll(&mut self, timeout: Duration, ready: &mut Vec<usize>) -> IoResult<()> {
            ready.clear();
            let Some(start) = self.start else {
                timing::test_clock::advance(timeout);
                return Ok(());
            };
            let elapsed = Duration::from_nanos(timing::time_ns() - start);
            if elapsed >= self.case.duration() {
                self.draining = true;
                ready.extend(0..self.len());
                return Ok(());
            }
            // Poll at each millisecond, except for the earlier replies and
            // the client pauses. Release conn0 just before the 5 ms arrival
            // so the clock's per-read ticks cannot move it across that pick.
            let us = elapsed.as_micros() as u64;
            let mut next = match (self.case, us) {
                (Staggered, 1000..1500) => 1500,
                (Staggered, 4000..4900) => 4900,
                (Recovered, 0..500) => 500,
                (PauseThenBlock, 1_499_000..1_500_000) => 1_999_500,
                (Pause, 1_499_000..1_500_000) => 2_000_000,
                (WarmupRecoveredPause, 2_999_000..3_000_000) => 3_999_500,
                // A small clean chunk flushes at the end of the send pass.
                // Let the next pick block before the final 3999 ms arrival.
                (WarmupCleanReblock | GroupWarmupCleanReblock, 3_998_500..3_998_750) => 3_998_750,
                _ => (us / 1000 + 1) * 1000,
            };
            if let Some(at) = self.case.warmup_release_us().filter(|&t| us < t && t <= next) {
                next = at;
                self.writable = true;
                ready.push(0);
            }
            timing::test_clock::advance(Duration::from_micros(next) - elapsed);
            match (self.case, next) {
                (Cap | GroupCap, 11_000) | (Staggered, 4900) => ready.push(0),
                (Staggered, 1500) => ready.push(1),
                // One recovery at 0.5 ms, or one chunk every odd millisecond.
                (Recovered, 500) | (Slow, _) if !next.is_multiple_of(2000) => {
                    self.writable = true;
                    ready.push(0);
                }
                _ => {}
            }
            Ok(())
        }

        fn close(&mut self, _: usize) -> IoResult<()> {
            Ok(())
        }

        fn close_all(&mut self) -> IoResult<()> {
            Ok(())
        }
    }

    pub fn run<P: Protocol>(
        case: Case,
        protocol: P,
        publish: impl Fn(usize, Arc<AtomicU64>, ScanBucket) -> bool + Send + 'static,
    ) -> Worker<Peer, P> {
        let _clock = timing::test_clock::TestClock::start();
        let duration = case.duration();
        let width = duration / if case.echo() { 16 } else { 4 };
        let rate = if matches!(case, Cap | GroupCap) {
            100.0
        } else {
            1000.0
        };
        let scheduler: Box<dyn PolicyScheduler> = if case.group() {
            Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(rate))))
        } else {
            Box::new(UniformPolicyScheduler::fixed_rate(rate))
        };
        let mut worker = Worker::new(
            &case,
            protocol,
            TupleStatsCollector::new(SamplingPolicy::Unlimited, width),
            WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration,
                conn_count: if matches!(case, Staggered) { 2 } else { 1 },
                max_pending_per_conn: case.depth(),
                drain_timeout: DEFAULT_DRAIN_TIMEOUT,
            },
            scheduler,
        )
        .unwrap();
        worker.set_warmup(case.warmup());
        if case.echo() {
            worker.set_max_requests_per_connection(0, Some(2));
        } else {
            worker.scanning = true;
            let deadline = worker.deadline.clone();
            worker
                .stream_buckets(
                    width,
                    duration,
                    false,
                    Box::new(move |k, b| publish(k, deadline.clone(), b)),
                )
                .unwrap();
        }
        let start = timing::time_ns();
        worker.run_at(start).unwrap();
        if !case.warmup().is_zero() {
            assert_eq!(worker.stats().experiment_start_ns(), start + 1_000_000_000);
            assert_eq!(worker.stats().measurement_end_ns(), Some(start + 5_000_000_000));
        }
        assert!(!worker.drain_exhausted, "{case:?}");
        assert!(worker.connection_reports().iter().all(|c| !c.stalled));
        worker
    }

    #[test]
    fn cap_release_while_the_last_write_still_holds_the_schedule() {
        for (case, completed, unsent, blocked, cap) in
            [(Cap, 1, 4, 4, 0), (GroupCap, 1, 4, 4, 0), (Staggered, 2, 6, 5, 1)]
        {
            let worker = run(case, xylem_protocols::XylemEchoProtocol::default(), |_, _, _| true);
            let q = worker.stats().request_counts_global();
            assert_eq!((q.sent, q.completed), (completed, completed), "{case:?}");
            assert_eq!((q.unsent, q.write_blocked_unsent), (unsent, blocked), "{case:?}");
            assert_eq!(worker.cap_blocked_sends(), cap, "{case:?}");
            assert_eq!(worker.write_blocked_sends(), completed, "{case:?}");
        }
    }

    #[test]
    fn stream_distinguishes_a_slow_sink_from_a_client_pause_and_a_cutoff_write() {
        use xylem_protocols::{StreamConfig, StreamProtocol};
        let config = StreamConfig { chunk_size: 16, ..Default::default() };
        for (case, sent, unsent, blocked, writes) in [
            (First, 0, 2000, 2000, 1),
            (Slow, 8000, 8000, 1, 8001),
            (Boundary, 1999, 1, 1, 1),
            (PauseThenBlock, 1500, 500, 1, 1),
            (Recovered, 2000, 0, 0, 1),
            (Pause, 1500, 500, 0, 0),
        ] {
            let worker = run(case, StreamProtocol::from_config(&config).unwrap(), |_, _, _| true);
            let q = worker.stats().request_counts_global();
            assert_eq!((q.sent, q.completed, q.one_way_sent), (0, 0, sent), "{case:?}");
            assert_eq!((q.unsent, q.write_blocked_unsent), (unsent, blocked), "{case:?}");
            assert_eq!(q.offered(), sent + unsent);
            assert_eq!((worker.write_blocked_sends(), worker.cap_blocked_sends()), (writes, 0));
            assert_eq!(worker.stats().aggregate_global(case.duration()).tx_bytes, sent * 16);
            assert_eq!(
                worker.connection_reports()[0].bytes.sent,
                (sent + u64::from(blocked > 0)) * 16
            );
        }
    }

    #[test]
    fn timed_warmup_recovery_distinguishes_write_blockage_from_a_later_pause() {
        use xylem_protocols::{StreamConfig, StreamProtocol};
        let config = StreamConfig { chunk_size: 16, ..Default::default() };
        for (case, sent, blocked, cap) in [
            (WarmupReblock, 0, 4000, 0),
            (GroupWarmupReblock, 0, 4000, 0),
            (WarmupCleanReblock, 1, 3999, 0),
            (GroupWarmupCleanReblock, 1, 3999, 0),
            (WarmupCap, 0, 0, 4000),
            (WarmupRecoveredPause, 3000, 1, 0),
        ] {
            let worker = run(case, StreamProtocol::from_config(&config).unwrap(), |_, _, _| true);
            let q = worker.stats().request_counts_global();
            assert_eq!(
                (q.sent, q.completed, q.one_way_sent, q.one_way_blocked_late),
                (0, 0, sent, 0),
                "{case:?}"
            );
            assert_eq!(
                (q.offered(), q.unsent, q.write_blocked_unsent),
                (4000, 4000 - sent, blocked),
                "{case:?}"
            );
            assert!(!q.unsent_capped);
            assert_eq!(
                (worker.write_blocked_sends(), worker.cap_blocked_sends()),
                (1, cap),
                "{case:?}"
            );
            // The warmup write completes in-window and the last write in
            // drain. Only the clean measured chunks contribute to stats.
            let report = worker.connection_reports()[0];
            assert_eq!(worker.stats().aggregate_global(case.duration()).tx_bytes, sent * 16);
            assert_eq!(report.window_bytes.unwrap().sent, (sent + 1) * 16);
            assert_eq!(report.window_requests_completed, Some(0), "{case:?}");
            assert_eq!(report.bytes.sent, (1000 + sent + 1) * 16);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use xylem_common::{ErrorReply, Parsed, Request, RequestMeta};
    use xylem_transport::TcpTransportFactory;

    use crate::connection::test_support::{FakeFactory, FakeGroup, FakeIo, ReconnectMode, RxDrops};
    use crate::scheduler::{PolicyScheduler, UniformPolicyScheduler};
    use crate::stats::SamplingPolicy;

    #[derive(Default)]
    struct FakeProtocol {
        next_id: u64,
        fail: bool,
        steady: bool,
        unexpected_warmup: Option<u64>,
        verified: Option<u64>,
        /// Observe the wire and advance simulated time as each reply is parsed.
        on_reply: Option<Box<dyn FnMut(u64) + Send>>,
        /// Requests with a lower ID are warmup requests.
        warmup: u64,
        /// Requests with a lower ID are setup requests, sent one at a time:
        /// the protocol cannot send while one is pending.
        setup: u64,
        setup_pending: bool,
        /// Report setup through `Protocol::setup_pending`, so it goes out
        /// off the schedule
        report_setup: bool,
        /// Requests with a lower ID are preload requests, which every
        /// connection draws from
        preload: u64,
        /// Responses to these requests are error replies of the given kind
        errors: HashMap<u64, &'static str>,
        miss: bool,
        /// Generate one-way requests after setup and protocol warmup.
        one_way: bool,
        /// Bytes each request carries after its 8-byte ID
        padding: usize,
        /// Responses are [`tagged`]: the parser fails on any other tag
        tagged: bool,
        /// Requests with this ID and higher cannot be sent
        limit: Option<u64>,
        /// The peer ends connections after their last response
        peer_closes: bool,
        /// Done after this many requests: the window ends once they were
        /// answered or timed out, even if a busy machine takes long to run it
        quota: Option<u64>,
        /// Take replies that answer no request
        unsolicited: bool,
        /// A connection's end cuts an answer short, which the protocol
        /// reports as an error reply of this kind
        close_error: Option<&'static str>,
    }

    /// A masstree-like response the fake protocol parses when `tagged`: a
    /// tag byte, the request ID and 64 'x's
    fn tagged(id: u64) -> Vec<u8> {
        [&[0x95][..], &id.to_le_bytes(), &[b'x'; 64]].concat()
    }

    impl Protocol for FakeProtocol {
        type RequestId = u64;

        fn next_request(&mut self, _: usize) -> Request<u64> {
            let id = self.next_id;
            self.next_id += 1;
            if id < self.setup {
                self.setup_pending = true;
                return Request::setup(id.to_le_bytes().to_vec(), id);
            }
            if id < self.warmup || id < self.preload || self.unexpected_warmup == Some(id) {
                return Request::new(id.to_le_bytes().to_vec(), id, RequestMeta::warmup());
            }
            let mut data = id.to_le_bytes().to_vec();
            data.resize(8 + self.padding, 0);
            if self.one_way {
                return Request::one_way(data, id);
            }
            Request::measurement(data, id)
        }

        fn parse_response<'a>(
            &mut self,
            _: usize,
            data: &'a [u8],
        ) -> anyhow::Result<Parsed<'a, u64>> {
            if self.fail {
                anyhow::bail!("invalid test response");
            }
            if self.tagged {
                return match data {
                    [] => Ok(Parsed::Incomplete),
                    [0x95, ..] if data.len() < 73 => Ok(Parsed::Incomplete),
                    [0x95, ..] => {
                        let id = u64::from_le_bytes(data[1..9].try_into().unwrap());
                        Ok(Parsed::ok(73, id))
                    }
                    [tag, ..] => anyhow::bail!("bad tag {tag:#04x}"),
                };
            }
            if data.len() < 8 {
                return Ok(Parsed::Incomplete);
            }
            let id = u64::from_le_bytes(data[..8].try_into().unwrap());
            if let Some(on_reply) = &mut self.on_reply {
                on_reply(id);
            }
            if id < self.setup {
                self.setup_pending = false;
            }
            let error = self.errors.get(&id).map(|&kind| ErrorReply::new(kind, "test error"));
            if let Some(n) = &mut self.verified {
                *n += u64::from(error.is_none());
            }
            Ok(Parsed::Complete { consumed: 8, id, error, miss: self.miss })
        }

        fn verification_report(&self) -> Option<xylem_common::VerificationReport> {
            Some(xylem_common::VerificationReport {
                verified: self.verified?,
                ..Default::default()
            })
        }

        fn steady_request_response(&self, _: usize) -> bool {
            self.steady
        }

        fn peer_closes(&self) -> bool {
            self.peer_closes
        }

        fn can_send(&self, _: usize) -> bool {
            !self.setup_pending && self.limit.is_none_or(|limit| self.next_id < limit)
        }

        fn setup_pending(&self, _: usize) -> bool {
            self.report_setup && (self.setup_pending || self.next_id < self.setup)
        }

        fn preload_pending(&self, _: usize) -> bool {
            self.next_id < self.preload
        }

        fn is_done(&self) -> bool {
            self.quota.is_some_and(|quota| self.next_id >= quota)
        }

        fn accepts_unsolicited_responses(&self) -> bool {
            self.unsolicited
        }

        fn on_connection_closed(&mut self, _: usize) -> Option<ErrorReply<'static>> {
            self.close_error.map(|kind| ErrorReply::new(kind, "cut short"))
        }

        fn name(&self) -> &'static str {
            "Fake"
        }
        fn reset(&mut self) {}
    }

    /// The fake transport never blocks in poll, so keep its drain short.
    const FAKE_DRAIN_TIMEOUT: Duration = Duration::from_millis(20);

    fn global(worker: &Worker<FakeGroup, FakeProtocol>) -> crate::stats::AggregatedStats {
        worker.stats.aggregate_global(Duration::from_secs(1))
    }

    fn fake_worker(
        factory: &FakeFactory,
        max_pending: usize,
        scheduler: Box<dyn PolicyScheduler>,
    ) -> Worker<FakeGroup, FakeProtocol> {
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        Worker::new(
            factory,
            FakeProtocol::default(),
            stats,
            WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_millis(100),
                conn_count: 1,
                max_pending_per_conn: max_pending,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            },
            scheduler,
        )
        .unwrap()
    }

    /// Requests the fake transport took: the fake protocol's are 8 bytes
    fn sent_requests(factory: &FakeFactory) -> usize {
        factory.0.lock().unwrap().sent.iter().map(Vec::len).sum::<usize>() / 8
    }

    /// Feed identical real Masstree frames, receive ordering and actual I/O
    /// stamps to both pickers. The generator (including sequence and RNGs)
    /// stays shared by the group; byte equality includes its per-flow tags.
    #[test]
    fn steady_masstree_bursts_preserve_fixed_wire_latency_and_flow_ids() {
        use xylem_protocols::workload::{KeyGeneration, WeightedCommandSelector};
        use xylem_protocols::{MasstreeOp, MasstreeProtocol};
        use xylem_transport::Timestamp;
        const N: usize = 64;
        const ROUNDS: usize = 12;
        const GROUP: usize = 47;
        let stamps: Vec<_> = (0..ROUNDS).map(|_| (Timestamp::now(), Timestamp::now())).collect();
        let run = |enable: bool| {
            let protocol = MasstreeProtocol::with_workload_and_options(
                MasstreeOp::Get,
                KeyGeneration::random_with_seed(100_000, Some(1501)),
                64,
                "key:".into(),
                true,
                Some(1502),
                None,
            )
            .with_operations(Box::new(
                WeightedCommandSelector::with_seed(
                    vec![(MasstreeOp::Get, 95.), (MasstreeOp::Set, 5.)],
                    Some(1503),
                )
                .unwrap(),
            ));
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().user_stream = true;
            let mut stats =
                TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
            stats.set_keep_records(false);
            let config = WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_secs(1),
                conn_count: N,
                max_pending_per_conn: 1,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            };
            let mut worker = Worker::new_multi_group(
                &factory,
                HashMap::from([(GROUP, protocol)]),
                stats,
                config,
                vec![(GROUP, N, 1, Box::new(UniformPolicyScheduler::closed_loop()))],
            )
            .unwrap();
            worker.anchor_schedules(0);
            if enable {
                worker.bind_steady();
                assert_eq!(worker.awaiting_steady, u64::MAX);
                assert!(!worker.pool.steady(), "handshakes still pending");
            }
            assert_eq!(worker.send_requests().unwrap(), N);
            {
                let mut io = factory.0.lock().unwrap();
                for id in 0..N {
                    io.response_ids.push(id);
                    io.responses.push_back(Ok(vec![0x95, 0, 15, 0xc3, 0, 0xa3, b'B', b'a', b'g']));
                }
            }
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(worker.pool.steady(), enable);
            for (round, &(tx, rx)) in stamps.iter().enumerate() {
                factory.0.lock().unwrap().timestamp = tx;
                assert_eq!(worker.send_requests_before(0, u64::MAX).unwrap(), N);
                let mut io = factory.0.lock().unwrap();
                io.timestamp = rx;
                for i in 0..N {
                    let index = N * (round + 1) + (i * 37 + round) % N;
                    let id = io.sent_on[index];
                    let frame = &io.sent[index];
                    let mut reply = vec![0x93, 0xce];
                    reply.extend_from_slice(&frame[2..6]);
                    match frame[7] {
                        2 => reply.extend_from_slice(&[3, 0xa1, b'x']),
                        8 => reply.extend_from_slice(&[9, 1]),
                        op => panic!("unexpected op {op}"),
                    }
                    io.response_ids.push(id);
                    io.responses.push_back(Ok(reply));
                }
                drop(io);
                worker.process_responses(Duration::ZERO).unwrap();
            }
            let counts = worker.stats.request_counts_global();
            assert_eq!(
                (counts.sent, counts.completed, counts.errors, counts.timed_out),
                ((N * ROUNDS) as u64, (N * ROUNDS) as u64, 0, 0)
            );
            let duration = Duration::from_secs(1);
            let global = worker.stats.aggregate_global(duration);
            assert_eq!(
                global.min_latency,
                stamps.iter().map(|(tx, rx)| rx.duration_since(tx)).min()
            );
            assert_eq!(
                global.max_latency,
                stamps.iter().map(|(tx, rx)| rx.duration_since(tx)).max()
            );
            assert_eq!(worker.max_pending_depth(), 1);
            let io = factory.0.lock().unwrap();
            let mut progress = [0; N];
            for &id in &io.sent_on[N..] {
                progress[id] += 1;
            }
            assert_eq!(progress, [ROUNDS; N]);
            (
                io.sent.clone(),
                io.sent_on.clone(),
                io.flushes.clone(),
                serde_json::to_value(global).unwrap(),
                serde_json::to_value(worker.stats.aggregate_by_group(duration)).unwrap(),
                worker.stats.latency_breakdown(GROUP),
            )
        };
        assert_eq!(run(false), run(true));
    }

    #[test]
    fn blocked_depth_one_write_keeps_its_tag_and_times_the_final_accept() {
        let stamps = [(); 4].map(|()| xylem_transport::Timestamp::now());
        let run = |steady| {
            let factory = FakeFactory::default();
            {
                let mut io = factory.0.lock().unwrap();
                io.user_stream = true;
                io.accept_limit = Some(0);
                io.timestamp = stamps[0];
            }
            let mut stats =
                TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
            stats.set_keep_records(false);
            let mut worker = Worker::with_closed_loop(
                &factory,
                FakeProtocol { steady, ..Default::default() },
                stats,
                WorkerConfig {
                    target: "127.0.0.1:1".parse().unwrap(),
                    duration: Duration::from_secs(1),
                    conn_count: 1,
                    max_pending_per_conn: 1,
                    drain_timeout: FAKE_DRAIN_TIMEOUT,
                },
            )
            .unwrap();
            worker.enable_backlog_sampling(worker.stats.bucket_duration());
            worker.anchor_schedules(0);
            worker.bind_steady();
            assert_eq!(worker.pool.steady(), steady);
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert_eq!(worker.send_requests().unwrap(), 0);
            assert_eq!(worker.stats.request_counts_global().sent, 0);
            assert_eq!(worker.connection_reports()[0].requests_sent, 0);
            for (limit, stamp) in [(Some(3), stamps[1]), (None, stamps[2])] {
                {
                    let mut io = factory.0.lock().unwrap();
                    io.accept_limit = limit;
                    io.writable = true;
                    io.timestamp = stamp;
                }
                worker.process_responses(Duration::ZERO).unwrap();
                assert_eq!(worker.send_requests().unwrap(), 0);
                assert_eq!(worker.protocols.at(0).next_id, 1);
                assert_eq!(worker.stats.request_counts_global().sent, u64::from(limit.is_none()));
                assert_eq!(worker.stats.sample_backlog(0), u64::from(limit.is_none()));
                assert_eq!(
                    worker.connection_reports()[0].requests_sent,
                    u64::from(limit.is_none())
                );
            }
            {
                let mut io = factory.0.lock().unwrap();
                io.timestamp = stamps[3];
                io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            }
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(worker.write_blocked_sends(), 1);
            assert_eq!(worker.stats.request_counts_global().completed, 1);
            assert_eq!(worker.stats.sample_backlog(0), 0);
            assert_eq!(
                worker.stats.aggregate_global(Duration::from_secs(1)).min_latency,
                Some(stamps[3].duration_since(&stamps[2]))
            );
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert_eq!(worker.connection_reports()[0].requests_sent, 2);
            let io = factory.0.lock().unwrap();
            assert_eq!(io.sent.iter().map(Vec::len).collect::<Vec<_>>(), [3, 5, 8]);
            assert_eq!(io.sent.concat(), [0u64.to_le_bytes(), 1u64.to_le_bytes()].concat());
            (io.sent.clone(), io.sent_on.clone(), io.flushes.clone())
        };
        assert_eq!(run(false), run(true));
    }

    #[test]
    fn exception_after_a_pick_keeps_the_generated_frame_and_flush_prefix() {
        let run = |steady, fail_at| {
            let factory = FakeFactory::default();
            {
                let mut io = factory.0.lock().unwrap();
                io.user_stream = true;
                io.fail_send_at = fail_at;
            }
            let mut stats =
                TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
            stats.set_keep_records(false);
            let mut worker = Worker::with_closed_loop(
                &factory,
                FakeProtocol {
                    steady,
                    unexpected_warmup: (fail_at.is_none()).then_some(2),
                    ..Default::default()
                },
                stats,
                WorkerConfig {
                    target: "127.0.0.1:1".parse().unwrap(),
                    duration: Duration::from_secs(1),
                    conn_count: 5,
                    max_pending_per_conn: 1,
                    drain_timeout: FAKE_DRAIN_TIMEOUT,
                },
            )
            .unwrap();
            worker.anchor_schedules(0);
            worker.bind_steady();
            assert_eq!(worker.pool.steady(), steady);
            let result = worker.send_requests_before(0, u64::MAX);
            assert_eq!(result.is_err(), fail_at.is_some());
            let seen = worker.stats.request_counts_global().sent;
            let io = factory.0.lock().unwrap();
            if let Some(index) = fail_at {
                assert_eq!(seen as usize, index);
            } else {
                assert!(!worker.pool.steady());
                assert_eq!(seen, 4);
            }
            assert_eq!(worker.protocols.at(0).next_id, 5);
            (io.sent.clone(), io.sent_on.clone(), io.flushes.clone(), seen)
        };
        for fail_at in [None, Some(3)] {
            assert_eq!(run(false, fail_at), run(true, fail_at));
        }
    }

    #[test]
    fn a_round_writes_each_connection_once_and_flushes_once() {
        let factory = FakeFactory::default();
        // Closed loop with 4 requests in flight: one round sends 4, in one write
        let mut worker = fake_worker(&factory, 4, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        let sent: Vec<u8> = (0u64..4).flat_map(u64::to_le_bytes).collect();
        assert_eq!(factory.0.lock().unwrap().sent, [sent]);
        assert_eq!(factory.0.lock().unwrap().flushes, [1]);
        assert_eq!(worker.stats.request_counts_global().sent, 4);

        // A round that sends nothing flushes nothing
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().flushes, [1]);
    }

    #[test]
    fn a_round_sends_its_first_connection_once_it_moves_on() {
        let factory = FakeFactory::default();
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_millis(100),
            conn_count: 3,
            max_pending_per_conn: 2,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let mut worker =
            Worker::with_closed_loop(&factory, FakeProtocol::default(), stats, config).unwrap();
        worker.send_requests().unwrap();
        let io = factory.0.lock().unwrap();
        // The round picks the connections in turn. The first connection's
        // request went out once the round moved on, as a kernel socket would
        // have sent it; then each connection's queued requests took one
        // write, and the round one more flush
        assert_eq!(io.flushes, [1, 4]);
        assert_eq!(io.sent_on, [0, 1, 2, 0]);
        let sizes: Vec<usize> = io.sent.iter().map(Vec::len).collect();
        assert_eq!(sizes, [8, 16, 16, 8]);
    }

    #[test]
    fn closed_loop_pass_clock_preserves_request_order_and_transport_latencies() {
        use xylem_transport::TxTimestampInfo;

        // Both policies are always ready. The custom policy takes fresh clock
        // readings, providing a reference for the built-in closed-loop path.
        for closed_loop in [false, true] {
            let factory = FakeFactory::default();
            let scheduler = if closed_loop {
                UniformPolicyScheduler::closed_loop()
            } else {
                UniformPolicyScheduler::new(|| Box::new(FeedbackPolicy(Default::default())))
            };
            let config = WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_secs(1),
                conn_count: 3,
                max_pending_per_conn: 1,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            };
            let mut stats = TupleStatsCollector::default();
            stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 16, rate: 1.0 });
            let mut worker =
                Worker::new(&factory, FakeProtocol::default(), stats, config, Box::new(scheduler))
                    .unwrap();
            assert_eq!(worker.closed_loop, closed_loop);
            assert_eq!(worker.send_requests_before(17, u64::MAX).unwrap(), 3);

            // Free the full pipelines in a different order. Each request has
            // its own transport TX/RX pair, independent of either pass time.
            for id in [2u64, 0, 1] {
                let tx_ns = 10_000 + 300 * id;
                let rx_ns = tx_ns + 1_000 * (id + 1);
                {
                    let mut io = factory.0.lock().unwrap();
                    io.response_connection_id = id as usize;
                    io.tx_timestamps.push(TxTimestampInfo {
                        conn_id: id as usize,
                        tx_end: id as u32 + 1,
                        cumulative: true,
                        timestamp: sw_stamp(tx_ns),
                    });
                }
                respond_with_rx_stamp(&factory, id, rx_ns);
                worker.process_responses(Duration::ZERO).unwrap();
            }
            assert_eq!(worker.send_requests_before(29, u64::MAX).unwrap(), 3);
            let io = factory.0.lock().unwrap();
            let stream: Vec<_> = io
                .sent_on
                .iter()
                .zip(&io.sent)
                .map(|(&conn, data)| {
                    (conn, u64::from_le_bytes(data.as_slice().try_into().unwrap()))
                })
                .collect();
            assert_eq!(stream, [(0, 0), (1, 1), (2, 2), (2, 3), (0, 4), (1, 5)]);
            let connections = worker.stats.aggregate_by_connection(0, Duration::from_secs(1));
            for id in 0..3 {
                let latency = &connections[&(0, id)].latency;
                assert_eq!(latency.latency_sample_count, 1);
                assert_eq!(latency.mean_latency, Duration::from_micros(id as u64 + 1));
            }
            assert_eq!(worker.stats.send_lag_global().sample_count, 0);
        }
    }

    #[test]
    fn a_round_writes_its_queue_once_it_holds_a_write_batch() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 8, Box::new(UniformPolicyScheduler::closed_loop()));
        // Four requests fill a write batch
        let batch = crate::connection::WRITE_BATCH_BYTES;
        worker.protocols.get_mut(&0).unwrap().padding = batch / 4 - 8;
        worker.send_requests().unwrap();
        let io = factory.0.lock().unwrap();
        let sizes: Vec<usize> = io.sent.iter().map(Vec::len).collect();
        assert_eq!(sizes, [batch, batch]);
        assert_eq!(io.flushes, [2]);
        drop(io);
        assert_eq!(worker.stats.request_counts_global().sent, 8);
    }

    #[test]
    fn a_round_of_one_send_flushes_once() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().flushes, [1]);
    }

    #[test]
    fn scan_workers_share_a_window_even_when_the_stop_arrives_late() {
        use crate::threading::{CpuPinning, ThreadingRuntime};
        use std::sync::mpsc;

        for trigger_bucket in [7usize, 12] {
            let (tx, rx) = mpsc::channel::<(usize, Arc<AtomicU64>)>();
            let controller = std::thread::spawn(move || {
                let (_, d) = rx.iter().find(|&(k, _)| k >= trigger_bucket).unwrap();
                let (min, cap) = (4u64, 12u64);
                let prev = d
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |c| {
                        Some(c.max(min).min(cap) | SCAN_STOP)
                    })
                    .unwrap();
                let chosen = (prev & !SCAN_STOP).max(min).min(cap);
                for _ in rx {}
                chosen
            });
            let runtime = ThreadingRuntime::with_thread_ids(vec![0, 1], CpuPinning::None);
            let width = Duration::from_millis(10);
            let cap = Duration::from_millis(120);
            let measured = runtime
                .run_workers_with_preparation(false, move |_, start, _| {
                    let factory = FakeFactory::default();
                    let mut worker =
                        fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
                    worker.protocols.get_mut(&0).unwrap().limit = Some(0);
                    let d = start.deadline();
                    let tx = tx.clone();
                    worker.stream_buckets(
                        width,
                        cap,
                        false,
                        Box::new(move |k, _| {
                            let _ = tx.send((k, d.clone()));
                            true
                        }),
                    )?;
                    worker.run_with_start(start)?;
                    Ok((
                        worker.stats.experiment_start_ns(),
                        worker.stats.measurement_end_ns().unwrap(),
                    ))
                })
                .unwrap();
            let buckets = controller.join().unwrap();
            assert!((trigger_bucket as u64..=12).contains(&buckets), "{buckets}");
            let chosen_ns = buckets * width.as_nanos() as u64;
            let epoch = measured[0].0;
            assert_eq!(measured, vec![(epoch, epoch + chosen_ns); 2]);
        }
    }

    #[test]
    fn a_reply_after_a_long_stall_counts_in_the_scan_bucket_it_came_in() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        let width = Duration::from_millis(10);
        let buckets = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = buckets.clone();
        let publish = move |k, bucket: ScanBucket| {
            sink.lock().unwrap().push((k, bucket.histograms[0].len()));
            true
        };
        worker.stream_buckets(width, 5 * width, false, Box::new(publish)).unwrap();
        let start = timing::time_ns();
        worker.send_lag.start(start, Some(5 * width));
        worker.next_bucket = start + width.as_nanos() as u64;
        worker.scan_end_ns = start;
        worker.advance_scan(start).unwrap();
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        // Off the CPU from the first bucket until the fourth
        timing::test_clock::advance(Duration::from_millis(35));
        worker.process_responses(Duration::ZERO).unwrap();
        // It entered the fourth, and a worker that is behind doesn't undo that
        assert_eq!(worker.deadline.load(Ordering::Acquire), 4);
        assert!(worker.enter_scan_bucket(2, 5));
        assert_eq!(worker.deadline.load(Ordering::Acquire), 4);
        worker.advance_scan(start + 5 * width.as_nanos() as u64).unwrap();
        assert_eq!(*buckets.lock().unwrap(), [(1, 0), (2, 0), (3, 0), (4, 1), (5, 0)]);
        assert_eq!(worker.stats.backlog_series(0), &[1, 1, 1, 0, 0]);
    }

    #[test]
    fn a_stalled_scan_reports_an_inherited_cap_wait_from_the_first_bucket() {
        use crate::scheduler::FixedRatePolicy;
        let _clock = timing::test_clock::TestClock::start();
        for (group, recover) in [(false, false), (true, false), (false, true), (true, true)] {
            let factory = FakeFactory::default();
            let mut worker = if group {
                group_worker(&factory, 1, 1, Box::new(FixedRatePolicy::new(250.0)))
            } else {
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(250.0)))
            };
            // The 4 ms warmup arrival is waiting on the cap at 6 ms. If the
            // peer recovers before the first sample, the 8 ms arrival is on time.
            if recover {
                let io = Arc::clone(&factory.0);
                let resume = move || {
                    reply_to_last(&io, 0);
                    io.lock().unwrap().echo = true;
                    Ok(())
                };
                worker.set_measurement_hook(Some(Arc::new(MeasurementHook::new(1, resume, || {}))));
            }
            let width = Duration::from_millis(1);
            worker.scanning = true;
            worker.set_warmup(6 * width);
            let (tx, rx) = std::sync::mpsc::channel();
            worker
                .stream_buckets(
                    width,
                    4 * width,
                    false,
                    Box::new(move |_, bucket| tx.send(bucket.cap_blocked).is_ok()),
                )
                .unwrap();
            worker.run().unwrap();
            let evidence = rx.try_iter().collect::<Vec<_>>();
            assert_eq!(evidence, [true, !recover, !recover, !recover], "group={group}");
            assert_eq!(worker.cap_blocked_sends(), u64::from(!recover), "group={group}");
        }
    }

    #[test]
    fn a_slow_servers_backlog_is_unchanged_across_the_warmup_boundary() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker =
            fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        worker.set_warmup(Duration::from_millis(3));
        worker.config.duration = Duration::from_millis(1);
        worker.enable_backlog_sampling(Duration::from_nanos(timing::test_clock::TICK_NS));

        // The server holds every reply until the boundary. Its unanswered
        // requests are the backlog just before measurement starts.
        let (tx, rx) = std::sync::mpsc::channel();
        let io = Arc::clone(&factory.0);
        let hook = MeasurementHook::new(
            1,
            move || {
                let mut io = io.lock().unwrap();
                let pending = io.sent.concat();
                tx.send((pending.len() / 8) as u64).unwrap();
                io.responses.push_back(Ok(pending));
                io.echo = true;
                Ok(())
            },
            || {},
        );
        worker.set_measurement_hook(Some(Arc::new(hook)));
        let start = timing::time_ns();
        worker.run_at(start).unwrap();

        let before = rx.try_recv().unwrap();
        let backlog = worker.stats.backlog_series(0);
        assert_eq!(before, 2);
        assert_eq!(backlog[0], before, "one tick after the boundary, before reading replies");
        assert_eq!(backlog.last(), Some(&0));
        assert_eq!(worker.stats.experiment_start_ns(), start + 3_000_000);
        // The overdue 2 ms arrival is still warmup. All four replies count
        // toward throughput, but only the arrival at 3 ms has a latency.
        assert_eq!(sent_requests(&factory), 4);
        assert_eq!(worker.stats.window_requests(), 4);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.unsent), (1, 1, 0));
        assert_eq!(global(&worker).latency_sample_count, 1);
    }

    #[test]
    fn each_load_of_a_scan_has_its_own_drive_maxima() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().ntcp = true;
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.protocols.get_mut(&0).unwrap().limit = Some(0);
        worker.scanning = true;
        for _ in 0..2 {
            worker.run_at(timing::time_ns() + 5_000_000).unwrap();
            let max = worker.take_ntcp_window().unwrap().1.drive_maxima;
            assert_eq!(max.window_start_ns, worker.stats.experiment_start_ns());
            assert_eq!(max.backlog, 0);
            factory.0.lock().unwrap().drive_maxima.count(timing::time_ns(), 9, 64);
        }
    }

    #[test]
    fn prepared_workers_share_the_post_warmup_epoch_and_exclude_setup_replies() {
        use crate::threading::{CpuPinning, ThreadingRuntime};
        let duration = Duration::from_millis(40);
        // Scripted setup/preload/warmup accounting uses TestClock so OS stalls
        // cannot end warmup before the queued replies are processed.
        for (preload, expected) in [(2, 1), (0, 2)] {
            let runtime = ThreadingRuntime::new(1);
            let mut results = runtime
                .run_workers_with_preparation(true, move |_, start, ticket| {
                    let _clock = timing::test_clock::TestClock::start();
                    let factory = FakeFactory::default();
                    // Setup, optional preload, timed warmup success(es), one
                    // error; the next request stays pending across the boundary.
                    for n in 0..4u64 {
                        factory.0.lock().unwrap().responses.push_back(Ok(n.to_le_bytes().to_vec()));
                    }
                    let mut worker =
                        fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
                    let protocol = worker.protocols.get_mut(&0).unwrap();
                    protocol.setup = 1;
                    protocol.report_setup = true;
                    protocol.preload = preload;
                    protocol.errors.insert(3, "warmup-error");
                    worker.config.duration = duration;
                    worker.set_warmup(Duration::from_millis(25));
                    worker.set_warmup_preparation(ticket);
                    worker.stats = TupleStatsCollector::new(SamplingPolicy::Unlimited, duration);
                    worker.stats.set_keep_records(false);
                    worker.stats.register_group_policy(0, SamplingPolicy::Unlimited);
                    assert!(worker.stats.use_ordered_samples(0, 4096));
                    worker.run_with_start(start)?;
                    Ok((worker.warmup_responses, worker.stats.request_counts_global()))
                })
                .unwrap();
            let (warmup_responses, counts) = results.pop().unwrap();
            assert_eq!(warmup_responses, expected, "preload={preload}");
            assert_eq!(counts, Default::default(), "preload={preload}");
        }
        // Workers that finish warmup at different times still start measuring
        // at the same post-warmup rendezvous epoch.
        let runtime = ThreadingRuntime::with_thread_ids(vec![0, 3], CpuPinning::None);
        let epochs = runtime
            .run_workers_with_preparation(true, move |id, start, ticket| {
                let factory = FakeFactory::default();
                let mut worker =
                    fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
                let protocol = worker.protocols.get_mut(&0).unwrap();
                protocol.preload = if id == 0 { 2 } else { 0 };
                protocol.limit = Some(protocol.preload);
                for n in 0..protocol.preload {
                    factory.0.lock().unwrap().responses.push_back(Ok(n.to_le_bytes().to_vec()));
                }
                worker.config.duration = Duration::from_millis(5);
                worker.set_warmup(Duration::from_millis(if id == 0 { 1 } else { 15 }));
                worker.set_warmup_preparation(ticket);
                worker.run_with_start(start)?;
                Ok(worker.stats.experiment_start_ns())
            })
            .unwrap();
        assert_eq!(epochs[0], epochs[1]);
    }

    /// A worker keeps polling its transport between the rendezvous after
    /// warmup and the window's start, 10 ms later: a user-space stack makes
    /// no progress in between otherwise
    #[test]
    fn a_worker_polls_its_transport_until_the_window_starts() {
        let runtime = crate::threading::ThreadingRuntime::new(1);
        let results = runtime
            .run_workers_with_preparation(true, |_, start, ticket| {
                // Time off the CPU doesn't count, so no poll is missed for it
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                factory.0.lock().unwrap().nic_tx_port = Some(3);
                let mut worker =
                    fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
                worker.config.duration = Duration::from_millis(1);
                worker.set_warmup(Duration::from_millis(5));
                worker.set_warmup_preparation(ticket);
                worker.run_with_start(start)?;
                let io = factory.0.lock().unwrap();
                // The worker's last step before the rendezvous
                let arrived_ns = io.nic_tx_reads[0].ended_ns;
                let start_ns = worker.stats.experiment_start_ns();
                let polls: Vec<_> = io
                    .poll_times
                    .iter()
                    .filter(|&&at| arrived_ns < at && at < start_ns)
                    .map(|at| start_ns - at)
                    .collect();
                Ok((start_ns - arrived_ns, polls))
            })
            .unwrap();
        let (waited_ns, polls) = &results[0];
        assert!(*waited_ns >= crate::threading::START_DELAY_NS, "waited {waited_ns} ns");
        let first = polls.first().expect("no poll between the rendezvous and the window");
        let last = polls.last().unwrap();
        assert!(waited_ns - first < 1_000_000, "first poll {first} of {waited_ns} ns before");
        assert!(*last < 100_000, "last poll {last} ns before the window");
    }

    /// Wait until `done` holds for `io`, or fail with what did not happen
    fn wait_for(
        io: &std::sync::Mutex<FakeIo>,
        what: &str,
        done: impl Fn(&FakeIo) -> bool,
    ) -> Result<()> {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !done(&io.lock().unwrap()) {
            if std::time::Instant::now() >= deadline {
                return Err(crate::Error::Other(format!("the worker did not {what}")));
            }
            thread::sleep(Duration::from_micros(100));
        }
        Ok(())
    }

    type SharedIo = Arc<std::sync::Mutex<FakeIo>>;

    /// Run `worker` over `io` in a closed loop with a warmup that sends one
    /// request and gets no reply, to the rendezvous after it, where the
    /// run's other thread holds it up: that thread calls `other` once the
    /// worker is there, and arrives if it succeeds
    fn hold_up_at_rendezvous<T: Send + 'static>(
        io: &SharedIo,
        worker: fn(Worker<FakeGroup, FakeProtocol>, StartTicket, &SharedIo) -> Result<T>,
        other: fn(&std::sync::Mutex<FakeIo>, &RunAbort) -> Result<()>,
    ) -> Result<Vec<Option<T>>> {
        let io = Arc::clone(io);
        io.lock().unwrap().nic_tx_port = Some(3);
        crate::threading::ThreadingRuntime::new(2).run_workers_with_preparation(
            true,
            move |id, start, ticket| {
                if id == 0 {
                    let mut fake = fake_worker(
                        &FakeFactory(Arc::clone(&io)),
                        1,
                        Box::new(UniformPolicyScheduler::closed_loop()),
                    );
                    fake.set_warmup(Duration::from_millis(100));
                    fake.set_warmup_preparation(ticket);
                    return worker(fake, start, &io).map(Some);
                }
                let mut ticket = ticket.expect("a rendezvous after warmup");
                let abort = start.run_abort();
                start.wait();
                ticket.finish_warmup();
                // Its last step before the rendezvous
                wait_for(&io, "finish its warmup", |io| !io.nic_tx_reads.is_empty())?;
                other(&io, &abort)?;
                ticket.arrive();
                Ok(None)
            },
        )
    }

    /// While another thread holds up the rendezvous after warmup, a worker
    /// receives the replies that arrive and sends nothing: neither a reply to
    /// a warmup request nor data that answers no request counts, and the
    /// window starts with every request answered
    #[test]
    fn replies_at_the_rendezvous_after_warmup_do_not_count() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let io = FakeFactory::default().0;
        let results = hold_up_at_rendezvous(
            &io,
            |mut worker, start, io| {
                let protocol = worker.protocols.get_mut(&0).unwrap();
                protocol.unsolicited = true;
                // The warmup's request and two in the window
                protocol.quota = Some(3);
                worker.config.duration = Duration::from_secs(10);
                let sent_before = Arc::new(AtomicUsize::new(0));
                let hook = MeasurementHook::new(
                    1,
                    {
                        let (io, sent_before) = (Arc::clone(io), Arc::clone(&sent_before));
                        move || {
                            let mut io = io.lock().unwrap();
                            sent_before.store(io.sent.len(), Ordering::SeqCst);
                            io.echo = true;
                            Ok(())
                        }
                    },
                    || (),
                );
                worker.set_measurement_hook(Some(Arc::new(hook)));
                worker.run_with_start(start)?;
                let stats = global(&worker);
                Ok((
                    sent_before.load(Ordering::SeqCst),
                    worker.stats.request_counts_global(),
                    (stats.tx_bytes, stats.rx_bytes),
                ))
            },
            |io, _| {
                let stray = 99u64;
                for id in [0, stray] {
                    io.lock().unwrap().responses.push_back(Ok(id.to_le_bytes().to_vec()));
                    wait_for(io, "receive at the rendezvous", |io| io.responses.is_empty())?;
                }
                // Another pass, in which it could send
                let polls = io.lock().unwrap().poll_times.len();
                wait_for(io, "poll again", |io| io.poll_times.len() > polls + 1)
            },
        )
        .unwrap();
        let (sent_before, counts, bytes) = results[0].as_ref().unwrap();
        assert_eq!(*sent_before, 1, "the warmup's request only");
        assert_eq!((counts.sent, counts.completed), (2, 2), "{counts:?}");
        assert_eq!(*bytes, (16, 16));
    }

    /// An error that a worker receives at the rendezvous after warmup fails
    /// the run and stops the thread it waits for; the failure of that thread
    /// ends the worker's wait
    #[test]
    fn a_failure_at_the_rendezvous_after_warmup_ends_the_run() {
        let io = FakeFactory::default().0;
        let result = hold_up_at_rendezvous(
            &io,
            |mut worker, start, _| {
                worker.protocols.get_mut(&0).unwrap().tagged = true;
                worker.run_with_start(start)
            },
            |io, abort| {
                io.lock().unwrap().responses.push_back(Ok(vec![b'x'; 100]));
                wait_for(io, "stop the others", |_| abort.is_set())
            },
        );
        assert_eq!(result.unwrap_err().to_string(), "Error: bad tag 0x78");

        let io = FakeFactory::default().0;
        let result = hold_up_at_rendezvous(
            &io,
            |mut worker, start, _| worker.run_with_start(start),
            |_, _| Err(crate::Error::Other("the other thread failed".into())),
        );
        assert_eq!(result.unwrap_err().to_string(), "Error: the other thread failed");
        let io = io.lock().unwrap();
        assert_eq!((io.sent.len(), io.closed), (1, true));
    }

    /// The real collector, noting how many polls the transport had seen at
    /// each step of the preparation after warmup, and calling `at_step` with
    /// the step's number, from 1, once it is done
    struct SteppedStats {
        inner: TupleStatsCollector,
        io: SharedIo,
        polls_at_step: Vec<usize>,
        /// What the preparation was told of the warmup
        warmup: Option<(u64, Duration, Duration)>,
        at_step: Box<dyn FnMut(usize) + Send>,
    }

    impl StatsRecorder for SteppedStats {
        fn record_latency(&mut self, group: usize, connection: usize, latency: Duration) {
            self.inner.record_latency(group, connection, latency);
        }

        // Its parts recorded one by one would end the ordered log
        fn record_response(
            &mut self,
            group: usize,
            connection: usize,
            operation: Option<u8>,
            bytes: usize,
            latency: Duration,
            breakdown: &crate::stats::LatencyBreakdown,
        ) {
            StatsRecorder::record_response(
                &mut self.inner,
                group,
                connection,
                operation,
                bytes,
                latency,
                breakdown,
            );
        }

        fn record_response_at(
            &mut self,
            group: usize,
            connection: usize,
            operation: Option<u8>,
            bytes: usize,
            latency: Duration,
            breakdown: &crate::stats::LatencyBreakdown,
            received: ReceivedAt,
        ) {
            StatsRecorder::record_response_at(
                &mut self.inner,
                group,
                connection,
                operation,
                bytes,
                latency,
                breakdown,
                received,
            );
        }

        fn record_tx_bytes(&mut self, group: usize, connection: usize, bytes: usize) {
            self.inner.record_tx_bytes(group, connection, bytes);
        }

        fn record_rx_bytes(&mut self, group: usize, connection: usize, bytes: usize) {
            self.inner.record_rx_bytes(group, connection, bytes);
        }

        fn record_sent(&mut self, group: usize, id: usize, lag: Option<Duration>, blocked: bool) {
            StatsRecorder::record_sent(&mut self.inner, group, id, lag, blocked);
        }

        fn prepare_after_warmup(&mut self, responses: u64, elapsed: Duration, duration: Duration) {
            self.warmup = Some((responses, elapsed, duration));
            self.inner.prepare_after_warmup(responses, elapsed, duration);
        }

        fn prepare_after_warmup_step(&mut self) -> bool {
            self.polls_at_step.push(self.io.lock().unwrap().timeouts.len());
            let more = self.inner.prepare_after_warmup_step();
            (self.at_step)(self.polls_at_step.len());
            more
        }
    }

    fn ordered_stats() -> TupleStatsCollector {
        let mut stats = TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
        stats.set_keep_records(false);
        stats.register_group_policy(0, SamplingPolicy::Unlimited);
        assert!(stats.use_ordered_samples(0, usize::MAX));
        stats
    }

    /// Run a worker alone, in a closed loop with a warmup that has one
    /// request answered and leaves the next pending, and a window so long
    /// that the reservation for its samples takes a few MiB; `at_step` gets
    /// the transport and the run's stop signal after each of its steps. The
    /// window ends once its two requests are answered.
    fn run_with_steps(
        tagged_replies: bool,
        at_step: fn(usize, &mut FakeIo, &RunAbort),
    ) -> (Result<()>, SteppedStats, SharedIo) {
        let done = Arc::new(std::sync::Mutex::new(None));
        let run = Arc::clone(&done);
        crate::threading::ThreadingRuntime::new(1)
            .run_workers_with_preparation(true, move |_, start, ticket| {
                // Every poll without a reply lasts its timeout, so the
                // reservation's size depends on no other work on the machine
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                let first = if tagged_replies {
                    tagged(0)
                } else {
                    0u64.to_le_bytes().to_vec()
                };
                factory.0.lock().unwrap().responses.push_back(Ok(first));
                let (io, abort) = (Arc::clone(&factory.0), start.run_abort());
                let stats = SteppedStats {
                    inner: ordered_stats(),
                    io: Arc::clone(&io),
                    polls_at_step: Vec::new(),
                    warmup: None,
                    at_step: Box::new(move |step| at_step(step, &mut io.lock().unwrap(), &abort)),
                };
                let protocol = FakeProtocol {
                    tagged: tagged_replies,
                    unsolicited: true,
                    quota: Some(4),
                    ..Default::default()
                };
                let config = WorkerConfig {
                    target: "127.0.0.1:1".parse().unwrap(),
                    duration: Duration::from_secs(2000),
                    conn_count: 1,
                    max_pending_per_conn: 1,
                    drain_timeout: FAKE_DRAIN_TIMEOUT,
                };
                let scheduler = Box::new(UniformPolicyScheduler::closed_loop());
                let mut worker = Worker::new(&factory, protocol, stats, config, scheduler)?;
                worker.set_warmup(Duration::from_millis(5));
                worker.set_warmup_preparation(ticket);
                let result = worker.run_with_start(start);
                *run.lock().unwrap() = Some((result, worker.into_stats(), Arc::clone(&factory.0)));
                Ok(())
            })
            .unwrap();
        let done = done.lock().unwrap().take();
        done.unwrap()
    }

    /// The worker polls its transport between any two parts of the
    /// reservation, each of at most 256 KiB, and sends nothing. Replies that
    /// arrive meanwhile are the warmup's: they neither count, nor take room
    /// in the reservation, nor change its size.
    #[test]
    fn a_worker_polls_its_transport_during_the_reservation_after_warmup() {
        let (result, stats, io) = run_with_steps(false, |step, io, _| {
            assert_eq!(io.sent.len(), 2, "step {step}: the warmup's requests only");
            if step == 2 {
                let stray = 99u64;
                for id in [1, stray] {
                    io.responses.push_back(Ok(id.to_le_bytes().to_vec()));
                }
                // The window's requests are answered at once
                io.echo = true;
            }
            if step == 5 {
                assert!(io.responses.is_empty(), "not received between the steps");
            }
        });
        result.unwrap();
        let polls = &stats.polls_at_step;
        assert!(polls.windows(2).all(|pair| pair[0] < pair[1]), "polls at each step: {polls:?}");
        let (reserved, recorded, growths) = stats.inner.ordered_sample_usage().unwrap();
        let bytes = reserved * size_of::<u64>();
        assert!(bytes > 1 << 21, "{bytes} bytes are too few to tell");
        assert!(bytes.div_ceil(polls.len()) <= 256 << 10, "{bytes} bytes, {} steps", polls.len());

        assert_eq!((recorded, growths), (2, 0));
        let counts = stats.inner.request_counts_global();
        assert_eq!((counts.sent, counts.completed), (2, 2), "{counts:?}");
        assert_eq!(stats.inner.aggregate_global(Duration::from_secs(1)).rx_bytes, 16);
        assert_eq!(io.lock().unwrap().sent.len(), 4);
        // What the same warmup reserves without replies between the steps
        let (responses, elapsed, duration) = stats.warmup.unwrap();
        assert_eq!(responses, 1);
        let mut quiet = ordered_stats();
        quiet.prepare_after_warmup(responses, elapsed, duration);
        assert_eq!(quiet.ordered_sample_usage(), Some((reserved, 0, 0)));
    }

    /// A receive error and another thread's failure end the reservation
    /// after warmup at its next step
    #[test]
    fn a_failure_ends_the_reservation_after_warmup() {
        let (result, stats, _) = run_with_steps(true, |step, io, _| {
            if step == 2 {
                io.responses.push_back(Ok(vec![b'x'; 100]));
            }
        });
        assert_eq!(result.unwrap_err().to_string(), "Error: bad tag 0x78");
        assert_eq!(stats.polls_at_step.len(), 2);

        let (result, stats, io) = run_with_steps(false, |step, _, abort| {
            if step == 2 {
                abort.set();
            }
        });
        result.unwrap();
        assert_eq!(stats.polls_at_step.len(), 2);
        let io = io.lock().unwrap();
        assert_eq!((io.sent.len(), io.closed), (2, true));
    }

    #[test]
    fn measurement_window_starts_after_warmup_and_ends_with_the_loop() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.protocols.get_mut(&0).unwrap().warmup = 1;
        let created_ns = timing::time_ns();

        // A warmup request and its response record nothing.
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        assert_eq!(worker.stats.measured_duration(), None);
        thread::sleep(Duration::from_millis(50));

        // The first measured send opens the window; the loop's end closes it.
        let measured_send_ns = timing::time_ns();
        worker.send_requests().unwrap();
        worker.config.duration = Duration::ZERO;
        worker.run().unwrap();
        let (start, end) = worker.stats.measurement_window_ns().unwrap();
        assert!(start >= measured_send_ns, "window starts at the first measured send");
        assert!(start - created_ns >= 50_000_000, "warmup time is outside the window");
        assert!(end >= start && end <= timing::time_ns());
        assert_eq!(worker.stats.aggregate_global(Duration::from_secs(1)).total_requests, 0);
    }

    #[test]
    fn error_replies_complete_requests_with_their_own_latency() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 4, Box::new(UniformPolicyScheduler::closed_loop()));
        let protocol = worker.protocols.get_mut(&0).unwrap();
        protocol.warmup = 1;
        protocol.errors = HashMap::from([(0, "WARMUP"), (2, "WRONGTYPE"), (3, "OOM")]);
        // Requests 0 (warmup) to 3 fill the pipeline; one read answers them all
        worker.send_requests().unwrap();
        // Both warmup and measured requests are pending when the window opens.
        worker.pool.snapshot_window_start();
        let replies: Vec<u8> = (0..4u64).flat_map(u64::to_le_bytes).collect();
        factory.0.lock().unwrap().responses.push_back(Ok(replies));
        worker.process_responses(Duration::ZERO).unwrap();
        assert_eq!(worker.connection_reports()[0].window_requests_completed, None);
        worker.pool.snapshot_window_end();
        assert_eq!(worker.connection_reports()[0].window_requests_completed, Some(3));

        // The warmup error reply is not counted
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.errors), (3, 3, 2));
        let kinds: Vec<_> = counts.errors_by_kind.iter().collect();
        assert_eq!(kinds, [("OOM", 1), ("WRONGTYPE", 1)]);
        // Error replies count toward throughput and bytes, but only the
        // success has a latency in the distribution
        assert_eq!(global(&worker).total_requests, 3);
        assert_eq!(global(&worker).latency_sample_count, 1);
        assert_eq!(worker.stats.error_latency(0).latency_sample_count, 2);
        assert_eq!(worker.stats.error_latency_global().latency_sample_count, 2);
        assert_eq!(
            worker
                .stats
                .entries()
                .map(|(_, entry)| entry)
                .map(|entry| entry.rx_bytes)
                .sum::<u64>(),
            24
        );
        // Like the latency, the breakdown leaves the error replies out
        assert_eq!(worker.stats.latency_breakdown_global().service.sample_count, 1);
        assert_eq!(worker.stats.latency_breakdown(0).service.sample_count, 1);

        worker.config.duration = Duration::ZERO;
        worker.run().unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!(counts.sent, counts.completed + counts.timed_out + counts.failed);
    }

    #[test]
    fn on_error_abort_fails_at_the_first_error_reply_warmup_included() {
        for warmup in [0, 1] {
            let factory = FakeFactory::default();
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
            worker.set_on_error(0, OnError::Abort);
            let protocol = worker.protocols.get_mut(&0).unwrap();
            protocol.warmup = warmup;
            protocol.errors = HashMap::from([(0, "WRONGTYPE")]);
            worker.send_requests().unwrap();
            factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            let error = worker.process_responses(Duration::ZERO).unwrap_err().to_string();
            assert_eq!(
                error,
                "Protocol error: Traffic group 0, connection 0: error reply WRONGTYPE \
                 (on_error = \"abort\"): test error"
            );
            assert_eq!(worker.stats.request_counts_global().completed, 0);
        }
    }

    #[test]
    fn run_preserves_completed_stats_and_closes_after_disconnect_or_drain_timeout() {
        for disconnect in [true, false] {
            let factory = FakeFactory::default();
            let mut worker =
                fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
            worker.send_requests().unwrap();
            factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(global(&worker).total_requests, 1);
            if disconnect {
                factory.0.lock().unwrap().responses.push_back(Err(peer_closed()));
            }
            worker.config.duration = Duration::ZERO;
            worker.run().unwrap();
            assert_eq!(global(&worker).total_requests, 1);
            assert_eq!(
                worker
                    .stats
                    .entries()
                    .map(|(_, entry)| entry)
                    .map(|entry| entry.rx_bytes)
                    .sum::<u64>(),
                8
            );
            assert!(factory.0.lock().unwrap().closed);
            assert!(worker.pool.get_state(0).unwrap().is_closed());
            assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 0);
            assert!(!worker.has_pending());
            // The second request was pending on a dropped connection, or
            // still pending at the drain deadline; either way it is counted
            let counts = worker.stats.request_counts_global();
            assert_eq!((counts.sent, counts.completed), (2, 1));
            assert_eq!((counts.failed, counts.timed_out), if disconnect { (1, 0) } else { (0, 1) });
            assert_eq!(global(&worker).latency_sample_count, 1, "no invented latency");
        }
    }

    #[test]
    fn ready_work_after_send_cap_polls_without_waiting() {
        for spins_in_poll in [false, true] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().spins_in_poll = spins_in_poll;
            let mut worker =
                fake_worker(&factory, 32, Box::new(UniformPolicyScheduler::closed_loop()));
            worker.send_requests().unwrap();
            assert_eq!(sent_requests(&factory), 16);
            assert_eq!(worker.pool.peek_next_ready_time(), None);
            let timeout = worker.poll_timeout(100, 100_000_100);
            assert_eq!(timeout, Duration::ZERO);
            worker.process_responses(timeout).unwrap();
            assert_eq!(factory.0.lock().unwrap().timeouts, vec![Duration::ZERO]);
        }
    }

    #[test]
    fn spinning_poll_waits_for_the_next_group_send_then_the_window_end() {
        use crate::scheduler::FixedRatePolicy;
        for spins_in_poll in [false, true] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().spins_in_poll = spins_in_poll;
            let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(2000.0)));
            worker.set_busy_poll(Some(Duration::from_micros(50)));
            worker.config.duration = Duration::from_micros(750);
            worker.config.drain_timeout = Duration::ZERO;
            let start = timing::time_ns();
            worker.run_at(start).unwrap();

            let io = factory.0.lock().unwrap();
            assert_eq!(io.sent_on, [0, 1]);
            if spins_in_poll {
                // One poll each to the 500 us arrival and the end, even inside
                // the busy budget. The fake reads its clock once on poll entry.
                assert_eq!(io.timeouts.len(), 2);
                for (i, deadline) in [500_000, 750_000].into_iter().enumerate() {
                    let end = io.poll_times[i] - start + io.timeouts[i].as_nanos() as u64;
                    assert_eq!(end, deadline + timing::test_clock::TICK_NS);
                }
            } else {
                // A sleeping group wakes early for the send, then spins after it.
                assert_eq!(io.timeouts[0], Duration::ZERO);
                assert!(io
                    .poll_times
                    .iter()
                    .zip(&io.timeouts)
                    .any(|(&time, wait)| { time >= start + 500_000 && wait.is_zero() }));
            }
        }
    }

    #[test]
    fn future_policy_wait_is_clamped_to_experiment_end() {
        let factory = FakeFactory::default();
        let mut worker =
            fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::fixed_rate(0.001)));
        // The first request is due at the connection's start
        assert_eq!(worker.pool.pick_connection(), Some(0));
        worker.pool.get_state_mut(0).unwrap().on_request_sent(timing::time_ns());
        worker.pool.try_schedule_connection(0, &worker.protocols[&0]);
        let now = timing::time_ns();
        let timeout = worker.poll_timeout(now, now + 5_000_000);
        assert_eq!(timeout, Duration::from_millis(5));
        worker.process_responses(timeout).unwrap();
        assert_eq!(factory.0.lock().unwrap().timeouts, vec![Duration::from_millis(5)]);
        assert_eq!(worker.poll_timeout(now + 5_000_001, now + 5_000_000), Duration::ZERO);
    }

    #[test]
    fn full_pipeline_wait_is_clamped_to_experiment_end() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        assert_eq!(worker.poll_timeout(100, 5_000_100), Duration::from_millis(5));
    }

    #[test]
    fn busy_poll_does_not_wait_until_its_budget_after_the_last_io_passed() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        let wait = Duration::from_millis(5);
        worker.last_io_ns = 1_000_000_000;
        assert_eq!(worker.busy_poll_timeout(wait, 1_000_000_000), wait, "off by default");
        worker.set_busy_poll(Some(Duration::from_millis(1)));
        assert_eq!(worker.busy_poll_timeout(wait, 1_000_000_000), Duration::ZERO);
        assert_eq!(worker.busy_poll_timeout(wait, 1_000_999_999), Duration::ZERO);
        assert_eq!(worker.busy_poll_timeout(wait, 1_001_000_000), wait);
        worker.set_busy_poll(None);
        assert_eq!(worker.busy_poll_timeout(wait, 1_000_000_000), wait);
    }

    #[test]
    fn busy_poll_spins_after_each_send_then_waits_as_without_it() {
        const MS: u64 = 1_000_000;
        // When the polls that wait start and end, in ms from the start. All
        // others spin: without busy polling, only in the millisecond before a
        // send, for rate-policy precision; with it, also in the 5 ms after
        // each send.
        for (busy_poll, expected) in [
            (None, [(0, 14), (15, 25)]),
            (Some(Duration::from_millis(5)), [(5, 14), (20, 25)]),
        ] {
            // The time off the CPU doesn't count: only polls that wait and
            // the worker's own reads move the clock
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            // Sends at the start and 15 ms after it
            let mut worker = fake_worker(
                &factory,
                2,
                Box::new(UniformPolicyScheduler::fixed_rate(1000.0 / 15.0)),
            );
            worker.set_busy_poll(busy_poll);
            worker.config.duration = Duration::from_millis(25);
            let start = timing::time_ns() + MS;
            worker.run_at(start).unwrap();
            assert_eq!(worker.stats.request_counts_global().sent, 2);
            let io = factory.0.lock().unwrap();
            // The window's polls; the drain's come after it
            let waits: Vec<(u64, u64)> = io
                .poll_times
                .iter()
                .zip(&io.timeouts)
                .map(|(&time, timeout)| (time - start, timeout.as_nanos() as u64))
                .filter(|&(time, timeout)| time < 25 * MS && timeout > 0)
                .map(|(time, timeout)| (time, time + timeout))
                .collect();
            // Each read of the clock moves it by a microsecond: a pass of the
            // loop, with its few reads, may come that much late
            let near = |time: u64, ms: u64| time.abs_diff(ms * MS) < MS / 10;
            assert!(
                waits.len() == expected.len()
                    && waits
                        .iter()
                        .zip(expected)
                        .all(|(wait, (from, to))| near(wait.0, from) && near(wait.1, to)),
                "{busy_poll:?}: waits {waits:?} ns, not {expected:?} ms"
            );
        }
    }

    #[test]
    fn busy_poll_ends_the_window_and_the_drain_on_time() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        // A budget longer than the run: no poll waits
        worker.set_busy_poll(Some(Duration::from_secs(3600)));
        worker.config.duration = Duration::from_millis(10);
        let start = timing::time_ns();
        worker.run_at(start).unwrap();
        let elapsed = timing::time_ns() - start;
        assert!(factory.0.lock().unwrap().timeouts.iter().all(Duration::is_zero));
        // The request never answered was pending until the drain deadline
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.timed_out), (1, 1));
        assert_eq!(worker.stats.measurement_window_ns().unwrap().1, start + 10_000_000);
        let floor = 10_000_000 + FAKE_DRAIN_TIMEOUT.as_nanos() as u64;
        assert!((floor..floor + 1_000_000_000).contains(&elapsed), "{elapsed} ns");
    }

    #[test]
    fn a_ready_connection_restarts_the_busy_poll() {
        // Time off the CPU doesn't count, neither for the budget nor the drain
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.set_busy_poll(Some(Duration::from_millis(5)));
        worker.send_requests().unwrap();
        worker.last_io_ns = timing::time_ns();
        timing::test_clock::advance(Duration::from_millis(6));
        // The budget has passed: the drain's first poll waits, and its
        // response restarts the spin, which lasts until the budget passes
        // again, while the second request stays pending to the deadline
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.drain_responses().unwrap();
        let timeouts = factory.0.lock().unwrap().timeouts.clone();
        assert!(!timeouts[0].is_zero(), "{:?}", timeouts[0]);
        let spins = timeouts[1..].iter().take_while(|timeout| timeout.is_zero()).count();
        assert!(spins > 0 && 1 + spins < timeouts.len(), "{spins} of {}", timeouts.len());
        assert!(timeouts[1 + spins..].iter().all(|timeout| !timeout.is_zero()));
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.completed, counts.timed_out), (1, 1));
    }

    #[test]
    fn drain_records_response_and_polls_tx() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.drain_responses().unwrap();
        assert_eq!(global(&worker).total_requests, 1);
        assert_eq!(factory.0.lock().unwrap().tx_polls, 1);
        // Already drained: no extra blocking poll.
        worker.drain_responses().unwrap();
        assert_eq!(factory.0.lock().unwrap().timeouts.len(), 1);
        assert_eq!(worker.stats.request_counts_global().timed_out, 0);
        assert!(factory.0.lock().unwrap().transport_info_queries.is_empty());
    }

    #[test]
    fn drain_queries_transport_info_only_for_stalled_connections() {
        let factory = FakeFactory::default();
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_millis(100),
            conn_count: 2,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let mut worker =
            Worker::with_closed_loop(&factory, FakeProtocol::default(), stats, config).unwrap();
        worker.set_thread_id(3);
        worker.send_requests().unwrap();

        // Reply only to the request sent on connection 0; leave connection 1 stalled.
        let (replied_conn, stalled_conn) = {
            let mut io = factory.0.lock().unwrap();
            assert_eq!(io.sent_on.len(), 2);
            let first_conn = io.sent_on[0];
            let second_conn = io.sent_on[1];
            assert_ne!(first_conn, second_conn);
            let first_req = io.sent[0].clone();
            io.response_connection_id = first_conn;
            io.responses.push_back(Ok(first_req));
            io.transport_info.insert(
                second_conn,
                xylem_transport::ConnectionTransportInfo {
                    state: Some("Established"),
                    unacked: 2,
                    total_retrans: 4,
                    rto_backoff: 3,
                    rto_us: 1_600_000,
                    notsent_bytes: 0,
                    send_used: 128,
                    receive_used: 0,
                    cwnd: 10,
                    max_send_window: 65_536,
                    last_data_recv_ms: 950,
                },
            );
            (first_conn, second_conn)
        };

        worker.drain_responses().unwrap();

        let queries = factory.0.lock().unwrap().transport_info_queries.clone();
        assert_eq!(queries, vec![stalled_conn]);
        assert!(!queries.contains(&replied_conn));
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.completed, counts.timed_out), (1, 1));
    }

    #[test]
    fn drain_propagates_parse_and_io_errors() {
        for parse_error in [true, false] {
            let factory = FakeFactory::default();
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
            worker.send_requests().unwrap();
            worker.protocols.get_mut(&0).unwrap().fail = parse_error;
            factory.0.lock().unwrap().responses.push_back(if parse_error {
                Ok(0u64.to_le_bytes().to_vec())
            } else {
                Err(xylem_transport::Error::Io(std::io::Error::other("test I/O error")))
            });
            assert!(worker.drain_responses().is_err());
            assert_eq!(global(&worker).total_requests, 0);
        }
    }

    #[test]
    fn drain_closes_disconnected_connection_and_counts_its_requests_as_failed() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Err(peer_closed()));
        worker.drain_responses().unwrap();
        assert!(factory.0.lock().unwrap().closed);
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 0);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.failed, counts.timed_out), (1, 1, 0));
        assert_eq!(lost(&worker).0, 1);
    }

    /// Queue a reply to the last request sent on `connection`
    fn reply_to_last(io: &std::sync::Mutex<FakeIo>, connection: usize) {
        let mut io = io.lock().unwrap();
        let last = io.sent_on.iter().rposition(|&id| id == connection).unwrap();
        let reply = io.sent[last][..8].to_vec();
        io.responses.push_back(Ok(reply));
        io.response_ids.push(connection);
    }

    /// Whether each connection of `worker` stood still, by connection ID
    fn stalled(worker: &Worker<FakeGroup, FakeProtocol>) -> Vec<bool> {
        worker.connection_reports().iter().map(|report| report.stalled).collect()
    }

    /// A closed-loop worker with one connection whose peer answers two
    /// requests, then takes half of the third and nothing more
    fn half_written_worker(factory: &FakeFactory) -> Worker<FakeGroup, FakeProtocol> {
        {
            let mut io = factory.0.lock().unwrap();
            io.capacity = Some(20);
            io.responses.extend((0..2u64).map(|id| Ok(id.to_le_bytes().to_vec())));
        }
        let mut worker = fake_worker(factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.config.drain_timeout = Duration::from_secs(1);
        worker
    }

    #[test]
    fn a_closed_loop_request_never_written_in_full_counts_as_unsent() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker = half_written_worker(&factory);
        worker.run_at(timing::time_ns()).unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.concat().len(), 20);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed), (2, 2));
        assert_eq!((counts.unsent, counts.timed_out, counts.failed), (1, 0, 0));
        assert_eq!(counts.write_blocked_unsent, 1);
        assert_eq!(worker.write_blocked_sends(), 1);
        // Nothing moved for the whole drain of a second
        assert_eq!(stalled(&worker), [true]);
    }

    /// A request that is not written in full after the drain is unsent, but
    /// its connection only stalled if nothing moved, for long enough
    #[test]
    fn a_half_written_request_that_moves_or_waited_briefly_stalls_no_connection() {
        let _clock = timing::test_clock::TestClock::start();
        for moves in [true, false] {
            let factory = FakeFactory::default();
            let mut worker = half_written_worker(&factory);
            if moves {
                // A part of a reply arrives in the drain
                let io = Arc::clone(&factory.0);
                let hook = MeasurementHook::new(
                    1,
                    || Ok(()),
                    move || io.lock().unwrap().responses.push_back(Ok(vec![0; 3])),
                );
                worker.set_measurement_hook(Some(Arc::new(hook)));
            } else {
                worker.config.drain_timeout = Duration::from_millis(900);
            }
            worker.run_at(timing::time_ns()).unwrap();
            assert_eq!(worker.stats.request_counts_global().unsent, 1);
            assert_eq!(stalled(&worker), [false], "moves: {moves}");
        }
    }

    /// The lines of a run's log at WARN and above
    fn warnings(run: impl FnOnce()) -> Vec<String> {
        let log = CapturedLog::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(log.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, run);
        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        log.lines().map(str::to_owned).collect()
    }

    #[test]
    fn a_connection_with_requests_left_logs_what_is_left_and_its_readable_bytes() {
        const LEFT: &str = "Connection still has pending requests after drain timeout";
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().readable = HashMap::from([(0, 73)]);
        // A measured request without a response
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        let log = warnings(|| worker.run_at(timing::time_ns()).unwrap());
        let lines: Vec<_> = log.iter().filter(|line| line.contains(LEFT)).collect();
        assert_eq!(lines.len(), 1, "{log:?}");
        assert!(lines[0].ends_with("local_addr=None pending=1 readable_bytes=73"), "{log:?}");
        // One not written in full, on a transport that cannot tell the bytes
        let factory = FakeFactory::default();
        let mut worker = half_written_worker(&factory);
        let log = warnings(|| worker.run_at(timing::time_ns()).unwrap());
        let lines: Vec<_> = log.iter().filter(|line| line.contains(LEFT)).collect();
        assert_eq!(lines.len(), 1, "{log:?}");
        assert!(lines[0].ends_with("pending=0 unsent=1 stalled=true"), "{log:?}");
        // One from the warmup
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().readable = HashMap::from([(0, 0)]);
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.set_warmup(Duration::from_millis(50));
        worker.config.drain_timeout = Duration::from_secs(1);
        let log = warnings(|| worker.run_at(timing::time_ns()).unwrap());
        let lines: Vec<_> = log.iter().filter(|line| line.contains(LEFT)).collect();
        assert_eq!(lines.len(), 1, "{log:?}");
        assert!(
            lines[0].ends_with("pending=0 unmeasured=1 stalled=true readable_bytes=0"),
            "{log:?}"
        );
    }

    /// Run a closed loop on two connections with a warmup: connection 0 is
    /// answered in the warmup, in the window and in the drain, connection 1
    /// never. Returns which stalled.
    fn run_with_a_silent_connection(duration: Duration, drain_timeout: Duration) -> Vec<bool> {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        let mut worker = two_connection_worker(&factory);
        worker.config.duration = duration;
        worker.config.drain_timeout = drain_timeout;
        worker.set_warmup(Duration::from_millis(50));
        let (start, end) = (Arc::clone(&factory.0), Arc::clone(&factory.0));
        let hook = MeasurementHook::new(
            1,
            move || {
                reply_to_last(&start, 0);
                Ok(())
            },
            move || reply_to_last(&end, 0),
        );
        worker.set_measurement_hook(Some(Arc::new(hook)));
        worker.run_at(timing::time_ns()).unwrap();
        assert_eq!(factory.0.lock().unwrap().sent_on, [0, 1, 0, 0]);
        // No count tells about connection 1
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed), (1, 1));
        assert_eq!((counts.unsent, counts.timed_out, counts.failed), (0, 0, 0));
        stalled(&worker)
    }

    #[test]
    fn a_connection_silent_since_the_warmup_is_stalled() {
        let _clock = timing::test_clock::TestClock::start();
        let ms = Duration::from_millis;
        assert_eq!(run_with_a_silent_connection(ms(100), ms(950)), [false, true]);
        // Less than a second in all may be a slow answer
        assert_eq!(run_with_a_silent_connection(ms(100), ms(850)), [false, false]);
    }

    #[test]
    fn a_measured_request_without_a_response_is_timed_out_and_stalls_no_connection() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.config.drain_timeout = Duration::from_secs(2);
        worker.run_at(timing::time_ns()).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.timed_out, counts.unsent), (1, 1, 0));
        assert_eq!(stalled(&worker), [false]);
    }

    #[test]
    fn a_closed_loop_request_finished_in_the_drain_counts_as_sent() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker = half_written_worker(&factory);
        let io = Arc::clone(&factory.0);
        let resume = move || {
            let mut io = io.lock().unwrap();
            (io.capacity, io.writable) = (None, true);
            io.responses.push_back(Ok(2u64.to_le_bytes().to_vec()));
        };
        let hook = MeasurementHook::new(1, || Ok(()), resume);
        worker.set_measurement_hook(Some(Arc::new(hook)));
        worker.run_at(timing::time_ns()).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed), (3, 3));
        assert_eq!((counts.unsent, counts.timed_out, counts.failed), (0, 0, 0));
        assert_eq!(counts.write_blocked_unsent, 0);
        assert_eq!(worker.write_blocked_sends(), 1);
        assert_eq!(stalled(&worker), [false]);
    }

    #[test]
    fn a_closed_loop_request_half_written_on_a_lost_connection_counts_as_unsent() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        factory.0.lock().unwrap().capacity = Some(12);
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Err(peer_closed()));
        worker.process_responses(Duration::ZERO).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.failed, counts.unsent), (1, 1, 1));
        assert_eq!(counts.write_blocked_unsent, 1);
        assert_eq!(worker.write_blocked_sends(), 0);
    }

    #[test]
    fn an_error_reply_for_an_answer_cut_short_is_not_a_failed_request_too() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.protocols.get_mut(&0).unwrap().close_error = Some("ShortBody");
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Err(peer_closed()));
        worker.process_responses(Duration::ZERO).unwrap();
        // The answer to the first of two requests was cut short; the second
        // got none
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.failed), (2, 1, 1));
        assert_eq!((counts.errors, counts.errors_by_kind.get("ShortBody")), (1, 1));
        assert_eq!(lost(&worker).0, 1);
    }

    #[test]
    fn an_answer_cut_short_counts_as_an_error_without_a_latency() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        let protocol = worker.protocols.get_mut(&0).unwrap();
        protocol.errors = HashMap::from([(0, "503")]);
        protocol.close_error = Some("ShortBody");
        factory.0.lock().unwrap().live_timestamps = true;
        worker.send_requests().unwrap();
        // The first of two requests gets a whole error reply after 2 ms, the
        // second an answer that the peer's close cuts short
        let waited = Duration::from_millis(2);
        std::thread::sleep(waited);
        for response in [Ok(0u64.to_le_bytes().to_vec()), Err(peer_closed())] {
            factory.0.lock().unwrap().responses.push_back(response);
            worker.process_responses(Duration::ZERO).unwrap();
        }
        // Both count alike
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.failed), (2, 2, 0));
        let kinds: Vec<_> = counts.errors_by_kind.iter().collect();
        assert_eq!((counts.errors, kinds), (2, vec![("503", 1), ("ShortBody", 1)]));
        assert_eq!(global(&worker).total_requests, 2);
        assert_eq!(lost(&worker).0, 1);
        // Only the whole reply has a latency, its own
        for latency in [worker.stats.error_latency(0), worker.stats.error_latency_global()] {
            assert_eq!(latency.latency_sample_count, 1);
            assert!(latency.min_latency.unwrap() >= waited, "{latency:?}");
        }
        assert_eq!(global(&worker).latency_sample_count, 0);
    }

    #[test]
    fn a_warmup_answer_cut_short_is_in_no_count() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        let protocol = worker.protocols.get_mut(&0).unwrap();
        // The first request on the connection is a warmup request, the
        // second a measured one
        (protocol.close_error, protocol.warmup) = (Some("ShortBody"), 1);
        worker.pool.send(0, &0u64.to_le_bytes(), 0, true).unwrap();
        worker.pool.send(0, &1u64.to_le_bytes(), 1, false).unwrap();
        worker.record_sent();
        factory.0.lock().unwrap().responses.push_back(Err(peer_closed()));
        worker.process_responses(Duration::ZERO).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.failed), (1, 0, 1));
        assert!(counts.errors_by_kind.is_empty());
    }

    /// The error of a connection its peer closed, as a transport reports it
    fn peer_closed() -> xylem_transport::Error {
        xylem_transport::Error::Closed(Closer::Peer, "Connection closed by peer".into())
    }

    /// The lost connections of `worker`'s group 0: their count and errors
    fn lost(worker: &Worker<FakeGroup, FakeProtocol>) -> (u64, Vec<(String, u64)>) {
        worker.lost_connections().get(&0).map_or((0, Vec::new()), |lost| {
            (lost.count, lost.errors.iter().map(|e| (e.error.clone(), e.count)).collect())
        })
    }

    /// A worker whose protocol sets each connection up with one request
    fn setup_worker(factory: &FakeFactory) -> Worker<FakeGroup, FakeProtocol> {
        let mut worker = fake_worker(factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        let protocol = worker.protocols.get_mut(&0).unwrap();
        protocol.setup = 1;
        protocol.report_setup = true;
        worker
    }

    #[test]
    fn a_connection_closed_during_setup_fails_the_run_naming_it() {
        // A closed connection is closed; an I/O error ends the run as before
        for (error, cause, closed) in [
            (
                xylem_transport::Error::Connection("Connection closed by peer".into()),
                "Connection closed by peer",
                true,
            ),
            (
                xylem_transport::Error::Io(std::io::ErrorKind::ConnectionReset.into()),
                "connection reset",
                false,
            ),
        ] {
            let factory = FakeFactory::default();
            let mut worker = setup_worker(&factory);
            worker.send_requests().unwrap();
            factory.0.lock().unwrap().responses.push_back(Err(error));
            let error = worker.process_responses(Duration::ZERO).unwrap_err();
            assert!(matches!(error, crate::Error::Connection(_)), "{error}");
            assert_eq!(
                error.to_string(),
                format!(
                    "Connection error: Traffic group 0, connection 0 (Fake): connection closed \
                     during setup: {cause}"
                )
            );
            assert_eq!(factory.0.lock().unwrap().closed, closed);
            assert_eq!(worker.stats.request_counts_global(), Default::default());
        }
    }

    #[test]
    fn a_connection_its_peer_closed_after_setup_fails_its_requests_and_is_lost() {
        let factory = FakeFactory::default();
        let mut worker = setup_worker(&factory);
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Err(peer_closed()));
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(factory.0.lock().unwrap().closed);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.failed), (1, 1));
        // Not reconnected: the run measured one connection fewer
        assert_eq!(lost(&worker), (1, vec![("Connection closed by peer".into(), 1)]));
        assert!(worker.failure.is_none());
    }

    #[test]
    fn a_connection_the_client_ended_after_setup_fails_the_run_naming_it() {
        // An abort of the client's own stack, and an end no one can tell
        // the cause of
        for (error, source, ended) in [
            (
                xylem_transport::Error::Closed(
                    Closer::Local,
                    "ntcp recv: connection closed (Aborted)".into(),
                ),
                FailureSource::Local,
                "the client's transport ended it",
            ),
            (
                xylem_transport::Error::Connection(
                    "ntcp recv: connection closed (no reason)".into(),
                ),
                FailureSource::Undetermined,
                "who ended it is undetermined",
            ),
        ] {
            let factory = FakeFactory::default();
            let mut worker = setup_worker(&factory);
            worker.set_thread_id(5);
            worker.send_requests().unwrap();
            factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            worker.process_responses(Duration::ZERO).unwrap();
            worker.send_requests().unwrap();
            let cause = error.to_string();
            factory.0.lock().unwrap().responses.push_back(Err(error));
            let error = worker.process_responses(Duration::ZERO).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!(
                    "{}: Thread 5, traffic group 0, connection 0 (local ?, peer 127.0.0.1:1) \
                     failed after setup, {ended}: {}",
                    "Connection error",
                    cause.trim_start_matches("Connection error: ")
                )
            );
            assert!(factory.0.lock().unwrap().closed);
            // Nothing is charged to the server
            assert_eq!(lost(&worker), (0, Vec::new()));
            let failure = worker.failure(&error);
            assert_eq!((failure.thread_id, failure.source), (5, source));
            let connection = failure.connection.unwrap();
            assert_eq!((connection.group_id, connection.connection_id), (0, 0));
            assert_eq!(connection.peer_addr, Some("127.0.0.1:1".parse().unwrap()));
            assert!(failure.parse_failure.is_none());
        }
    }

    /// A closed-loop worker with two connections, one request in flight each
    fn two_connection_worker(factory: &FakeFactory) -> Worker<FakeGroup, FakeProtocol> {
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        Worker::with_closed_loop(
            factory,
            FakeProtocol::default(),
            stats,
            WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_millis(100),
                conn_count: 2,
                max_pending_per_conn: 1,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            },
        )
        .unwrap()
    }

    #[test]
    fn a_write_the_peer_refused_closes_only_its_connection() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().send_error = Some((0, || {
            xylem_transport::Error::Closed(Closer::Peer, "send: Broken pipe (os error 32)".into())
        }));
        let mut worker = two_connection_worker(&factory);
        worker.send_requests().unwrap();
        // The round's other connection still wrote its request
        assert_eq!(factory.0.lock().unwrap().sent_on, vec![1]);
        assert!(worker.pool.get_state(0).unwrap().is_closed());
        assert!(!worker.pool.get_state(1).unwrap().is_closed());
        assert_eq!(lost(&worker), (1, vec![("send: Broken pipe (os error 32)".into(), 1)]));

        // A write the client's own stack refused fails the run
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().send_error = Some((0, || {
            xylem_transport::Error::Closed(Closer::Local, "ntcp send: network stopped".into())
        }));
        let mut worker = two_connection_worker(&factory);
        let error = worker.send_requests().unwrap_err();
        assert!(matches!(error, crate::Error::Closed(Closer::Local, _)), "{error}");
        assert!(error.to_string().contains("connection 0 "), "{error}");
        assert_eq!(lost(&worker), (0, Vec::new()));
    }

    #[test]
    fn a_run_whose_setup_never_finishes_fails_naming_the_connection() {
        let factory = FakeFactory::default();
        let mut worker = setup_worker(&factory);
        worker.config.duration = Duration::from_millis(10);
        // The setup reply never arrives
        let error = worker.run().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Connection error: Traffic group 0, connection 0 (Fake): connection setup did not \
             finish by the end of the run"
        );
        assert_eq!(sent_requests(&factory), 1);
    }

    #[test]
    fn a_setup_that_outlasts_the_setup_timeout_fails_the_run_at_once() {
        let factory = FakeFactory::default();
        let mut worker = setup_worker(&factory);
        worker.config.duration = Duration::from_secs(10);
        worker.set_setup_timeout(Duration::from_millis(20));
        // The setup reply never arrives
        let started = std::time::Instant::now();
        let error = worker.run().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        assert_eq!(
            error.to_string(),
            "Connection error: Traffic group 0, connection 0 (Fake): connection setup did not \
             finish within the setup timeout (20ms)"
        );
        assert_eq!(sent_requests(&factory), 1);
    }

    #[test]
    fn the_setup_timeout_counts_from_the_connect() {
        let factory = FakeFactory::default();
        let mut worker = setup_worker(&factory);
        worker.set_setup_timeout(Duration::from_millis(5));
        let opened_ns = worker.pool.get_state(0).unwrap().opened_ns();
        worker.arm_setup_deadlines();
        assert_eq!(worker.setup_deadlines, [(opened_ns + 5_000_000, 0)]);
        worker.check_setup_deadlines(opened_ns + 4_999_999).unwrap();
        worker.check_setup_deadlines(opened_ns + 5_000_000).unwrap_err();
    }

    /// The first connection's deadline doesn't pay for each of the others'
    /// connects, if the transport has them under way at once
    #[test]
    fn connects_under_way_at_once_do_not_add_up_in_a_setup_deadline() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().connect_time = Duration::from_secs(4);
        let mut worker = two_connection_worker(&factory);
        let protocol = worker.protocols.get_mut(&0).unwrap();
        protocol.setup = 1;
        protocol.report_setup = true;
        worker.set_setup_timeout(Duration::from_secs(6));
        worker.arm_setup_deadlines();
        assert_eq!(worker.setup_deadlines.len(), 2);
        let now_ns = timing::time_ns();
        worker.check_setup_deadlines(now_ns).unwrap();
        // The connects themselves count
        let error = worker.check_setup_deadlines(now_ns + 2_000_000_000).unwrap_err();
        assert!(error.to_string().contains("connection 0 (Fake): connection setup"), "{error}");
    }

    #[test]
    fn a_finished_setup_outlives_its_setup_deadline() {
        let factory = FakeFactory::default();
        let mut worker = setup_worker(&factory);
        worker.config.duration = Duration::from_millis(30);
        worker.set_setup_timeout(Duration::from_millis(1));
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.run().unwrap();
        assert!(worker.setup_deadlines.is_empty());
        assert!(worker.stats.request_counts_global().sent > 0);
    }

    #[test]
    fn a_connection_without_setup_has_no_setup_deadline() {
        let factory = FakeFactory::default();
        let scheduler = Box::new(UniformPolicyScheduler::closed_loop());
        let mut worker = fake_worker(&factory, 1, scheduler);
        worker.arm_setup_deadlines();
        assert!(worker.setup_deadlines.is_empty());
    }

    /// A worker whose protocol preloads with one request
    fn preload_worker(factory: &FakeFactory) -> Worker<FakeGroup, FakeProtocol> {
        let mut worker = fake_worker(factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.protocols.get_mut(&0).unwrap().preload = 1;
        worker.config.duration = Duration::from_millis(10);
        worker
    }

    #[test]
    fn an_error_reply_during_preload_fails_the_run_whatever_on_error_says() {
        let factory = FakeFactory::default();
        let mut worker = preload_worker(&factory);
        worker.protocols.get_mut(&0).unwrap().errors.insert(0, "NOT_STORED");
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        let error = worker.run().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Protocol error: Traffic group 0, connection 0 (Fake): error reply NOT_STORED during \
             preload: test error"
        );
        assert_eq!(sent_requests(&factory), 1, "nothing measured went out");
    }

    #[test]
    fn a_connection_closed_during_preload_fails_the_run_naming_it() {
        let factory = FakeFactory::default();
        let mut worker = preload_worker(&factory);
        let closed = xylem_transport::Error::Connection("Connection closed by peer".into());
        factory.0.lock().unwrap().responses.push_back(Err(closed));
        let error = worker.run().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Connection error: Traffic group 0, connection 0 (Fake): connection closed during \
             preload: Connection closed by peer"
        );
        assert!(factory.0.lock().unwrap().closed);
    }

    #[test]
    fn a_preload_that_receives_nothing_for_the_setup_timeout_fails_the_run() {
        let factory = FakeFactory::default();
        let mut worker = preload_worker(&factory);
        worker.config.duration = Duration::from_secs(10);
        worker.set_setup_timeout(Duration::from_millis(20));
        // The preload reply never arrives
        let started = std::time::Instant::now();
        let error = worker.run().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        assert_eq!(
            error.to_string(),
            "Connection error: Traffic group 0, connection 0 (Fake): preload received nothing \
             within the setup timeout (20ms)"
        );
        assert_eq!(sent_requests(&factory), 1);
    }

    #[test]
    fn a_preload_request_timing_out_fails_the_run() {
        let factory = FakeFactory::default();
        let mut worker = preload_worker(&factory);
        worker.set_request_timeout(0, Some(Duration::from_millis(5)));
        let error = worker.run().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Connection error: Traffic group 0, connection 0 (Fake): 1 request(s) timed out \
             during preload"
        );
    }

    #[test]
    fn preload_requests_are_neither_measured_nor_scheduled() {
        // Time off the CPU doesn't count, so the window's sends are made
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        // One request every 10 ms: preload goes out at once, off the schedule
        let scheduler = Box::new(UniformPolicyScheduler::fixed_rate(100.0));
        let mut worker = fake_worker(&factory, 4, scheduler);
        worker.protocols.get_mut(&0).unwrap().preload = 3;
        worker.config.duration = Duration::from_millis(25);
        let mut replies: Vec<_> = (0u64..3).map(|id| Ok(id.to_le_bytes().to_vec())).collect();
        // The last one isn't there yet when the worker first looks for it
        replies.insert(2, Ok(Vec::new()));
        factory.0.lock().unwrap().responses.extend(replies);
        let mut samples = [Some(100), Some(200)].into_iter();
        let preload = Some(PreloadBarrier::Alone(None));
        worker
            .run_at_with_clock(timing::time_ns(), preload, || {
                if samples.len() == 2 {
                    // The window starts once preload is done
                    assert_eq!(sent_requests(&factory), 3);
                    assert!(factory.0.lock().unwrap().responses.is_empty());
                }
                samples.next().expect("the wall clock is sampled exactly twice")
            })
            .unwrap();
        let counts = worker.stats.request_counts_global();
        // Requests 3, 4 and 5 at 0, 10 and 20 ms into the measured run
        assert_eq!(counts.sent, 3, "{counts:?}");
        assert_eq!(sent_requests(&factory), 6);
    }

    /// When a request with an ID arrived at a server, and when its reply left
    type ServerLog = Arc<std::sync::Mutex<Vec<(u64, std::time::Instant, std::time::Instant)>>>;

    /// A server that records each request in a [`ServerLog`], and replies to
    /// the IDs below `slow` only after `delay`
    fn recording_echo_server(
        listener: TcpListener,
        connections: usize,
        slow: u64,
        delay: Duration,
    ) -> ServerLog {
        let log = ServerLog::default();
        for _ in 0..connections {
            let socket = listener.accept().unwrap().0;
            let log = Arc::clone(&log);
            thread::spawn(move || echo_recording(socket, &log, slow, delay));
        }
        log
    }

    fn echo_recording(
        mut socket: std::net::TcpStream,
        log: &ServerLog,
        slow: u64,
        delay: Duration,
    ) {
        let mut id = [0u8; 8];
        while socket.read_exact(&mut id).is_ok() {
            let received = std::time::Instant::now();
            if u64::from_le_bytes(id) < slow {
                thread::sleep(delay);
            }
            if socket.write_all(&id).is_err() {
                break;
            }
            let entry = (u64::from_le_bytes(id), received, std::time::Instant::now());
            log.lock().unwrap().push(entry);
        }
    }

    #[test]
    fn measurement_waits_for_every_preload_reply_of_every_thread() {
        // Thread 2 has no keys. The other two wait for two slow replies each.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = listener.local_addr().unwrap();
        let runtime = crate::threading::ThreadingRuntime::new(3);
        let server =
            thread::spawn(move || recording_echo_server(listener, 6, 2, Duration::from_millis(30)));
        let windows = runtime
            .run_workers_with_start(move |id, start| {
                let mut stats = TupleStatsCollector::default();
                stats.register_group_policy(0, SamplingPolicy::Unlimited);
                let protocol = FakeProtocol {
                    next_id: if id == 2 { 2 } else { 0 },
                    preload: 2,
                    ..Default::default()
                };
                let config = WorkerConfig {
                    target,
                    duration: Duration::from_millis(20),
                    conn_count: 2,
                    max_pending_per_conn: 4,
                    drain_timeout: DEFAULT_DRAIN_TIMEOUT,
                };
                let factory = TcpTransportFactory::default();
                let mut worker = Worker::with_closed_loop(&factory, protocol, stats, config)?;
                worker.set_warmup(Duration::from_millis(5));
                worker.run_with_start(start)?;
                Ok(worker.stats.actual_load_loop_unix_us())
            })
            .unwrap();
        let log = server.join().unwrap();
        let log = log.lock().unwrap();
        let last_preload_reply = log.iter().filter(|e| e.0 < 2).map(|e| e.2).max().unwrap();
        let first_load = log.iter().filter(|e| e.0 >= 2).map(|e| e.1).min().unwrap();
        assert_eq!(log.iter().filter(|e| e.0 < 2).count(), 4, "two threads preload");
        assert!(first_load > last_preload_reply, "sent load before every preload reply");
        // All three threads measured, from one start after preload
        let unix_us = |instant: std::time::Instant| {
            let ago = std::time::Instant::now() - instant;
            unix_time_us().unwrap() - ago.as_micros() as u64
        };
        for window in windows {
            let (start_us, _) = window.expect("the thread measured");
            assert!(start_us >= unix_us(last_preload_reply), "the window starts after preload");
        }
    }

    #[test]
    fn disconnect_keeps_collecting_other_connections() {
        let factory = FakeFactory::default();
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        let mut worker = Worker::with_closed_loop(
            &factory,
            FakeProtocol::default(),
            stats,
            WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::ZERO,
                conn_count: 2,
                max_pending_per_conn: 1,
                drain_timeout: DEFAULT_DRAIN_TIMEOUT,
            },
        )
        .unwrap();
        worker.pool.send(0, &0u64.to_le_bytes(), 0, false).unwrap();
        worker.pool.send(1, &1u64.to_le_bytes(), 1, false).unwrap();
        factory.0.lock().unwrap().responses.push_back(Err(peer_closed()));
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(worker.pool.get_state(0).unwrap().is_closed());
        assert!(!worker.pool.get_state(1).unwrap().is_closed());
        {
            let mut io = factory.0.lock().unwrap();
            io.response_connection_id = 1;
            io.responses.push_back(Ok(1u64.to_le_bytes().to_vec()));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        worker.run().unwrap();
        assert_eq!(worker.stats.aggregate_global(Duration::from_secs(1)).total_requests, 1);
        assert_eq!(
            worker
                .stats
                .entries()
                .map(|(_, entry)| entry)
                .map(|entry| entry.rx_bytes)
                .sum::<u64>(),
            8
        );
        assert_eq!(worker.stats.request_counts_global().failed, 1);
        assert_eq!(lost(&worker).0, 1);
        assert_eq!(factory.0.lock().unwrap().timeouts.len(), 2);
        assert!(!worker.has_pending());
        assert!(worker.pool.get_state(1).unwrap().is_closed());
    }

    #[test]
    fn unanswered_request_times_out_at_the_drain_deadline() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        // One warmup request and one measured request never get a response
        worker.protocols.get_mut(&0).unwrap().warmup = 1;
        worker.send_requests().unwrap();
        // The worker's clock, which sets the deadline; another clock may
        // differ from it by the calibration error
        let start_ns = timing::time_ns();
        worker.drain_responses().unwrap();
        assert!(timing::time_ns() - start_ns >= FAKE_DRAIN_TIMEOUT.as_nanos() as u64);
        assert!(worker.has_pending());
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.timed_out), (1, 0, 1));
        assert_eq!(worker.stats.request_counts(0), counts);
        assert_eq!(global(&worker).latency_sample_count, 0);
    }

    #[test]
    fn drain_completion_counts_toward_latency_but_not_throughput() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        worker.protocols.get_mut(&0).unwrap().miss = true;
        // The first response arrives in the window, the second during the drain
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(1u64.to_le_bytes().to_vec()));
        worker.config.duration = Duration::ZERO;
        worker.run().unwrap();
        let stats = global(&worker);
        assert_eq!(stats.total_requests, 1);
        assert_eq!(stats.latency_sample_count, 2);
        assert_eq!(
            worker
                .stats
                .entries()
                .map(|(_, entry)| entry)
                .map(|entry| entry.rx_bytes)
                .sum::<u64>(),
            8
        );
        let points = worker.stats.time_series_global();
        assert_eq!(points.iter().map(|p| p.request_count).sum::<u64>(), 1);
        let counts = worker.stats.request_counts_global();
        assert_eq!(counts.misses, 2);
        assert_eq!((counts.sent, counts.completed, counts.timed_out), (2, 2, 0));
    }

    #[test]
    fn setup_requests_neither_consume_nor_delay_the_open_loop_schedule() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        let dir = tempfile::tempdir().unwrap();
        let dumper = RequestDumper::new(
            crate::request_dump::DumpConfigBuilder::new().directory(dir.path()).build(),
        )
        .unwrap();
        // 1000 req/s: one intended send per millisecond
        let mut worker =
            fake_worker(&factory, 100, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        worker.set_request_dumper(Arc::clone(&dumper), 0);
        worker.protocols.get_mut(&0).unwrap().setup = 2;

        // Each setup request goes out alone and waits 20 intervals for its reply
        let mut last_reply_ns = 0;
        for id in 0u64..2 {
            worker.send_requests().unwrap();
            assert_eq!(factory.0.lock().unwrap().sent.len() as u64, id + 1);
            thread::sleep(Duration::from_millis(20));
            worker.send_requests().unwrap();
            assert_eq!(factory.0.lock().unwrap().sent.len() as u64, id + 1, "setup is pending");
            factory.0.lock().unwrap().responses.push_back(Ok(id.to_le_bytes().to_vec()));
            last_reply_ns = timing::time_ns();
            worker.process_responses(Duration::ZERO).unwrap();
        }

        // The schedule restarted when the last setup reply was processed, so
        // the 40 ms spent on setup are neither a backlog of overdue sends nor
        // send lag. The checks read the clock around each step rather than
        // assume the test thread runs without preemption: a stall after the
        // restart makes more slots due, and they allow exactly those.
        let intended = worker.pool.get_state(0).unwrap().intended_send_time().unwrap();
        assert!(intended >= last_reply_ns, "schedule restarted after setup");
        let before_send_ns = timing::time_ns();
        worker.send_requests().unwrap();
        let after_send_ns = timing::time_ns();
        // Slots due by a time: the first at `intended`, then one per millisecond
        let due = |time_ns: u64| (time_ns.saturating_sub(intended) / 1_000_000 + 1) as usize;
        let measured = factory.0.lock().unwrap().sent.len() - 2;
        // One call sends at most 16 requests per connection
        assert!(
            (due(before_send_ns).min(16)..=due(after_send_ns)).contains(&measured),
            "{measured} measured sends, due {} to {}: no burst",
            due(before_send_ns),
            due(after_send_ns)
        );
        let counts = worker.stats.request_counts_global();
        assert_eq!(
            (counts.sent, counts.completed),
            (measured as u64, 0),
            "setup requests are not counted"
        );
        let lag = worker.stats.send_lag_global();
        assert_eq!(lag.sample_count, measured as u64);
        let max_lag = lag.max.unwrap();
        assert!(max_lag <= Duration::from_nanos(after_send_ns - intended), "{lag:?}");
        assert_eq!(
            worker.pool.get_state(0).unwrap().intended_send_time(),
            Some(intended + measured as u64 * 1_000_000),
            "the measured requests took the first intended times"
        );
        // Setup bytes are neither dumped nor counted
        assert_eq!(dumper.total_records(), measured as u64);
        factory.0.lock().unwrap().responses.push_back(Ok(2u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        let tx_bytes: u64 =
            worker.stats.entries().map(|(_, entry)| entry).map(|entry| entry.tx_bytes).sum();
        assert_eq!(tx_bytes, 8 * measured as u64);
        assert_eq!(
            worker
                .stats
                .entries()
                .map(|(_, entry)| entry)
                .map(|entry| entry.rx_bytes)
                .sum::<u64>(),
            8
        );
        assert_eq!(global(&worker).latency_sample_count, 1);
    }

    /// A worker whose one connection is connection 1 of 4 sharing 40 req/s:
    /// its slots are 25 ms, 125 ms, 225 ms, ... after the start
    fn striped_worker(factory: &FakeFactory) -> Worker<FakeGroup, FakeProtocol> {
        use crate::scheduler::{FixedRatePolicy, GroupPolicyScheduler};
        let scheduler =
            GroupPolicyScheduler::new(1, |c| Box::new(FixedRatePolicy::striped(40.0, c, 4)));
        fake_worker(factory, 100, Box::new(scheduler))
    }

    #[test]
    fn setup_goes_out_at_once_and_the_schedule_starts_at_the_first_slot_after_it() {
        for setup_done_after_start in [false, true] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().live_timestamps = true;
            let mut worker = striped_worker(&factory);
            let protocol = worker.protocols.get_mut(&0).unwrap();
            protocol.setup = 2;
            protocol.report_setup = true;
            // The start is now, and setup ends 30 ms after it, or 10 s ahead
            let start = if setup_done_after_start {
                timing::time_ns()
            } else {
                timing::time_ns() + 10_000_000_000
            };
            worker.anchor_schedules(start);

            // Each setup request goes out as soon as the connection can send,
            // not at its slots
            for id in 0u64..2 {
                worker.send_requests().unwrap();
                assert_eq!(factory.0.lock().unwrap().sent.len() as u64, id + 1);
                if id == 1 && setup_done_after_start {
                    thread::sleep(Duration::from_millis(30));
                }
                factory.0.lock().unwrap().responses.push_back(Ok(id.to_le_bytes().to_vec()));
                worker.process_responses(Duration::ZERO).unwrap();
            }

            // The schedule starts at the first slot at or after both the start
            // and the end of setup, so setup is neither send lag nor unsent
            let first = if setup_done_after_start {
                125_000_000
            } else {
                25_000_000
            };
            let state = worker.pool.get_state(0).unwrap();
            assert_eq!(state.intended_send_time(), Some(start + first));
            worker.record_unsent(start + first);
            assert_eq!(worker.stats.request_counts_global().unsent, 0);
            worker.record_unsent(start + first + 100_000_001);
            assert_eq!(worker.stats.request_counts_global().unsent, 2);
            if !setup_done_after_start {
                worker.send_requests().unwrap();
                assert_eq!(factory.0.lock().unwrap().sent.len(), 2, "nothing is due yet");
            }
        }
    }

    #[test]
    fn a_warmup_ramp_leaves_the_arrivals_after_it_alone_through_a_connections_setup() {
        use crate::scheduler::{GroupDispatchScheduler, GroupPolicyScheduler, PoissonPolicy};
        // Far enough ahead that setup ends before it, whenever this runs
        let start = timing::time_ns() + 3_600_000_000_000;
        let ramp_end = start + 2_000_000_000;
        // Intended times of a run's arrivals up to 1 s after the ramp
        let schedule = |ramp: bool, group_dispatch: bool| -> Vec<u64> {
            let policy = move || -> Box<dyn crate::scheduler::Policy> {
                let policy = PoissonPolicy::with_seed(1000.0, Some(7)).unwrap();
                Box::new(if ramp {
                    policy.with_warmup_ramp(20.0, Duration::from_secs(2), Some(8)).unwrap()
                } else {
                    policy
                })
            };
            let scheduler: Box<dyn crate::scheduler::PolicyScheduler> = if group_dispatch {
                Box::new(GroupDispatchScheduler::new(policy()))
            } else {
                Box::new(GroupPolicyScheduler::new(0, move |_| policy()))
            };
            let factory = FakeFactory::default();
            let mut worker = fake_worker(&factory, 100, scheduler);
            let protocol = worker.protocols.get_mut(&0).unwrap();
            protocol.setup = 2;
            protocol.report_setup = true;
            worker.anchor_schedules(start);
            for id in 0u64..2 {
                worker.send_requests().unwrap();
                factory.0.lock().unwrap().responses.push_back(Ok(id.to_le_bytes().to_vec()));
                worker.process_responses(Duration::ZERO).unwrap();
            }
            assert_eq!(factory.0.lock().unwrap().sent.len(), 2, "only setup went out");
            let end = ramp_end + 1_000_000_000;
            let mut times = Vec::new();
            while let Some(pick) = worker.pool.pick_send_at(end) {
                times.push(worker.pool.intended_send_time(pick).unwrap());
                worker.pool.on_request_sent(pick, end);
                let protocol = &worker.protocols[&0];
                assert!(worker.pool.try_schedule_connection(pick.connection_id, protocol));
            }
            times
        };
        for group_dispatch in [false, true] {
            let (plain, ramped) = (schedule(false, group_dispatch), schedule(true, group_dispatch));
            let after = |times: &[u64]| -> Vec<u64> {
                times.iter().copied().filter(|&ns| ns >= ramp_end).collect()
            };
            assert!(after(&plain).len() > 900, "{}", after(&plain).len());
            assert_eq!(after(&ramped), after(&plain), "group dispatch {group_dispatch}");
            assert!(ramped.len() + 700 < plain.len(), "{} of {}", ramped.len(), plain.len());
        }
    }

    #[test]
    fn a_connection_stuck_in_setup_intends_no_sends() {
        let _clock = timing::test_clock::TestClock::start();
        for (report_setup, blocked) in [(false, false), (true, false), (true, true)] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().accept_limit = blocked.then_some(0);
            let mut worker =
                fake_worker(&factory, 100, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
            let protocol = worker.protocols.get_mut(&0).unwrap();
            protocol.setup = 1;
            protocol.report_setup = report_setup;
            let start = timing::time_ns();
            if report_setup {
                // Setup goes out at once, long before the first slot
                worker.anchor_schedules(start + 10_000_000_000);
            }
            // Otherwise the setup request takes the unanchored schedule's
            // first slot, due at once
            worker.send_requests().unwrap();
            assert_eq!(worker.pool.get_state(0).unwrap().is_write_blocked(), blocked);
            assert_eq!(factory.0.lock().unwrap().sent.len(), usize::from(!blocked));
            // The setup reply never arrives
            worker.record_unsent(start + 20_000_000_000);
            let counts = worker.stats.request_counts_global();
            assert_eq!((counts.sent, counts.unsent), (0, 0), "report_setup {report_setup}");
            assert_eq!((counts.write_blocked_unsent, worker.write_blocked_sends()), (0, 0));
        }
    }

    #[test]
    fn run_at_starts_at_the_shared_start_and_takes_it_as_the_bucket_epoch() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.config.duration = Duration::from_millis(10);
        let start = timing::time_ns() + 30_000_000;
        worker.run_at(start).unwrap();
        assert_eq!(worker.stats.experiment_start_ns(), start);
        let (first_send, end) = worker.stats.measurement_window_ns().unwrap();
        assert!(first_send >= start, "nothing is sent before the start");
        assert_eq!(end, start + 10_000_000);
        assert_eq!(worker.stats.request_counts_global().sent, 1);
    }

    #[test]
    fn actual_load_loop_starts_after_the_shared_wait() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.config.duration = Duration::ZERO;
        let start = timing::time_ns() + 1_000_000;
        let mut samples = [Some(100), Some(200)].into_iter();
        let mut first_sample_ns = None;
        worker
            .run_at_with_clock(start, None, || {
                // TestClock advances one tick per read, placing this read at the midpoint.
                let now = timing::time_ns();
                assert!(now >= start, "the shared wait completed");
                first_sample_ns.get_or_insert(now);
                assert!(factory.0.lock().unwrap().sent.is_empty());
                samples.next().expect("the wall clock is sampled exactly twice")
            })
            .unwrap();
        assert!(samples.next().is_none());
        assert_eq!(worker.stats.actual_load_loop_unix_us(), Some((100, 200)));
        let offset_us = (first_sample_ns.unwrap() - start) / 1_000;
        assert!(offset_us > 0);
        assert_eq!(worker.stats.measurement_epoch_unix_us(), Some(100 - offset_us));
    }

    #[test]
    fn actual_load_loop_excludes_pending_response_drain() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        // A response is waiting when the zero-duration loop exits.
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.config.duration = Duration::ZERO;
        worker.config.drain_timeout = Duration::from_secs(1);
        let mut samples = [Some(100), Some(200)].into_iter();
        worker
            .run_at_with_clock(timing::time_ns(), None, || {
                let io = factory.0.lock().unwrap();
                assert!(io.timeouts.is_empty(), "the drain has not polled yet");
                assert_eq!(io.responses.len(), 1, "the response is still pending");
                samples.next().expect("the wall clock is sampled exactly twice")
            })
            .unwrap();
        assert!(samples.next().is_none());
        assert_eq!(worker.stats.actual_load_loop_unix_us(), Some((100, 200)));
        {
            let io = factory.0.lock().unwrap();
            assert_eq!(io.timeouts.len(), 1, "the pending response was drained");
            assert!(io.responses.is_empty());
        }
        assert_eq!(worker.stats.request_counts_global().completed, 1);
        assert_eq!(worker.stats.request_counts_global().timed_out, 0);
        assert_eq!(global(&worker).total_requests, 0);
        assert_eq!(global(&worker).latency_sample_count, 1);
    }

    #[test]
    fn actual_load_loop_records_errors_and_invalid_clock_samples() {
        let samples_and_expected = [
            (Some(100), Some(200), Some((100, 200))),
            (None, Some(200), None),
            (Some(100), None, None),
            (None, None, None),
            (Some(200), Some(100), None),
            (Some(100), Some(1 << 53), None),
        ];
        for fail_send in [true, false] {
            for (start_sample, end_sample, expected) in samples_and_expected {
                assert_actual_load_loop_error_case(fail_send, start_sample, end_sample, expected);
            }
        }
    }

    fn assert_actual_load_loop_error_case(
        fail_send: bool,
        start_sample: Option<u64>,
        end_sample: Option<u64>,
        expected: Option<(u64, u64)>,
    ) {
        let factory = FakeFactory::default();
        {
            let mut io = factory.0.lock().unwrap();
            if fail_send {
                io.fail_send = true;
            } else {
                // Complete one request before the next receive fails.
                io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
                io.responses.push_back(Err(xylem_transport::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "receive failed",
                ))));
            }
            // A drain would consume this response after the receive error.
            io.responses.push_back(Ok(1u64.to_le_bytes().to_vec()));
        }
        let mut worker =
            fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(10_000.0)));
        worker.config.duration = Duration::from_secs(5);
        // A first event makes an erroneous end_measurement visible.
        worker.stats.record_tx_bytes(0, 0, 0);
        let mut samples = [start_sample, end_sample].into_iter();
        let mut clock_calls = 0;
        let result = worker.run_at_with_clock(timing::time_ns(), None, || {
            let io = factory.0.lock().unwrap();
            assert!(!io.closed);
            if clock_calls == 0 {
                assert!(io.sent.is_empty());
            } else if !fail_send {
                let sent = io.sent.iter().map(Vec::len).sum::<usize>() / 8;
                assert_eq!(sent, 2, "the end sample follows the error");
                assert_eq!(io.responses.len(), 1, "the end sample precedes draining");
            }
            clock_calls += 1;
            samples.next().expect("the wall clock is sampled exactly twice")
        });
        assert!(samples.next().is_none());
        match result.unwrap_err() {
            crate::Error::Io(error) => {
                let (kind, message) = if fail_send {
                    (std::io::ErrorKind::Other, "send failed")
                } else {
                    (std::io::ErrorKind::PermissionDenied, "receive failed")
                };
                assert_eq!((error.kind(), error.to_string().as_str()), (kind, message));
            }
            error => panic!("unexpected error: {error:?}"),
        }

        assert_eq!(worker.stats.measurement_window_ns(), None);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.unsent, counts.timed_out, counts.failed), (0, 0, 0));
        let completed = u64::from(!fail_send);
        assert_eq!((counts.sent, counts.completed), (completed * 2, completed));
        assert_eq!(global(&worker).total_requests, completed);
        // A request whose write failed was never sent, so nothing waits for it
        let measured_pending = worker.pool.get_state(0).unwrap().measured_pending_count();
        assert_eq!(measured_pending, completed as usize);
        {
            let io = factory.0.lock().unwrap();
            assert!(!io.closed);
            assert_eq!(io.responses.len(), 1, "the loop error must not drain responses");
        }

        let failed = worker.into_stats();
        assert_eq!(failed.actual_load_loop_unix_us(), expected);
        let mut peer = TupleStatsCollector::default();
        peer.record_actual_load_loop(120, 140);
        let merged = TupleStatsCollector::merge(vec![peer, failed, TupleStatsCollector::default()]);
        assert_eq!(
            merged.actual_load_loop_unix_us(),
            expected,
            "fail_send={fail_send}, samples=({start_sample:?}, {end_sample:?})"
        );
    }

    #[test]
    fn actual_load_loop_records_error_through_public_run() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().fail_send = true;
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        let before = unix_time_us().unwrap();
        let error = worker.run().unwrap_err();
        let after = unix_time_us().unwrap();
        assert!(matches!(error, crate::Error::Io(ref e) if e.to_string() == "send failed"));
        let (start, end) = worker.into_stats().actual_load_loop_unix_us().unwrap();
        assert!(before <= start && start <= end && end <= after);
    }

    #[test]
    fn a_full_pipeline_sends_between_batches_of_the_same_read() {
        let factory = FakeFactory::default();
        let _clock = timing::test_clock::TestClock::start();
        let mut worker =
            fake_worker(&factory, 33, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        let start = timing::time_ns();
        worker.anchor_schedules(start);
        for n in 0..33 {
            timing::busy_wait_until(start + n * 1_000_000);
            assert_eq!(worker.send_requests().unwrap(), 1);
        }
        // One read, in reverse request order. The next arrival becomes due
        // during each set of 16 replies, including the one that frees the cap.
        let io = Arc::clone(&factory.0);
        {
            let mut io = io.lock().unwrap();
            io.live_timestamps = true;
            io.responses
                .push_back(Ok((0..33u64).rev().flat_map(u64::to_le_bytes).collect()));
        }
        let mut parsed = 0u64;
        worker.protocol_mut(0).unwrap().on_reply = Some(Box::new(move |id| {
            assert_eq!(id, 32 - parsed);
            assert_eq!(io.lock().unwrap().sent.len() as u64, 33 + parsed / 16);
            parsed += 1;
            timing::test_clock::advance(Duration::from_micros(65));
        }));
        worker.poll_responses(Duration::ZERO, true).unwrap();

        let io = factory.0.lock().unwrap();
        assert_eq!(io.poll_times.len(), 1);
        assert_eq!(io.sent.concat(), (0..35u64).flat_map(u64::to_le_bytes).collect::<Vec<_>>());
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 2);
        let stats = global(&worker);
        assert_eq!(stats.latency_sample_count, 33);
        assert_eq!(stats.min_latency, stats.max_latency, "one poll sample for every reply");
    }

    #[test]
    fn group_dispatch_sends_before_the_next_ready_connection() {
        use crate::scheduler::FixedRatePolicy;
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
        worker.config.duration = Duration::from_micros(2750);
        let io = Arc::clone(&factory.0);
        {
            let mut io = io.lock().unwrap();
            io.response_ids = vec![1, 0];
            io.responses.extend([1u64, 0, 2].map(|id| Ok(id.to_le_bytes().to_vec())));
            io.response_connection_id = 1;
        }
        // Start with two arrivals due. While parsing the first ready ID
        // the third falls due. The second ID takes us past the window end.
        worker.protocol_mut(0).unwrap().on_reply = Some(Box::new(move |id| {
            if id == 0 {
                assert_eq!(io.lock().unwrap().sent_on, [0, 1, 1]);
            }
            timing::test_clock::advance(Duration::from_millis(1));
        }));
        let start = timing::time_ns();
        timing::test_clock::advance(Duration::from_micros(1500));
        worker.run_at(start).unwrap();

        let io = factory.0.lock().unwrap();
        assert_eq!(io.sent_on, [0, 1, 1]);
        assert_eq!(io.sent.concat(), (0..3u64).flat_map(u64::to_le_bytes).collect::<Vec<_>>());
        assert!(io.responses.is_empty());
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.unsent), (3, 3, 0));
    }

    #[test]
    fn ready_connections_share_the_sample_before_tx_lookup() {
        let factory = FakeFactory::default();
        let mut worker = two_connection_worker(&factory);
        assert_eq!(worker.send_requests().unwrap(), 2);
        let sent = {
            let mut io = factory.0.lock().unwrap();
            // Identical send stamps make both round trips directly comparable.
            io.live_timestamps = true;
            io.response_ids = vec![1, 0];
            io.responses.extend([1u64, 0].map(|id| Ok(id.to_le_bytes().to_vec())));
            io.timestamp
        };
        report_tx_stamp(&factory, 1, 1_000); // No RX stamp, so cycles still apply.
        let before = xylem_transport::Timestamp::now();
        worker.process_responses(Duration::ZERO).unwrap();
        let tx_lookup = factory.0.lock().unwrap().tx_polled_at.unwrap();
        let stats = global(&worker);
        assert_eq!(stats.latency_sample_count, 2);
        assert_eq!(stats.min_latency, stats.max_latency);
        let latency = stats.min_latency.unwrap();
        assert!(latency >= before.cycles_duration_since(&sent));
        assert!(latency <= tx_lookup.cycles_duration_since(&sent));
    }

    #[test]
    fn a_read_can_answer_both_earlier_and_just_unblocked_sends() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 3, Box::new(UniformPolicyScheduler::closed_loop()));
        factory.0.lock().unwrap().accept_limit = Some(8);
        assert_eq!(worker.send_requests().unwrap(), 3);
        let first = {
            let mut io = factory.0.lock().unwrap();
            io.live_timestamps = true;
            io.accept_limit = None;
            io.writable = true;
            io.responses
                .push_back(Ok([2u64, 0, 1].into_iter().flat_map(u64::to_le_bytes).collect()));
            io.timestamp
        };
        worker.process_responses(Duration::ZERO).unwrap();
        let tx_lookup = factory.0.lock().unwrap().tx_polled_at.unwrap();
        let replies: Vec<_> = worker.responses.iter().map(|r| r.latency).collect();
        assert!(replies[0] > Duration::ZERO);
        assert_eq!(replies[0], replies[2]);
        assert!(replies[1] <= tx_lookup.cycles_duration_since(&first));
    }

    #[test]
    fn latency_breakdown_skips_setup_and_warmup_requests() {
        use crate::stats::BreakdownClock;
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        let protocol = worker.protocols.get_mut(&0).unwrap();
        // Request 0 sets the connection up, 1 is warmup, 2 and 3 are measured
        protocol.setup = 1;
        protocol.warmup = 2;
        worker.pool.snapshot_window_start();
        for id in 0u64..4 {
            worker.send_requests().unwrap();
            factory.0.lock().unwrap().responses.push_back(Ok(id.to_le_bytes().to_vec()));
            worker.process_responses(Duration::ZERO).unwrap();
        }
        worker.pool.snapshot_window_end();
        assert_eq!(worker.connection_reports()[0].window_requests_completed, Some(2));
        assert_eq!(factory.0.lock().unwrap().sent.len(), 4);
        let breakdown = worker.stats.latency_breakdown_global();
        assert_eq!(breakdown.service.sample_count, 2);
        assert_eq!(global(&worker).latency_sample_count, 2);
        // User-space timestamps only: the service latency, no kernel split
        assert_eq!(breakdown.clock, Some(BreakdownClock::UserSpace));
        assert_eq!((breakdown.kernel_split_count, breakdown.host_stack), (0, None));
        assert_eq!(breakdown.user_round_trip, None);
        assert_eq!(worker.stats.latency_breakdown(0), breakdown);
    }

    #[test]
    fn kernel_tx_and_rx_timestamps_split_the_recorded_round_trip() {
        use crate::stats::BreakdownClock;
        use xylem_transport::{KernelClock, KernelTimestamp, Timestamp, TxTimestampInfo};
        let kernel = |nanos| KernelTimestamp { nanos, clock: KernelClock::Realtime };
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        thread::sleep(Duration::from_millis(1));
        {
            // The send's TX stamp arrives; the response has an RX stamp 5 µs later
            let mut io = factory.0.lock().unwrap();
            io.tx_timestamps.push(TxTimestampInfo {
                conn_id: 0,
                tx_end: 1,
                cumulative: true,
                timestamp: kernel(1_000),
            });
            io.timestamp = Timestamp::now().with_kernel(kernel(6_000));
            io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        let breakdown = worker.stats.latency_breakdown_global();
        assert_eq!(breakdown.clock, Some(BreakdownClock::KernelSoftware));
        assert_eq!((breakdown.kernel_split_count, breakdown.service.sample_count), (1, 1));
        let network = breakdown.network_server.unwrap();
        assert_eq!(network.max, Some(Duration::from_micros(5)));
        assert_eq!(breakdown.service.max, network.max, "the latency's clock");
        // The cycles round trip spans the 1 ms sleep
        let host = breakdown.host_stack.unwrap().max.unwrap();
        assert!(host >= Duration::from_micros(900), "{host:?}");
        // One request: its user-space round trip is the sum of the parts
        let rtt = breakdown.user_round_trip.unwrap();
        assert_eq!((rtt.sample_count, rtt.max), (1, Some(host + Duration::from_micros(5))));
        assert_eq!(worker.stats.latency_breakdown(0), breakdown);
        assert_eq!(global(&worker).max_latency, Some(Duration::from_micros(5)));
    }

    #[test]
    fn requests_without_a_kernel_split_count_by_the_stamp_they_lacked() {
        use crate::stats::SplitMissCounts;
        use xylem_transport::{KernelClock, KernelTimestamp, Timestamp, TxTimestampInfo};
        let sw = |nanos| KernelTimestamp { nanos, clock: KernelClock::Realtime };
        let hw = |nanos| KernelTimestamp { nanos, clock: KernelClock::NicHardware };
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        // Request i's TX stamp (its send ends at i + 1) and RX stamp: split,
        // no TX stamp, no RX stamp, stamps of different clocks
        let cases = [
            (Some(sw(1_000)), Some(sw(2_000))),
            (None, Some(sw(2_000))),
            (Some(sw(1_000)), None),
            (Some(sw(1_000)), Some(hw(2_000))),
        ];
        for (id, (tx, rx)) in cases.into_iter().enumerate() {
            // The fake stamps sends with its receive timestamp: none here
            factory.0.lock().unwrap().timestamp = Timestamp::now();
            worker.send_requests().unwrap();
            let mut io = factory.0.lock().unwrap();
            if let Some(timestamp) = tx {
                let tx_end = id as u32 + 1;
                io.tx_timestamps.push(TxTimestampInfo {
                    conn_id: 0,
                    tx_end,
                    cumulative: true,
                    timestamp,
                });
            }
            let now = Timestamp::now();
            io.timestamp = rx.map_or(now, |rx| now.with_kernel(rx));
            io.responses.push_back(Ok((id as u64).to_le_bytes().to_vec()));
            drop(io);
            worker.process_responses(Duration::ZERO).unwrap();
            // The request without a TX stamp waits for it; give up at once,
            // before the next stamp, which covers every earlier send, comes
            worker.pool.expire_deferred_at(u64::MAX);
            worker.record_deferred();
        }
        let breakdown = worker.stats.latency_breakdown(0);
        assert_eq!((breakdown.kernel_split_count, breakdown.service.sample_count), (1, 4));
        assert_eq!(
            breakdown.kernel_split_missing,
            SplitMissCounts {
                tx: 1,
                rx: 1,
                clock_mismatch: 1,
                reversed: 0,
            }
        );
        assert_eq!(worker.stats.latency_breakdown_global(), breakdown);
    }

    fn sw_stamp(nanos: u64) -> xylem_transport::KernelTimestamp {
        xylem_transport::KernelTimestamp {
            nanos,
            clock: xylem_transport::KernelClock::Realtime,
        }
    }

    /// Queue on `factory` the response to request `id`, with a kernel RX
    /// stamp at `rx_ns`; the fake stamps later sends with the cycles alone
    fn respond_with_rx_stamp(factory: &FakeFactory, id: u64, rx_ns: u64) {
        let mut io = factory.0.lock().unwrap();
        io.timestamp = xylem_transport::Timestamp::now().with_kernel(sw_stamp(rx_ns));
        io.responses.push_back(Ok(id.to_le_bytes().to_vec()));
    }

    /// Process the queued response on `worker`, then let the fake stamp
    /// sends with the cycles alone again
    fn process_rx_stamped(worker: &mut Worker<FakeGroup, FakeProtocol>, factory: &FakeFactory) {
        worker.process_responses(Duration::ZERO).unwrap();
        factory.0.lock().unwrap().timestamp = xylem_transport::Timestamp::now();
    }

    /// Report the TX stamp at `tx_ns` of the fake's `n`th send (from 1)
    fn report_tx_stamp(factory: &FakeFactory, n: u32, tx_ns: u64) {
        factory.0.lock().unwrap().tx_timestamps.push(xylem_transport::TxTimestampInfo {
            conn_id: 0,
            tx_end: n,
            cumulative: true,
            timestamp: sw_stamp(tx_ns),
        });
    }

    #[test]
    fn a_tx_stamp_arriving_after_the_response_still_splits_its_sample() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.enable_backlog_sampling(worker.stats.bucket_duration());
        worker.pool.snapshot_window_start();
        worker.send_requests().unwrap();
        respond_with_rx_stamp(&factory, 0, 6_000);
        process_rx_stamped(&mut worker, &factory);
        // The request is complete, but its sample waits for the TX stamp
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 0);
        assert!(worker.pool.has_deferred());
        assert_eq!(worker.stats.request_counts_global().completed, 0);
        assert_eq!(worker.stats.sample_backlog(0), 0);
        assert_eq!(worker.stats.latency_breakdown_global().service.sample_count, 0);
        worker.pool.snapshot_window_end();
        assert_eq!(worker.connection_reports()[0].window_requests_completed, Some(1));

        report_tx_stamp(&factory, 1, 1_000);
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(!worker.pool.has_deferred());
        let breakdown = worker.stats.latency_breakdown_global();
        assert_eq!((breakdown.kernel_split_count, breakdown.service.sample_count), (1, 1));
        assert_eq!(worker.stats.sample_backlog(0), 0);
        assert_eq!(breakdown.kernel_split_missing, crate::stats::SplitMissCounts::default());
        assert_eq!(breakdown.network_server.unwrap().max, Some(Duration::from_micros(5)));
        let stats = global(&worker);
        assert_eq!((stats.total_requests, stats.max_latency), (1, Some(Duration::from_micros(5))));
        let rx_bytes: u64 = worker.stats.entries().map(|(_, entry)| entry.rx_bytes).sum();
        assert_eq!(rx_bytes, 8);
        assert_eq!(worker.stats.request_counts_global().completed, 1);
    }

    #[test]
    fn a_tx_stamp_that_never_arrives_leaves_the_sample_in_cycles_after_the_timeout() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.set_tx_timestamp_timeout(Duration::from_millis(50));
        worker.send_requests().unwrap();
        let sent = timing::time_ns();
        respond_with_rx_stamp(&factory, 0, 6_000);
        process_rx_stamped(&mut worker, &factory);
        let deadline = worker.pool.next_deferred_deadline().unwrap();
        assert!(deadline >= sent + 50_000_000 && deadline <= timing::time_ns() + 50_000_000);
        // Still waiting before its deadline
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(timing::time_ns() < deadline, "the test outran its timeout");
        assert_eq!(worker.stats.latency_breakdown_global().service.sample_count, 0);

        thread::sleep(Duration::from_nanos(deadline.saturating_sub(timing::time_ns())));
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(!worker.pool.has_deferred());
        let breakdown = worker.stats.latency_breakdown_global();
        assert_eq!((breakdown.kernel_split_count, breakdown.service.sample_count), (0, 1));
        let missing = crate::stats::SplitMissCounts {
            tx: 1,
            rx: 0,
            clock_mismatch: 0,
            reversed: 0,
        };
        assert_eq!(breakdown.kernel_split_missing, missing);
        assert_eq!(breakdown.clock, Some(crate::stats::BreakdownClock::UserSpace));
        // Its queue entry went with it: a late stamp gives nothing
        report_tx_stamp(&factory, 1, 1_000);
        worker.process_responses(Duration::ZERO).unwrap();
        assert_eq!(worker.stats.latency_breakdown_global().service.sample_count, 1);
        assert_eq!(global(&worker).total_requests, 1);
    }

    #[test]
    fn the_end_of_the_run_records_every_sample_still_waiting_for_its_tx_stamp() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        // Longer than the drain: the end of the run gives up on the rest
        worker.set_tx_timestamp_timeout(Duration::from_secs(10));
        for id in 0..2 {
            worker.send_requests().unwrap();
            respond_with_rx_stamp(&factory, id, 9_000);
            process_rx_stamped(&mut worker, &factory);
        }
        assert_eq!(sent_requests(&factory), 2);
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 0);
        // Request 0's stamp arrives, request 1's never does
        report_tx_stamp(&factory, 1, 1_000);
        let started = timing::time_ns();
        worker.config.duration = Duration::ZERO;
        worker.run().unwrap();
        assert!(timing::time_ns() - started < 1_000_000_000, "the drain bounds the wait");
        assert!(!worker.pool.has_deferred());
        let breakdown = worker.stats.latency_breakdown_global();
        assert_eq!((breakdown.kernel_split_count, breakdown.service.sample_count), (1, 2));
        assert_eq!(breakdown.kernel_split_missing.tx, 1);
        assert_eq!(breakdown.network_server.unwrap().max, Some(Duration::from_micros(8)));
        // Both arrived in the window
        assert_eq!(global(&worker).total_requests, 2);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.timed_out), (2, 2, 0));
    }

    #[test]
    fn a_waiting_sample_counts_in_the_window_its_response_arrived_in() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.set_tx_timestamp_timeout(Duration::from_millis(5));
        // Request 0's response arrives in the window, its TX stamp after the
        // window; request 1's response arrives during the drain, its TX
        // stamp never
        worker.send_requests().unwrap();
        respond_with_rx_stamp(&factory, 0, 9_000);
        process_rx_stamped(&mut worker, &factory);
        worker.send_requests().unwrap();
        assert_eq!(sent_requests(&factory), 2);
        report_tx_stamp(&factory, 1, 1_000);
        respond_with_rx_stamp(&factory, 1, 9_000);
        worker.config.duration = Duration::ZERO;
        worker.run().unwrap();
        let breakdown = worker.stats.latency_breakdown_global();
        assert_eq!((breakdown.kernel_split_count, breakdown.service.sample_count), (1, 2));
        assert_eq!(breakdown.kernel_split_missing.tx, 1);
        // Only the window's response counts toward throughput, in the
        // window's bucket, with its bytes
        let stats = global(&worker);
        assert_eq!((stats.total_requests, stats.latency_sample_count), (1, 2));
        let points = worker.stats.time_series_global();
        assert_eq!(points.iter().map(|p| p.request_count).sum::<u64>(), 1);
        let entries: Vec<_> = worker
            .stats
            .entries()
            .map(|(key, entry)| (key.time_bucket, entry.rx_bytes))
            .collect();
        assert_eq!(entries, [(0, 8)]);
        assert_eq!(worker.stats.request_counts_global().completed, 2);
    }

    #[test]
    fn a_response_waiting_for_its_tx_stamp_neither_delays_the_next_send_nor_the_feedback() {
        let factory = FakeFactory::default();
        let feedback = Arc::<std::sync::Mutex<Vec<Duration>>>::default();
        let mut worker =
            group_worker(&factory, 1, 1, Box::new(FeedbackPolicy(Arc::clone(&feedback))));
        worker.send_requests().unwrap();
        assert_eq!(sent_requests(&factory), 1);
        respond_with_rx_stamp(&factory, 0, 6_000);
        process_rx_stamped(&mut worker, &factory);
        assert!(worker.pool.has_deferred());
        // The policy has the latency measured so far, and the full pipeline
        // sends its next request at once
        assert_eq!(feedback.lock().unwrap().len(), 1);
        worker.send_requests().unwrap();
        assert_eq!(sent_requests(&factory), 2);
        assert!(worker.pool.has_deferred());
        assert_eq!(worker.stats.latency_breakdown_global().service.sample_count, 0);

        // TX is later than RX. Record the same latency without repeating feedback.
        report_tx_stamp(&factory, 1, 7_000);
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(!worker.pool.has_deferred());
        let breakdown = worker.stats.latency_breakdown_global();
        assert_eq!((breakdown.kernel_split_count, breakdown.service.sample_count), (0, 1));
        assert_eq!(
            breakdown.kernel_split_missing,
            crate::stats::SplitMissCounts { reversed: 1, ..Default::default() }
        );
        let feedback = feedback.lock().unwrap();
        assert_eq!(feedback.len(), 1);
        assert_eq!(global(&worker).max_latency, Some(feedback[0]));
    }

    #[test]
    fn an_error_reading_tx_timestamps_fails_the_run() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        factory.0.lock().unwrap().tx_error = Some(|| {
            xylem_transport::Error::Io(std::io::Error::other(
                "Could not read the TX timestamps of TCP connection 0: recvmsg(MSG_ERRQUEUE): \
                 boom",
            ))
        });
        let error = worker.process_responses(Duration::ZERO).unwrap_err().to_string();
        assert_eq!(
            error,
            "I/O error: Could not read the TX timestamps of TCP connection 0: \
             recvmsg(MSG_ERRQUEUE): boom"
        );
        worker.config.duration = Duration::from_secs(5);
        assert!(worker.run().unwrap_err().to_string().contains("recvmsg(MSG_ERRQUEUE)"));
    }

    #[test]
    fn closed_loop_requests_have_no_send_lag_or_unsent_requests() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 4, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.send_requests().unwrap();
        let responses: Vec<u8> = (0u64..4).flat_map(u64::to_le_bytes).collect();
        factory.0.lock().unwrap().responses.push_back(Ok(responses));
        worker.config.duration = Duration::ZERO;
        worker.run().unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed, counts.late_sends, counts.unsent), (4, 4, 0, 0));
        assert_eq!(worker.stats.send_lag_global(), crate::stats::SendLagSummary::default());
        // Latency is the service latency alone, as before
        assert_eq!(global(&worker).max_latency, Some(Duration::ZERO));
    }

    #[test]
    fn stalled_sender_sends_overdue_requests_and_their_latency_includes_the_lag() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        let mut worker =
            fake_worker(&factory, 1000, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        let start_ns = worker.pool.get_state(0).unwrap().intended_send_time().unwrap();
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 1);

        // The sender stalls for 100 ms at 1000 req/s
        thread::sleep(Duration::from_millis(100));
        while worker.pool.has_ready(timing::time_ns()) {
            worker.send_requests().unwrap();
        }
        let sent = sent_requests(&factory) as u64;
        assert!(sent >= 101, "the overdue requests go out: {sent}");
        assert_eq!(
            worker.pool.get_state(0).unwrap().intended_send_time(),
            Some(start_ns + sent * 1_000_000),
            "each request took its own intended time"
        );
        let lag = worker.stats.send_lag_global();
        assert_eq!(lag.sample_count, sent);
        assert!(lag.max.unwrap() >= Duration::from_millis(99), "{lag:?}");
        let counts = worker.stats.request_counts_global();
        assert!(counts.late_sends >= 90, "{counts:?}");

        // Each latency is its send lag plus the service latency
        let responses: Vec<u8> = (0..sent).flat_map(u64::to_le_bytes).collect();
        factory.0.lock().unwrap().responses.push_back(Ok(responses));
        worker.process_responses(Duration::ZERO).unwrap();
        let stats = global(&worker);
        assert_eq!(stats.total_requests, sent);
        assert!(stats.max_latency.unwrap() >= lag.max.unwrap());
        assert!(stats.mean_latency >= lag.mean.unwrap());
        assert!(stats.mean_latency >= Duration::from_millis(40), "{:?}", stats.mean_latency);
    }

    #[test]
    fn intended_sends_that_never_went_out_count_as_unsent() {
        let factory = FakeFactory::default();
        let mut worker =
            fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        let start_ns = worker.pool.get_state(0).unwrap().intended_send_time().unwrap();
        // The only request never gets a response, so the pipeline stays full
        worker.send_requests().unwrap();
        let end_ns = start_ns + 50_000_000;
        worker.record_unsent(end_ns);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent, counts.unsent_capped), (1, 49, false));
        assert_eq!(counts.write_blocked_unsent, 0);
        assert_eq!(worker.stats.request_counts(0).unsent, 49);
    }

    #[test]
    fn ordinary_pipelines_count_only_blocked_writes_still_queued_at_cutoff() {
        let _clock = timing::test_clock::TestClock::start();
        // Four arrivals. The first completes, possibly after a blocked write.
        // The others are either queued behind a blocked write or still on the schedule.
        for (recovered, queued, depth, cap_blocked) in [
            (true, 0, 4, 0),
            (true, 1, 4, 0),
            (false, 1, 4, 0),
            (false, 3, 4, 0),
            (false, 1, 1, 2),
        ] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().accept_limit = recovered.then_some(0);
            let mut worker =
                fake_worker(&factory, depth, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            assert_eq!(worker.send_requests().unwrap(), 1);
            if recovered {
                let mut io = factory.0.lock().unwrap();
                (io.accept_limit, io.writable) = (None, true);
                drop(io);
                worker.process_responses(Duration::ZERO).unwrap();
            }
            reply_to_last(&factory.0, 0);
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(worker.write_blocked_sends(), u64::from(recovered));

            factory.0.lock().unwrap().accept_limit = Some(0);
            for i in 1..=queued {
                timing::busy_wait_until(start + i * 1_000_000);
                assert_eq!(worker.send_requests().unwrap(), 1);
            }
            let end = start + 4_000_000;
            timing::busy_wait_until(end);
            assert_eq!(worker.pool.get_state(0).unwrap().is_write_blocked(), queued > 0);
            worker.record_unsent(end);
            let counts = worker.stats.request_counts_global();
            assert_eq!((counts.sent, counts.completed, counts.unsent), (1, 1, 3));
            assert!(!counts.unsent_capped);
            assert_eq!(counts.write_blocked_unsent, queued);
            assert_eq!(worker.write_blocked_sends(), u64::from(recovered) + queued);
            assert_eq!(worker.cap_blocked_sends(), cap_blocked);
        }
    }

    #[test]
    fn a_blocked_final_request_holds_back_the_schedule_until_reconnect() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().user_stream = true;
        let mut worker =
            fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        worker.set_max_requests_per_connection(0, Some(1));
        let start = timing::time_ns();
        worker.anchor_schedules(start);
        for i in 0..997 {
            timing::busy_wait_until(start + i * 1_000_000);
            assert_eq!(worker.send_requests().unwrap(), 1);
            reply_to_last(&factory.0, 0);
            worker.process_responses(Duration::ZERO).unwrap();
        }
        factory.0.lock().unwrap().accept_limit = Some(0);
        timing::busy_wait_until(start + 997_000_000);
        assert_eq!(worker.send_requests().unwrap(), 1);
        assert_eq!(factory.0.lock().unwrap().reconnect_started.len(), 997);
        let state = worker.pool.get_state(0).unwrap();
        assert!(state.is_write_blocked() && !state.can_send() && !state.is_on_heap());
        assert_eq!(state.pending_count(), 1);

        // The arrivals at 998 and 999 ms cannot initiate their reconnect.
        let end = start + 1_000_000_000;
        timing::busy_wait_until(end);
        assert_eq!(worker.send_requests_before(end, end).unwrap(), 0);
        worker.record_unsent(end);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed), (997, 997));
        assert_eq!(worker.stats.window_requests(), 997);
        assert_eq!((counts.unsent, counts.write_blocked_unsent), (3, 3));
        assert!(!counts.unsent_capped);
        assert_eq!((worker.write_blocked_sends(), worker.cap_blocked_sends()), (1, 0));
    }

    #[test]
    fn the_final_request_must_still_be_a_blocked_measurement_write() {
        let _clock = timing::test_clock::TestClock::start();
        for (warmup, recover, protocol_limit, delay_ms, expected) in [
            (true, false, None, 0, 0),
            (false, true, None, 0, 0),
            (false, false, Some(1), 0, 1),
            (false, false, None, 0, 3),
            (false, false, None, 1, 2),
            (false, false, None, 3, 1),
        ] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().accept_limit = Some(0);
            let mut worker =
                fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
            worker.set_max_requests_per_connection(0, Some(1));
            let protocol = worker.protocols.get_mut(&0).unwrap();
            protocol.warmup = u64::from(warmup);
            protocol.limit = protocol_limit;
            let start = timing::time_ns();
            let end = start + 3_000_000;
            worker.anchor_schedules(start);
            // A send pass can start late, even after the window closed.
            timing::test_clock::advance(Duration::from_millis(delay_ms));
            assert_eq!(worker.send_requests_before(start, end).unwrap(), 1);
            if recover {
                let mut io = factory.0.lock().unwrap();
                (io.accept_limit, io.writable) = (None, true);
                drop(io);
                worker.process_responses(Duration::ZERO).unwrap();
            }
            let state = worker.pool.get_state(0).unwrap();
            assert!(!state.can_send() && !state.is_on_heap());
            assert_eq!(state.is_write_blocked(), !recover);
            timing::busy_wait_until(end);
            worker.record_unsent(end);
            let counts = worker.stats.request_counts_global();
            let queued = u64::from(!recover && !warmup);
            assert_eq!((counts.unsent, counts.write_blocked_unsent), (2 + queued, expected));
            assert_eq!(worker.write_blocked_sends(), u64::from(!warmup));
            assert_eq!(worker.cap_blocked_sends(), 0);
        }
    }

    #[test]
    fn a_blocked_queue_only_holds_back_arrivals_due_after_the_final_pick() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().accept_limit = Some(0);
        let mut worker =
            fake_worker(&factory, 3, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        worker.set_max_requests_per_connection(0, Some(2));
        let start = timing::time_ns();
        worker.anchor_schedules(start);
        assert_eq!(worker.send_requests().unwrap(), 1);
        let state = worker.pool.get_state(0).unwrap();
        assert!(state.is_write_blocked() && state.is_on_heap());

        // The client stalls while the connection still has room for the
        // 1 ms arrival. By the time it queues it, 2 ms is already overdue.
        timing::busy_wait_until(start + 2_500_000);
        assert_eq!(worker.send_requests().unwrap(), 1);
        let state = worker.pool.get_state(0).unwrap();
        assert!(state.is_write_blocked() && !state.is_on_heap());
        assert_eq!(state.pending_count(), 2);
        timing::busy_wait_until(start + 5_000_000);
        worker.record_unsent(start + 5_000_000);
        let counts = worker.stats.request_counts_global();
        // Both queued requests and the 3 and 4 ms arrivals, out of five.
        assert_eq!((counts.sent, counts.unsent, counts.write_blocked_unsent), (0, 5, 4));
        assert_eq!((worker.write_blocked_sends(), worker.cap_blocked_sends()), (2, 0));
    }

    #[test]
    fn dispatched_arrivals_require_every_connection_of_their_dispatcher_to_be_blocked() {
        use crate::scheduler::{FixedRatePolicy, GroupDispatchScheduler};
        let _clock = timing::test_clock::TestClock::start();
        // Two dispatchers of the same group, two connections each. Only
        // the first connection of the first dispatcher gets its write out.
        // After one round both have an idle connection. After two, only
        // the second dispatcher is entirely blocked on writes.
        // If the second pick runs late, only arrivals due after both
        // members blocked count. The first member alone cannot hold them up.
        for (second_ms, writes, blocked) in
            [(None, 1, 1), (Some(1), 3, 5), (Some(2), 3, 4), (Some(3), 3, 3)]
        {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().capacity = Some(8);
            let scheduler =
                || Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(1000.0))));
            let mut worker = Worker::new_multi_group(
                &factory,
                HashMap::from([(0, FakeProtocol::default())]),
                TupleStatsCollector::default(),
                WorkerConfig {
                    target: "127.0.0.1:1".parse().unwrap(),
                    duration: Duration::from_millis(4),
                    conn_count: 4,
                    max_pending_per_conn: 2,
                    drain_timeout: FAKE_DRAIN_TIMEOUT,
                },
                vec![(0, 2, 2, scheduler()), (0, 2, 2, scheduler())],
            )
            .unwrap();
            worker.set_max_requests_per_connection(0, Some(1));
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            assert_eq!(worker.send_requests().unwrap(), 2);
            if let Some(ms) = second_ms {
                timing::busy_wait_until(start + ms * 1_000_000);
                assert_eq!(worker.send_requests().unwrap(), 2);
            }
            let ready = worker
                .pool
                .connection_ids()
                .iter()
                .filter(|&&id| worker.pool.get_state(id).unwrap().is_on_heap())
                .count();
            assert_eq!(ready, if second_ms.is_some() { 0 } else { 2 });
            let end = start + 4_000_000;
            timing::busy_wait_until(end);
            worker.record_unsent(end);
            let counts = worker.stats.request_counts_global();
            assert_eq!((counts.sent, counts.unsent, counts.write_blocked_unsent), (1, 7, blocked));
            assert_eq!((worker.write_blocked_sends(), worker.cap_blocked_sends()), (writes, 0));
        }
    }

    #[test]
    fn write_blocked_unsent_stays_with_its_group_on_a_shared_worker() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        // Each write takes group 0's whole request but only half of group 1's.
        factory.0.lock().unwrap().accept_limit = Some(8);
        let padded = FakeProtocol { padding: 8, ..Default::default() };
        let mut worker = Worker::new_multi_group(
            &factory,
            HashMap::from([(0, FakeProtocol::default()), (1, padded)]),
            TupleStatsCollector::default(),
            WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_millis(3),
                conn_count: 2,
                max_pending_per_conn: 4,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            },
            vec![
                (1, 1, 4, Box::new(UniformPolicyScheduler::fixed_rate(250.0))),
                (0, 1, 4, Box::new(UniformPolicyScheduler::fixed_rate(1000.0))),
            ],
        )
        .unwrap();
        let start = timing::time_ns();
        worker.anchor_schedules(start);
        assert_eq!(worker.send_requests().unwrap(), 2);

        // Skip the next two arrivals of group 0. Group 1 is next due at 4 ms.
        let end = start + 3_000_000;
        timing::busy_wait_until(end);
        worker.record_unsent(end);
        let scheduled = worker.stats.request_counts(0);
        let blocked = worker.stats.request_counts(1);
        let total = worker.stats.request_counts_global();
        assert_eq!((scheduled.sent, scheduled.unsent, scheduled.write_blocked_unsent), (1, 2, 0));
        assert_eq!((blocked.sent, blocked.unsent, blocked.write_blocked_unsent), (0, 1, 1));
        assert_eq!((total.sent, total.unsent, total.write_blocked_unsent), (1, 3, 1));
        assert_eq!(worker.write_blocked_sends(), 1);
    }

    #[test]
    fn write_blocked_unsent_excludes_queued_warmup_requests() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().accept_limit = Some(0);
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.protocols.get_mut(&0).unwrap().warmup = 1;
        worker.config.drain_timeout = Duration::ZERO;
        assert_eq!(worker.send_requests().unwrap(), 2);
        worker.drain_responses().unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.unsent, counts.write_blocked_unsent), (1, 1));
        assert_eq!(worker.write_blocked_sends(), 1);
    }

    /// Run `worker` at 1000 arrivals/s for 50 ms against a peer that reads 84
    /// bytes, 10.5 requests, and then nothing: each of the 50 arrivals of the
    /// window counts once, as sent or unsent
    fn assert_requests_behind_a_full_socket_count_as_unsent(
        factory: &FakeFactory,
        mut worker: Worker<FakeGroup, FakeProtocol>,
    ) {
        factory.0.lock().unwrap().capacity = Some(84);
        worker.config.duration = Duration::from_millis(50);
        worker.run_at(timing::time_ns() + 5_000_000).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent, counts.unsent_capped), (10, 40, false));
        // The sent ones got no reply; the rest never went out, even partly
        assert_eq!((counts.completed, counts.timed_out, counts.failed), (0, 10, 0));
    }

    #[test]
    fn requests_queued_behind_a_full_socket_at_the_end_count_as_unsent() {
        let factory = FakeFactory::default();
        let worker =
            fake_worker(&factory, 1000, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        assert_requests_behind_a_full_socket_count_as_unsent(&factory, worker);
    }

    #[test]
    fn group_arrivals_queued_behind_a_full_socket_at_the_end_count_as_unsent() {
        use crate::scheduler::FixedRatePolicy;
        let factory = FakeFactory::default();
        let worker = group_worker(&factory, 1, 1000, Box::new(FixedRatePolicy::new(1000.0)));
        assert_requests_behind_a_full_socket_count_as_unsent(&factory, worker);
    }

    /// Send at 1000 arrivals/s with the clock 2 ms past the end of a 3 ms
    /// window, as when the run loop's end check runs just before the end and
    /// its send phase after it: the arrivals intended at and after the end,
    /// the first exactly at it, are not the window's, so they neither go out
    /// nor count as unsent
    fn assert_arrivals_from_the_end_on_are_not_sent(mut worker: Worker<FakeGroup, FakeProtocol>) {
        let start_ns = timing::time_ns() + 1_000_000;
        let end_ns = start_ns + 3_000_000;
        worker.anchor_schedules(start_ns);
        timing::busy_wait_until(end_ns + 2_000_000);
        assert_eq!(worker.send_requests_before(start_ns, end_ns).unwrap(), 3);
        worker.record_unsent(end_ns);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent), (3, 0));
    }

    #[test]
    fn arrivals_from_the_end_of_the_window_on_are_not_sent() {
        let factory = FakeFactory::default();
        let worker =
            fake_worker(&factory, 1000, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        assert_arrivals_from_the_end_on_are_not_sent(worker);
    }

    #[test]
    fn group_arrivals_from_the_end_of_the_window_on_are_not_sent() {
        use crate::scheduler::FixedRatePolicy;
        let factory = FakeFactory::default();
        let worker = group_worker(&factory, 1, 1000, Box::new(FixedRatePolicy::new(1000.0)));
        assert_arrivals_from_the_end_on_are_not_sent(worker);
    }

    fn assert_late_anchor(mut w: Worker<FakeGroup, FakeProtocol>, start: u64, first: u64, n: u64) {
        w.anchor_schedules(start);
        assert_eq!(w.pool.peek_next_ready_time(), Some(first));
        let end = start + 20_000_000;
        while w.send_requests_before(timing::time_ns(), end).unwrap() > 0 {}
        w.record_unsent(end);
        let c = w.stats.request_counts_global();
        assert!(c.sent > 0 && c.sent + c.unsent == n, "{c:?}");
    }

    #[test]
    fn late_anchor_fixed_rate_counts_all_arrivals() {
        let _clock = timing::test_clock::TestClock::start();
        let start = timing::time_ns();
        timing::test_clock::advance(Duration::from_millis(12));
        let f = FakeFactory::default();
        let s = UniformPolicyScheduler::fixed_rate(1000.0);
        assert_late_anchor(fake_worker(&f, 1000, Box::new(s)), start, start, 20);
    }

    #[test]
    fn late_anchor_group_dispatch_counts_all_arrivals() {
        let _clock = timing::test_clock::TestClock::start();
        let start = timing::time_ns();
        timing::test_clock::advance(Duration::from_millis(12));
        let f = FakeFactory::default();
        let p = Box::new(crate::scheduler::FixedRatePolicy::new(1000.0));
        assert_late_anchor(group_worker(&f, 1, 1000, p), start, start, 20);
    }

    #[test]
    fn late_anchor_poisson_matches_on_time_start() {
        let _clock = timing::test_clock::TestClock::start();
        let start = timing::time_ns() + 1_000_000;
        let make = |f| {
            let s = UniformPolicyScheduler::new(|| {
                Box::new(crate::scheduler::PoissonPolicy::with_seed(1000.0, Some(7)).unwrap())
            });
            fake_worker(f, 1000, Box::new(s))
        };
        let (f0, f1) = (FakeFactory::default(), FakeFactory::default());
        let mut on_time = make(&f0);
        on_time.anchor_schedules(start);
        let first = on_time.pool.peek_next_ready_time().unwrap();
        on_time.record_unsent(start + 20_000_000);
        let total = on_time.stats.request_counts_global().unsent;
        timing::test_clock::advance(Duration::from_millis(13));
        assert_late_anchor(make(&f1), start, first, total);
    }

    #[test]
    fn only_the_first_of_two_late_sends_avoids_a_blocked_write() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        factory.0.lock().unwrap().accept_limit = Some(8);
        let mut worker =
            fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        let start = worker.pool.get_state(0).unwrap().intended_send_time().unwrap();
        timing::busy_wait_until(start + 1_500_000);
        worker.send_requests().unwrap();
        assert_eq!(worker.stats.request_counts(0).unblocked_late_sends, 1);
        factory.0.lock().unwrap().writable = true;
        worker.write_queued(0, 0).unwrap();
        worker.record_sent();
        let counts = worker.stats.request_counts(0);
        assert_eq!((counts.late_sends, counts.unblocked_late_sends), (2, 1));
        assert_eq!(worker.write_blocked_sends(), 1);
    }

    #[test]
    fn a_request_unsent_at_the_end_that_goes_out_later_is_not_measured() {
        let factory = FakeFactory::default();
        let mut worker =
            fake_worker(&factory, 1000, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        let io = factory.0.clone();
        io.lock().unwrap().capacity = Some(4);
        worker.verification_baseline.insert(0, 0);
        let start_ns = worker.pool.get_state(0).unwrap().intended_send_time().unwrap();
        // As the run loop does: the arrival at the end isn't the window's, however
        // late this runs
        worker.send_requests_before(timing::time_ns(), start_ns + 1).unwrap();
        assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
        worker.record_unsent(start_ns + 1);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent), (0, 1));

        // Its rest goes out in the drain, and its reply arrives: neither counts
        {
            let mut io = io.lock().unwrap();
            io.capacity = None;
            io.writable = true;
            io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        }
        worker.drain_responses().unwrap();
        assert_eq!(sent_requests(&factory), 1);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent, counts.completed, counts.timed_out), (0, 1, 0, 0));
        assert_eq!((counts.write_blocked_unsent, worker.write_blocked_sends()), (1, 1));
        assert_eq!(worker.verification_coverage(0, 1), Some(0));
    }

    #[test]
    fn requests_queued_on_a_failed_connection_count_as_unsent() {
        let factory = FakeFactory::default();
        let mut worker =
            fake_worker(&factory, 1000, Box::new(UniformPolicyScheduler::fixed_rate(100.0)));
        factory.0.lock().unwrap().capacity = Some(12);
        let start_ns = worker.pool.get_state(0).unwrap().intended_send_time().unwrap();
        timing::busy_wait_until(start_ns + 10_000_000);
        // The arrivals at 0 and 10 ms, however late this runs: the one at 20
        // ms may be due by now too
        worker.send_requests_before(timing::time_ns(), start_ns + 20_000_000).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!(counts.sent, 1);

        factory.0.lock().unwrap().responses.push_back(Err(peer_closed()));
        worker.process_responses(Duration::ZERO).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.failed, counts.unsent), (1, 1, 1));
        // The failed connection's schedule counts on from after them
        worker.record_unsent(start_ns + 20_000_001);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.unsent, counts.write_blocked_unsent), (2, 1));
        assert_eq!(worker.write_blocked_sends(), 0);
    }

    /// A worker whose `connections` connections share the arrivals of `policy`
    fn group_worker(
        factory: &FakeFactory,
        connections: usize,
        max_pending: usize,
        policy: Box<dyn crate::scheduler::Policy>,
    ) -> Worker<FakeGroup, FakeProtocol> {
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        Worker::new(
            factory,
            FakeProtocol::default(),
            stats,
            WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_millis(100),
                conn_count: connections,
                max_pending_per_conn: max_pending,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            },
            Box::new(crate::scheduler::GroupDispatchScheduler::new(policy)),
        )
        .unwrap()
    }

    #[test]
    fn group_dispatch_sends_arrivals_on_idle_connections_and_counts_waits_as_late() {
        use crate::scheduler::FixedRatePolicy;
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        // Two connections, one request in flight each, one arrival per ms
        let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
        let ms = 1_000_000;
        let start = timing::time_ns() + 2 * ms;
        worker.anchor_schedules(start);
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 0, "nothing before the start");
        assert_eq!(worker.pool.peek_next_ready_time(), Some(start));

        // The first two arrivals go out on the two idle connections
        timing::busy_wait_until(start);
        worker.send_requests().unwrap();
        timing::busy_wait_until(start + ms);
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 2);
        let pending =
            |worker: &Worker<_, _>, id| worker.pool.get_state(id).unwrap().pending_count();
        assert_eq!((pending(&worker, 0), pending(&worker, 1)), (1, 1));

        // No connection is idle: the arrivals at 2 and 3 ms wait, and with
        // nothing to send there is no send wakeup
        timing::busy_wait_until(start + 3 * ms + ms / 2);
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 2);
        assert!(!worker.pool.has_ready(timing::time_ns()));
        assert_eq!(worker.pool.peek_next_ready_time(), None);

        // Connection 0 frees up: the arrival intended at 2 ms goes out on it
        // at once, late, and connection 0 is busy again
        let factory_io = std::sync::Arc::clone(&factory.0);
        {
            let mut io = factory_io.lock().unwrap();
            io.response_connection_id = 0;
            io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 3);
        assert_eq!((pending(&worker, 0), pending(&worker, 1)), (1, 1));
        let counts = worker.stats.request_counts_global();
        assert_eq!(counts.sent, 3);
        assert!(counts.late_sends >= 1, "{counts:?}");
        let lag = worker.stats.send_lag_global();
        assert!(lag.max.unwrap() >= Duration::from_micros(1_500), "{lag:?}");

        // Its latency runs from its intended time, so it includes the wait
        {
            let mut io = factory_io.lock().unwrap();
            io.responses.push_back(Ok(2u64.to_le_bytes().to_vec()));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(global(&worker).max_latency.unwrap() >= lag.max.unwrap());

        // The arrivals at 3, 4 and 5 ms never went out
        worker.record_unsent(start + 5 * ms + 1);
        assert_eq!(worker.stats.request_counts_global().unsent, 3);
    }

    #[test]
    fn group_dispatch_starts_once_a_connection_is_set_up() {
        use crate::scheduler::FixedRatePolicy;
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
        let protocol = worker.protocols.get_mut(&0).unwrap();
        protocol.setup = 2;
        protocol.report_setup = true;
        let start = timing::time_ns();
        worker.anchor_schedules(start);

        // Each connection sends its setup request at once, off the arrivals
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 2);
        thread::sleep(Duration::from_millis(5));
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 2, "setup is pending");

        // Connection 1 fails in setup; the setup reply makes connection 0
        // idle, and the arrivals start then: setup is neither late nor unsent
        worker.pool.close(1).unwrap();
        let reply_ns = timing::time_ns();
        {
            let mut io = factory.0.lock().unwrap();
            io.response_connection_id = 0;
            io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        worker.record_unsent(reply_ns);
        assert_eq!(worker.stats.request_counts_global().unsent, 0);
        let deadline = timing::time_ns() + 50_000_000;
        while factory.0.lock().unwrap().sent.len() < 3 && timing::time_ns() < deadline {
            worker.send_requests().unwrap();
        }
        assert_eq!(factory.0.lock().unwrap().sent.len(), 3);
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 1);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent), (1, 0));
    }

    /// Records the latencies a policy is told about; sends without a schedule
    struct FeedbackPolicy(Arc<std::sync::Mutex<Vec<Duration>>>);

    impl crate::scheduler::Policy for FeedbackPolicy {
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
    fn group_dispatch_feeds_responses_back_to_the_arrival_policy() {
        let factory = FakeFactory::default();
        let feedback = Arc::<std::sync::Mutex<Vec<Duration>>>::default();
        let mut worker =
            group_worker(&factory, 3, 1, Box::new(FeedbackPolicy(Arc::clone(&feedback))));
        worker.protocols.get_mut(&0).unwrap().errors.insert(1, "ERR");
        // Connection 1 closes while idle and leaves the idle list. Without a
        // schedule, every other idle connection sends at once.
        worker.pool.close(1).unwrap();
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 2);
        for (connection_id, id) in [(0, 0u64), (2, 1)] {
            let mut io = factory.0.lock().unwrap();
            io.response_connection_id = connection_id;
            io.responses.push_back(Ok(id.to_le_bytes().to_vec()));
            drop(io);
            worker.process_responses(Duration::ZERO).unwrap();
        }
        // The error reply to request 1 gives no feedback
        assert_eq!(feedback.lock().unwrap().len(), 1);
    }

    #[test]
    fn adaptive_policy_receives_measurement_feedback_through_worker() {
        for warmup in [true, false] {
            let factory = FakeFactory::default();
            let mut worker = fake_worker(
                &factory,
                100,
                Box::new(UniformPolicyScheduler::adaptive(
                    100.0,
                    Duration::from_millis(1),
                    1.0,
                    1000.0,
                )),
            );
            // Remove the initial heap entry so response processing can reschedule.
            assert_eq!(worker.pool.pick_connection(), Some(0));
            let state = worker.pool.get_state_mut(0).unwrap();
            let start = state.intended_send_time().unwrap();
            state.on_request_sent(timing::time_ns());
            let mut responses = Vec::new();
            for id in 0u64..100 {
                worker.pool.send(0, &id.to_le_bytes(), id, warmup).unwrap();
                responses.extend(id.to_le_bytes());
            }
            factory.0.lock().unwrap().responses.push_back(Ok(responses));
            worker.process_responses(Duration::ZERO).unwrap();
            // Inspect the actual deadline scheduled by response processing; do not
            // call the adaptive policy directly to apply or simulate feedback.
            let next = worker.pool.peek_next_ready_time().unwrap();
            if warmup {
                assert_eq!(next - start, 10_000_000, "warmup must not change the adaptive rate");
                assert_eq!(global(&worker).total_requests, 0);
            } else {
                assert_eq!(
                    next - start,
                    9_090_909,
                    "100 zero-latency responses increase rate to 110/s"
                );
                assert_eq!(global(&worker).total_requests, 100);
            }
        }
    }

    #[test]
    fn tx_queue_maintenance_runs_at_most_once_per_second() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.next_tx_cleanup_ns = 100;
        worker.maintain_tx_queues(99);
        assert_eq!(worker.next_tx_cleanup_ns, 100);
        worker.maintain_tx_queues(100);
        assert_eq!(worker.next_tx_cleanup_ns, 1_000_000_100);
        worker.maintain_tx_queues(101);
        assert_eq!(worker.next_tx_cleanup_ns, 1_000_000_100);
        worker.maintain_tx_queues(1_000_000_100);
        assert_eq!(worker.next_tx_cleanup_ns, 2_000_000_100);
    }

    #[test]
    fn timed_out_request_frees_the_pipeline_and_its_late_response_counts() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().datagram = true;
        factory.0.lock().unwrap().live_timestamps = true;
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.set_request_timeout(0, Some(Duration::from_millis(20)));
        worker.enable_backlog_sampling(worker.stats.bucket_duration());
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 1);
        // The full pipeline waits for the request's deadline, not the end
        let now = timing::time_ns();
        let wait = worker.poll_timeout(now, now + 10_000_000_000);
        assert!(wait <= Duration::from_millis(20), "{wait:?}");
        thread::sleep(Duration::from_millis(25));
        worker.expire_requests(timing::time_ns()).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.timed_out, counts.completed), (1, 1, 0));

        // The freed slot sends the next request at once
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 2);
        // Request 0's late response is dropped and counted; request 1 completes
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(1u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.completed, counts.timed_out, counts.late_responses), (1, 1, 1));
        assert_eq!(worker.stats.sample_backlog(0), 1);
        assert_eq!(global(&worker).latency_sample_count, 1, "the late response has no latency");
        // Every received datagram counts toward the received bytes
        assert_eq!(
            worker
                .stats
                .entries()
                .map(|(_, entry)| entry)
                .map(|entry| entry.rx_bytes)
                .sum::<u64>(),
            16
        );
    }

    #[test]
    fn open_loop_keeps_sending_through_losses_with_a_request_timeout() {
        const SENDS: u64 = 10;
        const TIMEOUT: Duration = Duration::from_millis(5);
        let lossy_worker = |factory: &FakeFactory| {
            factory.0.lock().unwrap().datagram = true;
            factory.0.lock().unwrap().live_timestamps = true;
            let scheduler = Box::new(UniformPolicyScheduler::fixed_rate(1000.0));
            let mut worker = fake_worker(factory, 1, scheduler);
            worker.set_request_timeout(0, Some(TIMEOUT));
            // Far longer than the test takes on a machine with a free CPU
            worker.config.duration = Duration::from_secs(10);
            worker.config.drain_timeout = Duration::from_secs(10);
            worker
        };

        // Nothing is ever answered; each timeout frees the single slot
        let factory = FakeFactory::default();
        let mut worker = lossy_worker(&factory);
        worker.protocols.get_mut(&0).unwrap().quota = Some(SENDS);
        let start = timing::time_ns();
        worker.run_at(start).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.timed_out), (SENDS, SENDS), "{counts:?}");
        assert_eq!((counts.completed, counts.failed), (0, 0), "{counts:?}");
        // With zero warmup the stats window starts at the shared epoch.
        // The load loop spans all ten timeouts and ends at the quota.
        let opened_ns = worker.window_opened_ns.unwrap();
        let closed_ns = worker.window_closed_ns.unwrap();
        assert_eq!(worker.stats.measurement_window_ns(), Some((start, closed_ns)));
        assert!(opened_ns >= start);
        let elapsed = Duration::from_nanos(closed_ns - opened_ns);
        assert!(elapsed >= TIMEOUT * SENDS as u32, "{elapsed:?}");
        let longest_wait = factory.0.lock().unwrap().timeouts.iter().copied().max().unwrap();
        assert!(longest_wait <= TIMEOUT, "{longest_wait:?}");
        // At least 5 arrivals came due for each one sent
        assert!(counts.unsent >= 3 * SENDS, "{counts:?}");
        assert!(counts.late_sends > 0, "the blocked schedule shows as send lag");
        assert_eq!(global(&worker).latency_sample_count, 0);

        // One still pending when the window ends times out during the drain
        let factory = FakeFactory::default();
        let mut worker = lossy_worker(&factory);
        worker.send_requests().unwrap();
        worker.drain_responses().unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.timed_out), (1, 1), "{counts:?}");
        assert!(!worker.has_pending());
    }

    #[test]
    fn a_late_warmup_reply_cannot_cover_a_measured_request() {
        for datagram in [true, false] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().datagram = datagram;
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
            worker.protocols.get_mut(&0).unwrap().verified = Some(0);
            worker.set_request_timeout(0, Some(Duration::from_millis(10)));
            worker.in_warmup = true;
            worker.send_requests().unwrap();
            let deadline = worker.pool.next_request_deadline().unwrap();
            assert!(worker.expire_requests(deadline).unwrap());

            // Request 0's reply arrives while measured request 1 is pending.
            worker.in_warmup = false;
            worker.verification_baseline.insert(0, 0);
            worker.pool.snapshot_window_start();
            worker.send_requests().unwrap();
            factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            worker.process_responses(Duration::ZERO).unwrap();
            let warmup_verified = worker.verification_reports()[0].1.verified;
            assert_eq!(warmup_verified, 1);

            // Request 1 completes in the drain.
            reply_to_last(&factory.0, 0);
            worker.drain_responses().unwrap();
            let counts = worker.stats.request_counts(0);
            assert_eq!((counts.sent, counts.completed, counts.errors), (1, 1, 0));
            assert_eq!((counts.timed_out, counts.late_responses), (0, 0));
            let verified = worker.verification_reports()[0].1.verified;
            assert_eq!(verified, 2);
            assert_eq!(worker.verification_coverage(0, verified), Some(1), "datagram={datagram}");
            // If the verifier skipped request 1, no measured reply was checked.
            assert_eq!(
                worker.verification_coverage(0, warmup_verified),
                Some(0),
                "datagram={datagram}"
            );
        }
    }

    #[test]
    fn warmup_timeouts_are_not_counted() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().datagram = true;
        factory.0.lock().unwrap().live_timestamps = true;
        let mut worker = fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.protocols.get_mut(&0).unwrap().warmup = 2;
        worker.verification_baseline.insert(0, 0);
        worker.set_request_timeout(0, Some(Duration::from_millis(1)));
        worker.send_requests().unwrap();
        thread::sleep(Duration::from_millis(5));
        worker.expire_requests(timing::time_ns()).unwrap();
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.timed_out, counts.late_responses), (0, 0, 0));
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 0);
        // A datagram verifier sees the reply before the pool drops it.
        worker.drain_responses().unwrap();
        assert_eq!(worker.verification_coverage(0, 1), Some(0));
    }

    fn udp_worker<P: Protocol>(
        target: SocketAddr,
        protocol: P,
        max_pending: usize,
        duration: Duration,
    ) -> Worker<xylem_transport::UdpConnectionGroup, P> {
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 100_000, rate: 1.0 });
        let config = WorkerConfig {
            target,
            duration,
            conn_count: 2,
            max_pending_per_conn: max_pending,
            drain_timeout: Duration::from_millis(200),
        };
        let factory = xylem_transport::UdpTransportFactory::default();
        let mut worker = Worker::with_closed_loop(&factory, protocol, stats, config).unwrap();
        worker.set_request_timeout(0, Some(Duration::from_millis(20)));
        worker
    }

    #[test]
    fn udp_echo_over_loopback_survives_lost_datagrams() {
        // Echoes requests, but drops every fifth one
        let server = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        server.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        thread::spawn(move || {
            let mut buf = [0u8; 64];
            let mut count = 0u64;
            while let Ok((len, peer)) = server.recv_from(&mut buf) {
                count += 1;
                if !count.is_multiple_of(5) {
                    let _ = server.send_to(&buf[..len], peer);
                }
            }
        });

        let protocol = xylem_protocols::xylem_echo::XylemEchoProtocol::new(0);
        let mut worker = udp_worker(addr, protocol, 4, Duration::from_millis(300));
        assert!(worker.pool.is_datagram());
        worker.run().unwrap();
        let counts = worker.stats.request_counts_global();
        // Losses time out instead of stalling the closed loop
        assert!(counts.completed > 100, "{counts:?}");
        assert!(counts.timed_out > 0, "{counts:?}");
        assert_eq!(counts.sent, counts.completed + counts.timed_out, "{counts:?}");
        assert_eq!(counts.failed, 0);
        assert_eq!(
            worker.stats.aggregate_global(Duration::from_secs(1)).latency_sample_count,
            counts.completed
        );
    }

    #[test]
    fn udp_memcached_over_loopback_reassembles_reordered_duplicated_responses() {
        use xylem_protocols::memcached::{MemcachedAsciiProtocol, MemcachedOp};
        use xylem_protocols::workload::KeyGeneration;
        // Answers each GET with a 4000-byte value in three datagrams, sent
        // last first, with the middle one duplicated
        let server = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        server.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        thread::spawn(move || {
            let mut buf = [0u8; 2048];
            while let Ok((len, peer)) = server.recv_from(&mut buf) {
                let request = &buf[..len];
                assert_eq!(&request[2..8], &[0, 0, 0, 1, 0, 0], "single-datagram request");
                let key = std::str::from_utf8(&request[12..len - 2]).unwrap();
                let value = vec![b'v'; 4000];
                let mut body = format!("VALUE {key} 0 {}\r\n", value.len()).into_bytes();
                body.extend_from_slice(&value);
                body.extend_from_slice(b"\r\nEND\r\n");
                let chunks: Vec<_> = body.chunks(1400).collect();
                for number in [2usize, 1, 1, 0] {
                    let mut datagram = request[..2].to_vec();
                    datagram.extend_from_slice(&(number as u16).to_be_bytes());
                    datagram.extend_from_slice(&(chunks.len() as u16).to_be_bytes());
                    datagram.extend_from_slice(&[0, 0]);
                    datagram.extend_from_slice(chunks[number]);
                    let _ = server.send_to(&datagram, peer);
                }
            }
        });

        let protocol = MemcachedAsciiProtocol::with_workload(
            MemcachedOp::Get,
            KeyGeneration::sequential(0),
            8,
        )
        .with_udp_framing();
        let mut worker = udp_worker(addr, protocol, 2, Duration::from_millis(200));
        // No response is late only because the server's thread got no CPU
        worker.set_request_timeout(0, Some(Duration::from_secs(10)));
        worker.run().unwrap();
        let counts = worker.stats.request_counts_global();
        assert!(counts.completed > 20, "{counts:?}");
        assert_eq!(counts.sent, counts.completed + counts.timed_out, "{counts:?}");
        assert_eq!((counts.failed, counts.late_responses), (0, 0), "{counts:?}");
        // Each response's bytes are its datagrams, duplicates included
        let rx: u64 =
            worker.stats.entries().map(|(_, entry)| entry).map(|entry| entry.rx_bytes).sum();
        assert!(rx >= counts.completed * 4000, "{rx}");
    }

    #[test]
    fn test_pipelined_worker_basic() {
        // Start echo server
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut buf = vec![0u8; 4096];

            loop {
                let n = match socket.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(_) => break,
                };

                if socket.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
        });

        thread::sleep(Duration::from_millis(50));

        // Create pipelined worker
        let protocol = xylem_protocols::xylem_echo::XylemEchoProtocol::new(0);
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 100000, rate: 1.0 });
        let config = WorkerConfig {
            target: addr,
            duration: Duration::from_millis(100),
            conn_count: 1,
            max_pending_per_conn: 1,
            drain_timeout: DEFAULT_DRAIN_TIMEOUT,
        };

        let factory = TcpTransportFactory::default();
        let mut worker = Worker::with_closed_loop(&factory, protocol, stats, config).unwrap();

        let result = worker.run();
        assert!(result.is_ok(), "Worker should complete: {:?}", result.err());

        let stats = worker.stats();
        assert!(
            stats.aggregate_global(Duration::from_millis(100)).total_requests > 0,
            "Should have sent requests"
        );
    }

    #[test]
    fn connections_keep_their_local_addresses_after_they_close() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = WorkerConfig {
            target: listener.local_addr().unwrap(),
            duration: Duration::from_millis(10),
            conn_count: 2,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let mut worker = Worker::new(
            &TcpTransportFactory::default(),
            FakeProtocol::default(),
            TupleStatsCollector::default(),
            config,
            Box::new(UniformPolicyScheduler::closed_loop()),
        )
        .unwrap();
        let peers = [listener.accept().unwrap().1, listener.accept().unwrap().1];
        let expected = vec![(0, 0, Some(peers[0])), (0, 1, Some(peers[1]))];
        let addrs = |worker: &Worker<_, _>| -> Vec<_> {
            worker
                .connection_reports()
                .iter()
                .map(|report| (report.group_id, report.connection_id, report.local_addr))
                .collect()
        };
        assert_eq!(addrs(&worker), expected);
        worker.pool.close_all().unwrap();
        assert_eq!(addrs(&worker), expected);
    }

    #[test]
    fn test_fixed_rate_policy() {
        use crate::scheduler::UniformPolicyScheduler;
        use std::time::Instant;

        // Start echo server
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut buf = vec![0u8; 4096];

            loop {
                let n = match socket.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(_) => break,
                };

                if socket.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
        });

        thread::sleep(Duration::from_millis(50));

        // Create worker with fixed-rate policy
        let protocol = xylem_protocols::xylem_echo::XylemEchoProtocol::new(0);

        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 100000, rate: 1.0 });
        let config = WorkerConfig {
            target: addr,
            duration: Duration::from_millis(200),
            conn_count: 1,
            max_pending_per_conn: 10,
            drain_timeout: DEFAULT_DRAIN_TIMEOUT,
        };

        // Fixed rate: 100 req/s = 10ms per request
        let policy_scheduler = Box::new(UniformPolicyScheduler::fixed_rate(100.0));

        let start = Instant::now();
        let factory = TcpTransportFactory::default();
        let mut worker = Worker::new(&factory, protocol, stats, config, policy_scheduler).unwrap();

        let result = worker.run();
        assert!(result.is_ok(), "Worker should complete: {:?}", result.err());

        let elapsed = start.elapsed();
        let stats = worker.stats();

        // At 100 req/s for 200ms, expect ~20 requests
        let expected = 20;
        let actual = stats.aggregate_global(Duration::from_millis(200)).total_requests;
        assert!(
            actual >= expected - 5 && actual <= expected + 5,
            "Expected ~{} requests at 100 req/s for {:?}, got {}",
            expected,
            elapsed,
            actual
        );

        println!("✓ Fixed-rate policy sent {} requests in {:?}", actual, elapsed);
    }

    /// Setup request ID of the session protocol's control connection
    const SESSION_SETUP: u64 = u64::MAX;

    /// A protocol whose session spans connections: a control connection
    /// sets up first and unblocks the load connections. A load request's
    /// reply may follow a 4-byte PULL frame, which completes nothing and
    /// makes the protocol send DATA on the connection.
    #[derive(Default)]
    struct SessionProtocol {
        control: Option<usize>,
        load: Vec<usize>,
        setup_sent: bool,
        ready: bool,
        next_id: u64,
        /// Send a measurement request on the control connection
        misbehave: bool,
        driven: HashMap<usize, Vec<u8>>,
        /// What a PULL frame makes it send; `DATA` when empty
        pull_data: Vec<u8>,
        wake: Vec<usize>,
    }

    impl Protocol for SessionProtocol {
        type RequestId = u64;

        fn connection_roles(&self, load: usize) -> Vec<ConnectionRole> {
            let mut roles = vec![ConnectionRole::Control];
            roles.extend(std::iter::repeat_n(ConnectionRole::Load, load));
            roles
        }

        fn bind_connections(&mut self, conn_ids: &[usize]) {
            self.control = Some(conn_ids[0]);
            self.load = conn_ids[1..].to_vec();
        }

        fn next_request(&mut self, conn_id: usize) -> Request<u64> {
            if Some(conn_id) == self.control && !self.misbehave {
                self.setup_sent = true;
                return Request::setup(SESSION_SETUP.to_le_bytes().to_vec(), SESSION_SETUP);
            }
            let id = self.next_id;
            self.next_id += 1;
            Request::measurement(id.to_le_bytes().to_vec(), id)
        }

        fn parse_response<'a>(
            &mut self,
            conn_id: usize,
            data: &'a [u8],
        ) -> anyhow::Result<Parsed<'a, u64>> {
            if data.starts_with(b"PULL") {
                let pull: &[u8] = if self.pull_data.is_empty() {
                    b"DATA"
                } else {
                    &self.pull_data
                };
                self.driven.entry(conn_id).or_default().extend_from_slice(pull);
                return Ok(Parsed::Absorbed(4));
            }
            if data.len() < 8 {
                return Ok(Parsed::Incomplete);
            }
            let id = u64::from_le_bytes(data[..8].try_into().unwrap());
            if id == SESSION_SETUP {
                self.ready = true;
                self.wake.extend_from_slice(&self.load);
            }
            Ok(Parsed::ok(8, id))
        }

        fn can_send(&self, conn_id: usize) -> bool {
            if Some(conn_id) == self.control {
                !self.setup_sent
            } else {
                self.ready
            }
        }

        fn setup_pending(&self, conn_id: usize) -> bool {
            Some(conn_id) == self.control && !self.ready
        }

        fn drain_outbox(&mut self, conn_id: usize, outbox: &mut Outbox) {
            if let Some(data) = self.driven.remove(&conn_id) {
                outbox.data.extend_from_slice(&data);
            }
            outbox.wake.append(&mut self.wake);
        }

        fn name(&self) -> &'static str {
            "Session"
        }
        fn reset(&mut self) {}
    }

    fn session_worker(
        factory: &FakeFactory,
        protocol: SessionProtocol,
    ) -> Worker<FakeGroup, SessionProtocol> {
        session_worker_with(factory, protocol, Box::new(UniformPolicyScheduler::closed_loop()))
    }

    fn session_worker_with(
        factory: &FakeFactory,
        protocol: SessionProtocol,
        scheduler: Box<dyn PolicyScheduler>,
    ) -> Worker<FakeGroup, SessionProtocol> {
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_millis(100),
            conn_count: 2,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let mut worker = Worker::new(factory, protocol, stats, config, scheduler).unwrap();
        worker.anchor_schedules(timing::time_ns());
        worker
    }

    #[test]
    fn control_connection_sets_up_first_and_wakes_the_load_connections() {
        let factory = FakeFactory::default();
        let mut worker = session_worker(&factory, SessionProtocol::default());
        let io = factory.0.clone();
        // Opened first, the control connection sends only its setup request
        let protocol = &worker.protocols[&0];
        assert_eq!((protocol.control, protocol.load.clone()), (Some(0), vec![1, 2]));
        assert!(worker.pool.get_state(0).unwrap().is_control());
        assert!(!worker.pool.get_state(1).unwrap().is_control());
        worker.send_requests().unwrap();
        assert_eq!(io.lock().unwrap().sent_on, [0]);

        // Its reply unblocks the load connections at once
        io.lock().unwrap().responses.push_back(Ok(SESSION_SETUP.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        worker.send_requests().unwrap();
        assert_eq!(io.lock().unwrap().sent_on, [0, 1, 2]);

        // Only the load connections' requests are measured
        let counts = worker.stats.request_counts_global();
        assert_eq!(counts.sent, 2);
        assert!(worker.stats.entries().map(|(key, _)| key).all(|key| key.connection_id != 0));
    }

    #[test]
    fn driven_data_goes_out_before_the_next_request_and_is_no_request() {
        let factory = FakeFactory::default();
        let mut worker = session_worker(&factory, SessionProtocol::default());
        let io = factory.0.clone();
        worker.send_requests().unwrap();
        io.lock().unwrap().responses.push_back(Ok(SESSION_SETUP.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        worker.send_requests().unwrap();
        let flushes_before = io.lock().unwrap().flushes.len();

        // Request 0 on connection 1: a PULL frame, then its reply in a later read
        io.lock().unwrap().response_connection_id = 1;
        io.lock().unwrap().responses.push_back(Ok(b"PULL".to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        {
            let io = io.lock().unwrap();
            assert_eq!(io.sent.last().unwrap(), b"DATA");
            assert_eq!(io.sent_on, [0, 1, 2, 1]);
            // The driven send is flushed at once
            assert_eq!(io.flushes.len(), flushes_before + 1);
        }
        assert_eq!(worker.pool.get_state(1).unwrap().pending_count(), 1);

        io.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        worker.send_requests().unwrap();
        assert_eq!(io.lock().unwrap().sent_on, [0, 1, 2, 1, 1]);

        // One request completed with one latency; its reply's bytes include
        // the PULL frame, and the DATA bytes count as sent bytes
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed), (3, 1));
        let global = worker.stats.aggregate_global(Duration::from_secs(1));
        assert_eq!(global.latency_sample_count, 1);
        let rx_bytes: u64 = worker.stats.entries().map(|(_, entry)| entry.rx_bytes).sum();
        assert_eq!(rx_bytes, 12);
        let tx_bytes: u64 = worker.stats.entries().map(|(_, entry)| entry.tx_bytes).sum();
        assert_eq!(tx_bytes, 3 * 8 + 4);
    }

    #[test]
    fn driven_data_on_a_slow_link_waits_for_writability_while_reads_go_on() {
        let factory = FakeFactory::default();
        let pull_data: Vec<u8> = (0..20).collect();
        let protocol = SessionProtocol {
            pull_data: pull_data.clone(),
            ..Default::default()
        };
        let mut worker = session_worker(&factory, protocol);
        let io = factory.0.clone();
        worker.send_requests().unwrap();
        io.lock().unwrap().responses.push_back(Ok(SESSION_SETUP.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        worker.send_requests().unwrap();
        let on_connection_1 = |io: &FakeIo| -> Vec<u8> {
            let writes = io.sent.iter().zip(&io.sent_on).skip(3);
            writes.filter(|&(_, &on)| on == 1).flat_map(|(data, _)| data.clone()).collect()
        };

        // From now on the transport takes at most 8 bytes per write. A PULL
        // makes connection 1 send 20 bytes: 8 go out, 12 wait
        io.lock().unwrap().accept_limit = Some(8);
        io.lock().unwrap().response_connection_id = 1;
        io.lock().unwrap().responses.push_back(Ok(b"PULL".to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        assert_eq!(on_connection_1(&io.lock().unwrap()), pull_data[..8]);
        assert!(worker.pool.get_state(1).unwrap().is_write_blocked());

        // While it waits, the reply to request 0 is still read, and the next
        // request queues behind the rest of the data instead of going out
        io.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        assert_eq!(worker.stats.request_counts_global().completed, 1);
        worker.send_requests().unwrap();
        assert_eq!(on_connection_1(&io.lock().unwrap()), pull_data[..8]);
        assert_eq!(worker.stats.request_counts_global().sent, 2);

        // Once the connection is writable, each poll reports it and its
        // queue drains in order: the data, then request 2
        io.lock().unwrap().writable = true;
        for _ in 0..3 {
            worker.process_responses(Duration::ZERO).unwrap();
        }
        let mut expected = pull_data.clone();
        expected.extend_from_slice(&2u64.to_le_bytes());
        assert_eq!(on_connection_1(&io.lock().unwrap()), expected);
        assert!(!worker.pool.get_state(1).unwrap().is_write_blocked());
        assert!(io.lock().unwrap().write_interest.is_empty());
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.completed), (3, 1));
        let tx_bytes: u64 =
            worker.stats.entries().map(|(_, entry)| entry).map(|entry| entry.tx_bytes).sum();
        assert_eq!(tx_bytes, 3 * 8 + 20);
    }

    #[test]
    fn a_request_on_a_control_connection_fails_the_run() {
        let factory = FakeFactory::default();
        let protocol = SessionProtocol { misbehave: true, ..Default::default() };
        let mut worker = session_worker(&factory, protocol);
        let error = worker.send_requests().unwrap_err();
        assert!(error.to_string().contains("no setup request on a control connection"));
        assert!(factory.0.lock().unwrap().sent.is_empty());
    }

    #[test]
    fn group_dispatch_never_sends_arrivals_on_a_control_connection() {
        use crate::scheduler::{FixedRatePolicy, GroupDispatchScheduler};
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        let scheduler =
            Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(10_000.0))));
        let mut worker = session_worker_with(&factory, SessionProtocol::default(), scheduler);
        let io = factory.0.clone();

        // The control connection sets up off the arrivals; the load
        // connections wait for it
        worker.send_requests().unwrap();
        assert_eq!(io.lock().unwrap().sent_on, [0]);
        io.lock().unwrap().responses.push_back(Ok(SESSION_SETUP.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();

        // Arrivals go to the idle load connections only, one each, while
        // the control connection stays idle
        let deadline = timing::time_ns() + 50_000_000;
        while io.lock().unwrap().sent.len() < 3 && timing::time_ns() < deadline {
            worker.send_requests().unwrap();
        }
        thread::sleep(Duration::from_millis(1));
        worker.send_requests().unwrap();
        let mut sent_on = io.lock().unwrap().sent_on.clone();
        sent_on[1..].sort_unstable();
        assert_eq!(sent_on, [0, 1, 2]);

        // A driven send goes out on a dispatched connection too, and its
        // reply frees the connection for the next arrival
        {
            let mut io = io.lock().unwrap();
            io.response_connection_id = 2;
            io.responses.push_back(Ok([&b"PULL"[..], &1u64.to_le_bytes()].concat()));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        assert_eq!(io.lock().unwrap().sent.last().unwrap(), b"DATA");
        let deadline = timing::time_ns() + 50_000_000;
        while io.lock().unwrap().sent.len() < 5 && timing::time_ns() < deadline {
            worker.send_requests().unwrap();
        }
        assert_eq!(io.lock().unwrap().sent_on[3..], [2, 2]);
        assert_eq!(worker.stats.request_counts_global().completed, 1);
    }

    #[test]
    fn reconnect_immediate_max_requests_1_and_2() {
        for limit in [1u64, 2u64] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().live_timestamps = true;
            factory.0.lock().unwrap().reconnect_mode = ReconnectMode::Immediate;

            let mut stats = TupleStatsCollector::default();
            stats.register_group_policy(0, SamplingPolicy::Unlimited);
            let config = WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_secs(1),
                conn_count: 1,
                max_pending_per_conn: 1,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            };
            let mut worker = Worker::new(
                &factory,
                FakeProtocol::default(),
                stats,
                config,
                Box::new(UniformPolicyScheduler::closed_loop()),
            )
            .unwrap();
            worker.set_max_requests_per_connection(0, Some(limit));
            worker.anchor_schedules(timing::time_ns());

            let io = factory.0.clone();
            // Send 4 requests sequentially
            for req_id in 0u64..4 {
                assert_eq!(worker.send_requests().unwrap(), 1, "limit={limit} req={req_id}");
                io.lock().unwrap().responses.push_back(Ok(req_id.to_le_bytes().to_vec()));
                worker.process_responses(Duration::ZERO).unwrap();
            }

            let expected_reconnects = match limit {
                1 => 3, // before req 1, 2, 3
                2 => 1, // before req 2
                _ => unreachable!(),
            };
            assert_eq!(
                io.lock().unwrap().reconnect_started.len(),
                expected_reconnects,
                "limit={limit}"
            );
            assert_eq!(worker.stats.request_counts_global().completed, 4);
            let bd = worker.stats.latency_breakdown_global();
            assert_eq!(bd.service.sample_count, 4);
            assert_eq!(
                bd.connect.unwrap().sample_count,
                expected_reconnects as u64,
                "only the first request after each reconnect records connect latency"
            );
            assert_eq!(bd.connect_request.unwrap().sample_count, expected_reconnects as u64);
        }
    }

    #[test]
    fn a_connection_waits_for_its_peer_s_close_only_after_its_last_response() {
        for peer_closes in [false, true] {
            let factory = FakeFactory::default();
            let config = WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_secs(1),
                conn_count: 1,
                max_pending_per_conn: 1,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            };
            let mut worker = Worker::new(
                &factory,
                FakeProtocol { peer_closes, ..Default::default() },
                TupleStatsCollector::default(),
                config,
                Box::new(UniformPolicyScheduler::closed_loop()),
            )
            .unwrap();
            worker.set_max_requests_per_connection(0, Some(2));
            worker.anchor_schedules(timing::time_ns());

            let io = factory.0.clone();
            for req_id in 0u64..4 {
                assert_eq!(worker.send_requests().unwrap(), 1);
                io.lock().unwrap().responses.push_back(Ok(req_id.to_le_bytes().to_vec()));
                worker.process_responses(Duration::ZERO).unwrap();
                let answered = req_id as usize + 1;
                let retired = if peer_closes { answered / 2 } else { 0 };
                assert_eq!(io.lock().unwrap().closed_after_peer, vec![0; retired]);
            }
            assert!(worker.lost_connections().is_empty());
        }
    }

    #[test]
    fn reconnect_async_einprogress_separates_sw_connect_from_hw_request_only() {
        use xylem_transport::{KernelClock, KernelTimestamp, Timestamp, TxTimestampInfo};

        let factory = FakeFactory::default();
        {
            let mut io = factory.0.lock().unwrap();
            io.live_timestamps = true;
            io.reconnect_mode = ReconnectMode::Async;
        }
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Unlimited);
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_secs(1),
            conn_count: 1,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let mut worker = Worker::new(
            &factory,
            FakeProtocol::default(),
            stats,
            config,
            Box::new(UniformPolicyScheduler::closed_loop()),
        )
        .unwrap();
        worker.set_max_requests_per_connection(0, Some(1));
        worker.anchor_schedules(timing::time_ns());

        let io = factory.0.clone();

        // Request 0 on initial pre-opened connection
        worker.send_requests().unwrap();
        io.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(worker.pool.get_state(0).unwrap().needs_reconnect());

        // Request 1 starts async reconnect (EINPROGRESS)
        worker.send_requests().unwrap();
        assert!(worker.pool.get_state(0).unwrap().is_connecting());
        assert_eq!(io.lock().unwrap().sent.len(), 1, "must not send before handshake finishes");

        // Simulate a 3 ms TCP handshake
        thread::sleep(Duration::from_millis(3));

        // Handshake completes on next poll -> request 1 is queued and flushed immediately
        io.lock().unwrap().connecting_ready = true;
        worker.process_responses(Duration::ZERO).unwrap();
        assert_eq!(io.lock().unwrap().reconnect_finished, vec![0]);
        assert_eq!(io.lock().unwrap().sent.len(), 2, "request 1 sent immediately on connect");

        // Deliver HW TX timestamp (500 us before HW RX timestamp) and response
        let hw_tx = KernelTimestamp {
            nanos: 10_000_000,
            clock: KernelClock::NicHardware,
        };
        let hw_rx = KernelTimestamp {
            nanos: 10_500_000,
            clock: KernelClock::NicHardware,
        };
        {
            let mut io = io.lock().unwrap();
            io.live_timestamps = false;
            io.connecting_ready = false;
            io.timestamp = Timestamp::now().with_kernel(hw_rx);
            io.tx_timestamps.push(TxTimestampInfo {
                conn_id: 0,
                tx_end: 2,
                cumulative: true,
                timestamp: hw_tx,
            });
            io.responses.push_back(Ok(1u64.to_le_bytes().to_vec()));
        }
        worker.process_responses(Duration::ZERO).unwrap();

        let bd = worker.stats.latency_breakdown_global();
        assert_eq!(bd.kernel_split_count, 1);
        assert_eq!(bd.kernel_split_missing.tx, 1); // req 0 had no HW stamp; req 1 did!
                                                   // Pure HW request-only network_server is exactly 500 us (NOT polluted by 3 ms connect!)
        let net = bd.network_server.unwrap();
        assert_eq!(net.sample_count, 1);
        assert_eq!(net.mean, Some(Duration::from_micros(500)));

        // SW connect latency captured the >= 3 ms handshake, and connect_request >= connect
        let connect = bd.connect.unwrap();
        let connect_request = bd.connect_request.unwrap();
        assert_eq!(connect.sample_count, 1);
        assert_eq!(connect_request.sample_count, 1);
        assert!(connect.mean.unwrap() >= Duration::from_millis(2), "connect={:?}", connect.mean);
        assert!(
            connect_request.mean.unwrap() >= connect.mean.unwrap(),
            "connect_request={:?} < connect={:?}",
            connect_request.mean,
            connect.mean
        );
    }

    #[test]
    fn reconnect_drains_deferred_tx_timestamp_before_closing_socket() {
        use xylem_transport::{KernelClock, KernelTimestamp, Timestamp, TxTimestampInfo};

        let factory = FakeFactory::default();
        factory.0.lock().unwrap().reconnect_mode = ReconnectMode::Immediate;

        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Unlimited);
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_secs(1),
            conn_count: 1,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let mut worker = Worker::new(
            &factory,
            FakeProtocol::default(),
            stats,
            config,
            Box::new(UniformPolicyScheduler::closed_loop()),
        )
        .unwrap();
        worker.set_max_requests_per_connection(0, Some(1));
        worker.anchor_schedules(timing::time_ns());

        let io = factory.0.clone();

        // Request 0 -> finish so req 1 goes through a reconnect
        worker.send_requests().unwrap();
        io.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();

        // Request 1 reconnects immediately and sends
        let send_ts = Timestamp::now();
        io.lock().unwrap().timestamp = send_ts;
        worker.send_requests().unwrap();
        assert_eq!(io.lock().unwrap().sent.len(), 2);

        // Response 1 arrives with HW RX timestamp BEFORE TX timestamp is in MSG_ERRQUEUE
        let hw_rx = KernelTimestamp {
            nanos: 2_000_000,
            clock: KernelClock::NicHardware,
        };
        {
            let mut io = io.lock().unwrap();
            io.timestamp = Timestamp::now().with_kernel(hw_rx);
            io.responses.push_back(Ok(1u64.to_le_bytes().to_vec()));
        }
        let closes_before = io.lock().unwrap().closed_conns.len();
        worker.process_responses(Duration::ZERO).unwrap();

        // Must have attempted O(1) poll_tx_timestamps_for, then paused I/O and entered DrainingForReconnect
        assert_eq!(io.lock().unwrap().tx_polls_for, vec![0]);
        assert_eq!(io.lock().unwrap().paused_io, vec![0]);
        assert_eq!(
            io.lock().unwrap().closed_conns.len(),
            closes_before,
            "socket must stay open until deferred TX stamp arrives"
        );
        assert!(worker.pool.get_state(0).unwrap().is_draining_for_reconnect());
        assert_eq!(worker.pool.draining_for_reconnect_count(), 1);
        assert!(!worker.pool.get_state(0).unwrap().can_send());

        // Now deliver the delayed HW TX timestamp (300 us before hw_rx)
        let hw_tx = KernelTimestamp {
            nanos: 1_700_000,
            clock: KernelClock::NicHardware,
        };
        io.lock().unwrap().tx_timestamps.push(TxTimestampInfo {
            conn_id: 0,
            tx_end: 2,
            cumulative: true,
            timestamp: hw_tx,
        });
        worker.process_responses(Duration::ZERO).unwrap();

        // Draining completed: socket closed for reconnect, rescheduled, 0 lost TX stamps!
        assert_eq!(io.lock().unwrap().closed_conns.len(), closes_before + 1);
        assert_eq!(worker.pool.draining_for_reconnect_count(), 0);
        assert!(worker.pool.get_state(0).unwrap().needs_reconnect());
        assert!(worker.pool.get_state(0).unwrap().can_send());

        let bd = worker.stats.latency_breakdown_global();
        assert_eq!(bd.kernel_split_count, 1);
        assert_eq!(bd.network_server.unwrap().mean, Some(Duration::from_micros(300)));
        assert_eq!(bd.connect.unwrap().sample_count, 1);
        assert_eq!(bd.connect_request.unwrap().sample_count, 1);
    }

    #[test]
    fn reconnect_failures_and_timeout_close_failed_connection_cleanly() {
        let conn_err: fn() -> xylem_transport::Error = || {
            xylem_transport::Error::Closed(
                Closer::Peer,
                "Connection failed: Connection refused (os error 111)".into(),
            )
        };

        // 1. FailStart and FailFinish close the failed connection while sibling keeps going
        for mode in [ReconnectMode::FailStart(conn_err), ReconnectMode::FailFinish(conn_err)] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().reconnect_mode = ReconnectMode::Immediate;
            let mut stats = TupleStatsCollector::default();
            stats.register_group_policy(0, SamplingPolicy::Unlimited);
            let config = WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_secs(1),
                conn_count: 2,
                max_pending_per_conn: 1,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            };
            let mut worker = Worker::new(
                &factory,
                FakeProtocol::default(),
                stats,
                config,
                Box::new(UniformPolicyScheduler::closed_loop()),
            )
            .unwrap();
            worker.set_max_requests_per_connection(0, Some(1));
            worker.anchor_schedules(timing::time_ns());

            let io = factory.0.clone();
            // Initial sends on conn 0 and conn 1
            worker.send_requests().unwrap();
            // Reply on conn 0 only so conn 0 enters NeedsReconnect while conn 1 stays healthy
            {
                let mut io = io.lock().unwrap();
                io.response_connection_id = 0;
                io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            }
            worker.process_responses(Duration::ZERO).unwrap();
            assert!(worker.pool.get_state(0).unwrap().needs_reconnect());

            // Now inject reconnect failure mode on conn 0
            io.lock().unwrap().reconnect_mode = mode;
            worker.send_requests().unwrap();
            if matches!(mode, ReconnectMode::FailFinish(_)) {
                assert!(worker.pool.get_state(0).unwrap().is_connecting());
                io.lock().unwrap().connecting_ready = true;
                worker.process_responses(Duration::ZERO).unwrap();
            }

            assert!(worker.pool.get_state(0).unwrap().is_closed(), "{mode:?}");
            assert!(!worker.pool.get_state(1).unwrap().is_closed(), "{mode:?}");
            assert_eq!(worker.pool.connection_ids(), &[1]);
            // The peer refused the reconnect: the connection is lost
            assert_eq!(
                lost(&worker),
                (1, vec![("Connection failed: Connection refused (os error 111)".into(), 1)]),
                "{mode:?}"
            );
        }

        // 2. Hung SYN times out and counts open-loop arrival as unsent
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().reconnect_mode = ReconnectMode::HangAsync;
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Unlimited);
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_secs(1),
            conn_count: 1,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let mut worker = Worker::new(
            &factory,
            FakeProtocol::default(),
            stats,
            config,
            Box::new(UniformPolicyScheduler::fixed_rate(10_000.0)),
        )
        .unwrap();
        worker.set_max_requests_per_connection(0, Some(1));
        worker.set_connect_timeout(Duration::from_millis(5));
        let start_ns = timing::time_ns();
        worker.anchor_schedules(start_ns);

        let io = factory.0.clone();
        // Send req 0 and complete it
        while io.lock().unwrap().sent.is_empty() {
            worker.send_requests().unwrap();
            thread::sleep(Duration::from_micros(200));
        }
        io.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(worker.pool.get_state(0).unwrap().needs_reconnect());

        // Trigger async reconnect (which hangs)
        while !worker.pool.get_state(0).unwrap().is_connecting() {
            worker.send_requests().unwrap();
            thread::sleep(Duration::from_micros(200));
        }
        assert!(worker.pool.next_connect_deadline().is_some());

        // Wait past 5 ms connect timeout and poll -> closes failed conn & counts 1 unsent
        thread::sleep(Duration::from_millis(10));
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(worker.pool.get_state(0).unwrap().is_closed());
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.unsent, counts.write_blocked_unsent), (1, 0));
        // The peer did not answer the connect in time: the connection is lost
        assert_eq!(lost(&worker), (1, vec![("Connection timeout".into(), 1)]));
    }

    fn drive_one_open_loop_send(
        worker: &mut Worker<FakeGroup, FakeProtocol>,
        io: &std::sync::Mutex<FakeIo>,
        target_sent: usize,
    ) {
        while io.lock().unwrap().sent.len() < target_sent {
            worker.send_requests().unwrap();
            if worker.pool.get_state(0).unwrap().is_connecting() {
                io.lock().unwrap().connecting_ready = true;
                worker.process_responses(Duration::ZERO).unwrap();
                io.lock().unwrap().connecting_ready = false;
            }
            thread::sleep(Duration::from_micros(200));
        }
    }

    fn check_arrival_counts(
        worker: &Worker<FakeGroup, FakeProtocol>,
        intended: u64,
        counts: (u64, u64, u64),
        causes: (u64, u64),
        blocked_writes: u64,
    ) {
        let q = worker.stats.request_counts_global();
        assert!(!q.unsent_capped);
        assert_eq!(q.offered(), intended);
        assert_eq!(q.offered(), q.sent + q.one_way_sent + q.unsent);
        assert_eq!((q.sent, q.one_way_sent, q.unsent), counts);
        assert_eq!((worker.cap_blocked_sends(), q.write_blocked_unsent), causes);
        assert_eq!(worker.write_blocked_sends(), blocked_writes);
    }

    #[test]
    fn async_reconnect_for_setup_leaves_the_next_arrival_on_the_schedule() {
        for (reply_ns, cap) in [(1_500_000, 1), (500_000, 0)] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().reconnect_mode = ReconnectMode::HangAsync;
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
            worker.set_max_requests_per_connection(0, Some(1));
            // The final reply releases the slot on the transport's frozen RX clock.
            let reply = factory.0.lock().unwrap().timestamp.clock_ns();
            let start = reply - reply_ns;
            timing::test_clock::advance(Duration::from_nanos(
                reply.saturating_sub(timing::time_ns()),
            ));
            worker.anchor_schedules(start);
            assert_eq!(worker.send_requests_before(start, start + 1_000_000).unwrap(), 1);
            let protocol = worker.protocol_mut(0).unwrap();
            protocol.setup = 2;
            protocol.report_setup = true;
            reply_to_last(&factory.0, 0);
            worker.process_responses(Duration::ZERO).unwrap();
            let state = worker.pool.get_state(0).unwrap();
            assert!(state.needs_reconnect());
            let next = state.intended_send_time();
            assert_eq!(next, Some(start + 1_000_000));
            assert_eq!(worker.send_requests().unwrap(), 1);
            let state = worker.pool.get_state(0).unwrap();
            assert!(state.is_connecting());
            let connecting_next = state.intended_send_time();
            // Cut off before readiness. Only 0 and 1 ms were due, and only
            // the later reply kept the slot occupied at 1 ms.
            worker.record_unsent(start + 2_000_000);
            check_arrival_counts(&worker, 2, (1, 0, 1), (cap, 0), 0);
            assert_eq!(connecting_next, next);
        }
    }

    fn check_one_way_warmup_opening(limit: u64) {
        use crate::connection::WRITE_BATCH_BYTES;
        for group in [false, true] {
            for (padding, blocked) in [(0, false), (WRITE_BATCH_BYTES - 8, false), (0, true)] {
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                // Replies retire the original socket. Switch to one-way
                // before the warmup pick generates its opening request.
                let (mut worker, start) = warmup_reconnect(&factory, group, 1, limit, false);
                let protocol = worker.protocol_mut(0).unwrap();
                protocol.one_way = true;
                protocol.padding = padding;
                let first = start + (limit + 1) * 2_000_000;
                // In the clean case the first arrival waits only for the
                // handshake. In the blocked case fill the slot before it is due.
                let ready = if blocked {
                    first - 500_000
                } else {
                    first + 500_000
                };
                timing::busy_wait_until(ready);
                let mut io = factory.0.lock().unwrap();
                io.connecting_ready = true;
                io.accept_limit = blocked.then_some(0);
                drop(io);
                worker.process_responses(Duration::ZERO).unwrap();
                if blocked {
                    assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
                    timing::busy_wait_until(first + 500_000);
                    assert_eq!(worker.send_requests().unwrap(), 0);
                    let mut io = factory.0.lock().unwrap();
                    (io.accept_limit, io.writable) = (None, true);
                    drop(io);
                    worker.process_responses(Duration::ZERO).unwrap();
                }
                let state = worker.pool.get_state(0).unwrap();
                assert_eq!(state.pending_count(), 0);
                assert_eq!(state.needs_reconnect(), limit == 1);
                // At limit one the opening retired its socket. At limit
                // two the first measured write must retire it instead.
                for due in [first, first + 2_000_000] {
                    timing::busy_wait_until(due);
                    assert_eq!(worker.send_requests().unwrap(), 1);
                    worker.process_responses(Duration::ZERO).unwrap();
                    assert_eq!(worker.cap_blocked_sends(), u64::from(blocked));
                }
                worker.record_unsent(first + 4_000_000);
                check_arrival_counts(&worker, 2, (0, 2, 0), (u64::from(blocked), 0), 0);
            }
        }
    }

    #[test]
    fn a_failed_write_during_an_async_reconnect_does_not_cap_the_next_arrival() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        const MS: u64 = 1_000_000;
        const FULL: usize = WRITE_BATCH_BYTES - 8;
        for (padding, one_way_opening, blocked) in [
            (FULL, true, false),
            (FULL, true, true),
            (FULL, false, false),
            (0, true, false),
            (0, true, true),
            (0, false, false),
        ] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().reconnect_mode = ReconnectMode::Immediate;
            let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
            worker.set_max_requests_per_connection(0, Some(2));
            worker.protocol_mut(0).unwrap().one_way = true;
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            for ms in 0..=4 {
                timing::busy_wait_until(start + ms * MS);
                assert_eq!(worker.send_requests().unwrap(), 1);
            }
            assert_eq!(factory.0.lock().unwrap().sent_on, [0, 1, 0, 1, 0]);
            assert!(worker.pool.get_state(1).unwrap().needs_reconnect());
            assert!(!worker.pool.get_state(0).unwrap().needs_reconnect());

            // The 5 ms pick starts a handshake on 1. The 6 ms write on 0
            // fails in queue or at flush. Neither leaves a reply outstanding.
            let protocol = worker.protocol_mut(0).unwrap();
            protocol.one_way = false;
            protocol.padding = padding;
            let mut io = factory.0.lock().unwrap();
            io.reconnect_mode = ReconnectMode::Async;
            io.send_error = Some((0, peer_closed));
            drop(io);
            let due = start + 7 * MS;
            timing::busy_wait_until(due + MS / 2);
            assert_eq!(worker.send_requests().unwrap(), 2);
            assert!(worker.pool.get_state(0).unwrap().is_closed());
            assert!(worker.pool.get_state(1).unwrap().is_connecting());
            let dispatcher = worker.pool.dispatcher_for_test(1);
            assert_eq!(dispatcher.intended_send_time(), Some(due));
            assert!(!dispatcher.is_cap_blocked());
            assert!(!dispatcher.is_arrival_cap_blocked(due), "padding={padding}");
            assert!(!dispatcher.is_arrival_cap_blocked(0), "padding={padding}");

            timing::busy_wait_until(due + 600_000);
            worker.protocol_mut(0).unwrap().one_way = one_way_opening;
            factory.0.lock().unwrap().connecting_ready = true;
            worker.process_responses(Duration::ZERO).unwrap();
            worker.protocol_mut(0).unwrap().one_way = false;
            assert_eq!(factory.0.lock().unwrap().reconnect_finished, [1]);
            let cutoff = start + 8 * MS;
            if !one_way_opening {
                // Only a two-way opening holds the last slot awaiting a reply.
                assert_eq!(worker.pool.get_state(1).unwrap().pending_count(), 1);
                assert!(worker.pool.dispatcher_for_test(1).is_cap_blocked());
                worker.record_unsent(cutoff);
                check_arrival_counts(&worker, 8, (1, 5, 2), (1, 0), 0);
                continue;
            }
            factory.0.lock().unwrap().accept_limit = blocked.then_some(0);
            assert_eq!(worker.send_requests().unwrap(), 1);
            worker.record_unsent(cutoff);
            let b = u64::from(blocked);
            check_arrival_counts(&worker, 8, (1 - b, 6, 1 + b), (0, b), b);
        }
    }

    #[test]
    fn a_clean_one_way_write_between_async_reconnects_keeps_the_group_below_cap() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        const MS: u64 = 1_000_000;
        let outcomes = [0, WRITE_BATCH_BYTES - 8].map(|padding| {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().reconnect_mode = ReconnectMode::Async;
            let mut worker = group_worker(&factory, 4, 1, Box::new(FixedRatePolicy::new(1000.0)));
            worker.set_max_requests_per_connection(0, Some(3));
            let protocol = worker.protocol_mut(0).unwrap();
            protocol.one_way = true;
            protocol.padding = padding;
            let start = timing::time_ns();
            worker.anchor_schedules(start);

            // Only the 0 ms write blocks. Its socket stays unwritable throughout.
            factory.0.lock().unwrap().accept_limit = Some(0);
            assert_eq!(worker.send_requests().unwrap(), 1);
            factory.0.lock().unwrap().accept_limit = None;
            assert!(worker.pool.get_state(0).unwrap().is_write_blocked());

            // Retire 1, 2, 3 by 9 ms. Finish 1 at 10 ms, 2 and 3 after the
            // 13 ms send on 1, then 1 again between the retirements of 2 and 3.
            for ms in 1..=19 {
                timing::busy_wait_until(start + ms * MS);
                assert_eq!(worker.send_requests().unwrap(), 1);
                if matches!(ms, 10 | 13 | 18) {
                    factory.0.lock().unwrap().connecting_ready = true;
                    worker.process_responses(Duration::ZERO).unwrap();
                    factory.0.lock().unwrap().connecting_ready = false;
                }
            }
            // The last three writes put 2, 1 and 3 back on idle in that order.
            let io = factory.0.lock().unwrap();
            assert_eq!(io.reconnect_finished, [1, 2, 3, 1]);
            assert_eq!(&io.sent_on[16..], &[2, 1, 3]);
            drop(io);
            assert!(worker.pool.get_state(2).unwrap().needs_reconnect());
            let clean = worker.pool.get_state(1).unwrap();
            assert!(clean.can_send() && !clean.needs_reconnect());
            assert!(worker.pool.get_state(3).unwrap().needs_reconnect());
            let dispatcher = worker.pool.dispatcher_for_test(0);
            assert_eq!(dispatcher.idle_count(), 3);
            assert_eq!(dispatcher.intended_send_time(), Some(start + 20 * MS));
            assert!(!dispatcher.is_cap_blocked());
            assert!(!dispatcher.is_arrival_cap_blocked(0));

            // At 20 and 22 ms start handshakes. The 21 ms write on 1 may
            // still be staged when 3 leaves idle. The 23 ms slot stays available.
            timing::busy_wait_until(start + 23 * MS + MS / 2);
            let picks = worker.send_requests().unwrap() + worker.send_requests().unwrap();
            assert_eq!(picks, 4);
            let io = factory.0.lock().unwrap();
            assert_eq!(io.connecting, [2, 3]);
            assert_eq!(&io.sent_on[19..], &[1, 1]);
            assert_eq!(io.write_interest, [0]);
            assert!(io.sent.iter().all(|bytes| bytes.len() == 8 + padding));
            drop(io);

            // Of 24 arrivals only the original blocked write and the two
            // pending handshakes remain unsent. Neither clean write waited.
            worker.record_unsent(start + 24 * MS);
            let q = worker.stats.request_counts_global();
            assert!(!q.unsent_capped);
            assert_eq!(q.offered(), 24);
            assert_eq!((q.sent, q.one_way_sent, q.unsent), (0, 21, 3));
            assert_eq!((worker.write_blocked_sends(), q.write_blocked_unsent), (1, 1));
            let dispatcher = worker.pool.dispatcher_for_test(0);
            assert!(!dispatcher.is_cap_blocked());
            (worker.cap_blocked_sends(), !dispatcher.is_arrival_cap_blocked(0))
        });
        assert_eq!(outcomes, [(0, true); 2]);
    }

    #[test]
    fn one_way_warmup_opening_retires_its_socket_at_request_limit_one() {
        check_one_way_warmup_opening(1);
    }

    #[test]
    fn one_way_warmup_opening_only_caps_arrivals_while_the_write_is_blocked() {
        check_one_way_warmup_opening(2);
    }

    #[test]
    fn staging_a_one_way_write_does_not_cap_an_overdue_arrival() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        for group in [false, true] {
            for (padding, blocked, slots) in
                [(0, false, 2), (WRITE_BATCH_BYTES - 8, false, 2), (0, true, 1), (0, true, 2)]
            {
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                let mut worker = if group {
                    group_worker(&factory, 1, 1, Box::new(FixedRatePolicy::new(1000.0)))
                } else {
                    fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)))
                };
                let protocol = worker.protocol_mut(0).unwrap();
                protocol.one_way = true;
                protocol.padding = padding;
                let start = timing::time_ns();
                worker.anchor_schedules(start);
                if blocked {
                    // The 0 ms write itself waits on transport. Only the 1 ms
                    // arrival waits on the full slot. Check both prefixes.
                    factory.0.lock().unwrap().accept_limit = Some(0);
                    assert_eq!(worker.send_requests().unwrap(), 1);
                    worker.record_unsent(start + slots * 1_000_000);
                    check_arrival_counts(&worker, slots, (0, 0, slots), (slots - 1, 1), 1);
                } else {
                    // Both 0 and 1 ms are already due. A staged request may
                    // need a second send round after the first round flushes.
                    timing::busy_wait_until(start + 1_500_000);
                    let picks = worker.send_requests().unwrap() + worker.send_requests().unwrap();
                    assert_eq!(picks, 2);
                    worker.record_unsent(start + 2_000_000);
                    check_arrival_counts(&worker, 2, (0, 2, 0), (0, 0), 0);
                }
            }
        }
    }

    // The 0 ms request retires the original socket. The 2 ms pick has
    // consumed its arrival but is still connecting when the window opens.
    fn connecting_at_window_start(
        factory: &FakeFactory,
        group: bool,
        depth: usize,
    ) -> (Worker<FakeGroup, FakeProtocol>, u64) {
        warmup_reconnect(factory, group, depth, 1, false)
    }

    fn warmup_reconnect(
        factory: &FakeFactory,
        group: bool,
        depth: usize,
        limit: u64,
        finish_early: bool,
    ) -> (Worker<FakeGroup, FakeProtocol>, u64) {
        use crate::scheduler::FixedRatePolicy;
        factory.0.lock().unwrap().reconnect_mode = ReconnectMode::Async;
        let mut worker = if group {
            group_worker(factory, 1, depth, Box::new(FixedRatePolicy::new(500.0)))
        } else {
            fake_worker(factory, depth, Box::new(UniformPolicyScheduler::fixed_rate(500.0)))
        };
        worker.set_max_requests_per_connection(0, Some(limit));
        worker.set_connect_timeout(Duration::from_millis(4));
        // Keep the original socket's reply timestamps before the measured picks.
        let reply = factory.0.lock().unwrap().timestamp.clock_ns();
        timing::test_clock::advance(Duration::from_nanos(reply.saturating_sub(timing::time_ns())));
        let start = timing::time_ns();
        let opening = start + limit * 2_000_000;
        let measure = opening + 1_000_000;
        worker.anchor_schedules(start);
        worker.pool.set_measurement_start(measure);
        worker.send_lag.start(measure, Some(Duration::from_millis(5)));
        worker.stats.start_open_loop_measurement(measure);
        worker.in_warmup = true;
        for i in 0..limit {
            timing::busy_wait_until(start + i * 2_000_000);
            assert_eq!(worker.send_requests().unwrap(), 1);
            reply_to_last(&factory.0, 0);
            worker.process_responses(Duration::ZERO).unwrap();
        }
        assert!(worker.pool.get_state(0).unwrap().needs_reconnect());
        timing::busy_wait_until(opening);
        assert_eq!(worker.send_requests().unwrap(), 1);
        assert!(worker.pool.get_state(0).unwrap().is_connecting());

        if finish_early {
            timing::busy_wait_until(measure - 500_000);
            factory.0.lock().unwrap().connecting_ready = true;
            worker.process_responses(Duration::ZERO).unwrap();
        }
        timing::busy_wait_until(measure);
        worker.in_warmup = false;
        factory.0.lock().unwrap().live_timestamps = true;
        (worker, start)
    }

    #[test]
    fn warmup_reconnect_at_the_window_boundary_caps_the_next_arrivals() {
        // Replies at 0 and 2 ms retire the socket. Complete the 4 ms opening
        // on either side of 5 ms and hold its reply through the 10 ms cutoff.
        for (group, early) in [(false, false), (false, true), (true, false), (true, true)] {
            for (depth, sent, cap) in [(1, 0, 2), (2, 1, 1)] {
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                let (mut worker, start) = warmup_reconnect(&factory, group, depth, 2, early);
                if !early {
                    timing::busy_wait_until(start + 5_500_000);
                    factory.0.lock().unwrap().connecting_ready = true;
                    worker.process_responses(Duration::ZERO).unwrap();
                }
                assert_eq!(sent_requests(&factory), 3);
                let state = worker.pool.get_state(0).unwrap();
                assert_eq!((state.pending_count(), state.measured_pending_count()), (1, 0));
                // Only depth two has room at 6 ms. Both are full at 8 ms.
                timing::busy_wait_until(start + 6_000_000);
                assert_eq!(worker.send_requests().unwrap(), sent);
                timing::busy_wait_until(start + 8_000_000);
                assert_eq!(worker.send_requests().unwrap(), 0);
                worker.record_unsent(start + 10_000_000);
                let q = worker.stats.request_counts_global();
                assert_eq!((q.sent, q.unsent, q.offered()), (sent as u64, 2 - sent as u64, 2));
                assert_eq!((worker.cap_blocked_sends(), q.write_blocked_unsent), (cap, 0));
                assert_eq!(worker.stats.send_lag_global().sample_count, sent as u64);
            }
        }
    }

    #[test]
    fn blocked_warmup_reconnect_attributes_each_arrival_to_cap_or_write() {
        for group in [false, true] {
            for (depth, cap, write) in [(1, 2, 0), (2, 0, 2)] {
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                let (mut worker, start) = connecting_at_window_start(&factory, group, depth);
                let mut io = factory.0.lock().unwrap();
                (io.accept_limit, io.connecting_ready) = (Some(0), true);
                drop(io);
                worker.process_responses(Duration::ZERO).unwrap();
                assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
                // The blocked 2 ms opening is warmup. Only 4 and 6 ms count.
                worker.record_unsent(start + 8_000_000);
                let q = worker.stats.request_counts_global();
                assert_eq!((q.sent, q.unsent, q.offered()), (0, 2, 2));
                assert_eq!((worker.cap_blocked_sends(), q.write_blocked_unsent), (cap, write));
                assert_eq!(worker.stats.send_lag_global().sample_count, 0);
            }
        }
    }

    fn reply_to_warmup_opening(factory: &FakeFactory, start: u64) {
        // RX releases the cap on the transport clock. Keep scheduler time at
        // 5 ms even if the host takes longer to reach that timestamp.
        timing::busy_wait_until(start + 5_000_000);
        while xylem_transport::time_ns() < start + 5_000_000 {
            std::hint::spin_loop();
        }
        reply_to_last(&factory.0, 0);
    }

    #[test]
    fn timed_warmup_reconnect_keeps_its_slot_without_measuring_the_request() {
        for (group, depth) in [(false, 1), (false, 2), (true, 1), (true, 2)] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            let (mut worker, start) = connecting_at_window_start(&factory, group, depth);
            factory.0.lock().unwrap().connecting_ready = true;
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(sent_requests(&factory), 2);
            let state = worker.pool.get_state(0).unwrap();
            assert_eq!((state.pending_count(), state.measured_pending_count()), (1, 0));
            assert!(!state.can_send() && !state.is_on_heap());
            assert_eq!(worker.stats.send_lag_global().sample_count, 0);
            assert!(worker.send_lag_summary().is_none());

            // The 4 ms arrival must wait for the warmup reply even at depth 2.
            timing::busy_wait_until(start + 5_000_000);
            assert_eq!(worker.send_requests().unwrap(), 0);
            reply_to_warmup_opening(&factory, start);
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(worker.stats.request_counts_global().completed, 0);
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert!(worker.pool.get_state(0).unwrap().is_connecting());
            assert_eq!(worker.cap_blocked_sends(), 0);
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(worker.stats.send_lag_global().sample_count, 1);
            assert_eq!(worker.cap_blocked_sends(), u64::from(depth == 1));

            // At depth one the 4 ms pick waited for warmup, then held up 6 ms.
            worker.record_unsent(start + 8_000_000);
            let counts = worker.stats.request_counts_global();
            assert_eq!((counts.sent, counts.unsent, counts.offered()), (1, 1, 2));
            assert_eq!(worker.cap_blocked_sends(), 2 * u64::from(depth == 1));
            assert_eq!(counts.write_blocked_unsent, 0);
        }
    }

    #[test]
    fn unfinished_timed_warmup_reconnect_is_never_measured_as_unsent() {
        use ReconnectMode::{Async, FailFinish};
        for (group, depth) in [(false, 1), (false, 2), (true, 1), (true, 2)] {
            for mode in [None, Some(Async), Some(FailFinish(peer_closed))] {
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                let (mut worker, start) = connecting_at_window_start(&factory, group, depth);
                // No readiness, a successful handshake still awaiting its
                // reply, or a peer refusing the connection before cutoff.
                if let Some(mode) = mode {
                    let mut io = factory.0.lock().unwrap();
                    io.reconnect_mode = mode;
                    io.connecting_ready = true;
                    drop(io);
                    worker.process_responses(Duration::ZERO).unwrap();
                }
                let end = start + 5_000_000;
                timing::busy_wait_until(end);
                worker.window_closed_ns = Some(end);
                worker.record_unsent(end);
                if matches!(mode, Some(Async)) {
                    reply_to_last(&factory.0, 0);
                }
                worker.drain_responses().unwrap();
                assert!(!worker.pool.get_state(0).unwrap().is_connecting());
                assert_eq!(lost(&worker).0, u64::from(matches!(mode, Some(FailFinish(_)))));
                let counts = worker.stats.request_counts_global();
                assert_eq!((counts.sent, counts.completed, counts.failed), (0, 0, 0));
                assert_eq!((counts.unsent, counts.offered()), (1, 1), "{mode:?}");
                assert_eq!(worker.stats.send_lag_global().sample_count, 0);
                let full = depth == 1 && matches!(mode, Some(Async));
                assert_eq!(worker.cap_blocked_sends(), u64::from(full));
            }
        }
    }

    #[test]
    fn timed_warmup_connect_timeout_loses_the_socket_but_no_measured_request() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let (mut worker, start) = connecting_at_window_start(&factory, true, 1);
        timing::busy_wait_until(worker.pool.next_connect_deadline().unwrap());
        worker.process_responses(Duration::ZERO).unwrap();
        assert_eq!(lost(&worker), (1, vec![("Connection timeout".into(), 1)]));
        assert_eq!(worker.stats.request_counts_global().unsent, 0);
        worker.record_unsent(start + 8_000_000);
        assert_eq!(worker.stats.request_counts_global().offered(), 2);
        assert_eq!(worker.cap_blocked_sends(), 0);
    }

    #[test]
    fn reconnect_open_loop_fixed_rate_and_poisson_with_drain_abort() {
        for scheduler_kind in ["fixed-rate", "poisson"] {
            let factory = FakeFactory::default();
            {
                let mut io = factory.0.lock().unwrap();
                io.live_timestamps = true;
                io.reconnect_mode = ReconnectMode::Async;
            }
            let scheduler: Box<dyn PolicyScheduler> = match scheduler_kind {
                "fixed-rate" => Box::new(UniformPolicyScheduler::fixed_rate(1_000.0)),
                "poisson" => Box::new(UniformPolicyScheduler::poisson(1_000.0).unwrap()),
                _ => unreachable!(),
            };
            let mut stats = TupleStatsCollector::default();
            stats.register_group_policy(0, SamplingPolicy::Unlimited);
            let config = WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_secs(1),
                conn_count: 1,
                max_pending_per_conn: 1,
                drain_timeout: Duration::from_millis(20),
            };
            let mut worker =
                Worker::new(&factory, FakeProtocol::default(), stats, config, scheduler).unwrap();
            worker.set_max_requests_per_connection(0, Some(1));
            let start_ns = timing::time_ns();
            worker.anchor_schedules(start_ns);

            let io = factory.0.clone();
            // Run 3 requests on open-loop schedule with async reconnects
            for req_id in 0u64..3 {
                drive_one_open_loop_send(&mut worker, &io, req_id as usize + 1);
                io.lock().unwrap().responses.push_back(Ok(req_id.to_le_bytes().to_vec()));
                worker.process_responses(Duration::ZERO).unwrap();
            }

            assert_eq!(io.lock().unwrap().reconnect_started.len(), 2, "{scheduler_kind}");
            assert_eq!(io.lock().unwrap().reconnect_finished.len(), 2, "{scheduler_kind}");
            assert_eq!(worker.stats.request_counts_global().completed, 3, "{scheduler_kind}");
            assert_eq!(worker.stats.send_lag_global().sample_count, 3, "{scheduler_kind}");
            let bd = worker.stats.latency_breakdown_global();
            assert_eq!(bd.connect.unwrap().sample_count, 2, "{scheduler_kind}");
            assert_eq!(bd.connect_request.unwrap().sample_count, 2, "{scheduler_kind}");

            // Start one more async reconnect, then close window and verify drain aborts it cleanly
            while !worker.pool.get_state(0).unwrap().is_connecting() {
                worker.send_requests().unwrap();
                thread::sleep(Duration::from_micros(200));
            }
            let end_ns = timing::time_ns();
            worker.window_closed_ns = Some(end_ns);
            worker.record_unsent(end_ns);
            worker.drain_responses().unwrap();
            assert!(!worker.pool.get_state(0).unwrap().is_connecting());
            let counts = worker.stats.request_counts_global();
            assert!(counts.unsent >= 1, "{scheduler_kind}");
            assert_eq!(counts.write_blocked_unsent, 0, "{scheduler_kind}");
        }
    }

    #[derive(Default)]
    struct OneWayProtocol {
        next_id: u64,
        chunk_size: usize,
        limit: Option<u64>,
        in_measurement: bool,
        measured_bytes: u64,
        measurement_starts: usize,
    }

    impl Protocol for OneWayProtocol {
        type RequestId = u64;

        fn next_request(&mut self, _: usize) -> Request<u64> {
            let id = self.next_id;
            self.next_id += 1;
            let len = if self.in_measurement {
                self.limit.map_or(self.chunk_size, |l| {
                    (self.chunk_size as u64).min(l.saturating_sub(self.measured_bytes)) as usize
                })
            } else {
                self.chunk_size
            };
            if self.in_measurement {
                self.measured_bytes += len as u64;
            }
            let data = vec![0x5Au8; len];
            if self.in_measurement {
                Request::one_way(data, id)
            } else {
                Request::one_way_warmup(data, id)
            }
        }

        fn parse_response<'a>(&mut self, _: usize, _: &'a [u8]) -> anyhow::Result<Parsed<'a, u64>> {
            Ok(Parsed::Incomplete)
        }

        fn can_send(&self, _: usize) -> bool {
            !(self.in_measurement && self.limit.is_some_and(|l| self.measured_bytes >= l))
        }

        fn is_done(&self) -> bool {
            self.in_measurement && self.limit.is_some_and(|l| self.measured_bytes >= l)
        }

        fn on_measurement_start(&mut self) {
            self.in_measurement = true;
            self.measured_bytes = 0;
            self.measurement_starts += 1;
        }

        fn name(&self) -> &'static str {
            "OneWay"
        }

        fn reset(&mut self) {
            self.next_id = 0;
            self.in_measurement = false;
            self.measured_bytes = 0;
        }
    }

    #[test]
    fn a_write_from_timed_warmup_can_hold_the_measurement_schedule() {
        use crate::scheduler::{FixedRatePolicy, GroupDispatchScheduler};
        let _clock = timing::test_clock::TestClock::start();
        for (group, depth, warmup_ms) in [
            (false, 2, 4),
            (true, 2, 4),
            (false, 1, 4),
            (true, 1, 4),
            (true, 2, UNSENT_WALK_CAP + 4),
        ] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().accept_limit = Some(0);
            let scheduler: Box<dyn PolicyScheduler> = if group {
                Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(1000.0))))
            } else {
                Box::new(UniformPolicyScheduler::fixed_rate(1000.0))
            };
            let connections = if group { 2 } else { 1 };
            let mut worker = Worker::new(
                &factory,
                OneWayProtocol { chunk_size: 8, ..Default::default() },
                TupleStatsCollector::default(),
                WorkerConfig {
                    target: "127.0.0.1:1".parse().unwrap(),
                    duration: Duration::from_millis(5),
                    conn_count: connections,
                    max_pending_per_conn: depth,
                    drain_timeout: FAKE_DRAIN_TIMEOUT,
                },
                scheduler,
            )
            .unwrap();
            worker.set_warmup(Duration::from_millis(warmup_ms));
            let io = Arc::clone(&factory.0);
            let resume = move || {
                let mut io = io.lock().unwrap();
                assert!(io.sent.is_empty());
                assert_eq!(io.write_interest.len(), connections);
                (io.accept_limit, io.writable) = (None, true);
            };
            let hook = MeasurementHook::new(1, || Ok(()), resume);
            worker.set_measurement_hook(Some(Arc::new(hook)));
            worker.run_at(timing::time_ns()).unwrap();
            assert!(!worker.drain_exhausted);
            assert_eq!(sent_requests(&factory), connections);
            // The five slots from the window start count, even with more
            // than a full walk of warmup slots overdue. The warmup chunks
            // finish in drain and contribute no measured bytes.
            let counts = worker.stats.request_counts_global();
            let cap = if depth == 1 { 5 } else { 0 };
            assert_eq!((counts.sent, counts.one_way_sent, counts.unsent), (0, 0, 5));
            assert_eq!(counts.write_blocked_unsent, 5 - cap);
            assert_eq!((worker.write_blocked_sends(), worker.cap_blocked_sends()), (0, cap));
            assert_eq!(worker.stats.aggregate_global(Duration::from_secs(1)).tx_bytes, 0);
            assert!(!counts.unsent_capped);
        }
    }

    #[test]
    fn a_protocol_warmup_pick_at_measurement_start_does_not_hold_measured_arrivals() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().accept_limit = Some(0);
        let mut worker = striped_worker(&factory);
        worker.set_max_requests_per_connection(0, Some(1));
        worker.protocols.get_mut(&0).unwrap().warmup = 1;
        // The first slot at 25 ms is protocol warmup. The 125 ms slot
        // remains on the schedule and the 225 ms slot is outside the window.
        worker.set_warmup(Duration::from_millis(25));
        worker.config.duration = Duration::from_millis(200);
        let io = Arc::clone(&factory.0);
        let resume = move || {
            let mut io = io.lock().unwrap();
            (io.accept_limit, io.writable, io.echo) = (None, true, true);
        };
        let mut samples = 0;
        worker
            .run_at_with_clock(timing::time_ns(), None, || {
                samples += 1;
                if samples == 2 {
                    resume();
                }
                unix_time_us()
            })
            .unwrap();
        assert!(!worker.drain_exhausted);
        assert_eq!(sent_requests(&factory), 1);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent, counts.write_blocked_unsent), (0, 1, 0));
        assert_eq!((worker.write_blocked_sends(), worker.cap_blocked_sends()), (0, 0));
    }

    #[test]
    fn a_blocked_one_way_write_holds_back_the_schedule_below_the_pending_cap() {
        use crate::scheduler::{FixedRatePolicy, GroupDispatchScheduler};
        let _clock = timing::test_clock::TestClock::start();
        for (group, depth, clean, later) in [
            (false, 2, 500, 1499),
            (true, 2, 1, 1000),
            (false, 1, 1, 1000),
            (true, 1, 1, 1000),
            (false, 2, 1, UNSENT_WALK_CAP + 1),
        ] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().capacity = Some(8 * clean as usize);
            let scheduler: Box<dyn PolicyScheduler> = if group {
                Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(1000.0))))
            } else {
                Box::new(UniformPolicyScheduler::fixed_rate(1000.0))
            };
            let mut worker = Worker::new(
                &factory,
                OneWayProtocol {
                    chunk_size: 8,
                    in_measurement: true,
                    ..Default::default()
                },
                TupleStatsCollector::default(),
                WorkerConfig {
                    target: "127.0.0.1:1".parse().unwrap(),
                    duration: Duration::from_millis(clean + 1 + later),
                    conn_count: 1,
                    max_pending_per_conn: depth,
                    drain_timeout: FAKE_DRAIN_TIMEOUT,
                },
                scheduler,
            )
            .unwrap();
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            for i in 0..=clean {
                timing::busy_wait_until(start + i * 1_000_000);
                assert_eq!(worker.send_requests().unwrap(), 1);
            }
            let state = worker.pool.get_state(0).unwrap();
            assert!(state.is_write_blocked() && !state.can_send() && !state.is_on_heap());
            assert_eq!(state.pending_count(), 1);

            // Repeated writable notifications that accept zero or a prefix
            // of the message must not restart the wait for the last byte.
            for accepted in [0, 2, 0, 1] {
                timing::test_clock::advance(Duration::from_millis(100));
                let mut io = factory.0.lock().unwrap();
                (io.capacity, io.writable) = (Some(accepted), true);
                drop(io);
                worker.process_responses(Duration::ZERO).unwrap();
                assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
            }
            assert_eq!(worker.connection_reports()[0].bytes.sent, 8 * clean + 3);
            let end = start + (clean + 1 + later) * 1_000_000;
            timing::test_clock::advance(Duration::from_nanos(end - timing::time_ns()));
            assert_eq!(worker.send_requests_before(end, end).unwrap(), 0);
            worker.window_closed_ns = Some(end);
            worker.record_unsent(end);
            factory.0.lock().unwrap().capacity = None;
            worker.drain_responses().unwrap();
            assert!(!worker.pool.get_state(0).unwrap().is_write_blocked());
            let counts = worker.stats.request_counts_global();
            let walked = later.min(UNSENT_WALK_CAP);
            let cap = if depth == 1 { walked } else { 0 };
            assert_eq!(worker.stats.aggregate_global(Duration::from_secs(1)).tx_bytes, 8 * clean);
            assert_eq!(counts.one_way_sent, clean);
            assert_eq!(counts.unsent_capped, later > UNSENT_WALK_CAP);
            assert_eq!(
                (counts.sent, counts.unsent, counts.write_blocked_unsent),
                (0, 1 + walked, 1 + walked - cap)
            );
            assert_eq!((worker.write_blocked_sends(), worker.cap_blocked_sends()), (1, cap));
        }
    }

    #[test]
    fn one_way_request_completes_without_pending_map_and_reschedules_under_backpressure() {
        let factory = FakeFactory::default();
        let io = factory.0.clone();
        // Allow only 4 bytes initially so the first 16-byte one-way chunk hits backpressure
        io.lock().unwrap().capacity = Some(4);

        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::None);
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_secs(1),
            conn_count: 1,
            max_pending_per_conn: 16,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let mut proto = OneWayProtocol {
            chunk_size: 16,
            limit: Some(32),
            ..Default::default()
        };
        proto.on_measurement_start();
        let mut worker = Worker::new(
            &factory,
            proto,
            stats,
            config,
            Box::new(UniformPolicyScheduler::closed_loop()),
        )
        .unwrap();
        worker.anchor_schedules(timing::time_ns());

        // First send round queues one chunk, writes 4 bytes, blocks on backpressure
        worker.send_requests().unwrap();
        let state = worker.pool.get_state(0).unwrap();
        assert!(state.is_write_blocked());
        // Must not insert into pending_map and must not accept another chunk while blocked
        assert_eq!(state.measured_pending_count(), 0);
        assert_eq!(state.pending_count(), 1);
        assert!(!state.can_send());
        // No tx_bytes counted until the chunk actually completes writing
        assert_eq!(worker.stats.aggregate_global(Duration::from_secs(1)).tx_bytes, 0);

        // Unblock transport: process_responses writes remaining 12 bytes, records tx_bytes,
        // and reschedules conn 0 even though pending_count() drops to 0!
        {
            let mut guard = io.lock().unwrap();
            guard.capacity = None;
            guard.writable = true;
        }
        worker.process_responses(Duration::ZERO).unwrap();
        let state = worker.pool.get_state(0).unwrap();
        assert!(!state.is_write_blocked());
        assert_eq!(state.pending_count(), 0);
        assert!(state.is_on_heap(), "one-way completion must reschedule connection");
        assert_eq!(worker.stats.aggregate_global(Duration::from_secs(1)).tx_bytes, 16);

        // Second send round completes the remaining 16 bytes and hits byte limit
        worker.send_requests().unwrap();
        assert!(worker.all_protocols_done());
        assert_eq!(worker.stats.aggregate_global(Duration::from_secs(1)).tx_bytes, 32);
        let q = worker.stats.request_counts_global();
        assert_eq!((q.sent, q.one_way_sent, q.one_way_blocked_late), (0, 0, 0));
    }

    #[test]
    fn time_based_warmup_suppresses_stats_and_invokes_on_measurement_start() {
        let factory = FakeFactory::default();
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::None);
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_secs(5),
            conn_count: 1,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let proto = OneWayProtocol {
            chunk_size: 1024,
            limit: Some(4096),
            ..Default::default()
        };
        let mut worker = Worker::new(
            &factory,
            proto,
            stats,
            config,
            Box::new(UniformPolicyScheduler::closed_loop()),
        )
        .unwrap();
        worker.set_warmup(Duration::from_millis(30));
        worker.set_unbounded_duration(true);
        worker.run().unwrap();

        let proto = worker.protocols.get(&0).unwrap();
        assert_eq!(proto.measurement_starts, 1);
        assert!(proto.is_done());

        // Total bytes sent on the wire must exceed 4096 (warmup + 4096 measured)
        let wire_bytes: usize = factory.0.lock().unwrap().sent.iter().map(Vec::len).sum();
        assert!(
            wire_bytes > 4096,
            "expected warmup traffic before measurement, got {wire_bytes}"
        );

        // Measured stats must contain ONLY the 4096 measurement bytes
        let agg = worker.stats.aggregate_global(Duration::from_secs(1));
        assert_eq!(agg.tx_bytes, 4096);
    }

    #[test]
    fn idle_hold_waits_polls_and_discards_inbound_without_late_responses() {
        let factory = FakeFactory::default();
        let io = factory.0.clone();
        // Queue a stray inbound frame that arrives during idle_hold
        io.lock().unwrap().responses.push_back(Ok(vec![1, 2, 3, 4, 5, 6, 7, 8]));

        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::None);
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_millis(10),
            conn_count: 1,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let proto = OneWayProtocol {
            chunk_size: 64,
            limit: Some(64),
            ..Default::default()
        };
        let mut worker = Worker::new(
            &factory,
            proto,
            stats,
            config,
            Box::new(UniformPolicyScheduler::closed_loop()),
        )
        .unwrap();
        worker.set_idle_hold(Duration::from_millis(40), None);
        let started = std::time::Instant::now();
        worker.run().unwrap();
        let elapsed = started.elapsed();

        assert!(
            elapsed >= Duration::from_millis(35),
            "expected idle_hold >= 35ms, elapsed={elapsed:?}"
        );
        let guard = io.lock().unwrap();
        assert!(guard.closed, "connections must close after idle_hold");
        assert!(guard.responses.is_empty(), "inbound data must be drained during idle_hold");
        assert!(
            guard
                .timeouts
                .iter()
                .any(|&t| t > Duration::ZERO && t <= Duration::from_millis(10)),
            "idle_hold must poll with capped timeout <= 10ms, got {:?}",
            guard.timeouts
        );
        drop(guard);

        let counts = worker.stats.request_counts_global();
        assert_eq!(counts.late_responses, 0);
        assert_eq!(counts.errors, 0);
        let agg = worker.stats.aggregate_global(Duration::from_secs(1));
        assert_eq!(agg.tx_bytes, 64);
        assert_eq!(agg.rx_bytes, 0);
    }

    #[test]
    fn idle_hold_barrier_abort_unblocks_waiting_peer_without_deadlock() {
        let barrier = Arc::new(IdleHoldBarrier::new(2));
        let peer_barrier = Arc::clone(&barrier);

        let factory = FakeFactory::default();
        let io = factory.0.clone();
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::None);
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_millis(10),
            conn_count: 1,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let proto = OneWayProtocol {
            chunk_size: 64,
            limit: Some(64),
            ..Default::default()
        };
        let mut worker = Worker::new(
            &factory,
            proto,
            stats,
            config,
            Box::new(UniformPolicyScheduler::closed_loop()),
        )
        .unwrap();
        // Long idle_hold ensures we verify the worker skips the hold once aborted.
        worker.set_idle_hold(Duration::from_secs(5), Some(peer_barrier));

        let guard = barrier.guard();
        let started = std::time::Instant::now();
        let handle = std::thread::spawn(move || {
            worker.run().unwrap();
        });

        // Give the worker time to finish sending and enter the barrier, then
        // simulate a peer failing by dropping its RAII guard without arriving.
        std::thread::sleep(Duration::from_millis(25));
        drop(guard);

        handle.join().expect("peer worker must unblock cleanly on barrier abort");
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "aborted idle_hold must skip hold and return immediately, elapsed={elapsed:?}"
        );
        assert!(
            io.lock().unwrap().closed,
            "connections must still close cleanly after aborted idle_hold"
        );
    }

    #[test]
    fn measurement_hook_fires_once_after_all_threads_preload_and_after_measurement() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = listener.local_addr().unwrap();
        let runtime = crate::threading::ThreadingRuntime::new(2);
        let server =
            thread::spawn(move || recording_echo_server(listener, 4, 2, Duration::from_millis(30)));

        let start_count = Arc::new(AtomicUsize::new(0));
        let end_count = Arc::new(AtomicUsize::new(0));
        let start_at = Arc::new(std::sync::Mutex::new(None));
        let end_at = Arc::new(std::sync::Mutex::new(None));

        let hook = Arc::new(MeasurementHook::new(
            2,
            {
                let start_count = Arc::clone(&start_count);
                let start_at = Arc::clone(&start_at);
                move || {
                    start_count.fetch_add(1, Ordering::SeqCst);
                    *start_at.lock().unwrap() =
                        Some((std::time::Instant::now(), timing::time_ns()));
                    Ok(())
                }
            },
            {
                let end_count = Arc::clone(&end_count);
                let end_at = Arc::clone(&end_at);
                move || {
                    end_count.fetch_add(1, Ordering::SeqCst);
                    *end_at.lock().unwrap() = Some(std::time::Instant::now());
                }
            },
        ));

        let epochs = runtime
            .run_workers_with_start(move |_, start| {
                let mut stats = TupleStatsCollector::default();
                stats.register_group_policy(0, SamplingPolicy::Unlimited);
                let protocol = FakeProtocol { preload: 2, ..Default::default() };
                let config = WorkerConfig {
                    target,
                    duration: Duration::from_millis(40),
                    conn_count: 2,
                    max_pending_per_conn: 4,
                    drain_timeout: DEFAULT_DRAIN_TIMEOUT,
                };
                let factory = TcpTransportFactory::default();
                let mut worker = Worker::with_closed_loop(&factory, protocol, stats, config)?;
                worker.set_measurement_hook(Some(Arc::clone(&hook)));
                worker.run_with_start(start)?;
                Ok(worker.stats.experiment_start_ns())
            })
            .unwrap();

        let log = server.join().unwrap();
        let log = log.lock().unwrap();
        let last_preload_reply = log.iter().filter(|e| e.0 < 2).map(|e| e.2).max().unwrap();
        let first_measured_req = log.iter().filter(|e| e.0 >= 2).map(|e| e.1).min().unwrap();
        let last_measured_reply = log.iter().filter(|e| e.0 >= 2).map(|e| e.2).max().unwrap();
        assert_eq!(log.iter().filter(|e| e.0 < 2).count(), 4, "each thread preloads 2 requests");

        assert_eq!(start_count.load(Ordering::SeqCst), 1, "on_start must fire exactly once");
        assert_eq!(end_count.load(Ordering::SeqCst), 1, "on_end must fire exactly once");

        let (start_at, notified) = start_at.lock().unwrap().expect("on_start recorded a timestamp");
        assert_eq!(epochs[0], epochs[1]);
        assert!(epochs[0] >= notified + crate::threading::START_DELAY_NS);
        assert!(first_measured_req >= start_at);
        let end_at = end_at.lock().unwrap().expect("on_end recorded a timestamp");
        assert!(
            start_at >= last_preload_reply,
            "on_start fired before every thread finished preloading"
        );
        assert!(
            start_at < last_measured_reply,
            "on_start must fire before measurement responses finish"
        );
        assert!(end_at > start_at, "on_end must fire after on_start");
        assert!(end_at >= first_measured_req, "on_end must fire after measurement traffic began");
    }

    #[test]
    fn run_at_waits_for_a_late_hook_participant_before_reading_the_port() {
        let hook = Arc::new(MeasurementHook::new(2, || Ok(()), || {}));
        let port = FakeFactory::default().0;
        port.lock().unwrap().nic_tx_port = Some(3);
        let epochs = crate::threading::ThreadingRuntime::new(2)
            .run_workers_generic(move |id| {
                let factory = if id == 0 {
                    FakeFactory(Arc::clone(&port))
                } else {
                    // Queue 0 has reached the window with no warmup. This
                    // queue has not even entered run_at yet.
                    wait_for(&port, "poll at the window", |io| !io.poll_times.is_empty())?;
                    FakeFactory::default()
                };
                let mut worker =
                    fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
                worker.config.duration = Duration::ZERO;
                worker.set_warmup(Duration::from_millis(id as u64 * 5));
                worker.set_measurement_hook(Some(Arc::clone(&hook)));
                let start = timing::time_ns();
                worker.run_at(start)?;
                Ok((
                    start,
                    worker.stats.experiment_start_ns(),
                    port.lock().unwrap().nic_tx_reads[0],
                ))
            })
            .unwrap();
        assert_eq!(epochs[0].1, epochs[1].1);
        let read = epochs[0].2;
        assert!(read.started_ns >= epochs[1].0 + 5_000_000);
        assert!(read.ended_ns < epochs[0].1);
    }

    #[test]
    fn measurement_hook_fires_after_warmup_and_before_idle_hold_and_close() {
        use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

        let factory = FakeFactory::default();
        let io = factory.0.clone();
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::None);
        let warmup = Duration::from_millis(30);
        let duration = Duration::from_millis(20);
        let idle_hold = Duration::from_millis(50);
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration,
            conn_count: 1,
            max_pending_per_conn: 1,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let proto = OneWayProtocol { chunk_size: 64, ..Default::default() };
        let mut worker = Worker::new(
            &factory,
            proto,
            stats,
            config,
            Box::new(UniformPolicyScheduler::closed_loop()),
        )
        .unwrap();
        worker.set_warmup(warmup);
        worker.set_idle_hold(idle_hold, None);

        let start_count = Arc::new(AtomicUsize::new(0));
        let end_count = Arc::new(AtomicUsize::new(0));
        let start_ns = Arc::new(AtomicU64::new(0));
        let end_ns = Arc::new(AtomicU64::new(0));
        let closed_at_end = Arc::new(AtomicBool::new(true));

        let hook = Arc::new(MeasurementHook::new(
            1,
            {
                let start_count = Arc::clone(&start_count);
                let start_ns = Arc::clone(&start_ns);
                move || {
                    start_count.fetch_add(1, Ordering::SeqCst);
                    start_ns.store(timing::time_ns(), Ordering::SeqCst);
                    Ok(())
                }
            },
            {
                let end_count = Arc::clone(&end_count);
                let end_ns = Arc::clone(&end_ns);
                let closed_at_end = Arc::clone(&closed_at_end);
                let io = Arc::clone(&io);
                move || {
                    end_count.fetch_add(1, Ordering::SeqCst);
                    end_ns.store(timing::time_ns(), Ordering::SeqCst);
                    closed_at_end.store(io.lock().unwrap().closed, Ordering::SeqCst);
                }
            },
        ));
        worker.set_measurement_hook(Some(hook));

        let run_start_ns = timing::time_ns();
        worker.run_at(run_start_ns).unwrap();
        let run_end_ns = timing::time_ns();

        assert_eq!(start_count.load(Ordering::SeqCst), 1);
        assert_eq!(end_count.load(Ordering::SeqCst), 1);

        let start_hook_ns = start_ns.load(Ordering::SeqCst);
        let end_hook_ns = end_ns.load(Ordering::SeqCst);
        assert!(
            start_hook_ns.saturating_sub(run_start_ns) >= warmup.as_nanos() as u64,
            "on_start must fire after warmup elapses"
        );
        assert!(end_hook_ns >= start_hook_ns, "on_end must fire after on_start");
        assert!(
            run_end_ns.saturating_sub(end_hook_ns) >= idle_hold.as_nanos() as u64,
            "on_end must fire before idle_hold elapses"
        );
        assert!(
            !closed_at_end.load(Ordering::SeqCst),
            "on_end must fire before connections close"
        );
        assert!(io.lock().unwrap().closed, "connections must close after idle_hold completes");
    }

    #[test]
    fn nic_port_tx_is_read_before_the_window_opens_and_after_its_drain() {
        use std::sync::atomic::{AtomicU64, Ordering};

        // (preload requests, warmup, sends before the first reading, sends
        // between the readings): each way into the window
        let cases = [
            (0, Duration::ZERO, 0, 1),
            (1, Duration::ZERO, 1, 1),
            // The warmup request stays pending through the window.
            (0, Duration::from_millis(10), 1, 0),
        ];
        for (preload, warmup, before, between) in cases {
            let case = format!("preload {preload}, warmup {warmup:?}");
            // Time off the CPU doesn't count, so the window's send is made
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            {
                let mut io = factory.0.lock().unwrap();
                io.ntcp = true;
                io.nic_tx_port = Some(3);
                if !warmup.is_zero() {
                    io.nic_rx_drops = Some(("DPDK port 3".into(), first_send_drops));
                }
                if preload > 0 {
                    io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
                }
            }
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
            worker.protocols.get_mut(&0).unwrap().preload = preload;
            worker.config.duration = Duration::from_millis(10);
            worker.config.drain_timeout = Duration::from_secs(5);
            worker.set_warmup(warmup);
            let start_hook_ns = Arc::new(AtomicU64::new(0));
            let end_hook_ns = Arc::new(AtomicU64::new(0));
            let hook = MeasurementHook::new(
                1,
                {
                    let start_hook_ns = Arc::clone(&start_hook_ns);
                    move || {
                        timing::test_clock::advance(Duration::from_millis(30));
                        start_hook_ns.store(timing::time_ns(), Ordering::SeqCst);
                        Ok(())
                    }
                },
                {
                    let end_hook_ns = Arc::clone(&end_hook_ns);
                    let io = Arc::clone(&factory.0);
                    // The request still pending gets its reply in the drain
                    move || {
                        end_hook_ns.store(timing::time_ns(), Ordering::SeqCst);
                        let mut io = io.lock().unwrap();
                        let reply = io.sent.last().unwrap()[..8].to_vec();
                        io.responses.push_back(Ok(reply));
                    }
                },
            );
            worker.set_measurement_hook(Some(Arc::new(hook)));
            // A start shortly in the future, as the start gate sets it
            worker.run_at(timing::time_ns() + 5_000_000).unwrap();

            let io = factory.0.lock().unwrap();
            let [first, last] = io.nic_tx_reads[..] else {
                panic!("{case}: reads {:?}", io.nic_tx_reads);
            };
            assert_eq!(first.sent, before, "{case}");
            if !warmup.is_zero() {
                assert_eq!(io.nic_rx_reads[0].sent, before, "{case}");
                assert!(io.nic_rx_reads[0].ended_ns < start_hook_ns.load(Ordering::SeqCst));
                assert!(worker.nic_rx_drops_window().is_some());
            }
            assert!(start_hook_ns.load(Ordering::SeqCst) < worker.stats.experiment_start_ns());
            assert!(first.ended_ns < start_hook_ns.load(Ordering::SeqCst), "{case}");
            assert!(first.ended_ns < worker.stats.experiment_start_ns(), "{case}");
            assert!(last.started_ns > end_hook_ns.load(Ordering::SeqCst), "{case}");
            assert_eq!(last.responses, 0, "{case}: the drain received the last reply");
            assert_eq!(last.tx_polls, io.tx_polls, "{case}: TX timestamps were polled first");
            assert_eq!(last.sent - first.sent, between, "{case}");
            assert_eq!(worker.stats.request_counts_global().timed_out, 0, "{case}");
            let (start, end) = worker.take_ntcp_window().unwrap();
            assert_eq!(start.dpdk_port_tx, Some((3, Some(first.sent as u64))), "{case}");
            assert_eq!(end.dpdk_port_tx, Some((3, Some(last.sent as u64))), "{case}");
        }
    }

    /// Each connection counts the bytes its transport took and returned in
    /// all, and from the window's start, after warmup, to its end, before
    /// the drain
    #[test]
    fn connections_count_their_bytes_in_all_and_in_the_window() {
        use crate::connection::ConnectionBytes;

        /// Queue a reply to the last request on each of `connections`
        fn reply(io: &std::sync::Mutex<FakeIo>, connections: &[usize]) {
            let mut io = io.lock().unwrap();
            for &connection in connections {
                let last = io.sent_on.iter().rposition(|&id| id == connection).unwrap();
                let reply = io.sent[last][..8].to_vec();
                io.responses.push_back(Ok(reply));
                io.response_ids.push(connection);
            }
        }

        let factory = FakeFactory::default();
        // Connection 0's first request is answered in warmup
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        let mut worker = two_connection_worker(&factory);
        worker.protocols.get_mut(&0).unwrap().padding = 8;
        worker.protocols.get_mut(&0).unwrap().verified = Some(0);
        worker.config.duration = Duration::from_millis(50);
        worker.config.drain_timeout = Duration::from_secs(5);
        worker.set_warmup(Duration::from_millis(50));
        // Connection 0's warmup request left pending is answered in the
        // window; the last request on each connection in the drain
        let hook = MeasurementHook::new(
            1,
            {
                let io = Arc::clone(&factory.0);
                move || {
                    reply(&io, &[0]);
                    Ok(())
                }
            },
            {
                let io = Arc::clone(&factory.0);
                move || reply(&io, &[0, 1])
            },
        );
        worker.set_measurement_hook(Some(Arc::new(hook)));
        worker.run_at(timing::time_ns() + 5_000_000).unwrap();

        // Requests of 16 bytes, replies of 8: two requests and a reply on
        // connection 0 and a request on connection 1 in warmup, then a reply
        // and a request on connection 0 in the window
        let io = factory.0.lock().unwrap();
        assert_eq!(io.sent_on, [0, 1, 0, 0]);
        assert!(io.sent.iter().all(|request| request.len() == 16));
        assert!(io.responses.is_empty(), "the drain read every reply");
        let bytes = |sent, received| ConnectionBytes { sent, received };
        let reports: Vec<_> = worker
            .connection_reports()
            .iter()
            .map(|report| {
                // Only a warmup reply arrived in the window. The measured reply came later.
                assert_eq!(report.window_requests_completed, Some(0));
                (report.connection_id, report.bytes, report.window_bytes, report.requests_sent)
            })
            .collect();
        assert_eq!(
            reports,
            [
                (0, bytes(3 * 16, 3 * 8), Some(bytes(16, 8)), 3),
                (1, bytes(16, 8), Some(bytes(0, 0)), 1),
            ]
        );
        // All four replies were verified. Only the measured request, which
        // was answered in the drain, contributes to measured coverage.
        let verified = worker.verification_reports()[0].1.verified;
        assert_eq!(verified, 4);
        assert_eq!(worker.stats.request_counts(0).completed, 1);
        assert_eq!(worker.verification_coverage(0, verified), Some(1));
        // A missing check cannot hide behind the three warmup replies.
        assert_eq!(worker.verification_coverage(0, verified - 1), Some(0));
        // The window's sends are its measured requests
        assert_eq!(worker.stats.aggregate_global(Duration::from_secs(1)).tx_bytes, 16);
    }

    /// Run worker `id` of [`a_slow_nic_read_delays_no_window_start`] from
    /// `start`: worker 0 publishes a NIC port whose reads take `read_ns`.
    /// Returns when it was called, before it arrives at the start gate, its
    /// window's start and its reads.
    fn run_slow_read_worker(
        id: usize,
        start: StartTicket,
        ticket: Option<PreloadTicket>,
        (preload, warmup, read_ns): (u64, Duration, u64),
    ) -> Result<(u64, u64, Vec<crate::connection::test_support::NicTxRead>)> {
        let called_ns = timing::time_ns();
        let factory = FakeFactory::default();
        {
            let mut io = factory.0.lock().unwrap();
            io.ntcp = true;
            if id == 0 {
                io.nic_tx_port = Some(3);
                io.nic_tx_delay = Duration::from_nanos(read_ns);
            }
            if preload > 0 {
                io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            }
        }
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.protocols.get_mut(&0).unwrap().preload = preload;
        worker.config.duration = Duration::from_millis(10);
        worker.stats = TupleStatsCollector::new(SamplingPolicy::default(), worker.config.duration);
        worker.stats.set_keep_records(true);
        worker.stats.register_group_policy(0, SamplingPolicy::default());
        // The port owner finishes first. Its counters also cover the other queue.
        worker.set_warmup(if id == 0 { warmup / 2 } else { warmup });
        worker.set_warmup_preparation(ticket);
        worker.run_with_start(start)?;
        let reads = factory.0.lock().unwrap().nic_tx_reads.clone();
        Ok((called_ns, worker.stats.experiment_start_ns(), reads))
    }

    /// A NIC read slower than the start delay delays no worker's window: its
    /// worker reads before it arrives where the shared start is set, so every
    /// worker's window starts at one time, the start delay after the read,
    /// with or without an ordered reservation
    #[test]
    fn a_slow_nic_read_delays_no_window_start() {
        let read_ns = 3 * crate::threading::START_DELAY_NS;
        let warmup = Duration::from_millis(10);
        // (preload requests, warmup, explicit preparation ticket)
        let cases = [
            (0, Duration::ZERO, false),
            (1, Duration::ZERO, false),
            (0, warmup, true),
            (0, warmup, false),
        ];
        for (preload, warmup, prepare) in cases {
            let case = format!("preload {preload}, warmup {warmup:?}, prepare {prepare}");
            let runtime = crate::threading::ThreadingRuntime::new(2);
            let results = runtime
                .run_workers_with_preparation(prepare, move |id, start, ticket| {
                    run_slow_read_worker(id, start, ticket, (preload, warmup, read_ns))
                })
                .unwrap();
            let [(called, start, reads), (other_called, other_start, other_reads)] = &results[..]
            else {
                panic!("{case}: {results:?}");
            };
            assert_eq!(start, other_start, "{case}");
            assert!(other_reads.is_empty(), "{case}: {other_reads:?}");
            let [first, _] = reads[..] else {
                panic!("{case}: reads {reads:?}");
            };
            assert!(first.ended_ns - first.started_ns >= read_ns, "{case}: {first:?}");
            if !warmup.is_zero() {
                // The read follows the warmup, which starts the start delay
                // after the last arrival at the start gate, or later. How many
                // requests the warmup sent doesn't tell: a worker that gets no
                // CPU for all of it sends none.
                let warmup_end = called.max(other_called)
                    + crate::threading::START_DELAY_NS
                    + warmup.as_nanos() as u64;
                assert!(first.started_ns >= warmup_end, "{case}: {first:?}, {warmup_end}");
            } else {
                // It follows the preload.
                assert_eq!(first.sent as u64, preload, "{case}");
            }
            let after = crate::threading::START_DELAY_NS;
            assert!(*start >= first.ended_ns + after, "{case}: {first:?}, start {start}");
        }
    }

    /// Run a closed-loop worker for 10 ms after `preload` requests, over a
    /// fake whose NIC counts the receive drops `drops` makes of it at each
    /// read, on DPDK port 3, or counts none; the window's last request gets
    /// its reply in the drain
    fn run_with_rx_drops(
        preload: u64,
        drops: Option<RxDrops>,
    ) -> (Result<()>, Worker<FakeGroup, FakeProtocol>, FakeFactory) {
        // Time off the CPU doesn't count, so the window's send is made
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        {
            let mut io = factory.0.lock().unwrap();
            io.nic_rx_drops = drops.map(|drops| ("DPDK port 3".to_string(), drops));
            if preload > 0 {
                io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            }
        }
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.protocols.get_mut(&0).unwrap().preload = preload;
        worker.config.duration = Duration::from_millis(10);
        worker.config.drain_timeout = Duration::from_secs(5);
        let io = Arc::clone(&factory.0);
        let hook = MeasurementHook::new(
            1,
            || Ok(()),
            move || {
                let mut io = io.lock().unwrap();
                let reply = io.sent.last().unwrap()[..8].to_vec();
                io.responses.push_back(Ok(reply));
            },
        );
        worker.set_measurement_hook(Some(Arc::new(hook)));
        let result = worker.run_at(timing::time_ns() + 5_000_000);
        (result, worker, factory)
    }

    /// Receive drops of the first request sent: the preload's, before the
    /// window, if there is one
    fn first_send_drops(io: &FakeIo) -> Option<NicRxDrops> {
        let sent = u64::from(!io.sent.is_empty());
        Some(NicRxDrops {
            rx_missed: NicCount::Measured(100 + 5 * sent),
            rx_missed_source: None,
            rx_nombuf: 7 + 2 * sent,
        })
    }

    /// The fakes' `rx_missed_source`
    const SYSFS: &str = "/sys/class/infiniband/mlx5_0/ports/1/hw_counters/out_of_buffer";

    /// The NIC's reason for not measuring `rx_missed`, in the fakes
    const UNMEASURED: &str = "the mlx5 firmware refused the DevX q-counter";

    /// [`first_send_drops`] with `rx_missed` unmeasured
    fn first_send_drops_unmeasured(io: &FakeIo) -> Option<NicRxDrops> {
        let rx_missed = NicCount::Unmeasured(UNMEASURED.to_string());
        Some(NicRxDrops { rx_missed, ..first_send_drops(io)? })
    }

    /// The reads take milliseconds, in which a server that waits for the
    /// acknowledgment of its last response may send it again and again
    #[test]
    fn nic_counters_are_read_once_the_last_responses_are_acknowledged() {
        for scanning in [false, true] {
            let factory = FakeFactory::default();
            {
                let mut io = factory.0.lock().unwrap();
                (io.echo, io.ntcp, io.nic_tx_port) = (true, true, Some(3));
                io.nic_rx_drops = Some(("DPDK port 3".to_string(), |_| {
                    Some(NicRxDrops {
                        rx_missed: NicCount::Measured(0),
                        rx_missed_source: None,
                        rx_nombuf: 0,
                    })
                }));
            }
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
            worker.config.duration = Duration::from_millis(5);
            worker.scanning = scanning;
            // The connections stay open between the loads of a scan
            for load in 0..1 + usize::from(scanning) {
                worker.run_at(timing::time_ns() + 5_000_000).unwrap();
                let io = factory.0.lock().unwrap();
                assert_eq!(io.closed, !scanning);
                // The drain came first
                assert_eq!(io.settled, vec![0; load + 1]);
                for reads in [&io.nic_tx_reads, &io.nic_rx_reads] {
                    let settled: Vec<_> = reads[2 * load..].iter().map(|r| r.settled).collect();
                    assert_eq!(settled, [load, load + 1], "scanning: {scanning}");
                }
            }
        }
    }

    fn missed<const N: u64>(_: &FakeIo) -> Option<NicRxDrops> {
        Some(NicRxDrops {
            rx_missed: NicCount::Measured(N),
            rx_missed_source: None,
            rx_nombuf: 0,
        })
    }

    /// Called with the transports of worker 0 and worker 1
    type BeforeDrain = fn(&SharedIo, &SharedIo);

    /// Run a scan's load without traffic on two workers, of which worker 0
    /// reads the port's counters. Once it settled and polls on, worker 1
    /// calls `before_drain` with both transports, then drains. Returns each
    /// worker's receive drops and the port's transport.
    fn run_with_late_drain(
        before_drain: BeforeDrain,
    ) -> (Result<Vec<Option<NicRxDropsWindow>>>, SharedIo) {
        let port = FakeFactory::default().0;
        {
            let mut io = port.lock().unwrap();
            (io.ntcp, io.nic_tx_port) = (true, Some(3));
            io.nic_rx_drops = Some(("DPDK port 3".to_string(), missed::<0>));
        }
        let owner = Arc::clone(&port);
        let runtime = crate::threading::ThreadingRuntime::new(2);
        let result = runtime.run_workers_with_start(move |id, start| {
            let (port, other) = (Arc::clone(&owner), FakeFactory::default().0);
            let factory = FakeFactory(Arc::clone(if id == 0 { &port } else { &other }));
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
            worker.config.duration = Duration::ZERO;
            // Only worker 1's load calls the end of its hook, before its drain
            worker.scanning = id == 0;
            let hook = MeasurementHook::new(
                1,
                || Ok(()),
                move || {
                    wait_for(&port, "settle", |io| !io.settled.is_empty()).unwrap();
                    let polls = port.lock().unwrap().poll_times.len();
                    wait_for(&port, "await its peer", |io| io.poll_times.len() > polls + 1)
                        .unwrap();
                    before_drain(&port, &other);
                },
            );
            worker.set_measurement_hook(Some(Arc::new(hook)));
            worker.run_with_start(start)?;
            Ok(worker.nic_rx_drops_window().cloned())
        });
        (result, port)
    }

    /// A port's owner without traffic reports the frames that the port drops
    /// while another worker has yet to settle, and reads each counter once at
    /// either edge
    #[test]
    fn port_counters_are_read_once_every_worker_settled() {
        let (result, port) = run_with_late_drain(|port, _| {
            port.lock().unwrap().nic_rx_drops = Some(("DPDK port 3".to_string(), missed::<5>));
        });
        let drops = result.unwrap();
        assert_eq!(drops[0].as_ref().unwrap().rx_missed, NicCount::Measured(5));
        assert_eq!(drops[1], None);
        let io = port.lock().unwrap();
        for reads in [&io.nic_tx_reads, &io.nic_rx_reads] {
            // The owner settled again after it polled
            let settled: Vec<_> = reads.iter().map(|read| read.settled).collect();
            assert_eq!(settled, [0, 2]);
        }
    }

    /// A worker that fails or panics before it settled ends the wait of the
    /// port's owner, and the run's error is its own
    #[test]
    fn a_failure_in_the_drain_ends_the_port_owners_wait() {
        let cases: [(BeforeDrain, &str); 2] = [
            (
                |_, other| {
                    other.lock().unwrap().tx_error =
                        Some(|| xylem_transport::Error::Io(std::io::Error::other("boom")));
                },
                "I/O error: boom",
            ),
            (|_, _| panic!("boom"), "Error: Thread panicked: "),
        ];
        for (fail, message) in cases {
            let error = run_with_late_drain(fail).0.unwrap_err().to_string();
            assert!(error.starts_with(message), "{error}");
        }
    }

    #[test]
    fn nic_rx_drops_before_the_window_opens_pass() {
        let (result, worker, factory) = run_with_rx_drops(1, Some(first_send_drops));
        result.unwrap();
        let window = NicRxDropsWindow {
            scope: "DPDK port 3".to_string(),
            rx_missed: NicCount::Measured(0),
            rx_missed_source: None,
            rx_nombuf: 0,
        };
        assert_eq!(worker.nic_rx_drops_window(), Some(&window));
        let io = factory.0.lock().unwrap();
        let [first, last] = io.nic_rx_reads[..] else {
            panic!("reads {:?}", io.nic_rx_reads);
        };
        // After the preload request, and after the window's drain
        assert_eq!(first.sent, 1);
        assert_eq!(last.responses, 0);
        assert!(last.sent > first.sent, "{first:?} {last:?}");
        assert!(io.closed);
    }

    /// The same drops in the window fail the run, once its connections
    /// closed, naming the scope and both counts; the client failed
    #[test]
    fn nic_rx_drops_in_the_window_fail_the_run() {
        let (result, worker, factory) = run_with_rx_drops(0, Some(first_send_drops));
        let error = result.unwrap_err();
        assert_eq!(
            error.to_string(),
            "I/O error: Thread 0: client NIC dropped 5 received frames (rx_missed) and found \
             no receive buffer 2 times (rx_nombuf) during the NIC counter interval on DPDK port \
             3: the instrument, not the server, lost them"
        );
        let failure = worker.failure(&error);
        assert_eq!((failure.source, failure.connection), (FailureSource::Local, None));
        let io = factory.0.lock().unwrap();
        let [first, last] = io.nic_rx_reads[..] else {
            panic!("reads {:?}", io.nic_rx_reads);
        };
        assert_eq!((first.sent, last.responses), (0, 0));
        assert!(io.closed, "the run failed before it closed its connections");
    }

    #[test]
    fn a_scan_continues_past_rx_missed_and_fails_on_rx_nombuf() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        {
            let mut io = factory.0.lock().unwrap();
            io.echo = true;
            io.nic_rx_drops = Some(("DPDK port 3".to_string(), |io| {
                // Each load settles once, between its two reads
                let loads = io.settled.len();
                Some(NicRxDrops {
                    rx_missed: NicCount::Measured([100, 105, 105, 105][loads]),
                    rx_missed_source: Some(SYSFS.to_string()),
                    rx_nombuf: [7, 7, 7, 8][loads],
                })
            }));
        }
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.config.duration = Duration::from_millis(5);
        worker.scanning = true;
        for missed in [5, 0] {
            worker.run_at(timing::time_ns() + 5_000_000).unwrap();
            let window = worker.nic_rx_drops_window().unwrap();
            assert_eq!((&window.rx_missed, window.rx_nombuf), (&NicCount::Measured(missed), 0));
            assert_eq!(window.rx_missed_source.as_deref(), Some(SYSFS));
        }
        assert!(worker.run_at(timing::time_ns() + 5_000_000).is_err());
    }

    #[test]
    fn an_unreadable_nic_rx_drop_counter_fails_the_run() {
        let cases: [(RxDrops, &str); 2] = [
            (|io| io.sent.is_empty().then(|| first_send_drops(io)).flatten(), "end"),
            (|_| None, "start and end"),
        ];
        for (drops, edges) in cases {
            let (result, _worker, factory) = run_with_rx_drops(0, Some(drops));
            let error = result.unwrap_err().to_string();
            assert_eq!(
                error,
                format!(
                    "I/O error: Thread 0: cannot read the client NIC's receive drops \
                     (rx_missed, rx_nombuf) on DPDK port 3 at the NIC counter interval's {edges}, \
                     so the run cannot show that the instrument lost no received frames"
                )
            );
            assert_eq!(factory.0.lock().unwrap().nic_rx_reads.len(), 2, "{edges}");
        }
    }

    #[test]
    fn a_nic_without_rx_drop_counters_passes() {
        let (result, worker, factory) = run_with_rx_drops(0, None);
        result.unwrap();
        assert!(factory.0.lock().unwrap().nic_rx_reads.is_empty());
        assert_eq!(worker.nic_rx_drops_window(), None);
    }

    /// An `rx_missed` the NIC does not measure leaves the window's
    /// `rx_nombuf` to check, and the window keeps the reason; the end's log
    /// line says it is unmeasured, never that no frames were lost
    #[test]
    fn an_unmeasured_rx_missed_passes_on_rx_nombuf() {
        let log = CapturedLog::default();
        let subscriber =
            tracing_subscriber::fmt().with_writer(log.clone()).with_ansi(false).finish();
        let (result, worker, _factory) = tracing::subscriber::with_default(subscriber, || {
            run_with_rx_drops(1, Some(first_send_drops_unmeasured))
        });
        result.unwrap();
        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert!(!log.contains("lost no received frames"), "{log}");
        assert!(
            log.contains(&format!(
                "The client NIC's receive drops on DPDK port 3 during the NIC counter interval: \
                 rx_nombuf unchanged, rx_missed unmeasured ({UNMEASURED}), so frames the NIC \
                 dropped are not counted"
            )),
            "{log}"
        );
        let window = NicRxDropsWindow {
            scope: "DPDK port 3".to_string(),
            rx_missed: NicCount::Unmeasured(UNMEASURED.to_string()),
            rx_missed_source: None,
            rx_nombuf: 0,
        };
        assert_eq!(worker.nic_rx_drops_window(), Some(&window));

        let (result, worker, _factory) = run_with_rx_drops(0, Some(first_send_drops_unmeasured));
        assert_eq!(
            result.unwrap_err().to_string(),
            "I/O error: Thread 0: client NIC found no receive buffer 2 times (rx_nombuf) \
             during the NIC counter interval on DPDK port 3, whose rx_missed is not measured: \
             the instrument, not the server, lost frames"
        );
        assert_eq!(worker.nic_rx_drops_window(), None);
    }

    /// The window's start read warns once per thread, with the scope and
    /// the reason, however often it reads
    #[test]
    fn an_unmeasured_rx_missed_warns_once_at_the_start_read() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().nic_rx_drops =
            Some(("DPDK port 3".to_string(), first_send_drops_unmeasured));
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.set_thread_id(4);
        let log = CapturedLog::default();
        let subscriber =
            tracing_subscriber::fmt().with_writer(log.clone()).with_ansi(false).finish();
        tracing::subscriber::with_default(subscriber, || {
            worker.read_nic_rx_drops_start();
            worker.read_nic_rx_drops_start();
        });
        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = log.lines().filter(|line| line.contains("WARN")).collect();
        assert_eq!(lines.len(), 1, "{log}");
        assert!(
            lines[0].contains(&format!(
                "The client NIC does not measure rx_missed (received frames it dropped) on DPDK \
                 port 3: {UNMEASURED}. The NIC counter interval's receive-drop check counts only \
                 rx_nombuf, so it cannot show that the NIC dropped no received frames \
                 thread_id=4"
            )),
            "{log}"
        );
        assert_eq!(factory.0.lock().unwrap().nic_rx_reads.len(), 2);
    }

    #[test]
    fn nic_rx_drops_that_went_down_or_were_read_at_one_edge_fail() {
        let scope = || "AF_XDP ifindex 4 queue 1".to_string();
        let drops = |rx_missed, rx_nombuf| {
            let (rx_missed, rx_missed_source) = (NicCount::Measured(rx_missed), None);
            Some((scope(), Some(NicRxDrops { rx_missed, rx_missed_source, rx_nombuf })))
        };
        assert_eq!(nic_rx_drops_verdict(None, None, false), Ok(None));
        let window = NicRxDropsWindow {
            scope: scope(),
            rx_missed: NicCount::Measured(0),
            rx_missed_source: None,
            rx_nombuf: 0,
        };
        assert_eq!(nic_rx_drops_verdict(drops(3, 1), drops(3, 1), false), Ok(Some(window)));
        // Each counter alone
        let missed = nic_rx_drops_verdict(drops(3, 1), drops(4, 1), false).unwrap_err();
        assert!(
            missed.starts_with(
                "client NIC dropped 1 received frames (rx_missed) and found \
             no receive buffer 0 times"
            ),
            "{missed}"
        );
        assert!(missed.contains("on AF_XDP ifindex 4 queue 1: "), "{missed}");
        let nombuf = nic_rx_drops_verdict(drops(3, 1), drops(3, 2), false).unwrap_err();
        assert!(nombuf.contains("0 received frames (rx_missed)"), "{nombuf}");
        assert!(nombuf.contains("no receive buffer 1 times (rx_nombuf)"), "{nombuf}");
        // A read that failed as zeros
        assert_eq!(
            nic_rx_drops_verdict(drops(3, 1), drops(0, 0), false),
            Err("the client NIC's receive drop counters on AF_XDP ifindex 4 queue 1 went down \
                 during the NIC counter interval (rx_missed 3 to 0, rx_nombuf 1 to 0): a read \
                 failed or they were reset, so the run cannot show that the instrument lost no \
                 received frames"
                .to_string())
        );
        assert!(nic_rx_drops_verdict(drops(3, 1), drops(5, 0), false)
            .unwrap_err()
            .contains("went down"));
        for (start, end) in [(drops(3, 1), None), (None, drops(3, 1))] {
            let error = nic_rx_drops_verdict(start, end, false).unwrap_err();
            assert!(error.contains("were read at only one edge"), "{error}");
        }
        let unread = nic_rx_drops_verdict(Some((scope(), None)), drops(3, 1), false).unwrap_err();
        assert!(unread.contains("interval's start, so"), "{unread}");
    }

    #[test]
    fn an_rx_missed_unmeasured_at_both_edges_leaves_rx_nombuf_to_check() {
        let scope = || "DPDK port 0".to_string();
        let reason = |edge: &str| format!("the q-counter was refused ({edge})");
        let unmeasured = |edge, rx_nombuf| {
            let (rx_missed, rx_missed_source) = (NicCount::Unmeasured(reason(edge)), None);
            Some((scope(), Some(NicRxDrops { rx_missed, rx_missed_source, rx_nombuf })))
        };
        let measured = |source: Option<&str>| {
            let drops = NicRxDrops {
                rx_missed: NicCount::Measured(3),
                rx_missed_source: source.map(str::to_string),
                rx_nombuf: 1,
            };
            Some((scope(), Some(drops)))
        };
        // Passes on rx_nombuf, keeping the start's reason
        let window = NicRxDropsWindow {
            scope: scope(),
            rx_missed: NicCount::Unmeasured(reason("start")),
            rx_missed_source: None,
            rx_nombuf: 0,
        };
        assert_eq!(
            nic_rx_drops_verdict(unmeasured("start", 1), unmeasured("end", 1), false),
            Ok(Some(window))
        );
        // rx_nombuf still fails as it rose or went down
        assert_eq!(
            nic_rx_drops_verdict(unmeasured("start", 1), unmeasured("end", 4), false),
            Err("client NIC found no receive buffer 3 times (rx_nombuf) during the NIC counter \
                 interval on DPDK port 0, whose rx_missed is not measured: the instrument, not \
                 the server, lost frames"
                .to_string())
        );
        assert_eq!(
            nic_rx_drops_verdict(unmeasured("start", 1), unmeasured("end", 0), false),
            Err("the client NIC's receive drop counters on DPDK port 0 went down during the \
                 NIC counter interval (rx_missed not measured, rx_nombuf 1 to 0): a read failed \
                 or they were reset, so the run cannot show that the instrument lost no \
                 received frames"
                .to_string())
        );
        // Measured at one edge alone fails, whichever it is
        for (start, end, edge) in [
            (measured(None), unmeasured("end", 1), "end"),
            (unmeasured("start", 1), measured(None), "start"),
        ] {
            assert_eq!(
                nic_rx_drops_verdict(start, end, false),
                Err(format!(
                    "the client NIC's rx_missed on DPDK port 0 was measured at only one edge \
                     of the NIC counter interval (the other: {}), so the run cannot show that \
                     the instrument lost no received frames",
                    reason(edge)
                ))
            );
        }
        // The optional sysfs file may be missing at either edge
        for (start, end, edge) in [
            (measured(Some(SYSFS)), unmeasured("end", 1), "end"),
            (unmeasured("start", 1), measured(Some(SYSFS)), "start"),
        ] {
            let window = nic_rx_drops_verdict(start, end, false).unwrap().unwrap();
            assert_eq!(window.rx_missed, NicCount::Unmeasured(reason(edge)));
            assert_eq!(window.rx_missed_source, None);
        }
        // Counts from different sources cannot be subtracted
        assert!(nic_rx_drops_verdict(measured(Some(SYSFS)), measured(None), false).is_err());
        // An unmeasured rx_missed does not excuse a failed read
        let unread = nic_rx_drops_verdict(unmeasured("start", 1), Some((scope(), None)), false);
        assert!(unread.unwrap_err().contains("interval's end, so"));
    }

    #[test]
    fn measurement_hook_is_not_invoked_when_preload_fails() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let factory = FakeFactory::default();
        let mut worker = preload_worker(&factory);
        worker.protocols.get_mut(&0).unwrap().errors.insert(0, "NOT_STORED");
        factory.0.lock().unwrap().responses.push_back(Ok(0u64.to_le_bytes().to_vec()));

        let start_count = Arc::new(AtomicUsize::new(0));
        let end_count = Arc::new(AtomicUsize::new(0));
        let hook = Arc::new(MeasurementHook::new(
            1,
            {
                let start_count = Arc::clone(&start_count);
                move || {
                    start_count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            },
            {
                let end_count = Arc::clone(&end_count);
                move || {
                    end_count.fetch_add(1, Ordering::SeqCst);
                }
            },
        ));
        worker.set_measurement_hook(Some(hook));

        let err = worker.run().unwrap_err();
        assert!(err.to_string().contains("during preload"), "unexpected error: {err}");
        assert_eq!(
            start_count.load(Ordering::SeqCst),
            0,
            "on_start must not fire on preload error"
        );
        assert_eq!(end_count.load(Ordering::SeqCst), 0, "on_end must not fire on preload error");
    }

    #[test]
    fn measurement_hook_start_error_fails_run_and_skips_on_end() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let start_count = Arc::new(AtomicUsize::new(0));
        let end_count = Arc::new(AtomicUsize::new(0));
        let hook = Arc::new(MeasurementHook::new(
            2,
            {
                let start_count = Arc::clone(&start_count);
                move || {
                    start_count.fetch_add(1, Ordering::SeqCst);
                    Err(crate::Error::Other("evalsync measure_start failed".into()))
                }
            },
            {
                let end_count = Arc::clone(&end_count);
                move || {
                    end_count.fetch_add(1, Ordering::SeqCst);
                }
            },
        ));

        let runtime = crate::threading::ThreadingRuntime::new(2);
        let result = runtime.run_workers_with_start(move |_, start| {
            let factory = FakeFactory::default();
            let mut stats = TupleStatsCollector::default();
            stats.register_group_policy(0, SamplingPolicy::None);
            let config = WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_millis(10),
                conn_count: 1,
                max_pending_per_conn: 1,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            };
            let proto = OneWayProtocol { chunk_size: 64, ..Default::default() };
            let mut worker = Worker::new(
                &factory,
                proto,
                stats,
                config,
                Box::new(UniformPolicyScheduler::closed_loop()),
            )?;
            worker.set_measurement_hook(Some(Arc::clone(&hook)));
            let run = worker.run_with_start(start);
            assert!(worker.window_opened_ns.is_none());
            assert!(factory.0.lock().unwrap().sent.is_empty());
            run
        });

        let err = result.unwrap_err();
        assert!(
            matches!(err, crate::Error::Other(ref msg) if msg == "evalsync measure_start failed"),
            "unexpected error: {err:?}"
        );
        assert_eq!(start_count.load(Ordering::SeqCst), 1);
        assert_eq!(end_count.load(Ordering::SeqCst), 0, "on_end must not fire if on_start fails");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_schedstat_reads_run_and_wait() {
        assert_eq!(
            parse_schedstat("123456 7890 42\n"),
            Some(ThreadSchedstat { run_ns: 123456, wait_ns: 7890 })
        );
        assert_eq!(parse_schedstat("5 6"), Some(ThreadSchedstat { run_ns: 5, wait_ns: 6 }));
        assert_eq!(parse_schedstat(""), None);
        assert_eq!(parse_schedstat("123"), None);
        assert_eq!(parse_schedstat("12 -3 4"), None);
        assert_eq!(parse_schedstat("a 1 2"), None);
        read_thread_schedstat().unwrap();
    }

    #[test]
    fn send_lag_summary_is_none_for_closed_loop() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
        worker.config.duration = Duration::from_millis(10);
        worker.run().unwrap();
        assert!(worker.stats.request_counts_global().sent > 0);
        assert_eq!(worker.send_lag_summary(), None);
    }

    #[test]
    fn send_lag_summary_tracks_max_timestamp_and_invalid_wall_clock() {
        // Anchor a fresh schedule, then start the worker late so the
        // first arrivals go out >= 5ms late (> 100 us) right after the wall anchor.
        // The window ends once 16 were answered, or after the full second.
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        factory.0.lock().unwrap().echo = true;
        let mut worker =
            fake_worker(&factory, 32, Box::new(UniformPolicyScheduler::fixed_rate(1_000.0)));
        worker.protocols.get_mut(&0).unwrap().quota = Some(16);
        worker.config.duration = Duration::from_secs(1);
        let start = timing::time_ns();
        thread::sleep(Duration::from_millis(5));
        worker.run_at(start).unwrap();

        let summary = worker.send_lag_summary().expect("open-loop run produces send_lag summary");
        let stats_max = worker.stats.send_lag_global().max.expect("open-loop max lag");
        assert_eq!(summary.max, stats_max);
        assert!(summary.max >= Duration::from_millis(4), "max={:?}", summary.max);

        let (actual_start_us, actual_end_us) =
            worker.stats.actual_load_loop_unix_us().expect("valid wall clock");
        let max_at = summary.max_at_unix_us.expect("valid max_at_unix_us");
        assert!(
            actual_start_us <= max_at && max_at <= actual_end_us,
            "max_at={max_at} not in [{actual_start_us}, {actual_end_us}]"
        );
        let late_total: u64 = summary.late_sends_per_sec.iter().sum();
        assert!(late_total > 0);
        let counts = worker.stats.request_counts_global();
        assert_eq!(late_total, counts.late_sends);
        let split = summary.unblocked_late;
        assert_eq!(split.pdu_wait_upper_estimate, counts.pdu_wait_upper_estimate);
        assert_eq!(split.no_pdu_overlap + split.late_after_pdu_release, counts.client_late_sends());
        assert_eq!(
            split.no_pdu_overlap + split.pdu_wait_upper_estimate + split.late_after_pdu_release,
            counts.unblocked_late_sends
        );
        assert_eq!(summary.late_sends_per_sec.len(), 1);

        // Missing, reversed, or overflowing wall-clock samples omit max_at_unix_us.
        for (start_sample, end_sample) in [
            (None, Some(200)),
            (Some(100), None),
            (Some(200), Some(100)),
            (Some(100), Some(1 << 53)),
        ] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().live_timestamps = true;
            factory.0.lock().unwrap().echo = true;
            let mut worker =
                fake_worker(&factory, 16, Box::new(UniformPolicyScheduler::fixed_rate(1_000.0)));
            worker.protocols.get_mut(&0).unwrap().quota = Some(8);
            worker.config.duration = Duration::from_secs(1);
            let start = timing::time_ns();
            thread::sleep(Duration::from_millis(3));
            let mut samples = [start_sample, end_sample].into_iter();
            worker
                .run_at_with_clock(start, None, || samples.next().expect("sampled twice"))
                .unwrap();
            let summary = worker.send_lag_summary().expect("open-loop summary");
            assert_eq!(summary.max, worker.stats.send_lag_global().max.unwrap());
            assert_eq!(
                summary.max_at_unix_us, None,
                "invalid wall clock ({start_sample:?}, {end_sample:?}) must yield None"
            );
            assert_eq!(
                summary.late_sends_per_sec.iter().sum::<u64>(),
                worker.stats.request_counts_global().late_sends
            );
        }
    }

    #[test]
    fn send_lag_summary_buckets_late_sends_by_second() {
        // Second 0: stall 5ms before loop starts -> late sends land in bucket 0.
        // The window ends once 8 were answered, or after the full second.
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        factory.0.lock().unwrap().echo = true;
        let mut worker =
            fake_worker(&factory, 32, Box::new(UniformPolicyScheduler::fixed_rate(500.0)));
        worker.protocols.get_mut(&0).unwrap().quota = Some(8);
        worker.config.duration = Duration::from_secs(1);
        let start = timing::time_ns();
        thread::sleep(Duration::from_millis(5));
        worker.run_at(start).unwrap();
        let sec0 = worker.send_lag_summary().unwrap();
        assert_eq!(sec0.late_sends_per_sec.len(), 1);
        assert!(sec0.late_sends_per_sec[0] > 0);
        assert_eq!(sec0.late_sends_per_sec[0], worker.stats.request_counts_global().late_sends);

        // Second 1: stall 1.05s before loop starts with duration 2s, cut short once the
        // 11 arrivals of the stall were answered -> all backlogged late sends occur at
        // elapsed >= 1.05s (bucket 1), leaving bucket 0 at 0.
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        factory.0.lock().unwrap().echo = true;
        let mut worker =
            fake_worker(&factory, 32, Box::new(UniformPolicyScheduler::fixed_rate(10.0)));
        worker.protocols.get_mut(&0).unwrap().quota = Some(11);
        worker.config.duration = Duration::from_secs(2);
        let start = timing::time_ns();
        thread::sleep(Duration::from_millis(1_050));
        worker.run_at(start).unwrap();
        let sec1 = worker.send_lag_summary().unwrap();
        assert_eq!(sec1.late_sends_per_sec.len(), 2, "{:?}", sec1.late_sends_per_sec);
        assert_eq!(sec1.late_sends_per_sec[0], 0, "{:?}", sec1.late_sends_per_sec);
        assert!(sec1.late_sends_per_sec[1] > 0, "{:?}", sec1.late_sends_per_sec);
        assert_eq!(
            sec1.late_sends_per_sec.iter().sum::<u64>(),
            worker.stats.request_counts_global().late_sends
        );

        // Early stop trims pre-allocated trailing zero buckets to actual window length
        // while preserving any non-zero late sends.
        let mut tracker = ThreadSendLagTracker::default();
        let epoch_ns = 10_000_000_000_u64;
        tracker.start(epoch_ns, Some(Duration::from_secs(10)));
        tracker
            .set_wall_anchor(Some((1_700_000_000_000_000, epoch_ns)), Some(1_700_000_002_000_000));
        let at = |ns: u64| Some(epoch_ns + ns);
        let lag = |us| Some(Duration::from_micros(us));
        tracker.record(None, None, false, 0);
        assert_eq!(tracker.summary(), None);
        assert!(!tracker.record(Some(LATE_SEND_THRESHOLD), at(100_000_000), false, 0));
        // Blocked late sends still count in the time buckets.
        assert!(!tracker.record(lag(250), at(200_000_000), true, 0));
        assert_eq!(tracker.unblocked_late, UnblockedLateSends::default());
        tracker.record(lag(250), at(300_000_000), false, 0);
        // Only releases in (intended_ns, sent_ns] overlap the send.
        let sent_ns = epoch_ns + 999_999_999;
        tracker.record(lag(300), Some(sent_ns), false, sent_ns - 300_000);
        tracker.record(lag(300), Some(sent_ns), false, sent_ns + 1);
        assert_eq!(tracker.unblocked_late.no_pdu_overlap, 3);
        assert!(tracker.record(lag(300), Some(sent_ns), false, sent_ns));
        assert!(tracker.record(lag(300), Some(sent_ns), false, sent_ns - 100_000));
        assert_eq!(tracker.unblocked_late.pdu_wait_upper_estimate, 2);
        let sent_ns = epoch_ns + 1_250_000_000;
        assert!(!tracker.record(lag(5_000), Some(sent_ns), false, sent_ns - 100_001));
        tracker.set_measure_window_end(epoch_ns + 2_000_000_000);
        let summary = tracker.summary().unwrap();
        assert_eq!(summary.max, Duration::from_micros(5_000));
        assert_eq!(summary.max_at_unix_us, Some(1_700_000_001_250_000));
        assert_eq!(summary.late_sends_per_sec, vec![6, 1]);
        assert_eq!(
            summary.unblocked_late,
            UnblockedLateSends {
                no_pdu_overlap: 3,
                pdu_wait_upper_estimate: 2,
                late_after_pdu_release: 1,
            }
        );

        tracker.start(epoch_ns, None);
        assert_eq!(tracker.unblocked_late, UnblockedLateSends::default());
    }

    #[test]
    fn cap_blocked_sends_group_dispatch_when_cap_binds() {
        use crate::scheduler::FixedRatePolicy;
        for max_pending in [1, 2] {
            // Time off the CPU doesn't count, so each arrival goes out alone
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().live_timestamps = true;
            // 2 connections sharing a 1000 req/s arrival process (1 ms interval)
            let mut worker =
                group_worker(&factory, 2, max_pending, Box::new(FixedRatePolicy::new(1000.0)));
            let ms = 1_000_000;
            let start = timing::time_ns() + 2 * ms;
            worker.anchor_schedules(start);

            // Fill every pipeline slot on both connections
            let total_slots = 2 * max_pending;
            for i in 0..total_slots {
                timing::busy_wait_until(start + (i as u64) * ms);
                worker.send_requests().unwrap();
            }
            assert_eq!(worker.max_pending_depth(), max_pending);
            assert_eq!(worker.cap_blocked_sends(), 0);

            // Let two arrivals become due while every connection is at cap
            timing::busy_wait_until(start + (total_slots as u64 + 1) * ms + ms / 2);
            worker.send_requests().unwrap();
            assert_eq!(factory.0.lock().unwrap().sent.len(), total_slots);

            // Free one slot on connection 0: the waiting arrival goes out and
            // counts as cap-blocked
            {
                let mut io = factory.0.lock().unwrap();
                io.response_connection_id = 0;
                io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
            }
            worker.process_responses(Duration::ZERO).unwrap();
            worker.send_requests().unwrap();
            assert_eq!(worker.cap_blocked_sends(), 1, "max_pending={max_pending}");
            assert_eq!(worker.max_pending_depth(), max_pending);

            // Remaining arrival(s) still blocked at window end count too
            worker.record_unsent(start + (total_slots as u64 + 3) * ms + 1);
            assert!(
                worker.cap_blocked_sends() >= 2,
                "expected blocked send + blocked unsent, got {}",
                worker.cap_blocked_sends()
            );
        }
    }

    fn group_with_one_idle_reconnect(
        factory: &FakeFactory,
    ) -> (Worker<FakeGroup, FakeProtocol>, u64) {
        use crate::scheduler::FixedRatePolicy;
        let mut worker = group_worker(factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
        worker.set_max_requests_per_connection(0, Some(1));
        let start = timing::time_ns();
        worker.anchor_schedules(start);
        timing::busy_wait_until(start + 1_000_000);
        assert_eq!(worker.send_requests().unwrap(), 2);
        reply_to_last(&factory.0, 1);
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(worker.pool.get_state(1).unwrap().needs_reconnect());
        (worker, start)
    }

    #[test]
    fn cap_blocked_sends_when_the_last_idle_pick_leaves_without_rescheduling() {
        use crate::connection::WRITE_BATCH_BYTES;
        use ReconnectMode::{Async, FailStart, Immediate};

        for (mode, padding, poll, cap) in [
            (Some(Async), 0, false, 1),
            (Some(FailStart(peer_closed)), 0, false, 2),
            (Some(Immediate), WRITE_BATCH_BYTES, false, 1),
            (Some(Immediate), WRITE_BATCH_BYTES, true, 1),
            (Some(Immediate), 0, true, 1),
            (None, 0, false, 0),
        ] {
            let factory = FakeFactory::default();
            let clock = timing::test_clock::TestClock::start();
            let (mut worker, start) = group_with_one_idle_reconnect(&factory);

            // Connection 0 stays full. Connection 1 leaves the idle list on
            // a pending handshake, a failed connect or write, or protocol quota.
            match mode {
                Some(Immediate) => {
                    worker.protocol_mut(0).unwrap().padding = padding;
                    factory.0.lock().unwrap().send_error = Some((1, peer_closed));
                }
                Some(mode) => factory.0.lock().unwrap().reconnect_mode = mode,
                None => worker.protocol_mut(0).unwrap().quota = Some(2),
            }
            timing::busy_wait_until(start + 2_000_000);
            let connecting = matches!(mode, Some(Async));
            let picked = matches!(mode, Some(Async | Immediate));
            assert_eq!(worker.send_requests().unwrap(), usize::from(picked));
            let state = worker.pool.get_state(1).unwrap();
            assert!(!state.is_on_heap());
            assert_eq!(state.is_connecting(), connecting);
            assert_eq!(state.is_closed(), mode.is_some() && !connecting);
            assert_eq!(worker.cap_blocked_sends(), 0);

            // Failed writes and pending handshakes took the 2 ms arrival.
            // Release the remaining slot after the 3 ms arrival in some cases.
            if poll {
                // The reply releases the cap at its transport timestamp. Wait on
                // that same clock once the deterministic picks are complete.
                assert_eq!(worker.pool.peek_next_ready_time(), None);
                drop(clock);
                factory.0.lock().unwrap().live_timestamps = true;
                timing::busy_wait_until(start + 3_500_000);
                reply_to_last(&factory.0, 0);
                worker.process_responses(Duration::ZERO).unwrap();
                assert!(worker.pool.get_state(0).unwrap().needs_reconnect());
                assert_eq!(worker.pool.peek_next_ready_time(), Some(start + 3_000_000));
            }
            worker.record_unsent(start + 4_000_000);
            let counts = worker.stats.request_counts_global();
            assert_eq!((counts.sent, counts.unsent, counts.offered()), (2, 2, 4));
            assert_eq!(worker.cap_blocked_sends(), cap, "{mode:?} {padding} {poll}");
        }
    }

    #[test]
    fn a_failed_datagram_does_not_retry_the_arrival_on_an_idle_member() {
        use crate::scheduler::FixedRatePolicy;
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().datagram = true;
        let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
        factory.0.lock().unwrap().send_error = Some((0, peer_closed));
        let start = timing::time_ns();
        worker.anchor_schedules(start);
        assert_eq!(worker.send_requests().unwrap(), 1);
        assert!(factory.0.lock().unwrap().sent.is_empty());
        assert_eq!(worker.pool.peek_next_ready_time(), Some(start + 1_000_000));
        timing::busy_wait_until(start + 1_000_000);
        assert_eq!(worker.send_requests().unwrap(), 1);
        assert_eq!(factory.0.lock().unwrap().sent_on, [1]);
        worker.record_unsent(start + 2_000_000);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent, counts.offered()), (1, 1, 2));
        assert_eq!(worker.cap_blocked_sends(), 0);
    }

    #[test]
    fn a_datagram_accepted_before_write_interest_fails_consumes_its_arrival() {
        use crate::scheduler::FixedRatePolicy;
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().datagram = true;
        let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
        let start = timing::time_ns();
        worker.anchor_schedules(start);

        // Block on driven bytes, then accept them and the entire first request.
        factory.0.lock().unwrap().capacity = Some(0);
        worker.pool.send_driven(0, b"x").unwrap();
        {
            let mut io = factory.0.lock().unwrap();
            io.capacity = None;
            io.writable = true;
            io.clear_interest_error = Some(peer_closed);
        }
        assert_eq!(worker.send_requests().unwrap(), 1);
        assert_eq!(factory.0.lock().unwrap().sent_on, [0]);
        assert_eq!(worker.pool.peek_next_ready_time(), Some(start + 1_000_000));
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.failed, counts.unsent), (1, 1, 0));
    }

    #[test]
    fn a_failed_final_two_way_flush_does_not_cap_a_single_member() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        enum Outcome {
            Accepted,
            WouldBlock,
            PeerClosed,
        }
        use Outcome::*;

        let check = |group, padding, depth, limit, slots: usize, cap| {
            for write in [Accepted, WouldBlock, PeerClosed] {
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                let mut worker = if group {
                    group_worker(&factory, 1, depth, Box::new(FixedRatePolicy::new(1000.0)))
                } else {
                    let scheduler = UniformPolicyScheduler::fixed_rate(1000.0);
                    fake_worker(&factory, depth, Box::new(scheduler))
                };
                worker.set_max_requests_per_connection(0, limit);
                worker.protocol_mut(0).unwrap().padding = padding;
                let start = timing::time_ns();
                worker.anchor_schedules(start);
                // Keep the schedule's identity for the history check without
                // consuming its first arrival, then put the sole member back.
                let pick = worker.pool.pick_send_at(start).unwrap();
                worker.reschedule_all_connections();
                let (sent, cap, writes) = match write {
                    Accepted => (slots as u64, cap, 0),
                    WouldBlock => {
                        factory.0.lock().unwrap().accept_limit = Some(0);
                        (0, cap, slots as u64)
                    }
                    PeerClosed => {
                        factory.0.lock().unwrap().send_error = Some((0, peer_closed));
                        (0, 0, 0)
                    }
                };
                timing::busy_wait_until(start + 2_500_000);
                // Only an immediate peer error stops the second pick at depth two.
                let closed = matches!(write, PeerClosed);
                let picks = if closed && padding != 0 { 1 } else { slots };
                assert_eq!(worker.send_requests().unwrap(), picks);
                let state = worker.pool.get_state(0).unwrap();
                assert_eq!(state.is_closed(), closed);
                assert_eq!(state.is_write_blocked(), matches!(write, WouldBlock));
                assert_eq!(state.pending_count(), if closed { 0 } else { slots });
                assert_eq!(factory.0.lock().unwrap().sent.is_empty(), sent == 0);
                worker.record_unsent(start + 3_000_000);
                assert_eq!(worker.stats.request_counts_global().failed, 0);
                check_arrival_counts(&worker, 3, (sent, 0, 3 - sent), (cap, writes), writes);
                assert!(!worker.pool.is_pick_cap_blocked(pick, 0));
            }
        };
        for group in [false, true] {
            for padding in [WRITE_BATCH_BYTES - 8, 0] {
                check(group, padding, 1, None, 1, 2);
                check(group, padding, 2, None, 2, 1);
                // The request limit holds the schedule below cap. Both later
                // arrivals were already due when the 0 ms write blocked.
                check(group, padding, 2, Some(1), 1, 0);
            }
        }
    }

    #[test]
    fn retiring_an_accepted_one_way_write_does_not_cap_the_next_arrival() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        // The small write waits for flush. The threshold write is accepted in queue.
        for padding in [0, WRITE_BATCH_BYTES - 8] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
            worker.set_max_requests_per_connection(0, Some(1));
            let protocol = worker.protocol_mut(0).unwrap();
            protocol.one_way = true;
            protocol.padding = padding;
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            factory.0.lock().unwrap().accept_limit = Some(0);
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
            assert_eq!(worker.pool.dispatcher_for_test(0).idle_count(), 1);

            // The 1 ms write retires member 1. The 2 ms arrival is still due
            // when that member returns to idle at the end of the round.
            factory.0.lock().unwrap().accept_limit = None;
            timing::busy_wait_until(start + 2_500_000);
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert!(worker.pool.get_state(1).unwrap().needs_reconnect());
            assert_eq!(factory.0.lock().unwrap().sent_on, [1]);
            worker.record_unsent(start + 3_000_000);
            check_arrival_counts(&worker, 3, (0, 1, 2), (0, 1), 1);
            let dispatcher = worker.pool.dispatcher_for_test(1);
            assert_eq!(dispatcher.idle_count(), 1);
            assert!(!dispatcher.is_arrival_cap_blocked(0), "padding={padding}");
        }
    }

    #[test]
    fn a_blocked_one_way_flush_does_not_cap_the_member_already_picked() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        // The threshold write blocks before the next pick. The small write
        // blocks in the flush after member 1 has left the idle list.
        for padding in [WRITE_BATCH_BYTES - 8, 0] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            let mut worker = group_worker(&factory, 2, 1, Box::new(FixedRatePolicy::new(1000.0)));
            let protocol = worker.protocol_mut(0).unwrap();
            protocol.one_way = true;
            protocol.padding = padding;
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            // Only member 0's transport returns WouldBlock on its first write.
            factory.0.lock().unwrap().write_interest.push(0);
            timing::busy_wait_until(start + 2_500_000);
            // Member 1 can take both later arrivals. A staged write may
            // need the second round before it can take the 2 ms arrival.
            let picks = worker.send_requests().unwrap() + worker.send_requests().unwrap();
            assert_eq!(picks, 3);
            assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
            assert_eq!(factory.0.lock().unwrap().sent_on, [1, 1]);
            worker.record_unsent(start + 3_000_000);
            check_arrival_counts(&worker, 3, (0, 2, 1), (0, 1), 1);
            let dispatcher = worker.pool.dispatcher_for_test(1);
            assert_eq!(dispatcher.idle_count(), 1);
            assert!(!dispatcher.is_arrival_cap_blocked(0), "padding={padding}");
        }
    }

    #[test]
    fn a_failed_two_way_flush_does_not_cap_the_member_already_picked() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        const MS: u64 = 1_000_000;
        for padding in [WRITE_BATCH_BYTES - 8, 0] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            let mut worker = group_worker(&factory, 3, 2, Box::new(FixedRatePolicy::new(1000.0)));
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            for i in 0..4 {
                timing::busy_wait_until(start + i * MS);
                assert_eq!(worker.send_requests().unwrap(), 1);
            }
            assert_eq!(factory.0.lock().unwrap().sent_on, [0, 1, 2, 0]);
            reply_to_last(&factory.0, 2);
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 2);
            assert_eq!(worker.pool.get_state(2).unwrap().pending_count(), 0);
            let dispatcher = worker.pool.dispatcher_for_test(2);
            assert_eq!(dispatcher.idle_count(), 2);
            assert!(!dispatcher.is_arrival_cap_blocked(0));

            // Member 1 loses its previous request and cannot send the 4 ms
            // arrival. The threshold write fails before the pick of member 2,
            // the small write during that pick. Both of member 2's slots are free.
            worker.protocol_mut(0).unwrap().padding = padding;
            factory.0.lock().unwrap().send_error = Some((1, peer_closed));
            timing::busy_wait_until(start + 6 * MS + MS / 2);
            assert_eq!(worker.send_requests().unwrap(), 3);
            assert!(worker.pool.get_state(1).unwrap().is_closed());
            assert_eq!(worker.pool.get_state(2).unwrap().pending_count(), 2);
            worker.record_unsent(start + 7 * MS);
            assert_eq!(worker.stats.request_counts_global().failed, 1);
            check_arrival_counts(&worker, 7, (6, 0, 1), (0, 0), 0);
            // Only now is the group full. No earlier cap wait ended.
            let dispatcher = worker.pool.dispatcher_for_test(2);
            assert!(dispatcher.is_cap_blocked());
            assert!(!dispatcher.is_arrival_cap_blocked(0), "padding={padding}");
        }
    }

    #[test]
    fn a_failed_one_way_write_never_returns_the_last_member_to_idle() {
        use crate::scheduler::{FixedRatePolicy, GroupDispatchScheduler};
        // A small stream write fails in flush, a datagram fails in queue.
        // Only the final datagram is accepted before clearing interest fails.
        for (datagram, accepted) in [(false, false), (true, false), (true, true)] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().datagram = datagram;
            let mut protocol = OneWayProtocol { chunk_size: 8, ..Default::default() };
            protocol.on_measurement_start();
            let mut stats = TupleStatsCollector::default();
            stats.register_group_policy(0, SamplingPolicy::None);
            let mut worker = Worker::new(
                &factory,
                protocol,
                stats,
                WorkerConfig {
                    target: "127.0.0.1:1".parse().unwrap(),
                    duration: Duration::from_millis(3),
                    conn_count: 2,
                    max_pending_per_conn: 1,
                    drain_timeout: FAKE_DRAIN_TIMEOUT,
                },
                Box::new(GroupDispatchScheduler::new(Box::new(FixedRatePolicy::new(1000.0)))),
            )
            .unwrap();
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            factory.0.lock().unwrap().accept_limit = Some(0);
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
            assert_eq!(worker.pool.dispatcher_for_test(0).idle_count(), 1);

            if accepted {
                // Block driven bytes on the remaining idle member. Its next
                // datagram clears the entire queue before the peer error.
                worker.pool.send_driven(1, b"x").unwrap();
                let mut io = factory.0.lock().unwrap();
                assert!(io.write_interest.contains(&1));
                io.writable = true;
                io.clear_interest_error = Some(peer_closed);
            } else {
                factory.0.lock().unwrap().send_error = Some((1, peer_closed));
            }
            factory.0.lock().unwrap().accept_limit = None;
            timing::busy_wait_until(start + 1_000_000);
            assert_eq!(worker.send_requests().unwrap(), 1);
            let state = worker.pool.get_state(1).unwrap();
            assert!(state.is_closed() && !state.is_on_heap());
            let dispatcher = worker.pool.dispatcher_for_test(1);
            assert_eq!(dispatcher.idle_count(), 0);
            assert!(dispatcher.is_cap_blocked());
            assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 1);
            // Invalidation itself removes idle entries. Check the earlier
            // state too, before cleanup can mask a spurious reschedule.
            assert_eq!(state.on_heap_at_close, Some(false));
            let io = factory.0.lock().unwrap();
            if accepted {
                assert_eq!(io.sent_on, [1]);
                assert_eq!(io.sent[0].as_slice(), b"xZZZZZZZZ");
                assert!(io.clear_interest_error.is_none());
            } else {
                assert!(io.sent.is_empty());
            }
            drop(io);

            // 0 ms waits on its write, 1 ms was picked, 2 ms waits on the cap.
            worker.record_unsent(start + 3_000_000);
            let q = worker.stats.request_counts_global();
            let sent = u64::from(accepted);
            assert_eq!((q.sent, q.one_way_sent, q.unsent), (0, sent, 3 - sent));
            assert_eq!(q.offered(), q.sent + q.one_way_sent + q.unsent);
            assert_eq!(q.offered(), 3);
            assert_eq!((worker.cap_blocked_sends(), q.write_blocked_unsent), (1, 1));
            assert_eq!(worker.write_blocked_sends(), 1 + sent);
        }
    }

    #[test]
    fn a_failed_async_opening_preserves_the_other_members_cap_wait() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        const MS: u64 = 1_000_000;
        // The small opening waits for write_queued, the padded control fails in queue.
        for padding in [0, WRITE_BATCH_BYTES] {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().reconnect_mode = ReconnectMode::Async;
            let mut worker = group_worker(&factory, 2, 2, Box::new(FixedRatePolicy::new(500.0)));
            worker.set_max_requests_per_connection(0, Some(2));
            worker.set_connect_timeout(Duration::from_millis(4));
            let start = timing::time_ns();
            let measure = start + 9 * MS;
            worker.anchor_schedules(start);
            worker.pool.set_measurement_start(measure);
            worker.send_lag.start(measure, None);
            worker.stats.start_open_loop_measurement(measure);
            worker.in_warmup = true;
            // Alternate four warmup picks. Only member 1 gets replies, so
            // it retires while member 0 stays full through measurement.
            for i in 0..4 {
                timing::busy_wait_until(start + i * 2 * MS);
                assert_eq!(worker.send_requests().unwrap(), 1);
                if i % 2 == 1 {
                    reply_to_last(&factory.0, 1);
                    worker.process_responses(Duration::ZERO).unwrap();
                }
            }
            assert_eq!(factory.0.lock().unwrap().sent_on, [0, 1, 0, 1]);
            assert!(worker.pool.get_state(1).unwrap().needs_reconnect());
            timing::busy_wait_until(start + 8 * MS);
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert!(worker.pool.get_state(1).unwrap().is_connecting());
            timing::busy_wait_until(measure);
            worker.in_warmup = false;
            let dispatcher = worker.pool.dispatcher_for_test(1);
            assert!(dispatcher.is_cap_blocked());
            // The last genuine release was the second reply at 6 ms.
            assert!(dispatcher.is_arrival_cap_blocked(start + 5 * MS));
            assert!(!dispatcher.is_arrival_cap_blocked(measure));

            timing::busy_wait_until(measure + MS / 2);
            worker.protocol_mut(0).unwrap().padding = padding;
            {
                let mut io = factory.0.lock().unwrap();
                io.connecting_ready = true;
                io.send_error = Some((1, peer_closed));
            }
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(factory.0.lock().unwrap().reconnect_finished, [1]);
            assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 2);
            let state = worker.pool.get_state(1).unwrap();
            assert!(state.is_closed() && !state.is_on_heap());
            let dispatcher = worker.pool.dispatcher_for_test(1);
            assert_eq!(dispatcher.idle_count(), 0);
            assert!(dispatcher.is_cap_blocked());
            // An idle insertion would have ended the wait at 9.5 ms, even
            // though removing the member at close restores is_cap_blocked().
            assert!(dispatcher.is_arrival_cap_blocked(start + 5 * MS));
            assert!(!dispatcher.is_arrival_cap_blocked(measure), "padding={padding}");
            assert_eq!(state.on_heap_at_close, Some(false));

            // Only 10 and 12 ms belong to the measured window [9, 14) ms.
            worker.record_unsent(start + 14 * MS);
            let q = worker.stats.request_counts_global();
            assert_eq!((q.sent, q.one_way_sent, q.unsent), (0, 0, 2));
            assert_eq!(q.offered(), q.sent + q.one_way_sent + q.unsent);
            assert_eq!(q.offered(), 2);
            assert_eq!((worker.cap_blocked_sends(), q.write_blocked_unsent), (2, 0));
        }
    }

    #[test]
    fn only_a_measured_pick_counts_its_cap_wait_when_the_write_fails() {
        let _clock = timing::test_clock::TestClock::start();
        for warmup in [false, true] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().datagram = true;
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
            worker.protocol_mut(0).unwrap().unexpected_warmup = warmup.then_some(1);
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            worker.send_requests().unwrap();
            timing::busy_wait_until(start + 1_500_000);
            reply_to_last(&factory.0, 0);
            worker.process_responses(Duration::ZERO).unwrap();
            factory.0.lock().unwrap().send_error = Some((0, peer_closed));
            assert_eq!(worker.send_requests().unwrap(), 1);
            worker.record_unsent(start + 2_000_000);
            assert_eq!(worker.stats.request_counts_global().unsent, u64::from(!warmup));
            assert_eq!(worker.cap_blocked_sends(), u64::from(!warmup));
        }
    }

    #[test]
    fn a_full_connection_draining_after_quota_causes_no_cap_wait() {
        let _clock = timing::test_clock::TestClock::start();
        let factory = FakeFactory::default();
        let mut worker =
            fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        worker.protocol_mut(0).unwrap().quota = Some(1);
        let start = timing::time_ns();
        worker.anchor_schedules(start);
        worker.send_requests().unwrap();
        worker.record_unsent(start + 4_000_000);
        let counts = worker.stats.request_counts_global();
        assert_eq!((counts.sent, counts.unsent, worker.cap_blocked_sends()), (1, 3, 0));
    }

    fn draining_tx_timestamp(window_ns: u64) -> (Worker<FakeGroup, FakeProtocol>, u64) {
        use crate::scheduler::FixedRatePolicy;
        let factory = FakeFactory::default();
        let mut worker = group_worker(&factory, 1, 1, Box::new(FixedRatePolicy::new(1000.0)));
        worker.set_max_requests_per_connection(0, Some(1));
        let reply = (window_ns > 1_500_000)
            .then(|| xylem_transport::Timestamp::now().with_kernel(sw_stamp(6_000)));
        let start = reply.map_or_else(timing::time_ns, |ts| ts.clock_ns() - 1_500_000);
        worker.anchor_schedules(start);
        assert_eq!(worker.send_requests().unwrap(), 1);
        if let Some(reply) = reply {
            factory.0.lock().unwrap().timestamp = reply;
            reply_to_last(&factory.0, 0);
            worker.process_responses(Duration::ZERO).unwrap();
            assert!(worker.pool.get_state(0).unwrap().is_draining_for_reconnect());
        }
        (worker, start)
    }

    #[test]
    fn cap_blocked_sends_end_at_the_reply_while_reconnect_drains_a_tx_timestamp() {
        let (mut worker, start) = draining_tx_timestamp(4_000_000);
        // Only the 1 ms arrival waited for the reply. The 2 and 3 ms
        // arrivals wait solely for the outstanding TX timestamp.
        worker.record_unsent(start + 4_000_000);
        assert_eq!(worker.stats.request_counts_global().unsent, 3);
        assert_eq!(worker.cap_blocked_sends(), 1);
    }

    #[test]
    fn cap_blocked_sends_match_for_staged_and_immediate_group_writes() {
        use crate::connection::WRITE_BATCH_BYTES;
        use crate::scheduler::FixedRatePolicy;
        const MS: u64 = 1_000_000;

        let run = |n: usize, one_way: bool, limit: u64, capped: bool, padding: usize| {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            let mut worker = group_worker(&factory, n, 1, Box::new(FixedRatePolicy::new(1000.0)));
            worker.set_max_requests_per_connection(0, Some(limit));
            let protocol = worker.protocol_mut(0).unwrap();
            protocol.one_way = one_way;
            protocol.padding = padding;
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            // A staged send may need another round at the same cutoff.
            let drive = |worker: &mut Worker<FakeGroup, FakeProtocol>, slots: u64| {
                let end = start + slots * MS;
                timing::busy_wait_until(end - MS / 2);
                while worker.send_requests_before(timing::time_ns(), end).unwrap() != 0 {}
                assert_eq!(worker.pool.dispatcher_for_test(0).intended_send_time(), Some(end));
            };

            // Retire every member through actual writes and, for two-way traffic, replies.
            let mut slots = n as u64 * limit;
            for i in 0..slots {
                drive(&mut worker, i + 1);
                if !one_way {
                    reply_to_last(&factory.0, i as usize % n);
                    worker.process_responses(Duration::ZERO).unwrap();
                }
            }
            assert!((0..n).all(|id| worker.pool.get_state(id).unwrap().needs_reconnect()));
            let blocked = if capped { n } else { n - 1 };
            factory.0.lock().unwrap().accept_limit = Some(0);
            slots += blocked as u64;
            drive(&mut worker, slots);
            assert!((0..blocked).all(|id| worker.pool.get_state(id).unwrap().is_write_blocked()));
            assert_eq!(factory.0.lock().unwrap().reconnect_started.len(), blocked);
            assert_eq!(worker.pool.dispatcher_for_test(0).is_cap_blocked(), capped);
            factory.0.lock().unwrap().accept_limit = None;
            if one_way && !capped {
                // The last member can retire and reopen even with its peers full.
                slots += limit + 1;
                drive(&mut worker, slots);
            }

            // Release after one more arrival falls due. Only the all-full control
            // waited on the cap. Otherwise fail the last member with 0 now spare.
            timing::busy_wait_until(start + slots * MS + MS / 2);
            factory.0.lock().unwrap().writable = true;
            worker.process_responses(Duration::ZERO).unwrap();
            if !one_way {
                reply_to_last(&factory.0, 0);
                worker.process_responses(Duration::ZERO).unwrap();
            }
            if !capped {
                factory.0.lock().unwrap().send_error = Some((n - 1, peer_closed));
            }
            slots += 1;
            drive(&mut worker, slots);
            let dispatcher = worker.pool.dispatcher_for_test(0);
            if capped {
                assert!(dispatcher.is_arrival_cap_blocked(start + (slots - 1) * MS));
            } else {
                assert!(worker.pool.get_state(n - 1).unwrap().is_closed());
                assert!(dispatcher.idle_count() > 0);
                assert!(
                    !dispatcher.is_arrival_cap_blocked(0),
                    "n={n} one_way={one_way} limit={limit} padding={padding}"
                );
            }
            worker.record_unsent(start + slots * MS);
            let unsent = u64::from(!capped);
            let sent = slots - unsent;
            let counts = if one_way {
                (0, sent, unsent)
            } else {
                (sent, 0, unsent)
            };
            check_arrival_counts(&worker, slots, counts, (u64::from(capped), 0), blocked as u64);
            let q = worker.stats.request_counts_global();
            (q.offered(), q.sent, q.one_way_sent, q.unsent, worker.cap_blocked_sends())
        };

        for n in 2..=4 {
            for one_way in [false, true] {
                for (limit, capped) in (1..=3).flat_map(|i| [(i, false), (i, true)]) {
                    let check = |padding| run(n, one_way, limit, capped, padding);
                    assert_eq!(check(0), check(WRITE_BATCH_BYTES - 8));
                }
            }
        }
    }

    #[test]
    fn cap_blocked_sends_and_write_waits_partition_intended_arrivals_across_transitions() {
        use super::backpressure_matrix::{run, Case};
        use crate::connection::WRITE_BATCH_BYTES;
        const MS: u64 = 1_000_000;

        // Replay each cutoff on a fresh worker. Adjacent prefixes isolate one
        // intended arrival, so an overlap cannot hide behind an unassigned slot.
        #[derive(Clone, Copy, PartialEq)]
        enum Slot {
            Sent,
            SentCap,
            OneWay,
            Cap,
            Write,
            Neither,
        }
        use Slot::*;
        fn check<G: ConnectionGroup, P: Protocol>(
            case: &str,
            worker: &Worker<G, P>,
            slots: &[Slot],
        ) {
            let q = worker.stats().request_counts_global();
            let intended_arrivals = slots.len() as u64;
            let count = |slot| slots.iter().filter(|&&s| s == slot).count() as u64;
            assert!(!q.unsent_capped, "{case}");
            assert_eq!(q.offered(), q.sent + q.one_way_sent + q.unsent, "{case}");
            assert_eq!(q.offered(), intended_arrivals, "{case}");
            assert_eq!(q.sent, count(Sent) + count(SentCap), "{case}");
            assert_eq!(q.one_way_sent, count(OneWay), "{case}");
            assert_eq!(q.unsent, count(Cap) + count(Write) + count(Neither), "{case}");
            assert_eq!(
                (worker.cap_blocked_sends(), q.write_blocked_unsent),
                (count(Cap) + count(SentCap), count(Write)),
                "{case}, first {intended_arrivals} arrivals"
            );
        }

        // The 1 ms write fills the pipeline, leaving 2 ms overdue. A reply
        // at 3.5 ms frees a slot. If the write completes at 4.5 ms, the 5 ms
        // arrival waits only for a reply. Probe the same history at each cutoff.
        for (case, unblock, slots) in [
            ("blocked_warmup", false, [Cap, Write, Write]),
            ("late_warmup_unblock", true, [Cap, Write, Neither]),
        ] {
            for n in 1..=slots.len() {
                let _clock = timing::test_clock::TestClock::start();
                let factory = FakeFactory::default();
                let mut worker =
                    fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
                worker.set_max_requests_per_connection(0, Some(2));
                let start = timing::time_ns();
                let measure = start + 3 * MS;
                worker.anchor_schedules(start);
                worker.pool.set_measurement_start(measure);
                worker.send_lag.start(measure, None);
                worker.stats.start_open_loop_measurement(measure);
                worker.in_warmup = true;
                assert_eq!(worker.send_requests().unwrap(), 1);
                factory.0.lock().unwrap().accept_limit = Some(0);
                timing::busy_wait_until(start + MS);
                assert_eq!(worker.send_requests().unwrap(), 1);
                timing::busy_wait_until(measure);
                worker.in_warmup = false;
                let cutoff = measure + n as u64 * MS;
                let unblock_ns = measure + 3 * MS / 2;
                // With the write still blocked, rescheduling observes the
                // open slot on the controlled clock at the 3.5 ms poll.
                assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 2);
                timing::busy_wait_until(measure + MS / 2);
                reply_to_last(&factory.0, 0);
                worker.process_responses(Duration::ZERO).unwrap();
                let state = worker.pool.get_state(0).unwrap();
                assert_eq!(state.pending_count(), 1);
                assert!(state.is_write_blocked());
                if unblock && unblock_ns < cutoff {
                    timing::busy_wait_until(unblock_ns);
                    let mut io = factory.0.lock().unwrap();
                    (io.accept_limit, io.writable) = (None, true);
                    drop(io);
                    worker.process_responses(Duration::ZERO).unwrap();
                    assert!(!worker.pool.get_state(0).unwrap().is_write_blocked());
                }
                worker.record_unsent(cutoff);
                check(case, &worker, &slots[..n]);
            }
        }

        // The failed write consumes the 2 ms arrival on the last idle
        // member. Only the 3 ms arrival waits for the full member.
        for n in 3..=4 {
            let factory = FakeFactory::default();
            let _clock = timing::test_clock::TestClock::start();
            let (mut worker, start) = group_with_one_idle_reconnect(&factory);
            worker.protocol_mut(0).unwrap().padding = WRITE_BATCH_BYTES;
            factory.0.lock().unwrap().send_error = Some((1, peer_closed));
            timing::busy_wait_until(start + 2 * MS);
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert!(worker.pool.get_state(1).unwrap().is_closed());
            worker.record_unsent(start + n as u64 * MS);
            check("immediate_close", &worker, &[Sent, Sent, Neither, Cap][..n]);
        }

        // The 2 ms warmup opening caps 4 ms until its reply. The measured
        // 4 ms reconnect sends, then caps the still-unsent 6 ms arrival.
        for n in 1..=2 {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            let (mut worker, start) = connecting_at_window_start(&factory, true, 1);
            factory.0.lock().unwrap().connecting_ready = true;
            worker.process_responses(Duration::ZERO).unwrap();
            reply_to_warmup_opening(&factory, start);
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert!(worker.pool.get_state(0).unwrap().is_connecting());
            assert_eq!(worker.cap_blocked_sends(), 0);
            worker.process_responses(Duration::ZERO).unwrap();
            worker.record_unsent(start + (4 + 2 * n as u64) * MS);
            check("async_reconnect", &worker, &[SentCap, Cap][..n]);
        }

        // The queued write blocked, but the protocol would refuse the next pick.
        for n in 1..=2 {
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().accept_limit = Some(0);
            let mut worker =
                fake_worker(&factory, 2, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
            worker.set_max_requests_per_connection(0, Some(1));
            worker.protocol_mut(0).unwrap().limit = Some(1);
            let start = timing::time_ns();
            worker.anchor_schedules(start);
            assert_eq!(worker.send_requests().unwrap(), 1);
            assert!(!worker.protocols.at(0).can_send(0));
            worker.record_unsent(start + n as u64 * MS);
            check("protocol_unready", &worker, &[Write, Neither][..n]);
        }

        for n in 1..=3 {
            let (mut worker, start) = draining_tx_timestamp(n as u64 * MS);
            worker.record_unsent(start + n as u64 * MS);
            check("drain_for_reconnect", &worker, &[Sent, Cap, Neither][..n]);
        }

        // At depth one the warmup write caps every arrival. The first
        // measured pick then blocks on the transport as a separate event.
        let protocol = OneWayProtocol { chunk_size: 8, ..Default::default() };
        let worker = run(Case::WarmupCap, protocol, |_, _, _| true);
        check("warmup_cap", &worker, &[Cap; 4000]);
        assert_eq!(worker.write_blocked_sends(), 1);

        // The 0 ms request holds the only slot until the 1.5 ms reply.
        // The 1 ms arrival hits both limits, even across an async handshake.
        for (case, group, reconnect) in [
            ("connection", false, false),
            ("group", true, false),
            ("async_reconnect", true, true),
        ] {
            use crate::scheduler::FixedRatePolicy;
            let _clock = timing::test_clock::TestClock::start();
            let factory = FakeFactory::default();
            let mut worker = if group {
                group_worker(&factory, 1, 1, Box::new(FixedRatePolicy::new(1000.0)))
            } else {
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)))
            };
            if reconnect {
                worker.set_max_requests_per_connection(0, Some(1));
                factory.0.lock().unwrap().reconnect_mode = ReconnectMode::Async;
            }
            // Reconnect releases the cap at the fake transport's RX timestamp.
            let reply = factory.0.lock().unwrap().timestamp.clock_ns();
            let start = reply - 3 * MS / 2;
            timing::test_clock::advance(Duration::from_nanos(
                reply.saturating_sub(timing::time_ns()),
            ));
            worker.anchor_schedules(start);
            assert_eq!(worker.send_requests_before(start, start + MS).unwrap(), 1);
            assert_eq!(worker.send_requests().unwrap(), 0);
            reply_to_last(&factory.0, 0);
            worker.process_responses(Duration::ZERO).unwrap();
            assert_eq!(worker.cap_blocked_sends(), 0);
            factory.0.lock().unwrap().accept_limit = Some(0);
            assert_eq!(worker.send_requests().unwrap(), 1);
            if reconnect {
                assert!(worker.pool.get_state(0).unwrap().is_connecting());
                assert_eq!(worker.cap_blocked_sends(), 0);
                factory.0.lock().unwrap().connecting_ready = true;
                worker.process_responses(Duration::ZERO).unwrap();
            }
            assert_eq!(worker.cap_blocked_sends(), 1);
            assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
            worker.record_unsent(start + 2 * MS);
            check(case, &worker, &[Sent, Cap]);
            assert_eq!(worker.write_blocked_sends(), 1, "{case}");
        }

        // A recovered write contributes to one_way_sent, never to unsent waits.
        let protocol = OneWayProtocol { chunk_size: 8, ..Default::default() };
        let worker = run(Case::Recovered, protocol, |_, _, _| true);
        check("recovered", &worker, &[OneWay; 2000]);
    }

    #[test]
    fn cap_blocked_sends_connection_dispatch_when_cap_binds() {
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        // Per-connection open-loop with max_pending = 1, 1000 req/s (1 ms interval)
        let mut worker =
            fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::fixed_rate(1000.0)));
        let ms = 1_000_000;
        let start = timing::time_ns() + 2 * ms;
        worker.anchor_schedules(start);

        // Send first request, filling the single pipeline slot
        timing::busy_wait_until(start);
        worker.send_requests().unwrap();
        assert_eq!(worker.max_pending_depth(), 1);
        assert_eq!(worker.cap_blocked_sends(), 0);

        // Stall past two more scheduled arrivals while at cap
        timing::busy_wait_until(start + 2 * ms + ms / 2);
        worker.send_requests().unwrap();
        assert_eq!(factory.0.lock().unwrap().sent.len(), 1);

        // Complete request 0: connection re-enters heap with a due arrival
        {
            let mut io = factory.0.lock().unwrap();
            io.response_connection_id = 0;
            io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        worker.send_requests().unwrap();
        assert_eq!(worker.cap_blocked_sends(), 1);
        assert_eq!(worker.max_pending_depth(), 1);

        // Unsent arrivals while still capped count as cap-blocked as well
        worker.record_unsent(start + 4 * ms + 1);
        assert!(worker.cap_blocked_sends() >= 2, "got {}", worker.cap_blocked_sends());
    }

    #[test]
    fn cap_blocked_sends_zero_when_group_dispatch_cap_does_not_bind() {
        use crate::scheduler::FixedRatePolicy;
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().live_timestamps = true;
        // Group dispatch with generous cap (32): a 5 ms late start produces
        // late sends while connections remain well below cap
        let mut worker = group_worker(&factory, 2, 32, Box::new(FixedRatePolicy::new(1000.0)));
        worker.config.duration = Duration::from_millis(20);
        let start = timing::time_ns();
        thread::sleep(Duration::from_millis(5));
        worker.run_at(start).unwrap();

        assert!(
            worker.stats.request_counts_global().late_sends > 0,
            "expected client stall to cause late sends"
        );
        assert_eq!(worker.cap_blocked_sends(), 0);
        assert!(
            (1..32).contains(&worker.max_pending_depth()),
            "expected 1 <= max_pending_depth < 32, got {}",
            worker.max_pending_depth()
        );
    }

    #[test]
    fn cap_blocked_sends_zero_and_tracks_depth_for_closed_loop() {
        let factory = FakeFactory::default();
        let mut worker = fake_worker(&factory, 4, Box::new(UniformPolicyScheduler::closed_loop()));
        // Server holds all responses: one send round fills all 4 pipeline slots
        worker.send_requests().unwrap();
        assert_eq!(worker.cap_blocked_sends(), 0);
        assert_eq!(worker.max_pending_depth(), 4);

        // Complete one response and send another: still closed-loop, 0 cap-blocked
        {
            let mut io = factory.0.lock().unwrap();
            io.response_connection_id = 0;
            io.responses.push_back(Ok(0u64.to_le_bytes().to_vec()));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        worker.send_requests().unwrap();
        worker.record_unsent(timing::time_ns() + 1_000_000);
        assert_eq!(worker.cap_blocked_sends(), 0);
        assert_eq!(worker.max_pending_depth(), 4);
    }

    #[test]
    fn rdma_window_has_the_writes_between_its_edges_and_the_ends_after_it() {
        for rdma in [true, false] {
            let factory = FakeFactory::default();
            factory.0.lock().unwrap().rdma = rdma;
            let mut worker =
                fake_worker(&factory, 1, Box::new(UniformPolicyScheduler::closed_loop()));
            assert_eq!(worker.rdma_window(), None);
            worker.run().unwrap();
            // Two reads at the window's edges, and one for the ends
            let window = RdmaCounters {
                slots: 512,
                peer_slots: 64,
                max_message: 4096,
                peer_max_message: 2048,
                wait_limit: 1024,
                joined_writes: 3,
                refused_writes: 5,
                ended_data_unconfirmed: 21,
                ended_control_unconfirmed: 33,
            };
            assert_eq!(worker.rdma_window(), rdma.then_some(window));
        }
    }

    #[test]
    fn write_blocked_sends_counts_transport_backpressure_and_zero_when_unblocked() {
        // Transport rejects the first write with accepted = 0 (WouldBlock),
        // then becomes writable and accepts the queued bytes.
        let factory = FakeFactory::default();
        factory.0.lock().unwrap().accept_limit = Some(0);
        let mut worker = fake_worker(&factory, 4, Box::new(UniformPolicyScheduler::closed_loop()));

        worker.send_requests().unwrap();
        assert!(worker.pool.get_state(0).unwrap().is_write_blocked());
        assert_eq!(worker.write_blocked_sends(), 0);
        assert_eq!(worker.cap_blocked_sends(), 0);

        // Connection becomes writable and accepts all queued bytes
        {
            let mut io = factory.0.lock().unwrap();
            io.accept_limit = None;
            io.writable = true;
        }
        worker.process_responses(Duration::ZERO).unwrap();
        assert!(!worker.pool.get_state(0).unwrap().is_write_blocked());
        assert!(
            worker.write_blocked_sends() > 0,
            "expected write_blocked_sends > 0 after WouldBlock, got {}",
            worker.write_blocked_sends()
        );
        assert_eq!(worker.cap_blocked_sends(), 0);

        // Normal non-blocking run has zero write_blocked_sends
        let unblocked_factory = FakeFactory::default();
        let mut unblocked_worker =
            fake_worker(&unblocked_factory, 4, Box::new(UniformPolicyScheduler::closed_loop()));
        unblocked_worker.send_requests().unwrap();
        assert_eq!(unblocked_worker.write_blocked_sends(), 0);
        assert_eq!(unblocked_worker.cap_blocked_sends(), 0);
    }

    #[test]
    fn preload_caps_in_flight_depth_to_one_per_connection_while_measured_uses_full_cap() {
        let factory = FakeFactory::default();
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        let mut worker = Worker::new(
            &factory,
            FakeProtocol { preload: 6, ..Default::default() },
            stats,
            WorkerConfig {
                target: "127.0.0.1:1".parse().unwrap(),
                duration: Duration::from_millis(100),
                conn_count: 2,
                max_pending_per_conn: 1024,
                drain_timeout: FAKE_DRAIN_TIMEOUT,
            },
            Box::new(UniformPolicyScheduler::fixed_rate(1_000_000.0)),
        )
        .unwrap();

        worker.pool.set_preloading(true);
        worker.anchor_schedules(timing::time_ns());

        // Before any replies arrive, preload keeps at most 1 request in flight
        // per connection (2 total across 2 connections), not 6 or 1024.
        worker.send_requests().unwrap();
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 1);
        assert_eq!(worker.pool.get_state(1).unwrap().pending_count(), 1);
        assert_eq!(sent_requests(&factory), 2);
        assert_eq!(worker.cap_blocked_sends(), 0);

        // Another send round without replies sends nothing further.
        assert_eq!(worker.send_requests().unwrap(), 0);
        assert_eq!(sent_requests(&factory), 2);

        // Drain the remaining preload requests one reply per connection at a time.
        let mut replied = 0;
        while !worker.preload_done() {
            let pending_frames: Vec<(usize, Vec<u8>)> = {
                let io = factory.0.lock().unwrap();
                io.sent_on[replied..]
                    .iter()
                    .copied()
                    .zip(io.sent[replied..].iter().cloned())
                    .collect()
            };
            assert!(!pending_frames.is_empty());
            replied += pending_frames.len();
            for (conn_id, frame) in pending_frames {
                let mut io = factory.0.lock().unwrap();
                io.response_connection_id = conn_id;
                io.responses.push_back(Ok(frame));
                drop(io);
                worker.process_responses(Duration::ZERO).unwrap();
            }
            worker.send_requests().unwrap();
            assert!(worker.pool.get_state(0).unwrap().pending_count() <= 1);
            assert!(worker.pool.get_state(1).unwrap().pending_count() <= 1);
            assert_eq!(worker.cap_blocked_sends(), 0);
        }
        assert_eq!(sent_requests(&factory), 6);
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 0);
        assert_eq!(worker.pool.get_state(1).unwrap().pending_count(), 0);
        assert_eq!(worker.cap_blocked_sends(), 0);

        // End preload and anchor the open-loop schedule in the past so plenty of
        // measured arrivals are due: pipelining now uses the full 1024 cap.
        worker.pool.set_preloading(false);
        worker.anchor_schedules(timing::time_ns().saturating_sub(10_000_000));
        while worker.send_requests().unwrap() > 0 {}
        assert_eq!(worker.pool.get_state(0).unwrap().pending_count(), 1024);
        assert_eq!(worker.pool.get_state(1).unwrap().pending_count(), 1024);
        assert_eq!(worker.max_pending_depth(), 1024);
    }

    #[test]
    fn run_with_start_polls_transport_while_waiting_for_peers() {
        let io0 = FakeFactory::default().0;
        let io1 = FakeFactory::default().0;
        let runtime = crate::threading::ThreadingRuntime::new(2);

        runtime
            .run_workers_with_start(move |thread_id, start| {
                let factory = match thread_id {
                    0 => FakeFactory(Arc::clone(&io0)),
                    _ => {
                        // Wait until thread 0 has actively polled its transport while
                        // waiting at the start gate before thread 1 arrives.
                        let deadline = std::time::Instant::now() + Duration::from_secs(2);
                        while !io0.lock().unwrap().timeouts.contains(&START_BARRIER_POLL) {
                            assert!(
                                std::time::Instant::now() < deadline,
                                "thread 0 did not poll its transport while waiting at the start \
                                 gate"
                            );
                            thread::yield_now();
                        }
                        FakeFactory(Arc::clone(&io1))
                    }
                };
                let mut worker = Worker::with_closed_loop(
                    &factory,
                    FakeProtocol::default(),
                    TupleStatsCollector::default(),
                    WorkerConfig {
                        target: "127.0.0.1:1".parse().unwrap(),
                        duration: Duration::ZERO,
                        conn_count: 1,
                        max_pending_per_conn: 1,
                        drain_timeout: Duration::ZERO,
                    },
                )?;
                worker.run_with_start(start)?;
                Ok(())
            })
            .unwrap();
    }

    /// A `tracing` writer that keeps what it is given
    #[derive(Clone, Default)]
    struct CapturedLog(Arc<std::sync::Mutex<Vec<u8>>>);

    impl Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLog {
        type Writer = Self;

        fn make_writer(&'a self) -> Self {
            self.clone()
        }
    }

    /// A response that lost 10 bytes of its value makes the parser take the
    /// start of the next one with it and fail in that one's value, as a
    /// stream that lost bytes would, and replies sent before follow it: the
    /// worker logs one error line with the thread, the transport's
    /// endpoint, both ends of the connection, the cursor's stream offset,
    /// the requests the connection matched last and awaits, the last
    /// request each connection of the thread matched, and the bytes around
    /// the cursor in hex: those of its read before it, and the whole
    /// unparsed rest after it
    #[test]
    fn a_response_parse_error_logs_the_connection_and_its_stream_position() {
        let factory = FakeFactory::default();
        {
            let mut io = factory.0.lock().unwrap();
            io.live_timestamps = true;
            io.local_addr = Some("10.10.1.13:41234".parse().unwrap());
            io.peer_addr = Some("10.10.1.1:2117".parse().unwrap());
            io.endpoint = Some("DPDK port 0 queue 3".to_string());
        }
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_millis(100),
            conn_count: 3,
            max_pending_per_conn: 16,
            drain_timeout: FAKE_DRAIN_TIMEOUT,
        };
        let scheduler = Box::new(UniformPolicyScheduler::closed_loop());
        let mut worker =
            Worker::new(&factory, FakeProtocol::default(), stats, config, scheduler).unwrap();
        worker.set_thread_id(7);
        worker.protocols.get_mut(&0).unwrap().tagged = true;
        // Sixteen requests on connection 0, each in its own write, so one is
        // the oldest; then one on each other connection
        for (connection_id, id) in (0..16u64).map(|id| (0, id)).chain([(1, 16), (2, 17)]) {
            worker.pool.send(connection_id, &id.to_le_bytes(), id, false).unwrap();
        }
        assert_eq!(factory.0.lock().unwrap().sent_on[15..], [0, 1, 2]);
        // Connection 1 matches its request; connection 2 matches none
        {
            let mut io = factory.0.lock().unwrap();
            io.response_connection_id = 1;
            io.responses.push_back(Ok(tagged(16)));
        }
        worker.process_responses(Duration::ZERO).unwrap();
        factory.0.lock().unwrap().response_connection_id = 0;
        let first: Vec<u8> = (0..7).flat_map(tagged).collect();
        let mut short = tagged(8);
        short.truncate(63);
        let replayed: Vec<u8> = (0..17).flat_map(tagged).collect();
        let second = [tagged(7), short, tagged(9), tagged(10), replayed].concat();
        factory
            .0
            .lock()
            .unwrap()
            .responses
            .extend([Ok(first.clone()), Ok(second.clone())]);

        let log = CapturedLog::default();
        let subscriber =
            tracing_subscriber::fmt().with_writer(log.clone()).with_ansi(false).finish();
        let result = tracing::subscriber::with_default(subscriber, || {
            worker.process_responses(Duration::ZERO).unwrap();
            worker.process_responses(Duration::ZERO)
        });
        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "Error: bad tag 0x78");

        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = log.lines().filter(|line| line.contains("ERROR")).collect();
        assert_eq!(lines.len(), 1, "{log}");
        let line = lines[0];
        println!("{line}");
        // The cursor is 146 bytes into the second read, in 9's value; the
        // 1377 bytes from there on are all shown, past the 512 before it
        let cursor = 2 * 73;
        let unparsed = second.len() - cursor;
        assert_eq!(unparsed, 1377);
        let window =
            format!("{}|{}", hex::encode(&second[..cursor]), hex::encode(&second[cursor..]));
        for field in [
            "Response stream failed at stream offset 657: Error: bad tag 0x78",
            "thread_id=7",
            "endpoint=\"DPDK port 0 queue 3\"",
            "group_id=0 connection_id=0 protocol=\"Fake\"",
            "local=10.10.1.13:41234 peer=10.10.1.1:2117",
            "stream_offset=657 unparsed=1377",
            "before_bytes=146 after_bytes=1377",
            "last_matched=\"8\" oldest_outstanding=[9] outstanding=7 queued=0",
            "pool_last_matched=[0@41234=8; 1@41235=16; 2@41236=none]",
        ] {
            assert!(line.contains(field), "{field} not in {line}");
        }
        assert!(line.ends_with(&format!(" window={window}")), "{line}");
        // Each byte is two hex digits; the cursor mark sits after 146 of them
        assert_eq!(window.len(), (146 + 1377) * 2 + 1);
        assert_eq!(&window[292..295], "|78");
    }

    /// Queue garbage on `io` `delay` from now
    fn inject_after(io: Arc<std::sync::Mutex<FakeIo>>, delay: Duration) {
        thread::spawn(move || {
            thread::sleep(delay);
            io.lock().unwrap().responses.push_back(Ok(vec![b'x'; 100]));
        });
    }

    /// One thread's parse error stops the others within a poll of their
    /// loops, long before the end of their window, and fails the run with
    /// that error; the stopped threads return without an error of their own
    /// and close their connections, and the failed one, which closes none,
    /// logs its transport's counters
    #[test]
    fn a_threads_parse_error_stops_the_other_threads_at_once() {
        use crate::threading::{CpuPinning, ThreadingRuntime};
        const FAILING: usize = 2;
        let runtime = ThreadingRuntime::with_thread_ids(vec![0, 1, 2], CpuPinning::None);
        let stopped = Arc::new(std::sync::Mutex::new(Vec::new()));
        let ios = Arc::new(std::sync::Mutex::new(Vec::new()));
        let started = std::time::Instant::now();
        let result = runtime.run_workers_with_start({
            let stopped = Arc::clone(&stopped);
            let ios = Arc::clone(&ios);
            move |thread_id, start| {
                let factory = FakeFactory::default();
                ios.lock().unwrap().push((thread_id, Arc::clone(&factory.0)));
                let mut worker =
                    fake_worker(&factory, 4, Box::new(UniformPolicyScheduler::closed_loop()));
                worker.config.duration = Duration::from_secs(10);
                worker.protocols.get_mut(&0).unwrap().tagged = true;
                worker.set_thread_id(thread_id);
                if thread_id == FAILING {
                    inject_after(Arc::clone(&factory.0), Duration::from_millis(200));
                }
                worker.run_with_start(start)?;
                stopped.lock().unwrap().push((thread_id, started.elapsed()));
                Ok(())
            }
        });
        let elapsed = started.elapsed();
        assert!(
            matches!(&result, Err(crate::Error::Other(message)) if message == "bad tag 0x78"),
            "{result:?}"
        );
        assert!(elapsed < Duration::from_secs(2), "the run took {elapsed:?}");
        let mut stopped = stopped.lock().unwrap().clone();
        stopped.sort();
        assert_eq!(stopped.iter().map(|&(id, _)| id).collect::<Vec<_>>(), [0, 1]);
        for (thread_id, at) in stopped {
            assert!(at >= Duration::from_millis(200), "thread {thread_id} stopped at {at:?}");
            assert!(at < Duration::from_secs(2), "thread {thread_id} stopped at {at:?}");
        }
        let mut ios = ios.lock().unwrap().clone();
        ios.sort_by_key(|&(thread_id, _)| thread_id);
        let closed: Vec<_> = ios
            .iter()
            .map(|(_, io)| {
                let io = io.lock().unwrap();
                (io.closed, io.counters_logged)
            })
            .collect();
        assert_eq!(closed, [(true, 0), (true, 0), (false, 1)]);
    }
}
