//! Results output formatting

pub mod failure;
pub mod html;

use crate::config::OutputFormat;
use crate::thresholds::{ThresholdResult, ValidityResult, Verdict};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use xylem_common::{VerificationMismatch, VerificationReport};
use xylem_core::connection::ConnectionReport;
use xylem_core::stats::tuple_collector::{BucketLatencyHistogram, LatencyHistogram};
use xylem_core::stats::{
    AggregatedStats, BreakdownClock, BreakdownSummary, OperationStats, PartSummary, RequestCounts,
    SendLagSummary, SplitMissCounts, TupleStatsCollector, WorkerSendLagSummary,
    LATE_SEND_THRESHOLD,
};
use xylem_core::threading::LostConnections;
use xylem_core::traffic_group::{Dispatch, TimestampSourceConfig};

/// Latency summary in microseconds. Optional min, max, standard deviation, and
/// confidence interval fields use `null` in JSON when absent. Numeric mean and
/// percentile values can be zero placeholders. The mean requires a nonzero
/// `sample_count`; percentiles also require a nonzero `percentile_sample_count`.
/// Text and HTML display unavailable values as `n/a`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LatencyStats {
    /// Smallest recorded latency; null when no latency was recorded.
    pub min_us: Option<f64>,
    /// Largest recorded latency; null when no latency was recorded.
    pub max_us: Option<f64>,
    pub mean_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub p999_us: f64,
    pub p9999_us: f64,
    pub p99999_us: f64,
    /// Sample standard deviation; null with fewer than two latencies.
    pub std_dev_us: Option<f64>,
    /// Half-width of the 95% confidence interval of the mean; null with
    /// fewer than two latencies.
    pub confidence_interval_us: Option<f64>,
    /// Number of latencies recorded, after any sampling rate.
    pub sample_count: u64,
    /// Retained percentile samples for reservoir policies, or total represented
    /// observation weight for sketches and histograms, after aggregation.
    /// Unknown for older serialized summaries that did not include this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percentile_sample_count: Option<u64>,
    /// Latencies above a configured `max_value_us` of an HDR histogram, which
    /// were recorded at that bound. Omitted unless the bound is configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clamped_samples: Option<u64>,
}

impl LatencyStats {
    /// The mean is meaningful only when a latency was recorded.
    fn mean_for_display(&self) -> Option<f64> {
        (self.sample_count > 0).then_some(self.mean_us)
    }

    /// Percentiles also require retained or represented percentile samples.
    fn percentile_for_display(&self, value: f64) -> Option<f64> {
        (self.sample_count > 0 && self.percentile_sample_count.unwrap_or(0) > 0).then_some(value)
    }

    /// Min and max require at least one recorded latency.
    fn range_for_display(&self, value: Option<f64>) -> Option<f64> {
        value.filter(|_| self.sample_count > 0)
    }

    /// Sample standard deviation and mean confidence interval require two.
    fn dispersion_for_display(&self, value: Option<f64>) -> Option<f64> {
        value.filter(|_| self.sample_count >= 2)
    }
}

/// Lag of open-loop requests behind their intended send times, in
/// microseconds. The values are null when no open-loop request was sent
/// (closed loop).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SendLagStats {
    /// Number of open-loop measurement requests sent
    pub sample_count: u64,
    pub mean_us: Option<f64>,
    pub p99_us: Option<f64>,
    pub max_us: Option<f64>,
    /// Lag above which a send counts in `requests.late_sends`
    pub late_threshold_us: f64,
}

impl SendLagStats {
    fn new(summary: &SendLagSummary) -> Self {
        Self {
            sample_count: summary.sample_count,
            mean_us: summary.mean.map(micros),
            p99_us: summary.p99.map(micros),
            max_us: summary.max.map(micros),
            late_threshold_us: micros(LATE_SEND_THRESHOLD),
        }
    }
}

/// Where the latency of completed measurement requests went, apart from the
/// send lag (see [`SendLagStats`]).
///
/// Each part is summarized over its own distribution: the percentiles of the
/// parts do not add up to the percentiles of the total latency.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LatencyBreakdownStats {
    /// Clock of the service latencies: `user_space`, `kernel_software`,
    /// `nic_hardware`, `nic_calibrated`, or `mixed` when requests differ.
    /// Null when no request completed.
    pub clock: Option<BreakdownClock>,
    /// Requests with TX and RX timestamps on the same clock and RX at or
    /// after TX. Their round trips contribute to all three split parts.
    pub kernel_split_count: u64,
    /// Requests without a kernel split, by cause. `tx` and `rx` count missing
    /// timestamps (a request with neither counts in both), `clock_mismatch`
    /// counts pairs from different clocks, and `reversed` counts same-clock
    /// pairs with RX before TX. Older results default `reversed` to zero.
    /// Present only for traffic groups with `timestamps = "kernel"` or
    /// `{ hardware = ... }`, for those with `"nic"` if it counts any request,
    /// and globally when any group has it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kernel_split_missing: Option<SplitMissCounts>,
    /// Split requests where `network_server_us` exceeded `user_round_trip_us`
    /// and the negative host residual was recorded as zero. Omitted without
    /// splits and in older results that did not count these requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_stack_clamped: Option<u64>,
    /// Service excluding send lag, measured in user-space cycles for requests
    /// without a split and as `network_server_us` for split requests.
    pub service_us: BreakdownPartStats,
    /// User-space round trip minus `network_server_us`, zero if negative.
    /// Null when no request had a kernel split.
    pub host_stack_us: Option<BreakdownPartStats>,
    /// RX minus TX timestamp. For `nic_calibrated`, TX is a host scheduling
    /// timestamp before DMA and RX is a converted NIC hardware timestamp.
    /// Null when no request had a kernel split.
    pub network_server_us: Option<BreakdownPartStats>,
    /// User-space round trip of the split requests, measured in cycles from
    /// the send call's return to the receive call's return. It is less than
    /// `network_server_us + host_stack_us` where the host residual was clamped
    /// and equal otherwise. Null when no request had a kernel split.
    pub user_round_trip_us: Option<BreakdownPartStats>,
    /// TCP handshake latency before sending the request (cycles, SW-only),
    /// present only when connections reconnect (`max_requests_per_connection`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_us: Option<BreakdownPartStats>,
    /// Combined TCP handshake + request round trip (cycles, SW-only),
    /// present only when connections reconnect (`max_requests_per_connection`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_request_us: Option<BreakdownPartStats>,
}

impl LatencyBreakdownStats {
    /// The breakdown of a scope; `report_missing`: some group of the scope
    /// reports its missing splits (see [`reports_missing_splits`])
    fn new(summary: &BreakdownSummary, report_missing: bool) -> Self {
        Self {
            clock: summary.clock,
            kernel_split_count: summary.kernel_split_count,
            kernel_split_missing: report_missing.then_some(summary.kernel_split_missing),
            host_stack_clamped: (summary.kernel_split_count > 0)
                .then_some(summary.host_stack_clamped),
            service_us: BreakdownPartStats::new(&summary.service),
            host_stack_us: summary.host_stack.as_ref().map(BreakdownPartStats::new),
            network_server_us: summary.network_server.as_ref().map(BreakdownPartStats::new),
            user_round_trip_us: summary.user_round_trip.as_ref().map(BreakdownPartStats::new),
            connect_us: summary.connect.as_ref().map(BreakdownPartStats::new),
            connect_request_us: summary.connect_request.as_ref().map(BreakdownPartStats::new),
        }
    }

    /// Each part with its label, in output order
    pub(crate) fn parts(&self) -> Vec<(&'static str, Option<&BreakdownPartStats>)> {
        let mut parts = vec![
            ("Service", Some(&self.service_us)),
            ("Host stack", self.host_stack_us.as_ref()),
            ("Net+server", self.network_server_us.as_ref()),
            ("User RTT", self.user_round_trip_us.as_ref()),
        ];
        if let Some(connect) = self.connect_us.as_ref() {
            parts.push(("Connect", Some(connect)));
        }
        if let Some(connect_request) = self.connect_request_us.as_ref() {
            parts.push(("Connect+req", Some(connect_request)));
        }
        parts
    }

    /// Plain-text notes shared by the console and HTML reports.
    fn notes(&self) -> Vec<String> {
        let mut notes = Vec::new();
        // A zero can also be the default for an older result without `reversed`.
        if let Some(missing) = self.kernel_split_missing.filter(|m| m.reversed > 0) {
            notes.push(format!(
                "Reversed timestamps (RX before TX): {}. These requests use user-space cycles \
                 for service and have no split.",
                missing.reversed
            ));
        }
        if let Some(count) = self.host_stack_clamped {
            notes.push(format!(
                "Host stack clamped to zero: {count} (Net+server exceeded User RTT)."
            ));
        }
        if self.clock == Some(BreakdownClock::NicCalibrated) {
            notes.push(
                "TX is a host scheduling timestamp before DMA and RX is a converted NIC hardware \
                 timestamp."
                    .to_string(),
            );
        }
        let rtt = if self.kernel_split_count == 0 && self.kernel_split_missing.is_some() {
            "User RTT is available only for split requests."
        } else if self.kernel_split_count == 0 || self.host_stack_clamped == Some(0) {
            "User RTT has those of Host stack + Net+server per request."
        } else {
            "User RTT can be less than Host stack + Net+server when the host residual is clamped."
        };
        notes.push(format!(
            "Each part's percentiles are of that part alone; they do not add up to the total's. \
             {rtt}"
        ));
        notes
    }

    /// The clock as written in JSON, or `n/a`
    pub(crate) fn clock_name(&self) -> &'static str {
        match self.clock {
            None => "n/a",
            Some(BreakdownClock::UserSpace) => "user_space",
            Some(BreakdownClock::KernelSoftware) => "kernel_software",
            Some(BreakdownClock::NicHardware) => "nic_hardware",
            Some(BreakdownClock::NicCalibrated) => "nic_calibrated",
            Some(BreakdownClock::Mixed) => "mixed",
        }
    }
}

/// Report reasons for missing splits with kernel timestamps, and with the
/// NIC timestamps of a user-space stack if any request lacked a valid split.
fn reports_missing_splits(timestamps: &TimestampSourceConfig, summary: &BreakdownSummary) -> bool {
    match timestamps {
        TimestampSourceConfig::User => false,
        TimestampSourceConfig::Kernel | TimestampSourceConfig::Hardware(_) => true,
        TimestampSourceConfig::Nic => summary.kernel_split_missing != SplitMissCounts::default(),
    }
}

/// One part of the latency breakdown in microseconds; the values are null
/// when the part has no samples
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BreakdownPartStats {
    pub sample_count: u64,
    /// Exact mean
    pub mean_us: Option<f64>,
    pub p50_us: Option<f64>,
    pub p99_us: Option<f64>,
    pub p999_us: Option<f64>,
    /// Exact maximum
    pub max_us: Option<f64>,
}

impl BreakdownPartStats {
    fn new(summary: &PartSummary) -> Self {
        Self {
            sample_count: summary.sample_count,
            mean_us: summary.mean.map(micros),
            p50_us: summary.p50.map(micros),
            p99_us: summary.p99.map(micros),
            p999_us: summary.p999.map(micros),
            max_us: summary.max.map(micros),
        }
    }

    /// The values in output order: mean, p50, p99, p99.9, max
    pub(crate) fn values(&self) -> [Option<f64>; 5] {
        [self.mean_us, self.p50_us, self.p99_us, self.p999_us, self.max_us]
    }
}

/// Microseconds in a duration.
fn micros(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000_000.0
}

/// Format an optional value with two decimals, or `n/a`.
pub(crate) fn format_optional(value: Option<f64>) -> String {
    value.map_or_else(|| "n/a".to_string(), |value| format!("{value:.2}"))
}

/// Format an optional sample count, preserving zero and large integers.
fn format_optional_count(value: Option<u64>) -> String {
    value.map_or_else(|| "n/a".to_string(), |value| value.to_string())
}

/// The error replies by kind, as ` (KIND: count, ...)`; empty without any.
/// Kinds come from the server, so control characters are escaped.
fn error_kinds(requests: &RequestCounts) -> String {
    if requests.errors_by_kind.is_empty() {
        return String::new();
    }
    let kinds: Vec<_> = requests
        .errors_by_kind
        .iter()
        .map(|(kind, count)| format!("{}: {count}", kind.escape_debug()))
        .collect();
    format!(" ({})", kinds.join(", "))
}

/// Statistics for one (time bucket, group, thread, connection) tuple.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatsRecord {
    pub time_secs: f64,
    pub group_id: usize,
    /// Worker thread that owns the connection; connection IDs restart at 0
    /// on every thread.
    pub thread_id: usize,
    pub connection_id: usize,
    pub request_count: u64,
    /// Recorded successful latencies for this tuple, after any sampling rate.
    /// Unknown for records serialized before this field was added.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_sample_count: Option<u64>,
    /// Samples retained by this tuple's reservoir, or observations represented
    /// by its sketch or histogram. Aggregate reservoirs have their own capacity,
    /// so their retained counts need not equal summed record counts. Unknown for
    /// older serialized records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percentile_sample_count: Option<u64>,
    pub throughput_rps: f64,
    pub throughput_mbps: f64,
    pub latency_p50_us: f64,
    pub latency_p99_us: f64,
    pub latency_p999_us: f64,
    pub latency_mean_us: f64,
}

impl StatsRecord {
    /// Format the console preview using only this record's sample counts.
    fn format_preview(&self) -> String {
        let p99 = if self.latency_sample_count.unwrap_or(0) > 0
            && self.percentile_sample_count.unwrap_or(0) > 0
        {
            format!("{:.2}μs", self.latency_p99_us)
        } else {
            "n/a".to_string()
        };
        format!(
            "  t={:.1}s g={} t{} c={}: {:.0} rps, p99={p99}",
            self.time_secs, self.group_id, self.thread_id, self.connection_id, self.throughput_rps
        )
    }
}

/// Write `results` to `path` as pretty-printed JSON, then print `message`
/// followed by the path.
fn write_pretty_json<T: Serialize>(results: &T, path: &str, message: &str) -> Result<()> {
    let json = serde_json::to_string_pretty(results)?;
    let mut file = File::create(path)?;
    file.write_all(json.as_bytes())?;
    println!("{message}: {path}");
    Ok(())
}

/// Growth of a group's open requests per second as a share of its offered rate,
/// with the 95% interval
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct BacklogGrowth {
    pub group: usize,
    pub growth: f64,
    pub low: f64,
    pub high: f64,
}

/// The first matching run outcome and the measurement that decided it
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    pub name: String,
    pub reason: String,
    pub observed: Option<f64>,
    pub limit: Option<f64>,
    /// Every open-loop group whose backlog was measured
    pub backlog_growth: Vec<BacklogGrowth>,
}

/// Detailed experiment results with per-group breakdown
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DetailedExperimentResults {
    pub experiment: ExperimentMetadata,
    pub target: TargetMetadata,
    /// "invalid_run" when a validity check failed, else "thresholds_failed"
    /// when a threshold failed, else "pass"
    #[serde(default)]
    pub verdict: Verdict,
    /// Run outcome, present only for profiles with `[outcome]`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<Outcome>,
    /// Every threshold expression, in key order
    #[serde(default)]
    pub thresholds: Vec<ThresholdResult>,
    /// Every validity check of every traffic group it applies to
    #[serde(default)]
    pub validity: Vec<ValidityResult>,
    pub global: GlobalStats,
    pub traffic_groups: Vec<TrafficGroupResults>,
    /// Raw statistics records per time bucket, group, thread and connection.
    /// Users can aggregate by time, group, or connection as needed.
    /// Only included when `stats.include_records = true` in config.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub records: Vec<StatsRecord>,
    /// How each worker thread with `timestamps = "nic"` converted its NIC's
    /// timestamps to the user-space clock, by thread id; absent without such
    /// threads
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub nic_clock_calibration: Vec<NicClockCalibration>,
    /// Every worker thread, by thread id
    #[serde(default)]
    pub worker_threads: Vec<WorkerThread>,
}

/// Per-worker-thread open-loop send-lag diagnostics
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerSendLag {
    /// Maximum send lag observed on this thread, in microseconds
    pub max_us: f64,
    /// Unix timestamp in microseconds when `max_us` occurred
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_at_unix_us: Option<u64>,
    /// Count of late sends (`lag > LATE_SEND_THRESHOLD`) in each 1-second
    /// bucket from the start of the measurement window
    pub late_sends_per_sec: Vec<u64>,
}

impl From<WorkerSendLagSummary> for WorkerSendLag {
    fn from(summary: WorkerSendLagSummary) -> Self {
        Self {
            max_us: micros(summary.max),
            max_at_unix_us: summary.max_at_unix_us,
            late_sends_per_sec: summary.late_sends_per_sec,
        }
    }
}

/// ntcp boundary samples and counter deltas for one worker's measured load loop.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NtcpWindow {
    // Older reports also recorded `false` for a supported fast path disabled by configuration.
    #[serde(alias = "rpc_fast_enabled_start")]
    pub fast_path_supported_start: bool,
    #[serde(alias = "rpc_fast_active_start")]
    pub fast_path_active_start: bool,
    #[serde(alias = "rpc_fast_enabled_end")]
    pub fast_path_supported_end: bool,
    #[serde(alias = "rpc_fast_active_end")]
    pub fast_path_active_end: bool,
    // Reports predating flow telemetry have no boundary counts or graduation total.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_flows_start: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_flows_end: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_pending_flows_start: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_pending_flows_end: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graduations: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub exits: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub graduate_rejects: BTreeMap<String, u64>,
    pub tx_accepted_writes: u64,
    pub tx_fast_writes: u64,
    pub tx_fast_wire_packets: u64,
    /// Fraction of positive native try_write receipts admitted by the buffered fast entry.
    pub tx_fast_write_fraction: Option<f64>,
    pub rx_fallbacks: BTreeMap<String, u64>,
    pub tx_fallbacks: BTreeMap<String, u64>,
    pub native_fallbacks: BTreeMap<String, u64>,
    /// Packets the network discarded during the window, by ntcp drop
    /// reason; only the reasons that counted any
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub drops: BTreeMap<String, u64>,
    /// The stack's TCP segments sent, retransmits, timeouts, loss probes and
    /// recoveries during the window, by counter name, including zero.
    /// Reports predating them have none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tcp: BTreeMap<String, u64>,
    /// With `tcp_segmentation` set in the profile (TSO): the TCP segments
    /// longer than one frame that the device took to split during the window
    /// (`aggregates`), and those it refused, whose data went out in single
    /// frames (`refused`), including zero. Omitted without TSO.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tcp_segmentation: BTreeMap<String, u64>,
    /// Polls of the stack during the window, those that found nothing to do,
    /// and the time spent in the latter; see
    /// [`xylem_transport::NtcpCounters::empty_polls`]. Reports predating them
    /// have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub polls: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty_polls: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty_poll_ns: Option<u64>,
    /// The window's [`xylem_transport::DriveMaxima`], with times on the base of
    /// [`StatsRecord::time_secs`]. Reports predating these five have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_drive_gap_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_drive_gap_time_secs: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rx_backlog: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rx_backlog_time_secs: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rx_backlog_ns: Option<u64>,
    /// RX descriptors of the worker's queue as its device granted them; see
    /// [`xylem_transport::NtcpCounters::rx_desc`]. Omitted where there are
    /// none (TUN, AF_XDP), where the device's driver does not tell, and in
    /// reports predating it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rx_desc: Option<u16>,
    /// Maximum packets received per `Network::drive` call. Older reports omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receive_burst: Option<usize>,
    /// Places the worker's stack had for received packets that wait, the
    /// profile's (`ntcp.retained_receive_packets`) or ntcp's own number.
    /// Reports predating it have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_receive_packets: Option<usize>,
    /// Queue TX buffer shortages during the measured loop, before drain.
    /// DPDK counts mbuf pool allocation failures. Native mlx5 reports TX pressure.
    /// `None` preserves an absent field in older reports. New windows contain
    /// `Some(None)` for an unmeasured queue or `Some(Some(delta))` for a count.
    #[serde(
        default,
        deserialize_with = "deserialize_tx_nombuf",
        skip_serializing_if = "Option::is_none"
    )]
    pub tx_nombuf: Option<Option<u64>>,
    /// Why this window has no queue delta, omitted for measurements and old reports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_nombuf_unmeasured: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dpdk_port_id: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dpdk_port_tx_packets: Option<u64>,
}

/// Serde calls this only for a present key. Keep an explicit null distinct
/// from a missing key, which `default` leaves as the outer `None`.
fn deserialize_tx_nombuf<'de, D>(deserializer: D) -> Result<Option<Option<u64>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<u64>::deserialize(deserializer).map(Some)
}

impl From<(xylem_transport::NtcpCounters, xylem_transport::NtcpCounters)> for NtcpWindow {
    fn from((start, end): (xylem_transport::NtcpCounters, xylem_transport::NtcpCounters)) -> Self {
        fn deltas(start: BTreeMap<&str, u64>, end: BTreeMap<&str, u64>) -> BTreeMap<String, u64> {
            end.into_iter()
                .map(|(name, count)| (name.to_owned(), count - start[name]))
                .collect()
        }
        let tx_accepted_writes = end.tx_accepted_writes - start.tx_accepted_writes;
        let tx_fast_writes = end.tx_fast_writes - start.tx_fast_writes;
        let drives = end.drive_maxima;
        let driven = drives.gap_ns > 0;
        let secs = |ns: u64| (ns - drives.window_start_ns) as f64 / 1e9;
        let (tx_nombuf, tx_nombuf_unmeasured) = match (start.tx_nombuf, end.tx_nombuf) {
            (Some(before), Some(after)) => match after.checked_sub(before) {
                Some(delta) => (Some(delta), None),
                None => (None, Some("queue tx_nombuf decreased during the window".to_owned())),
            },
            (None, Some(_)) => (None, Some("missing tx_nombuf at window start".to_owned())),
            (Some(_), None) => (None, Some("missing tx_nombuf at window end".to_owned())),
            (None, None) => (None, Some("backend does not measure queue tx_nombuf".to_owned())),
        };
        let dpdk_port_id = end.dpdk_port_tx.map(|(port, _)| port);
        let dpdk_port_tx_packets = match (start.dpdk_port_tx, end.dpdk_port_tx) {
            (Some((a, Some(before))), Some((b, Some(after)))) if a == b => {
                after.checked_sub(before)
            }
            _ => None,
        };
        Self {
            fast_path_supported_start: start.fast_path_supported,
            fast_path_active_start: start.fast_path_active,
            fast_path_supported_end: end.fast_path_supported,
            fast_path_active_end: end.fast_path_active,
            active_flows_start: Some(start.active_flows),
            active_flows_end: Some(end.active_flows),
            sync_pending_flows_start: Some(start.sync_pending_flows),
            sync_pending_flows_end: Some(end.sync_pending_flows),
            graduations: Some(end.graduations - start.graduations),
            exits: deltas(start.exits, end.exits),
            graduate_rejects: deltas(start.graduate_rejects, end.graduate_rejects),
            tx_accepted_writes,
            tx_fast_writes,
            tx_fast_wire_packets: end.tx_fast_wire_packets - start.tx_fast_wire_packets,
            tx_fast_write_fraction: (tx_accepted_writes != 0)
                .then(|| tx_fast_writes as f64 / tx_accepted_writes as f64),
            rx_fallbacks: deltas(start.rx_fallbacks, end.rx_fallbacks),
            tx_fallbacks: deltas(start.tx_fallbacks, end.tx_fallbacks),
            native_fallbacks: deltas(start.native_fallbacks, end.native_fallbacks),
            drops: deltas(start.drops, end.drops).into_iter().filter(|&(_, n)| n > 0).collect(),
            tcp: deltas(start.tcp, end.tcp),
            tcp_segmentation: deltas(start.tcp_segmentation, end.tcp_segmentation),
            polls: Some(end.polls - start.polls),
            empty_polls: Some(end.empty_polls - start.empty_polls),
            empty_poll_ns: Some(end.empty_poll_ns - start.empty_poll_ns),
            max_drive_gap_ns: driven.then_some(drives.gap_ns),
            max_drive_gap_time_secs: driven.then(|| secs(drives.gap_start_ns)),
            max_rx_backlog: driven.then_some(drives.backlog),
            max_rx_backlog_time_secs: (drives.backlog > 0).then(|| secs(drives.backlog_start_ns)),
            max_rx_backlog_ns: (drives.backlog_ns > 0).then_some(drives.backlog_ns),
            rx_desc: end.rx_desc,
            receive_burst: Some(end.receive_burst),
            retained_receive_packets: Some(end.retained_receive_packets),
            tx_nombuf: Some(tx_nombuf),
            tx_nombuf_unmeasured,
            dpdk_port_id,
            dpdk_port_tx_packets,
        }
    }
}

/// An RDMA worker's settings in effect, its writes over its measured load
/// loop, and its connections' ends
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaWindow {
    /// Messages each connection could hold for the server
    pub slots: usize,
    /// Messages the server could hold for a connection, the fewest of any
    /// connection
    pub peer_slots: usize,
    /// Bytes of the largest message xylem received and sent, its 8-byte
    /// header included, and of the largest one the server received
    pub max_message: usize,
    pub peer_max_message: usize,
    /// Bytes of each connection's writes that could wait for a free slot
    pub wait_limit: usize,
    /// Writes that waited in the transport for a free slot of the server and
    /// went out joined with others
    pub joined_writes: u64,
    /// Writes the transport took only a part of, or nothing
    pub refused_writes: u64,
    /// Connections that ended in order, but without the confirmation of
    /// their last messages: with bytes among them, which may be lost, or
    /// without any
    pub ended_data_unconfirmed: u64,
    pub ended_control_unconfirmed: u64,
}

impl From<xylem_transport::RdmaCounters> for RdmaWindow {
    fn from(window: xylem_transport::RdmaCounters) -> Self {
        Self {
            slots: window.slots,
            peer_slots: window.peer_slots,
            max_message: window.max_message,
            peer_max_message: window.peer_max_message,
            wait_limit: window.wait_limit,
            joined_writes: window.joined_writes,
            refused_writes: window.refused_writes,
            ended_data_unconfirmed: window.ended_data_unconfirmed,
            ended_control_unconfirmed: window.ended_control_unconfirmed,
        }
    }
}

/// One worker thread of the run
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerThread {
    pub thread_id: usize,
    /// The thread's NUMA memory policy, read once it was pinned: "bind"
    /// with `experiment.numa_membind`, "none" for the kernel's default
    /// (first touch), or a policy the process was started with, such as
    /// numactl's
    pub memory_policy: String,
    /// The nodes the policy allocates from; empty for "none"
    pub memory_nodes: Vec<usize>,
    /// The thread's requests completed inside the measurement window, error
    /// replies included: its part of the global `total_requests`. Reports
    /// predating it have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed: Option<u64>,
    /// Open-loop send-lag diagnostics for this thread; omitted when the thread
    /// sent no open-loop measurement requests
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_lag: Option<WorkerSendLag>,
    /// Present for each measured ntcp worker, including when periodic logging is off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ntcp_counters: Option<NtcpWindow>,
    /// Present for each measured RDMA worker
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rdma: Option<RdmaWindow>,
    /// Connections whose close linger expired during this worker's teardown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_linger_timeouts: Option<u64>,
    /// Open-loop arrivals that found no connection with a free pipeline slot
    /// (`pending_count == max_pending_per_connection`) when due; 0 for closed-loop
    #[serde(default)]
    pub cap_blocked_sends: u64,
    /// Measured requests that hit transport write backpressure (`WouldBlock` or
    /// a partial write leaving bytes waiting for `Writable`)
    #[serde(default)]
    pub write_blocked_sends: u64,
    /// Highest `pending_count()` observed on any connection of this thread
    /// during the measurement window
    #[serde(default)]
    pub max_pending_depth: usize,
    /// The client NIC's receive drops over the measurement window, for a
    /// thread that reads them (DPDK's queue 0 thread, every AF_XDP thread);
    /// omitted for the others
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nic_rx_drops: Option<NicRxDropsWindow>,
    /// Time this thread ran on a CPU over its measurement window, in ns
    /// (`/proc/thread-self/schedstat` field 1); Linux only
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_run_ns: Option<u64>,
    /// Time this thread waited on a run queue over its measurement window,
    /// in ns (`/proc/thread-self/schedstat` field 2); Linux only
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_wait_ns: Option<u64>,
}

impl WorkerThread {
    /// Worker thread `thread_id` with memory policy `policy`
    pub fn new(thread_id: usize, policy: xylem_core::threading::MemoryPolicy) -> Self {
        Self {
            thread_id,
            memory_policy: policy.mode.to_string(),
            memory_nodes: policy.nodes,
            completed: None,
            send_lag: None,
            ntcp_counters: None,
            rdma: None,
            close_linger_timeouts: None,
            cap_blocked_sends: 0,
            write_blocked_sends: 0,
            max_pending_depth: 0,
            nic_rx_drops: None,
            window_run_ns: None,
            window_wait_ns: None,
        }
    }
}

/// The client NIC's receive drops over one worker thread's measurement
/// window: how far each counter rose, which a run that passed their check
/// leaves at 0
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NicRxDropsWindow {
    /// What the counters count over ("DPDK port 0", "AF_XDP ifindex 3
    /// queue 1")
    pub scope: String,
    /// Received frames the NIC dropped; null when it does not measure them
    pub rx_missed: Option<u64>,
    /// Why the NIC does not measure `rx_missed`; present only when it is
    /// null
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rx_missed_unmeasured: Option<String>,
    /// Times the driver found no receive buffer to post
    pub rx_nombuf: u64,
}

impl From<&xylem_core::threading::worker::NicRxDropsWindow> for NicRxDropsWindow {
    fn from(window: &xylem_core::threading::worker::NicRxDropsWindow) -> Self {
        let (rx_missed, rx_missed_unmeasured) = match &window.rx_missed {
            xylem_transport::NicCount::Measured(count) => (Some(*count), None),
            xylem_transport::NicCount::Unmeasured(reason) => (None, Some(reason.clone())),
        };
        Self {
            scope: window.scope.clone(),
            rx_missed,
            rx_missed_unmeasured,
            rx_nombuf: window.rx_nombuf,
        }
    }
}

/// How one worker thread converted its NIC's timestamps to the user-space
/// clock (`nic_calibrated` latency breakdowns)
///
/// The thread fits the NIC clock to the user-space clock from paired
/// readings taken about every 100 ms over a sliding window of 32. The fit
/// fields are null if no fit existed at the end of the run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NicClockCalibration {
    pub thread_id: usize,
    /// Nanoseconds of the user-space clock per NIC clock tick, by the last fit
    pub ns_per_tick: Option<f64>,
    /// RMS residual of the last fit, in nanoseconds: the typical error of a
    /// converted RX timestamp
    pub residual_rms_ns: Option<f64>,
    /// Largest residual of any fit during the run, in nanoseconds
    pub max_residual_ns: Option<f64>,
    /// Readings of the last fit's window that it used and dropped as outliers
    pub inliers: usize,
    pub outliers: usize,
    /// Readings refused because a clock did not move forward
    pub rejected_samples: u64,
    /// Receives whose RX hardware timestamp was converted
    pub converted_rx_stamps: u64,
    /// Receives without a convertible RX hardware timestamp; their requests
    /// have no kernel split
    pub unconverted_rx_stamps: u64,
}

impl NicClockCalibration {
    /// Worker thread `thread_id`'s report
    pub fn new(thread_id: usize, report: &xylem_transport::ClockCalibrationReport) -> Self {
        Self {
            thread_id,
            ns_per_tick: report.ns_per_tick,
            residual_rms_ns: report.residual_rms_ns,
            max_residual_ns: report.max_residual_ns,
            inliers: report.inliers,
            outliers: report.outliers,
            rejected_samples: report.rejected_samples,
            converted_rx_stamps: report.converted,
            unconverted_rx_stamps: report.unconverted,
        }
    }
}

/// Experiment metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExperimentMetadata {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub duration_secs: f64,
    /// The configured warm-up before the measurement window
    /// (`experiment.warmup`), 0 without one; absent from older results
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warmup_secs: Option<f64>,
    /// Seconds from the first measured request to the end of the run, which
    /// throughput is computed over. Excludes connection setup and warmup.
    #[serde(default)]
    pub measured_duration_secs: f64,
    /// Earliest actual worker load-loop start, as Unix microseconds on this host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_load_loop_start_unix_us: Option<u64>,
    /// Latest actual worker load-loop end, before drain, as Unix microseconds on this host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_load_loop_end_unix_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    /// The worker threads' busy-poll budget (`experiment.busy_poll_us`);
    /// null when they did not busy-poll
    #[serde(default)]
    pub busy_poll_us: Option<u64>,
    /// The minimum resend timer that the profile set for the run's ntcp
    /// connections (`ntcp.rto_min_ms`); absent when it set none, which leaves
    /// ntcp's 200 ms, or when no group ran on ntcp
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ntcp_rto_min_ms: Option<u64>,
}

/// Target metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetMetadata {
    pub address: String,
    pub protocol: String,
    pub transport: String,
}

/// Global aggregated statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalStats {
    /// Requests completed inside the measurement window, which throughput
    /// counts, error replies included
    pub total_requests: u64,
    pub throughput_rps: f64,
    pub throughput_mbps: f64,
    /// Total transmitted bytes inside the measurement window
    #[serde(default)]
    pub tx_bytes: u64,
    /// Total received bytes inside the measurement window
    #[serde(default)]
    pub rx_bytes: u64,
    /// Transmitted bandwidth in Mbps inside the measurement window
    #[serde(default)]
    pub tx_mbps: f64,
    /// Received bandwidth in Mbps inside the measurement window
    #[serde(default)]
    pub rx_mbps: f64,
    /// Latencies of every request completed by a successful response,
    /// including those completed during the drain after the window
    pub latency: LatencyStats,
    /// Latencies of the requests completed by an error reply
    /// (`requests.errors`), kept out of `latency`
    #[serde(default)]
    pub error_latency: LatencyStats,
    /// What happened to every measurement request
    #[serde(default)]
    pub requests: RequestCounts,
    #[serde(default)]
    pub send_lag: SendLagStats,
    /// Where the latency went, apart from the send lag
    #[serde(default)]
    pub latency_breakdown: LatencyBreakdownStats,
    /// The requests of each operation of every group together, as
    /// [`TrafficGroupResults::operations`] has them, latencies under the
    /// global sampling policy; empty unless every group whose protocol
    /// declares operations declares the same ones
    #[serde(default)]
    pub operations: Vec<OperationResults>,
}

/// The requests of one operation of a traffic group's protocol, such as
/// NVMe/TCP's `read` or `write` (see `Protocol::operations`), apart from
/// the others, as fio reports a mixed job
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationResults {
    pub name: String,
    /// Requests completed, successful or by an error reply, in the
    /// measurement window or the drain; the operations' add up to the
    /// group's `requests.completed`
    pub completed: u64,
    /// Of those, the requests completed inside the measurement window,
    /// which throughput counts; the operations' add up to the group's
    pub total_requests: u64,
    pub throughput_rps: f64,
    /// Latencies of its successful responses, including those completed
    /// during the drain, kept as the group's are; the operations' latencies
    /// are the group's
    pub latency: LatencyStats,
}

impl OperationResults {
    fn list(operations: &[OperationStats]) -> Vec<Self> {
        operations
            .iter()
            .map(|operation| Self {
                name: operation.name.to_string(),
                completed: operation.completed,
                total_requests: operation.stats.total_requests,
                throughput_rps: operation.stats.throughput_rps,
                latency: DetailedExperimentResults::latency_stats(&operation.stats),
            })
            .collect()
    }
}

/// First payload verification mismatch recorded in a traffic group
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationMismatchStats {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub offset: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_len: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_len: Option<usize>,
    pub detail: String,
}

impl From<VerificationMismatch> for VerificationMismatchStats {
    fn from(m: VerificationMismatch) -> Self {
        Self {
            kind: m.kind,
            key: m.key,
            offset: m.offset,
            expected: m.expected,
            actual: m.actual,
            expected_len: m.expected_len,
            actual_len: m.actual_len,
            detail: m.detail,
        }
    }
}

/// Payload verification summary for a traffic group with opt-in verification
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationStats {
    pub verified: u64,
    pub failures: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_mismatch: Option<VerificationMismatchStats>,
}

impl From<VerificationReport> for VerificationStats {
    fn from(r: VerificationReport) -> Self {
        Self {
            verified: r.verified,
            failures: r.failures,
            first_mismatch: r.first_mismatch.map(VerificationMismatchStats::from),
        }
    }
}

/// Per-traffic-group results
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrafficGroupResults {
    pub id: usize,
    pub name: String,
    pub target: String,
    pub protocol: String,
    pub threads: Vec<usize>,
    pub connections: usize,
    pub policy: String,
    /// How the policy's arrivals reach the connections: "connection" or "group"
    #[serde(default)]
    pub dispatch: Dispatch,
    /// The policy's gradual start during the warm-up; omitted without one
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warmup_ramp: Option<WarmupRampResults>,
    pub stats: GroupStats,
    /// The requests of each operation the group's protocol declares, in its
    /// order, such as NVMe/TCP's `read` and `write`; empty for a protocol
    /// without operations
    #[serde(default)]
    pub operations: Vec<OperationResults>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocol_metadata: Option<JsonValue>,
    /// Every connection the group opened, by thread and connection ID (the
    /// key of `records`), with its local socket address and counts of bytes and requests
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub connection_addrs: Vec<ConnectionAddr>,
    /// Payload verification summary when opt-in verification is enabled on this group
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<VerificationStats>,
    /// The group's connections whose peer ended them after setup, which
    /// makes the run invalid; omitted when it lost none
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lost_connections: Option<LostConnections>,
}

/// How a group's rate rose to its policy's rate, from the start of the warm-up
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct WarmupRampResults {
    /// Rate at the start of the warm-up, in requests per second
    pub start_rate: f64,
    /// Time from there until the full rate
    pub duration_secs: f64,
}

/// The local socket address of one connection, and the application bytes
/// its transport accepted from xylem's writes (`sent`) and returned to its
/// reads (`received`), summed over every socket it opened
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionAddr {
    pub thread_id: usize,
    pub connection_id: usize,
    /// `IP:port` the connection had once open; null without one (Unix
    /// sockets). An unconnected UDP socket reports its unspecified bound IP.
    pub local_addr: Option<SocketAddr>,
    /// Bytes from its thread's measurement window start, after warmup, to
    /// the window's end, before the drain
    pub window_bytes_sent: u64,
    pub window_bytes_received: u64,
    /// Measurement requests whose matching reply arrived in the window,
    /// including error replies. Setup, warmup and preload requests do not
    /// count. Receipt determines the window even when the transmit timestamp
    /// arrives later. Older reports omit this count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_requests_completed: Option<u64>,
    /// Bytes from connect to close: setup, warmup, the drain and close
    /// included
    pub bytes_sent: u64,
    pub bytes_received: u64,
    /// Requests whose last byte the transport took, from connect to close:
    /// setup, fill, warmup, window and drain included
    pub requests_sent: u64,
    /// Whether the connection stood still when the run ended, with a request
    /// under way that `requests.timed_out` does not count (see
    /// [`ConnectionReport::stalled`]); omitted when it did not
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stalled: bool,
}

/// Per-group statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupStats {
    /// Requests completed inside the measurement window, which throughput
    /// counts, error replies included
    pub total_requests: u64,
    pub throughput_rps: f64,
    pub throughput_mbps: f64,
    /// Total transmitted bytes inside the measurement window
    #[serde(default)]
    pub tx_bytes: u64,
    /// Total received bytes inside the measurement window
    #[serde(default)]
    pub rx_bytes: u64,
    /// Transmitted bandwidth in Mbps inside the measurement window
    #[serde(default)]
    pub tx_mbps: f64,
    /// Received bandwidth in Mbps inside the measurement window
    #[serde(default)]
    pub rx_mbps: f64,
    /// Latencies of every request completed by a successful response,
    /// including those completed during the drain after the window
    pub latency: LatencyStats,
    /// Nonempty 1% steps of `latency`, as (upper bound in µs, count)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_histogram: Option<LatencyHistogram>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_histogram_by_bucket: Option<Vec<BucketLatencyHistogram>>,
    /// Latencies of the requests completed by an error reply
    /// (`requests.errors`), kept out of `latency`
    #[serde(default)]
    pub error_latency: LatencyStats,
    /// What happened to every measurement request
    #[serde(default)]
    pub requests: RequestCounts,
    #[serde(default)]
    pub send_lag: SendLagStats,
    /// Where the latency went, apart from the send lag
    #[serde(default)]
    pub latency_breakdown: LatencyBreakdownStats,
}

impl DetailedExperimentResults {
    /// Put each thread's connections in their groups' `connection_addrs`,
    /// in thread and connection order
    ///
    /// A group with no recorded activity is absent from the results (see
    /// [`Self::from_tuple_stats`]), along with its connections, unless
    /// [`Self::include_groups`] put it there.
    ///
    /// # Panics
    /// Panics if a connection lacks its window bytes or completion count.
    /// Its thread must finish the measurement window for the run to succeed.
    pub fn set_connection_addrs(
        &mut self,
        threads: impl IntoIterator<Item = (usize, Vec<ConnectionReport>)>,
    ) {
        for (thread_id, connections) in threads {
            for report in connections {
                let Some(group) =
                    self.traffic_groups.iter_mut().find(|group| group.id == report.group_id)
                else {
                    continue;
                };
                let (Some(window), Some(completed)) =
                    (report.window_bytes, report.window_requests_completed)
                else {
                    panic!(
                        "thread {thread_id}, connection {}: no measurement window",
                        report.connection_id
                    )
                };
                group.connection_addrs.push(ConnectionAddr {
                    thread_id,
                    connection_id: report.connection_id,
                    local_addr: report.local_addr,
                    window_bytes_sent: window.sent,
                    window_bytes_received: window.received,
                    window_requests_completed: Some(completed),
                    bytes_sent: report.bytes.sent,
                    bytes_received: report.bytes.received,
                    requests_sent: report.requests_sent,
                    stalled: report.stalled,
                });
            }
        }
        for group in &mut self.traffic_groups {
            group.connection_addrs.sort_by_key(|addr| (addr.thread_id, addr.connection_id));
        }
    }

    /// Include groups with no recorded activity, for example when all their
    /// connections ended or stalled during warm-up.
    pub fn include_groups(
        &mut self,
        group_ids: impl IntoIterator<Item = usize>,
        tuple_stats: &TupleStatsCollector,
        traffic_group_configs: &[xylem_core::traffic_group::TrafficGroupConfig],
    ) {
        let measured = Duration::from_secs_f64(self.experiment.measured_duration_secs);
        for group_id in group_ids {
            if self.traffic_groups.iter().any(|group| group.id == group_id) {
                continue;
            }
            let aggregated = tuple_stats.aggregate_empty_group(group_id, measured);
            self.traffic_groups.push(Self::group_results(
                group_id,
                &traffic_group_configs[group_id],
                &aggregated,
                tuple_stats,
                measured,
                tuple_stats.keeps_records(),
            ));
        }
        self.traffic_groups.sort_by_key(|group| group.id);
    }

    /// Record each traffic group's lost connections, those of every thread
    /// merged
    ///
    /// # Panics
    /// Panics if a group that lost connections is not in the results: put it
    /// there first (see [`Self::include_groups`]).
    pub fn set_lost_connections(&mut self, lost: BTreeMap<usize, LostConnections>) {
        for (group_id, lost) in lost {
            let group = self.traffic_groups.iter_mut().find(|group| group.id == group_id);
            let group = group.unwrap_or_else(|| {
                panic!("traffic group {group_id} lost connections and is not in the results")
            });
            group.lost_connections = Some(lost);
        }
    }

    /// Record each traffic group's merged payload verification report.
    pub fn set_verification_reports(&mut self, reports: BTreeMap<usize, VerificationReport>) {
        for (group_id, report) in reports {
            if let Some(group) = self.traffic_groups.iter_mut().find(|group| group.id == group_id) {
                group.verification = Some(VerificationStats::from(report));
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    /// Create detailed results for groups with recorded activity, including
    /// those whose only measurement was unsent arrivals.
    ///
    /// # Arguments
    /// * `include_records` - Whether to include per-bucket, per-connection records
    pub fn from_tuple_stats(
        experiment_name: String,
        experiment_description: Option<String>,
        seed: Option<u64>,
        target_address: String,
        target_protocol: String,
        target_transport: String,
        duration: Duration,
        tuple_stats: &TupleStatsCollector,
        traffic_group_configs: &[xylem_core::traffic_group::TrafficGroupConfig],
        include_records: bool,
    ) -> Self {
        let duration_secs = duration.as_secs_f64();
        let bucket_duration_secs = tuple_stats.bucket_duration().as_secs_f64();
        // Rates cover the measurement window, which excludes setup and
        // warmup; collectors that never ran a worker fall back to `duration`.
        let measured = tuple_stats.measured_duration().unwrap_or(duration);

        // Aggregate global stats
        let global_aggregated = tuple_stats.aggregate_global(measured);

        // Aggregate per-group stats
        let mut per_group_aggregated = tuple_stats.aggregate_by_group(measured);

        // Build raw records from entries (only if requested)
        let mut records: Vec<StatsRecord> = if include_records {
            tuple_stats
                .entries()
                .map(|(key, entry)| {
                    let width_secs = tuple_stats.bucket_width(key.time_bucket).as_secs_f64();
                    let total_bytes = (entry.tx_bytes + entry.rx_bytes) as f64;
                    let latency = entry.all_latency();
                    let latency_percentiles = latency.percentiles(&[0.5, 0.99, 0.999]);
                    StatsRecord {
                        time_secs: key.time_bucket as f64 * bucket_duration_secs,
                        group_id: key.group_id,
                        thread_id: key.thread_id,
                        connection_id: key.connection_id,
                        request_count: entry.request_count,
                        latency_sample_count: Some(latency.count()),
                        percentile_sample_count: Some(latency.percentile_sample_count()),
                        throughput_rps: entry.request_count as f64 / width_secs,
                        throughput_mbps: (total_bytes * 8.0) / (width_secs * 1_000_000.0),
                        latency_p50_us: latency_percentiles[0] as f64 / 1000.0,
                        latency_p99_us: latency_percentiles[1] as f64 / 1000.0,
                        latency_p999_us: latency_percentiles[2] as f64 / 1000.0,
                        latency_mean_us: latency.mean() as f64 / 1000.0,
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        // Sort by time, then group, then connection for consistent output
        records.sort_by(|a, b| {
            a.time_secs
                .partial_cmp(&b.time_secs)
                .unwrap()
                .then_with(|| a.group_id.cmp(&b.group_id))
                .then_with(|| a.thread_id.cmp(&b.thread_id))
                .then_with(|| a.connection_id.cmp(&b.connection_id))
        });

        // Build global stats
        let global = GlobalStats {
            total_requests: global_aggregated.total_requests,
            throughput_rps: global_aggregated.throughput_rps,
            throughput_mbps: global_aggregated.throughput_mbps,
            tx_bytes: global_aggregated.tx_bytes,
            rx_bytes: global_aggregated.rx_bytes,
            tx_mbps: global_aggregated.tx_mbps,
            rx_mbps: global_aggregated.rx_mbps,
            latency: Self::latency_stats(&global_aggregated),
            error_latency: Self::latency_stats(&tuple_stats.error_latency_global()),
            requests: tuple_stats.request_counts_global(),
            send_lag: SendLagStats::new(&tuple_stats.send_lag_global()),
            latency_breakdown: LatencyBreakdownStats::new(
                &tuple_stats.latency_breakdown_global(),
                traffic_group_configs.iter().enumerate().any(|(group_id, group)| {
                    let breakdown = tuple_stats.latency_breakdown(group_id);
                    reports_missing_splits(&group.timestamps, &breakdown)
                }),
            ),
            operations: OperationResults::list(&tuple_stats.aggregate_operations_global(measured)),
        };

        // Build per-group results
        let traffic_groups = traffic_group_configs
            .iter()
            .enumerate()
            .filter_map(|(group_id, config)| {
                // A blocked first write can leave counts without a single bucket.
                let aggregated = per_group_aggregated.remove(&group_id).or_else(|| {
                    (tuple_stats.request_counts(group_id).unsent > 0)
                        .then(|| tuple_stats.aggregate_empty_group(group_id, measured))
                })?;
                Some(Self::group_results(
                    group_id,
                    config,
                    &aggregated,
                    tuple_stats,
                    measured,
                    include_records,
                ))
            })
            .collect();

        DetailedExperimentResults {
            experiment: ExperimentMetadata {
                name: experiment_name,
                description: experiment_description,
                duration_secs,
                // `run_experiment` records the profile's
                warmup_secs: None,
                measured_duration_secs: measured.as_secs_f64(),
                actual_load_loop_start_unix_us: tuple_stats.actual_load_loop_unix_us().map(|v| v.0),
                actual_load_loop_end_unix_us: tuple_stats.actual_load_loop_unix_us().map(|v| v.1),
                seed,
                // `run_experiment` records the profile's
                busy_poll_us: None,
                ntcp_rto_min_ms: None,
            },
            target: TargetMetadata {
                address: target_address,
                protocol: target_protocol,
                transport: target_transport,
            },
            // `thresholds::evaluate` records the checks
            verdict: Verdict::Pass,
            outcome: None,
            thresholds: Vec::new(),
            validity: Vec::new(),
            global,
            traffic_groups,
            records,
            // `run_experiment` adds the worker threads' reports
            nic_clock_calibration: Vec::new(),
            worker_threads: Vec::new(),
        }
    }

    /// The results of traffic group `group_id`, from its aggregated
    /// statistics over the `measured` window and its counts
    fn group_results(
        group_id: usize,
        config: &xylem_core::traffic_group::TrafficGroupConfig,
        aggregated: &AggregatedStats,
        tuple_stats: &TupleStatsCollector,
        measured: Duration,
        include_records: bool,
    ) -> TrafficGroupResults {
        let (latency_histogram, latency_histogram_by_bucket) =
            tuple_stats.latency_histograms(group_id, include_records);
        let breakdown = tuple_stats.latency_breakdown(group_id);
        TrafficGroupResults {
            id: group_id,
            name: config.name.clone(),
            target: config.target.clone(),
            protocol: config.protocol.clone(),
            threads: config.threads.clone(),
            connections: config.connections_per_thread * config.threads.len(),
            policy: Self::format_policy_config(&config.traffic_policy),
            dispatch: config.traffic_policy.dispatch(),
            warmup_ramp: config.traffic_policy.warmup_ramp().map(|ramp| WarmupRampResults {
                start_rate: ramp.start_rate,
                duration_secs: ramp.duration.as_secs_f64(),
            }),
            stats: GroupStats {
                total_requests: aggregated.total_requests,
                throughput_rps: aggregated.throughput_rps,
                throughput_mbps: aggregated.throughput_mbps,
                tx_bytes: aggregated.tx_bytes,
                rx_bytes: aggregated.rx_bytes,
                tx_mbps: aggregated.tx_mbps,
                rx_mbps: aggregated.rx_mbps,
                latency: Self::latency_stats(aggregated),
                latency_histogram,
                latency_histogram_by_bucket,
                error_latency: Self::latency_stats(&tuple_stats.error_latency(group_id)),
                requests: tuple_stats.request_counts(group_id),
                send_lag: SendLagStats::new(&tuple_stats.send_lag(group_id)),
                latency_breakdown: LatencyBreakdownStats::new(
                    &breakdown,
                    reports_missing_splits(&config.timestamps, &breakdown),
                ),
            },
            operations: OperationResults::list(
                &tuple_stats.aggregate_operations(group_id, measured),
            ),
            protocol_metadata: None,
            connection_addrs: Vec::new(),
            verification: None,
            lost_connections: None,
        }
    }

    /// Convert aggregated latencies to microseconds.
    fn latency_stats(aggregated: &AggregatedStats) -> LatencyStats {
        LatencyStats {
            min_us: aggregated.min_latency.map(micros),
            max_us: aggregated.max_latency.map(micros),
            mean_us: micros(aggregated.mean_latency),
            p50_us: micros(aggregated.latency_p50),
            p95_us: micros(aggregated.latency_p95),
            p99_us: micros(aggregated.latency_p99),
            p999_us: micros(aggregated.latency_p999),
            p9999_us: micros(aggregated.latency_p9999),
            p99999_us: micros(aggregated.latency_p99999),
            std_dev_us: aggregated.std_dev.map(micros),
            confidence_interval_us: aggregated.confidence_interval.map(micros),
            sample_count: aggregated.latency_sample_count,
            percentile_sample_count: aggregated.percentile_sample_count,
            clamped_samples: aggregated.clamped_samples,
        }
    }

    /// Format the latency summary lines with `indent` before each label.
    fn format_latency(latency: &LatencyStats, indent: &str) -> String {
        // Align values in column 17 when the label fits.
        let width = 17 - indent.len();
        let mut lines = vec![
            ("Mean:", format_optional(latency.mean_for_display())),
            ("Min:", format_optional(latency.range_for_display(latency.min_us))),
            ("Max:", format_optional(latency.range_for_display(latency.max_us))),
            ("p50:", format_optional(latency.percentile_for_display(latency.p50_us))),
            ("p95:", format_optional(latency.percentile_for_display(latency.p95_us))),
            ("p99:", format_optional(latency.percentile_for_display(latency.p99_us))),
            ("p999:", format_optional(latency.percentile_for_display(latency.p999_us))),
            ("Std Dev:", format_optional(latency.dispersion_for_display(latency.std_dev_us))),
            (
                "95% CI:",
                latency
                    .dispersion_for_display(latency.confidence_interval_us)
                    .map_or("n/a".into(), |ci| format!("±{ci:.2}")),
            ),
            ("Samples:", latency.sample_count.to_string()),
            ("Percentile samples:", format_optional_count(latency.percentile_sample_count)),
        ];
        if let Some(clamped) = latency.clamped_samples {
            lines.push(("Clamped:", clamped.to_string()));
        }
        lines
            .into_iter()
            .map(|(label, value)| {
                let width = width.max(label.len() + 1);
                format!("{indent}{label:<width$}{value}\n")
            })
            .collect()
    }

    /// Format one row per operation with `indent` before each label: its
    /// completed requests, throughput and latency in columns, then an empty
    /// line; nothing without operations
    fn format_operations(operations: &[OperationResults], indent: &str) -> String {
        if operations.is_empty() {
            return String::new();
        }
        let width = 17 - indent.len();
        let row = |label: &str, columns: [String; 7]| {
            let width = width.max(label.len() + 1);
            let columns: String = columns.iter().map(|column| format!("{column:<12}")).collect();
            format!("{indent}{label:<width$}{}\n", columns.trim_end())
        };
        let header = ["Completed", "Req/s", "Mean", "p50", "p99", "p99.9", "Max"];
        let mut text = format!("{indent}Operations (latency in μs):\n");
        text += &row("", header.map(str::to_string));
        for operation in operations {
            let latency = &operation.latency;
            let percentile = |value| format_optional(latency.percentile_for_display(value));
            text += &row(
                &format!("  {}:", operation.name),
                [
                    operation.completed.to_string(),
                    format!("{:.2}", operation.throughput_rps),
                    format_optional(latency.mean_for_display()),
                    percentile(latency.p50_us),
                    percentile(latency.p99_us),
                    percentile(latency.p999_us),
                    format_optional(latency.range_for_display(latency.max_us)),
                ],
            );
        }
        text + "\n"
    }

    /// Format the error latency summary with request-count-style indentation.
    fn format_error_latency(latency: &LatencyStats, indent: &str) -> String {
        let width = 17 - indent.len();
        let line = |label: &str, value: String| {
            let width = width.max(label.len() + 1);
            format!("{indent}{label:<width$}{value}\n")
        };
        format!(
            "{indent}Error latency (μs):\n{}{}{}{}{}{}",
            line("  Mean:", format_optional(latency.mean_for_display())),
            line("  p50:", format_optional(latency.percentile_for_display(latency.p50_us))),
            line("  p99:", format_optional(latency.percentile_for_display(latency.p99_us))),
            line("  Max:", format_optional(latency.range_for_display(latency.max_us))),
            line("  Samples:", latency.sample_count.to_string()),
            line("  Percentile samples:", format_optional_count(latency.percentile_sample_count)),
        )
    }

    /// Print the request counts, error replies and send lags with `indent`
    /// before each label.
    fn print_requests(
        requests: &RequestCounts,
        error_latency: &LatencyStats,
        send_lag: &SendLagStats,
        indent: &str,
    ) {
        let width = 17 - indent.len();
        let line = |label: &str, value: String| println!("{indent}{label:<width$}{value}");
        println!("{indent}Requests:");
        line("  Sent:", requests.sent.to_string());
        line("  Completed:", requests.completed.to_string());
        line("  Errors:", format!("{}{}", requests.errors, error_kinds(requests)));
        line("  Timed out:", requests.timed_out.to_string());
        line("  Late resp.:", requests.late_responses.to_string());
        line("  Failed:", requests.failed.to_string());
        line("  Late sends:", requests.late_sends.to_string());
        let capped = if requests.unsent_capped {
            " (lower bound)"
        } else {
            ""
        };
        line("  Unsent:", format!("{}{capped}", requests.unsent));
        if requests.timed_out > 0 {
            println!(
                "{indent}  WARNING: {} requests got no response within the request or \
                 drain timeout; they have no latency",
                requests.timed_out
            );
        }
        if requests.errors > 0 {
            println!(
                "{indent}  WARNING: {} requests got an error reply; their latency is in \
                 the error latency, not the latency above",
                requests.errors
            );
            println!();
            print!("{}", Self::format_error_latency(error_latency, indent));
        }
        println!();
        println!("{indent}Send lag (μs, late above {:.0}):", send_lag.late_threshold_us);
        line("  Mean:", format_optional(send_lag.mean_us));
        line("  p99:", format_optional(send_lag.p99_us));
        line("  Max:", format_optional(send_lag.max_us));
    }

    /// Format the latency breakdown with `indent` before each label: one row
    /// per part, with the mean, p50, p99, p99.9 and max in columns.
    fn format_breakdown(breakdown: &LatencyBreakdownStats, indent: &str) -> String {
        let width = 17 - indent.len();
        let mut text = format!("{indent}Latency breakdown (μs):\n");
        let mut line =
            |label: &str, value: String| text += &format!("{indent}{label:<width$}{value}\n");
        line("  Clock:", breakdown.clock_name().to_string());
        line("  Split reqs:", breakdown.kernel_split_count.to_string());
        if let Some(missing) = &breakdown.kernel_split_missing {
            line(
                "  Unsplit, no:",
                format!(
                    "TX stamp {}, RX stamp {}; clock mismatch {}",
                    missing.tx, missing.rx, missing.clock_mismatch
                ),
            );
        }
        line("", "Mean      p50       p99       p99.9     Max".to_string());
        for (label, part) in breakdown.parts() {
            let row = match part {
                Some(part) => part
                    .values()
                    .map(|value| format!("{:<10}", format_optional(value)))
                    .concat()
                    .trim_end()
                    .to_string(),
                None => "n/a (no kernel split)".to_string(),
            };
            line(&format!("  {label}:"), row);
        }
        for note in breakdown.notes() {
            text += &format!("{indent}  {note}\n");
        }
        text
    }

    /// Print one line per worker thread's NIC clock calibration
    fn print_nic_clock_calibration(calibrations: &[NicClockCalibration]) {
        println!("NIC clock calibration:");
        let ns =
            |value: Option<f64>| value.map_or_else(|| "n/a".to_string(), |v| format!("{v:.0}"));
        for c in calibrations {
            let rate = c.ns_per_tick.map_or_else(|| "no fit".to_string(), |r| format!("{r:.6}"));
            println!(
                "  Thread {}: {} ns/tick, residual rms {} ns, max {} ns; RX stamps \
                 converted {}, unconverted {}",
                c.thread_id,
                rate,
                ns(c.residual_rms_ns),
                ns(c.max_residual_ns),
                c.converted_rx_stamps,
                c.unconverted_rx_stamps
            );
        }
    }

    /// Format a policy config as a human-readable string
    fn format_policy_config(policy: &xylem_core::traffic_group::PolicyConfig) -> String {
        match policy {
            xylem_core::traffic_group::PolicyConfig::ClosedLoop => "closed-loop".to_string(),
            xylem_core::traffic_group::PolicyConfig::FixedRate { rate, .. } => {
                format!("fixed-rate({})", rate)
            }
            xylem_core::traffic_group::PolicyConfig::Poisson { rate, .. } => {
                format!("poisson({})", rate)
            }
            xylem_core::traffic_group::PolicyConfig::Adaptive { .. } => "adaptive".to_string(),
            xylem_core::traffic_group::PolicyConfig::Sinusoidal {
                base_rate,
                amplitude,
                period,
                ..
            } => {
                format!(
                    "sinusoidal(base={}, amp={}, period={}s)",
                    base_rate,
                    amplitude,
                    period.as_secs_f64()
                )
            }
            xylem_core::traffic_group::PolicyConfig::Ramp {
                start_rate,
                end_rate,
                duration,
                ..
            } => {
                format!("ramp({} -> {} over {}s)", start_rate, end_rate, duration.as_secs_f64())
            }
            xylem_core::traffic_group::PolicyConfig::Spike {
                normal_rate,
                spike_rate,
                spike_duration,
                ..
            } => {
                format!(
                    "spike(normal={}, spike={}, dur={}s)",
                    normal_rate,
                    spike_rate,
                    spike_duration.as_secs_f64()
                )
            }
            xylem_core::traffic_group::PolicyConfig::Sawtooth {
                min_rate,
                max_rate,
                period,
                ..
            } => {
                format!("sawtooth({}-{}, period={}s)", min_rate, max_rate, period.as_secs_f64())
            }
        }
    }

    /// Print results to stdout in human-readable format
    pub fn print_human(&self) {
        println!("\n{}", "=".repeat(70));
        println!("Xylem Detailed Experiment Results");
        println!("{}", "=".repeat(70));
        println!();
        println!("Experiment: {}", self.experiment.name);
        if let Some(ref desc) = self.experiment.description {
            println!("Description: {}", desc);
        }
        println!("Duration: {:.2}s", self.experiment.duration_secs);
        println!("Measured: {:.2}s", self.experiment.measured_duration_secs);
        if let Some(seed) = self.experiment.seed {
            println!("Seed: {}", seed);
        }
        println!();
        println!("Transport: {}", self.target.transport);
        println!("Traffic Groups: {}", self.traffic_groups.len());
        println!();

        println!("{}", "-".repeat(70));
        println!("GLOBAL STATISTICS");
        println!("{}", "-".repeat(70));
        println!("Total Requests:  {}", self.global.total_requests);
        println!("Throughput:      {:.2} req/s", self.global.throughput_rps);
        println!("Bandwidth:       {:.2} Mbps", self.global.throughput_mbps);
        if self.global.tx_bytes > 0 || self.global.rx_bytes > 0 {
            println!(
                "TX:              {} bytes ({:.2} Mbps)",
                self.global.tx_bytes, self.global.tx_mbps
            );
            println!(
                "RX:              {} bytes ({:.2} Mbps)",
                self.global.rx_bytes, self.global.rx_mbps
            );
        }
        println!();
        println!("Latency (μs):");
        print!("{}", Self::format_latency(&self.global.latency, "  "));
        println!();
        print!("{}", Self::format_operations(&self.global.operations, ""));
        Self::print_requests(
            &self.global.requests,
            &self.global.error_latency,
            &self.global.send_lag,
            "",
        );
        println!();
        print!("{}", Self::format_breakdown(&self.global.latency_breakdown, ""));
        println!();
        if !self.nic_clock_calibration.is_empty() {
            Self::print_nic_clock_calibration(&self.nic_clock_calibration);
            println!();
        }

        for (i, group) in self.traffic_groups.iter().enumerate() {
            println!("{}", "-".repeat(70));
            println!("TRAFFIC GROUP {}: {}", i, group.name);
            println!("{}", "-".repeat(70));
            println!("Target:          {} ({})", group.target, group.protocol);
            println!("Policy:          {}", group.policy);
            if !group.dispatch.is_connection() {
                println!("Dispatch:        {}", group.dispatch);
            }
            println!("Threads:         {:?}", group.threads);
            println!("Connections:     {}", group.connections);
            println!();
            println!("Statistics:");
            println!("  Requests:      {}", group.stats.total_requests);
            println!("  Throughput:    {:.2} req/s", group.stats.throughput_rps);
            println!("  Bandwidth:     {:.2} Mbps", group.stats.throughput_mbps);
            if group.stats.tx_bytes > 0 || group.stats.rx_bytes > 0 {
                println!(
                    "  TX:            {} bytes ({:.2} Mbps)",
                    group.stats.tx_bytes, group.stats.tx_mbps
                );
                println!(
                    "  RX:            {} bytes ({:.2} Mbps)",
                    group.stats.rx_bytes, group.stats.rx_mbps
                );
            }
            println!();
            println!("  Latency (μs):");
            print!("{}", Self::format_latency(&group.stats.latency, "    "));
            println!();
            print!("{}", Self::format_operations(&group.operations, "  "));
            Self::print_requests(
                &group.stats.requests,
                &group.stats.error_latency,
                &group.stats.send_lag,
                "  ",
            );
            println!();
            print!("{}", Self::format_breakdown(&group.stats.latency_breakdown, "  "));

            if let Some(ref v) = group.verification {
                Self::print_verification(v);
            }

            if let Some(ref metadata) = group.protocol_metadata {
                println!();
                println!("  Protocol Metadata:");
                println!("{}", serde_json::to_string_pretty(metadata).unwrap_or_default());
            }
            println!();
        }

        // Records summary (per-connection data)
        if !self.records.is_empty() {
            // Count unique time buckets and connections
            let unique_times: std::collections::HashSet<_> =
                self.records.iter().map(|r| r.time_secs as u64).collect();
            let unique_conns: std::collections::HashSet<_> = self
                .records
                .iter()
                .map(|r| (r.group_id, r.thread_id, r.connection_id))
                .collect();

            println!("{}", "-".repeat(70));
            println!(
                "RECORDS ({} entries: {} time buckets x {} connections)",
                self.records.len(),
                unique_times.len(),
                unique_conns.len()
            );
            println!("{}", "-".repeat(70));

            // Show first few entries
            println!("Sample records (time, group, thread, conn, rps, p99):");
            for record in self.records.iter().take(10) {
                println!("{}", record.format_preview());
            }
            if self.records.len() > 10 {
                println!("  ... and {} more records", self.records.len() - 10);
            }
            println!();
        }

        self.print_checks();
        println!("{}", "=".repeat(70));
    }

    /// Print payload verification summary for one traffic group
    fn print_verification(v: &VerificationStats) {
        println!();
        println!("  Verification:  {} verified, {} failures", v.verified, v.failures);
        let Some(ref m) = v.first_mismatch else {
            return;
        };
        let key_part = m.key.as_deref().unwrap_or("<none>");
        println!(
            "    First mismatch: {} key={} offset={}: {}",
            m.kind, key_part, m.offset, m.detail
        );
        if let (Some(exp), Some(act)) = (m.expected, m.actual) {
            println!("      byte: expected=0x{exp:02x} actual=0x{act:02x}");
        }
        if m.expected_len.is_some() || m.actual_len.is_some() {
            println!("      len:  expected={:?} actual={:?}", m.expected_len, m.actual_len);
        }
    }

    /// Print the verdict with every validity check and threshold
    fn print_checks(&self) {
        let status = |ok: bool| if ok { "ok" } else { "FAIL" };
        println!("{}", "-".repeat(70));
        println!("VERDICT: {}", self.verdict.label());
        if let Some(o) = &self.outcome {
            let value = |n: Option<f64>| n.map_or_else(|| "n/a".into(), |v| v.to_string());
            let (v, limit) = (value(o.observed), value(o.limit));
            println!("OUTCOME: {} — {} (observed {v}, limit {limit})", o.name, o.reason);
            for b in &o.backlog_growth {
                let [growth, low, high] = [b.growth, b.low, b.high].map(|share| share * 100.0);
                println!("  Group {} backlog growth: {growth:.3}% of the offered rate (95% interval {low:.3}% to {high:.3}%)", b.group);
            }
        }
        println!("{}", "-".repeat(70));
        if self.validity.is_empty() {
            println!("Validity:        none applied");
        } else {
            println!("Validity:");
        }
        for check in &self.validity {
            println!(
                "  {:<6}{}: {} (limit {})",
                status(check.ok),
                check.key(),
                check.observed_text(),
                check.limit_text()
            );
            if let Some(reason) = &check.reason {
                println!("        {reason}");
            }
        }
        if self.thresholds.is_empty() {
            println!("Thresholds:      none configured");
        } else {
            println!("Thresholds:");
        }
        for threshold in &self.thresholds {
            println!(
                "  {:<6}{}: {} (observed {})",
                status(threshold.ok),
                threshold.key(),
                threshold.expression,
                threshold.observed_text()
            );
        }
        println!();
    }

    /// Write results to JSON file
    pub fn write_json(&self, path: &str) -> Result<()> {
        write_pretty_json(self, path, "Detailed results written to")
    }
}

/// Print the human-readable summary, then write the result files for `format`.
///
/// `json` and `html` replace the extension of `file`. `both` removes the
/// extension of `file` and then sets one, so a dotted stem loses its last
/// part: `results.v1.txt` becomes `results.json` and `results.html`. `human`
/// writes no file.
pub fn write_results(
    results: &DetailedExperimentResults,
    format: &OutputFormat,
    file: &Path,
) -> Result<()> {
    results.print_human();

    match format {
        OutputFormat::Human => {
            // Human format - console output only, no file
            tracing::debug!("Human format selected - output printed to console");
        }
        OutputFormat::Json => {
            let json_path = file.with_extension("json");
            tracing::debug!("Writing JSON results to {}", json_path.display());
            write_json_file(results, &json_path)?;
            tracing::info!("Results written to: {}", json_path.display());
        }
        OutputFormat::Html => {
            let html_path = file.with_extension("html");
            tracing::debug!("Writing HTML report to {}", html_path.display());
            write_html_file(results, &html_path)?;
            tracing::info!("HTML report written to: {}", html_path.display());
        }
        OutputFormat::Both => {
            let base_path = file.with_extension("");
            let json_path = base_path.with_extension("json");
            let html_path = base_path.with_extension("html");
            tracing::debug!(
                "Writing JSON and HTML results to {} and {}",
                json_path.display(),
                html_path.display()
            );
            write_json_file(results, &json_path)?;
            write_html_file(results, &html_path)?;
            tracing::info!(
                "Results written to: {} and {}",
                json_path.display(),
                html_path.display()
            );
        }
    }

    Ok(())
}

/// Write the JSON results file and log a failure.
fn write_json_file(results: &DetailedExperimentResults, path: &Path) -> Result<()> {
    let path_str = path.to_str().ok_or_else(|| anyhow::anyhow!("Invalid output file path"))?;
    if let Err(e) = results.write_json(path_str) {
        tracing::error!("Failed to write JSON results to {}: {}", path.display(), e);
        return Err(e);
    }
    Ok(())
}

/// Write the HTML report and log a failure.
fn write_html_file(results: &DetailedExperimentResults, path: &Path) -> Result<()> {
    let path_str = path.to_str().ok_or_else(|| anyhow::anyhow!("Invalid output file path"))?;
    if let Err(e) = html::generate_html_report(results, path_str) {
        tracing::error!("Failed to write HTML report to {}: {}", path.display(), e);
        return Err(e);
    }
    Ok(())
}

#[cfg(test)]
mod ntcp_window_tests {
    use super::*;
    use xylem_transport::{DriveMaxima, NtcpCounters};

    #[test]
    fn historical_ntcp_worker_flags_serialize_with_current_names() {
        for enabled in [false, true] {
            let worker: WorkerThread = serde_json::from_value(serde_json::json!({
                "thread_id": 0,
                "memory_policy": "none",
                "memory_nodes": [],
                "ntcp_counters": {
                    "rpc_fast_enabled_start": enabled,
                    "rpc_fast_active_start": false,
                    "rpc_fast_enabled_end": enabled,
                    "rpc_fast_active_end": enabled,
                    "tx_accepted_writes": 0,
                    "tx_fast_writes": 0,
                    "tx_fast_wire_packets": 0,
                    "tx_fast_write_fraction": null,
                    "rx_fallbacks": {},
                    "tx_fallbacks": {},
                    "native_fallbacks": {}
                }
            }))
            .unwrap();
            let json = serde_json::to_value(&worker).unwrap();
            let counters = &json["ntcp_counters"];
            assert_eq!(worker.ntcp_counters.as_ref().unwrap().tx_nombuf, None);
            assert_eq!(counters["fast_path_supported_start"], enabled);
            assert_eq!(counters["fast_path_active_start"], false);
            assert_eq!(counters["fast_path_supported_end"], enabled);
            assert_eq!(counters["fast_path_active_end"], enabled);
            assert!(!counters.as_object().unwrap().keys().any(|key| key.starts_with("rpc_")));
            for field in [
                "active_flows_start",
                "active_flows_end",
                "sync_pending_flows_start",
                "sync_pending_flows_end",
                "graduations",
                "exits",
                "graduate_rejects",
                "tcp",
                "tcp_segmentation",
                "polls",
                "empty_polls",
                "empty_poll_ns",
                "rx_desc",
                "retained_receive_packets",
                "tx_nombuf",
                "tx_nombuf_unmeasured",
            ] {
                assert!(counters.get(field).is_none(), "unexpected historical field {field}");
            }
            assert!(json.get("completed").is_none(), "{json}");
            assert_eq!(serde_json::from_value::<WorkerThread>(json).unwrap(), worker);
        }
    }

    #[test]
    fn ntcp_window_uses_admissions_and_independent_port_samples() {
        let start = || NtcpCounters {
            fast_path_supported: true,
            fast_path_active: true,
            active_flows: 3,
            sync_pending_flows: 2,
            graduations: 10,
            exits: [("rx_fallback", 7)].into(),
            graduate_rejects: [("write_waiting", 4)].into(),
            tx_accepted_writes: 30,
            tx_fast_writes: 8,
            tx_fast_wire_packets: 5,
            rx_fallbacks: [("duplicate_ack", 2)].into(),
            tx_fallbacks: [("retx_ring_full", 2)].into(),
            native_fallbacks: [("tx_retx_ring_full", 2)].into(),
            drops: [("FAST_PATH_SYNC_PENDING", 1), ("TCP_OLD_DATA", 4)].into(),
            tcp: [
                ("out_segments", 900),
                ("retransmitted_segments", 30),
                ("timeout_retransmitted_segments", 17),
                ("timeouts", 16),
                ("reno_failures", 3),
                ("sack_failures", 5),
                ("reno_recovery_failures", 1),
                ("sack_recovery_failures", 2),
                ("loss_failures", 4),
                ("loss_probes", 4),
                ("loss_probe_recoveries", 3),
                ("sack_recoveries", 2),
                ("reno_recoveries", 1),
                ("dsack_received", 7),
            ]
            .into(),
            tcp_segmentation: BTreeMap::new(),
            polls: 1_000,
            empty_polls: 700,
            empty_poll_ns: 90_000,
            drive_maxima: DriveMaxima::default(),
            rx_desc: Some(4096),
            receive_burst: 64,
            retained_receive_packets: 256,
            tx_nombuf: Some(17),
            dpdk_port_tx: Some((3, Some(400))),
        };
        let mut drive_maxima = DriveMaxima::default();
        drive_maxima.open(7_000_000_000);
        for (ms, frames) in [(1, 0), (4, 64), (5, 10)] {
            drive_maxima.count(7_000_000_000 + ms * 1_000_000, frames, 64);
        }
        let end = NtcpCounters {
            fast_path_supported: true,
            fast_path_active: false,
            active_flows: 0,
            sync_pending_flows: 0,
            graduations: 12,
            exits: [("rx_fallback", 12)].into(),
            graduate_rejects: [("write_waiting", 5)].into(),
            tx_accepted_writes: 40,
            tx_fast_writes: 12,
            tx_fast_wire_packets: 6,
            rx_fallbacks: [("duplicate_ack", 5)].into(),
            tx_fallbacks: [("retx_ring_full", 5)].into(),
            native_fallbacks: [("tx_retx_ring_full", 5)].into(),
            drops: [("FAST_PATH_SYNC_PENDING", 3), ("TCP_OLD_DATA", 4)].into(),
            tcp: [
                ("out_segments", 1000),
                ("retransmitted_segments", 59),
                ("timeout_retransmitted_segments", 36),
                ("timeouts", 34),
                ("reno_failures", 7),
                ("sack_failures", 8),
                ("reno_recovery_failures", 2),
                ("sack_recovery_failures", 4),
                ("loss_failures", 9),
                ("loss_probes", 8),
                ("loss_probe_recoveries", 5),
                ("sack_recoveries", 4),
                ("reno_recoveries", 2),
                ("dsack_received", 7),
            ]
            .into(),
            tcp_segmentation: BTreeMap::new(),
            polls: 1_500,
            empty_polls: 720,
            empty_poll_ns: 93_000,
            drive_maxima,
            rx_desc: Some(4096),
            receive_burst: 64,
            retained_receive_packets: 256,
            tx_nombuf: Some(20),
            dpdk_port_tx: Some((3, Some(412))),
        };
        let mut worker = WorkerThread::new(3, xylem_core::threading::MemoryPolicy::none());
        worker.ntcp_counters = Some(NtcpWindow::from((start(), end)));
        let report = worker.ntcp_counters.as_ref().unwrap();
        assert!(report.fast_path_supported_start && report.fast_path_supported_end);
        assert!(report.fast_path_active_start && !report.fast_path_active_end);
        let json = &serde_json::to_value(&worker).unwrap()["ntcp_counters"];
        assert_eq!(json["active_flows_start"], 3);
        assert_eq!(json["active_flows_end"], 0);
        assert_eq!(json["sync_pending_flows_start"], 2);
        assert_eq!(json["sync_pending_flows_end"], 0);
        assert_eq!(json["graduations"], 2);
        assert_eq!(json["exits"]["rx_fallback"], 5);
        assert_eq!(json["graduate_rejects"]["write_waiting"], 1);
        assert_eq!(
            (report.tx_fast_writes, report.tx_accepted_writes, report.tx_fast_wire_packets),
            (4, 10, 1)
        );
        assert_eq!(report.tx_fast_write_fraction, Some(0.4));
        assert_eq!(report.rx_fallbacks["duplicate_ack"], 3);
        assert_eq!(report.tx_fallbacks["retx_ring_full"], 3);
        assert_eq!(report.native_fallbacks["tx_retx_ring_full"], 3);
        assert_eq!(report.dpdk_port_tx_packets, Some(12));
        assert_eq!(json["tx_nombuf"], 3);
        assert!(json.get("tx_nombuf_unmeasured").is_none());
        assert_eq!(
            (&json["polls"], &json["empty_polls"], &json["empty_poll_ns"]),
            (&500.into(), &20.into(), &3_000.into())
        );
        // Only the reasons that counted during the window
        assert_eq!(json["drops"], serde_json::json!({ "FAST_PATH_SYNC_PENDING": 2 }));
        // Every stack count, including those that did not move
        assert_eq!(
            json["tcp"],
            serde_json::json!({
                "out_segments": 100,
                "retransmitted_segments": 29,
                "timeout_retransmitted_segments": 19,
                // Three of the 18 expiries had no timeout category.
                "timeouts": 18,
                "reno_failures": 4,
                "sack_failures": 3,
                "reno_recovery_failures": 1,
                "sack_recovery_failures": 2,
                "loss_failures": 5,
                "loss_probes": 4,
                "loss_probe_recoveries": 2,
                "sack_recoveries": 2,
                "reno_recoveries": 1,
                "dsack_received": 0
            })
        );
        let idle = serde_json::to_value(NtcpWindow::from((start(), start()))).unwrap();
        assert!(idle.get("drops").is_none(), "{idle}");
        assert_eq!(idle["tcp"].as_object().unwrap().len(), 14, "{idle}");
        assert!(idle["tcp"].as_object().unwrap().values().all(|n| n == 0), "{idle}");
        assert_eq!(idle["tx_fast_write_fraction"], JsonValue::Null);
        assert_eq!(idle["dpdk_port_tx_packets"], 0);
        assert_eq!(idle["tx_nombuf"], 0);
        assert!(idle.get("tx_nombuf_unmeasured").is_none());
        // Times count from the window's start; without a drive there is nothing
        for (field, value) in [
            ("max_drive_gap_ns", serde_json::json!(3_000_000)),
            ("max_drive_gap_time_secs", serde_json::json!(0.001)),
            ("max_rx_backlog", serde_json::json!(74)),
            ("max_rx_backlog_time_secs", serde_json::json!(0.004)),
            ("max_rx_backlog_ns", serde_json::json!(1_000_000)),
        ] {
            assert_eq!((json.get(field), idle.get(field)), (Some(&value), None), "{field}");
        }
        assert_eq!(idle["graduations"], 0);
        for field in ["polls", "empty_polls", "empty_poll_ns"] {
            assert_eq!(idle[field], 0, "{field}");
        }
        assert_eq!(idle["exits"]["rx_fallback"], 0);
        assert_eq!(idle["graduate_rejects"]["write_waiting"], 0);
        for unavailable in [None, Some(1)] {
            let end = NtcpCounters {
                dpdk_port_tx: Some((3, unavailable)),
                ..start()
            };
            assert_eq!(NtcpWindow::from((start(), end)).dpdk_port_tx_packets, None);
        }
        // No TSO, no field
        assert!(json.get("tcp_segmentation").is_none(), "{json}");
        assert!(idle.get("tcp_segmentation").is_none(), "{idle}");
    }

    #[test]
    fn tx_nombuf_is_independent_across_windows() {
        let sample = |count| NtcpCounters {
            tx_nombuf: Some(count),
            ..Default::default()
        };
        for (start, end, delta) in [(17, 20, 3), (20, 20, 0), (25, 27, 2)] {
            let window = NtcpWindow::from((sample(start), sample(end)));
            let json = serde_json::to_value(&window).unwrap();
            assert_eq!(json["tx_nombuf"], delta);
            assert!(json.get("tx_nombuf_unmeasured").is_none());
            assert_eq!(serde_json::from_value::<NtcpWindow>(json).unwrap(), window);
        }
    }

    #[test]
    fn an_unmeasured_tx_nombuf_is_null_with_its_reason() {
        let sample = |tx_nombuf| NtcpCounters { tx_nombuf, ..Default::default() };
        for (start, end, reason) in [
            (None, None, "backend does not measure queue tx_nombuf"),
            (None, Some(8), "window start"),
            (Some(8), None, "window end"),
            (Some(8), Some(7), "decreased"),
        ] {
            let window = NtcpWindow::from((sample(start), sample(end)));
            let json = serde_json::to_value(&window).unwrap();
            assert_eq!(json.get("tx_nombuf"), Some(&JsonValue::Null));
            assert!(json["tx_nombuf_unmeasured"].as_str().unwrap().contains(reason), "{json}");
            assert_eq!(serde_json::from_value::<NtcpWindow>(json).unwrap(), window);
        }
    }

    /// Read back from a worker's entry in the results, as a reader would
    #[test]
    fn a_worker_names_its_granted_rx_descriptors_and_its_places_in_use() {
        let worker = |rx_desc| {
            let counters = || NtcpCounters {
                rx_desc,
                retained_receive_packets: 256,
                ..Default::default()
            };
            let mut worker = WorkerThread::new(3, xylem_core::threading::MemoryPolicy::none());
            worker.ntcp_counters = Some(NtcpWindow::from((counters(), counters())));
            let json = serde_json::to_string(&worker).unwrap();
            assert_eq!(serde_json::from_str::<WorkerThread>(&json).unwrap(), worker);
            serde_json::from_str::<JsonValue>(&json).unwrap()
        };
        let dpdk = worker(Some(4096));
        assert_eq!(dpdk["ntcp_counters"]["rx_desc"], 4096);
        assert_eq!(dpdk["ntcp_counters"]["retained_receive_packets"], 256);
        // No descriptors, no field
        let tun = worker(None);
        assert!(tun["ntcp_counters"].get("rx_desc").is_none(), "{tun}");
        assert_eq!(tun["ntcp_counters"]["retained_receive_packets"], 256);
        // Another transport has no ntcp_counters to name them in
        let tcp = WorkerThread::new(3, xylem_core::threading::MemoryPolicy::none());
        assert!(serde_json::to_value(tcp).unwrap().get("ntcp_counters").is_none());
    }

    #[test]
    fn tso_is_reported_only_when_on_with_the_window_s_counts() {
        let counters = |aggregates, refused| NtcpCounters {
            tcp_segmentation: [("aggregates", aggregates), ("refused", refused)].into(),
            ..Default::default()
        };
        let window = NtcpWindow::from((counters(100, 1), counters(350, 1)));
        let json = serde_json::to_value(&window).unwrap();
        assert_eq!(
            json["tcp_segmentation"],
            serde_json::json!({ "aggregates": 250, "refused": 0 })
        );
        assert_eq!(serde_json::from_value::<NtcpWindow>(json).unwrap(), window);
        // On, but no write was longer than a frame: still there, with zeros
        let unused = NtcpWindow::from((counters(0, 0), counters(0, 0)));
        let json = serde_json::to_value(unused).unwrap();
        assert_eq!(json["tcp_segmentation"], serde_json::json!({ "aggregates": 0, "refused": 0 }));
    }
}

#[cfg(test)]
mod rdma_window_tests {
    use super::*;

    #[test]
    fn rdma_workers_report_settings_and_counts_and_others_omit_them() {
        let mut thread = WorkerThread::new(2, xylem_core::threading::MemoryPolicy::none());
        assert!(serde_json::to_value(&thread).unwrap().get("rdma").is_none());
        let window = xylem_transport::RdmaCounters {
            slots: 512,
            peer_slots: 16,
            max_message: 4096,
            peer_max_message: 2048,
            wait_limit: 65536,
            joined_writes: 3,
            refused_writes: 4,
            ended_data_unconfirmed: 5,
            ended_control_unconfirmed: 6,
        };
        thread.rdma = Some(window.into());
        let json = serde_json::to_value(&thread).unwrap();
        assert_eq!(
            json["rdma"],
            serde_json::json!({
                "slots": 512, "peer_slots": 16,
                "max_message": 4096, "peer_max_message": 2048, "wait_limit": 65536,
                "joined_writes": 3, "refused_writes": 4,
                "ended_data_unconfirmed": 5, "ended_control_unconfirmed": 6
            })
        );
        assert_eq!(serde_json::from_value::<WorkerThread>(json).unwrap(), thread);
    }
}

#[cfg(test)]
mod nic_rx_drops_tests {
    use super::*;
    use xylem_core::threading::worker;
    use xylem_transport::NicCount;

    fn thread_json(rx_missed: Option<NicCount>) -> JsonValue {
        let mut thread = WorkerThread::new(2, xylem_core::threading::MemoryPolicy::none());
        thread.nic_rx_drops = rx_missed.map(|rx_missed| {
            let window = worker::NicRxDropsWindow {
                scope: "DPDK port 0".to_string(),
                rx_missed,
                rx_nombuf: 0,
            };
            NicRxDropsWindow::from(&window)
        });
        let json = serde_json::to_value(&thread).unwrap();
        let back: WorkerThread = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(back, thread);
        json
    }

    #[test]
    fn a_measured_rx_missed_has_its_count_and_no_reason() {
        assert_eq!(
            thread_json(Some(NicCount::Measured(0)))["nic_rx_drops"],
            serde_json::json!({ "scope": "DPDK port 0", "rx_missed": 0, "rx_nombuf": 0 })
        );
    }

    /// Null, never 0, with the reason beside it
    #[test]
    fn an_unmeasured_rx_missed_is_null_with_its_reason() {
        let reason = "the mlx5 firmware refused the DevX q-counter";
        assert_eq!(
            thread_json(Some(NicCount::Unmeasured(reason.to_string())))["nic_rx_drops"],
            serde_json::json!({
                "scope": "DPDK port 0",
                "rx_missed": null,
                "rx_missed_unmeasured": reason,
                "rx_nombuf": 0
            })
        );
    }

    #[test]
    fn a_thread_that_reads_no_nic_drops_omits_them() {
        assert!(thread_json(None).get("nic_rx_drops").is_none());
    }
}

#[cfg(test)]
mod percentile_count_tests {
    use super::*;

    #[test]
    fn latency_sample_count_preserves_u64_in_output_and_thresholds() {
        let mut config: crate::config::ProfileConfig = toml::from_str(
            r#"
[experiment]
name = "latency-count"
duration = "1s"

[[traffic_groups]]
name = "api"
target = "unused"
protocol = "xylem-echo"
threads = [0]
connections_per_thread = 1
traffic_policy = { type = "closed-loop" }

[output]
file = "unused"

[thresholds]
latency = ["mean == 5us", "p99 == 5us"]
"#,
        )
        .unwrap();
        config.validate().unwrap();

        let duration = Duration::from_secs(1);
        let mut collector =
            TupleStatsCollector::new(xylem_core::stats::SamplingPolicy::Unlimited, duration);
        collector.record_latency(0, 0, Duration::from_micros(5));
        let mut summary = collector.aggregate_global(duration);
        let mut results = DetailedExperimentResults::from_tuple_stats(
            "latency-count".into(),
            None,
            None,
            "unused".into(),
            "xylem-echo".into(),
            "tcp".into(),
            duration,
            &collector,
            &config.traffic_groups,
            false,
        );
        results.traffic_groups[0].stats.requests.sent = 1;
        results.global.requests.sent = 1;

        for count in [0, 1, u32::MAX as u64, u32::MAX as u64 + 1, u32::MAX as u64 + 2, u64::MAX] {
            // Change only the aggregate count; no large number of samples is needed.
            summary.latency_sample_count = count;
            let stats = DetailedExperimentResults::latency_stats(&summary);
            let sample_count: u64 = stats.sample_count;
            assert_eq!(sample_count, count);

            let json = serde_json::to_string(&stats).unwrap();
            let value: JsonValue = serde_json::from_str(&json).unwrap();
            assert_eq!(value["sample_count"].as_u64(), Some(count));
            let decoded: LatencyStats = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded.sample_count, count);
            results.global.latency = decoded;
            let output = serde_json::to_value(&results).unwrap();
            assert_eq!(output["global"]["latency"]["sample_count"].as_u64(), Some(count));

            let verdict = crate::thresholds::evaluate(&mut results, &config);
            assert_eq!(
                verdict,
                if count == 0 {
                    Verdict::ThresholdsFailed
                } else {
                    Verdict::Pass
                },
                "count {count}"
            );
            assert_eq!(results.thresholds.len(), 2);
            for threshold in &results.thresholds {
                assert_eq!(threshold.observed, (count > 0).then_some(5.0), "count {count}");
            }
        }
    }

    #[test]
    fn latency_json_includes_percentile_count_and_accepts_old_output() {
        let policy = xylem_core::stats::SamplingPolicy::Limited { max_samples: 3, rate: 1.0 };
        let mut collector = TupleStatsCollector::new(policy, Duration::from_secs(1));
        for _ in 0..10 {
            collector.record_latency(0, 0, Duration::from_micros(5));
        }
        let summary = collector.aggregate_global(Duration::from_secs(1));
        let stats = DetailedExperimentResults::latency_stats(&summary);
        assert_eq!((stats.sample_count, stats.percentile_sample_count), (10, Some(3)));
        let mut json = serde_json::to_value(stats).unwrap();
        assert_eq!(json["percentile_sample_count"], 3);
        let decoded: LatencyStats = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(decoded.percentile_sample_count, Some(3));
        json.as_object_mut().unwrap().remove("percentile_sample_count");
        let old: LatencyStats = serde_json::from_value(json).unwrap();
        assert_eq!(old.percentile_sample_count, None);
        assert!(serde_json::to_value(&old).unwrap().get("percentile_sample_count").is_none());
        assert_eq!(old.sample_count, 10);
    }

    #[test]
    fn freshly_computed_empty_summaries_serialize_zero() {
        let mut collector = TupleStatsCollector::new(
            xylem_core::stats::SamplingPolicy::None,
            Duration::from_secs(1),
        );
        collector.record_latency(1, 0, Duration::from_micros(5));
        collector.record_error_reply(1, 0, "error", Duration::from_micros(5));
        let duration = Duration::from_secs(1);
        for summary in [
            collector.aggregate_global(duration),
            collector.aggregate_by_group(duration)[&1].clone(),
            collector.error_latency_global(),
            collector.error_latency(1),
        ] {
            let stats = DetailedExperimentResults::latency_stats(&summary);
            assert_eq!(stats.percentile_sample_count, Some(0));
            let json = serde_json::to_value(stats).unwrap();
            assert_eq!(json.get("percentile_sample_count"), Some(&serde_json::json!(0)));
            let decoded: LatencyStats = serde_json::from_value(json).unwrap();
            assert_eq!(decoded.percentile_sample_count, Some(0));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xylem_core::stats::{BreakdownStats, LatencyBreakdown};
    use xylem_transport::{KernelClock, KernelTimestamp, Timestamp};

    #[test]
    fn console_breakdown_distinguishes_reversals_clamps_and_unknown_counts() {
        // Reuse the same cycle reading so only the timestamp order changes.
        let instant = Timestamp::now();
        let clock = KernelClock::NicCalibrated;
        let stamp = |nanos| instant.with_kernel(KernelTimestamp { nanos, clock });
        let mut stats = BreakdownStats::default();
        let mut record = |rx| {
            stats.record(&LatencyBreakdown::between(&stamp(10), &stamp(rx)));
            LatencyBreakdownStats::new(&stats.summary(), true)
        };
        let equal = record(10);
        let clamped = record(11);
        let mixed = record(9);
        let mut legacy = serde_json::to_value(&mixed).unwrap();
        legacy.as_object_mut().unwrap().remove("host_stack_clamped");
        legacy["kernel_split_missing"].as_object_mut().unwrap().remove("reversed");
        let legacy: LatencyBreakdownStats = serde_json::from_value(legacy).unwrap();
        for indent in ["", "  "] {
            let render = |stats| DetailedExperimentResults::format_breakdown(stats, indent);
            let text = render(&equal);
            assert!(text.contains("nic_calibrated"));
            assert!(text.contains("host scheduling timestamp before DMA"));
            assert!(text.contains("Host stack clamped to zero: 0"));
            assert!(!text.contains("Reversed timestamps"));
            assert!(render(&clamped).contains("Host stack clamped to zero: 1"));
            let text = render(&mixed);
            assert!(text.contains(&format!("{indent}  Reversed timestamps (RX before TX): 1")));
            assert!(text.contains("user-space cycles for service and have no split"));
            assert!(text.contains(&format!("{indent}  Host stack clamped to zero: 1")));
            assert!(!text.contains("User RTT has those of Host stack + Net+server"));
            let text = render(&legacy);
            assert!(!text.contains("Reversed timestamps"));
            assert!(!text.contains("Host stack clamped to zero:"));
            assert!(!text.contains("User RTT has those of Host stack + Net+server"));
        }
    }
}

#[cfg(test)]
mod latency_display_tests {
    use super::*;
    use xylem_core::stats::SamplingPolicy;
    use xylem_core::traffic_group::{OnError, PolicyConfig, TrafficGroupConfig};

    #[derive(Clone, Copy, Debug)]
    enum Case {
        NoSamples,
        ZeroRetained,
        LegacyUnknown,
        LegacyNull,
        ObservedZero,
        ObservedNonzero,
        EmptyWithStaleValues,
    }

    const CASES: [Case; 7] = [
        Case::NoSamples,
        Case::ZeroRetained,
        Case::LegacyUnknown,
        Case::LegacyNull,
        Case::ObservedZero,
        Case::ObservedNonzero,
        Case::EmptyWithStaleValues,
    ];

    impl Case {
        fn expected(self) -> (&'static str, &'static str, Option<f64>) {
            match self {
                Self::NoSamples | Self::EmptyWithStaleValues => ("n/a", "n/a", None),
                Self::ZeroRetained | Self::LegacyUnknown | Self::LegacyNull => {
                    ("7.00", "n/a", None)
                }
                Self::ObservedZero => ("0.00", "0.00", Some(0.0)),
                Self::ObservedNonzero => ("7.00", "7.00", Some(7.0)),
            }
        }

        fn expected_percentile_count(self) -> &'static str {
            match self {
                Self::NoSamples | Self::ZeroRetained => "0",
                Self::LegacyUnknown | Self::LegacyNull => "n/a",
                Self::ObservedZero | Self::ObservedNonzero | Self::EmptyWithStaleValues => "1",
            }
        }
    }

    fn results(case: Case) -> DetailedExperimentResults {
        let policy = match case {
            Case::NoSamples => SamplingPolicy::None,
            Case::ZeroRetained => SamplingPolicy::Limited { max_samples: 0, rate: 1.0 },
            _ => SamplingPolicy::Unlimited,
        };
        let latency = if matches!(case, Case::ObservedZero) {
            Duration::ZERO
        } else {
            Duration::from_micros(7)
        };
        let duration = Duration::from_secs(1);
        let mut collector = TupleStatsCollector::new(policy.clone(), duration);
        collector.record_latency(0, 0, latency);
        collector.record_error_reply(0, 0, "<error>", latency);
        let group = TrafficGroupConfig {
            name: "api <&>".into(),
            threads: vec![0],
            connections_per_thread: 1,
            max_pending_per_connection: 1,
            max_requests_per_connection: None,
            request_timeout: None,
            on_error: OnError::Count,
            timestamps: Default::default(),
            protocol: "xylem-echo".into(),
            target: "unused".into(),
            transport: "tcp".into(),
            traffic_policy: PolicyConfig::ClosedLoop,
            sampling_policy: policy,
            protocol_config: None,
        };
        let mut results = DetailedExperimentResults::from_tuple_stats(
            "display <&>".into(),
            None,
            None,
            "unused".into(),
            "xylem-echo".into(),
            "tcp".into(),
            duration,
            &collector,
            &[group],
            false,
        );
        assert_eq!(results.traffic_groups.len(), 1);
        assert_eq!(results.global.requests.errors, 1);
        assert_eq!(results.traffic_groups[0].stats.requests.errors, 1);

        if matches!(case, Case::LegacyUnknown | Case::LegacyNull) {
            let mut json = serde_json::to_value(&results).unwrap();
            for path in [
                "/global/latency",
                "/global/error_latency",
                "/traffic_groups/0/stats/latency",
                "/traffic_groups/0/stats/error_latency",
            ] {
                let summary = json.pointer_mut(path).unwrap().as_object_mut().unwrap();
                if matches!(case, Case::LegacyNull) {
                    summary.insert("percentile_sample_count".into(), serde_json::Value::Null);
                } else {
                    summary.remove("percentile_sample_count");
                }
            }
            results = serde_json::from_value(json).unwrap();
        }
        if matches!(case, Case::EmptyWithStaleValues) {
            let group = &mut results.traffic_groups[0].stats;
            for summary in [
                &mut results.global.latency,
                &mut results.global.error_latency,
                &mut group.latency,
                &mut group.error_latency,
            ] {
                // Older summaries can contain placeholder values even with no samples.
                summary.sample_count = 0;
            }
        }
        results
    }

    fn assert_summary_counts(case: Case, results: &DetailedExperimentResults) {
        let group = &results.traffic_groups[0].stats;
        for summary in [
            &results.global.latency,
            &results.global.error_latency,
            &group.latency,
            &group.error_latency,
        ] {
            let expected = match case {
                Case::NoSamples => (0, Some(0)),
                Case::ZeroRetained => (1, Some(0)),
                Case::LegacyUnknown | Case::LegacyNull => (1, None),
                Case::ObservedZero | Case::ObservedNonzero => (1, Some(1)),
                Case::EmptyWithStaleValues => (0, Some(1)),
            };
            assert_eq!(
                (summary.sample_count, summary.percentile_sample_count),
                expected,
                "{case:?}"
            );
        }
    }

    fn assert_text_line(text: &str, indent: &str, label: &str, value: &str) {
        let width = (17 - indent.len()).max(label.len() + 1);
        let expected = format!("{indent}{label:<width$}{value}\n");
        assert!(text.contains(&expected), "missing {expected:?} in {text:?}");
    }

    #[test]
    fn text_latency_summaries_show_only_available_values() {
        for case in CASES {
            let results = results(case);
            assert_summary_counts(case, &results);
            let (mean, percentile, _) = case.expected();
            let group = &results.traffic_groups[0].stats;
            for (summary, indent) in [(&results.global.latency, "  "), (&group.latency, "    ")] {
                let text = DetailedExperimentResults::format_latency(summary, indent);
                assert_text_line(&text, indent, "Mean:", mean);
                for label in ["p50:", "p95:", "p99:", "p999:"] {
                    assert_text_line(&text, indent, label, percentile);
                }
                assert_text_line(&text, indent, "Samples:", &summary.sample_count.to_string());
                assert_text_line(
                    &text,
                    indent,
                    "Percentile samples:",
                    case.expected_percentile_count(),
                );
            }
            for (summary, indent) in
                [(&results.global.error_latency, ""), (&group.error_latency, "  ")]
            {
                let text = DetailedExperimentResults::format_error_latency(summary, indent);
                assert!(text.starts_with(&format!("{indent}Error latency (μs):\n")));
                assert_text_line(&text, indent, "  Mean:", mean);
                assert_text_line(&text, indent, "  p50:", percentile);
                assert_text_line(&text, indent, "  p99:", percentile);
                assert_text_line(&text, indent, "  Samples:", &summary.sample_count.to_string());
                assert_text_line(
                    &text,
                    indent,
                    "  Percentile samples:",
                    case.expected_percentile_count(),
                );
            }
        }

        // Zero clamped samples remain a known count even without latencies.
        let mut latency = results(Case::NoSamples).global.latency;
        latency.clamped_samples = Some(0);
        let text = DetailedExperimentResults::format_latency(&latency, "  ");
        assert_text_line(&text, "  ", "Clamped:", "0");
    }

    fn html_row<'a>(section: &'a str, label: &str) -> &'a str {
        section
            .split_once(&format!("<td>{label}</td>"))
            .unwrap_or_else(|| panic!("missing HTML row {label}"))
            .1
            .split_once("<td>")
            .unwrap()
            .1
            .split_once("</td>")
            .unwrap()
            .0
    }

    fn html_card<'a>(section: &'a str, label: &str) -> &'a str {
        section
            .split_once(&format!("<div class=\"stat-label\">{label}</div>"))
            .unwrap_or_else(|| panic!("missing HTML card {label}"))
            .1
            .split_once("<div class=\"stat-value\">")
            .unwrap()
            .1
            .split_once("</div>")
            .unwrap()
            .0
    }

    fn chart_data(html: &str, chart_id: &str) -> Vec<Option<f64>> {
        let chart = html.split_once(&format!("document.getElementById('{chart_id}')")).unwrap().1;
        let data = chart.split_once("data: [").unwrap().1;
        let data = data.split_once(']').unwrap().0;
        serde_json::from_str(&format!("[{data}]")).unwrap()
    }

    fn html_value(value: &str) -> String {
        if value == "n/a" {
            value.to_string()
        } else {
            format!("{value} μs")
        }
    }

    #[test]
    fn html_latency_summaries_and_charts_show_only_available_values() {
        for case in CASES {
            let results = results(case);
            assert_summary_counts(case, &results);
            let json_before = serde_json::to_value(&results).unwrap();
            let report = tempfile::NamedTempFile::new().unwrap();
            html::generate_html_report(&results, report.path().to_str().unwrap()).unwrap();
            let report = std::fs::read_to_string(report.path()).unwrap();
            assert_eq!(serde_json::to_value(&results).unwrap(), json_before);

            let (mean, percentile, chart_value) = case.expected();
            let global = report.split_once("<h2>Traffic Groups Comparison</h2>").unwrap().0;
            let group = report.split_once("<div class=\"group-section\">").unwrap().1;
            assert!(global.contains(&format!(
                "<div class=\"stat-label\">Median Latency</div>\n                <div class=\"stat-value\">{}</div>",
                html_value(percentile)
            )), "{case:?}");
            assert_eq!(
                html_card(global, "Latency Samples"),
                results.global.latency.sample_count.to_string(),
                "{case:?}"
            );
            assert_eq!(
                html_card(global, "Latency Percentile Samples"),
                case.expected_percentile_count(),
                "{case:?}"
            );
            for (section, summary) in [
                (global, &results.global.error_latency),
                (group, &results.traffic_groups[0].stats.error_latency),
            ] {
                assert_eq!(
                    html_row(section, "Mean Error Reply Latency"),
                    html_value(mean),
                    "{case:?}"
                );
                assert_eq!(
                    html_row(section, "p99 Error Reply Latency"),
                    html_value(percentile),
                    "{case:?}"
                );
                assert_eq!(
                    html_row(section, "Error Reply Latency Samples"),
                    summary.sample_count.to_string(),
                    "{case:?}"
                );
                assert_eq!(
                    html_row(section, "Error Reply Latency Percentile Samples"),
                    case.expected_percentile_count(),
                    "{case:?}"
                );
                assert!(html_row(section, "Error Replies").contains("&lt;error&gt;"));
            }
            assert_eq!(
                html_row(group, "Latency Samples"),
                results.traffic_groups[0].stats.latency.sample_count.to_string(),
                "{case:?}"
            );
            assert_eq!(
                html_row(group, "Latency Percentile Samples"),
                case.expected_percentile_count(),
                "{case:?}"
            );
            assert_eq!(html_row(group, "Mean Latency"), html_value(mean), "{case:?}");
            for label in ["p50 Latency", "p99 Latency"] {
                assert_eq!(html_row(group, label), html_value(percentile), "{case:?}");
            }
            assert_eq!(chart_data(&report, "globalLatencyChart"), vec![chart_value; 5], "{case:?}");
            assert_eq!(chart_data(&report, "groupLatencyChart0"), vec![chart_value; 4], "{case:?}");
            assert!(report.contains("Xylem Experiment Report: display &lt;&amp;&gt;"));
            assert!(group.contains("Traffic Group 0: api &lt;&amp;&gt;"));

            let paths = [
                "/global/latency",
                "/global/error_latency",
                "/traffic_groups/0/stats/latency",
                "/traffic_groups/0/stats/error_latency",
            ];
            for path in paths {
                let summary = json_before.pointer(path).unwrap();
                let expected_mean = match case {
                    Case::NoSamples | Case::ObservedZero => 0.0,
                    _ => 7.0,
                };
                let expected_percentile = match case {
                    Case::NoSamples | Case::ZeroRetained | Case::ObservedZero => 0.0,
                    _ => 7.0,
                };
                assert_eq!(summary["mean_us"], expected_mean, "{case:?}");
                for field in ["p50_us", "p95_us", "p99_us", "p999_us", "p9999_us", "p99999_us"] {
                    assert_eq!(summary[field], expected_percentile, "{case:?} {field}");
                }
                assert_eq!(
                    summary.get("percentile_sample_count").is_none(),
                    matches!(case, Case::LegacyUnknown | Case::LegacyNull)
                );
            }
        }
    }

    #[test]
    fn global_group_and_error_displays_use_their_own_sample_counts() {
        let mut results = results(Case::ObservedNonzero);
        results.global.latency.sample_count = u64::MAX;
        results.global.latency.percentile_sample_count = Some(u64::MAX);
        results.global.error_latency.sample_count = 0;
        results.global.error_latency.percentile_sample_count = None;
        results.traffic_groups[0].stats.latency.percentile_sample_count = Some(0);
        results.traffic_groups[0].stats.error_latency.sample_count = 8;
        results.traffic_groups[0].stats.error_latency.percentile_sample_count = Some(3);
        let group = &results.traffic_groups[0].stats;

        let global_text = DetailedExperimentResults::format_latency(&results.global.latency, "  ");
        let group_text = DetailedExperimentResults::format_latency(&group.latency, "    ");
        assert_text_line(&global_text, "  ", "p99:", "7.00");
        assert_text_line(&global_text, "  ", "Percentile samples:", "18446744073709551615");
        assert_text_line(&group_text, "    ", "Mean:", "7.00");
        assert_text_line(&group_text, "    ", "p99:", "n/a");
        assert_text_line(&group_text, "    ", "Percentile samples:", "0");
        let global_error =
            DetailedExperimentResults::format_error_latency(&results.global.error_latency, "");
        let group_error =
            DetailedExperimentResults::format_error_latency(&group.error_latency, "  ");
        assert_text_line(&global_error, "", "  Mean:", "n/a");
        assert_text_line(&global_error, "", "  p99:", "n/a");
        assert_text_line(&global_error, "", "  Percentile samples:", "n/a");
        assert_text_line(&group_error, "  ", "  Mean:", "7.00");
        assert_text_line(&group_error, "  ", "  p99:", "7.00");
        assert_text_line(&group_error, "  ", "  Percentile samples:", "3");

        let file = tempfile::NamedTempFile::new().unwrap();
        html::generate_html_report(&results, file.path().to_str().unwrap()).unwrap();
        let report = std::fs::read_to_string(file.path()).unwrap();
        let global = report.split_once("<h2>Traffic Groups Comparison</h2>").unwrap().0;
        let group = report.split_once("<div class=\"group-section\">").unwrap().1;
        assert_eq!(html_card(global, "Latency Percentile Samples"), "18446744073709551615");
        assert_eq!(html_row(global, "Mean Error Reply Latency"), "n/a");
        assert_eq!(html_row(global, "p99 Error Reply Latency"), "n/a");
        assert_eq!(html_row(global, "Error Reply Latency Percentile Samples"), "n/a");
        assert_eq!(html_row(group, "Mean Latency"), "7.00 μs");
        assert_eq!(html_row(group, "p99 Latency"), "n/a");
        assert_eq!(html_row(group, "Latency Percentile Samples"), "0");
        assert_eq!(html_row(group, "Mean Error Reply Latency"), "7.00 μs");
        assert_eq!(html_row(group, "p99 Error Reply Latency"), "7.00 μs");
        assert_eq!(html_row(group, "Error Reply Latency Percentile Samples"), "3");
        assert_eq!(chart_data(&report, "globalLatencyChart"), vec![Some(7.0); 5]);
        assert_eq!(chart_data(&report, "groupLatencyChart0"), vec![None; 4]);
    }
}

#[cfg(test)]
mod raw_record_tests {
    use super::*;
    use xylem_core::stats::SamplingPolicy;
    use xylem_core::traffic_group::{OnError, PolicyConfig, TrafficGroupConfig};

    fn group(id: usize, sampling_policy: SamplingPolicy) -> TrafficGroupConfig {
        TrafficGroupConfig {
            name: format!("group-{id}"),
            threads: vec![0],
            connections_per_thread: 4,
            max_pending_per_connection: 1,
            max_requests_per_connection: None,
            request_timeout: None,
            on_error: OnError::Count,
            timestamps: Default::default(),
            protocol: "xylem-echo".into(),
            target: "unused".into(),
            transport: "tcp".into(),
            traffic_policy: PolicyConfig::ClosedLoop,
            sampling_policy,
            protocol_config: None,
        }
    }

    fn build_results(
        collector: &TupleStatsCollector,
        groups: &[TrafficGroupConfig],
        include_records: bool,
    ) -> DetailedExperimentResults {
        DetailedExperimentResults::from_tuple_stats(
            "records".into(),
            None,
            None,
            "unused".into(),
            "xylem-echo".into(),
            "tcp".into(),
            Duration::from_secs(1),
            collector,
            groups,
            include_records,
        )
    }

    fn record(results: &DetailedExperimentResults, group: usize, conn: usize) -> &StatsRecord {
        results
            .records
            .iter()
            .find(|record| record.group_id == group && record.connection_id == conn)
            .unwrap()
    }

    #[test]
    fn a_warmup_ramp_is_recorded_beside_an_unchanged_policy_and_omitted_without_one() {
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
        collector.record_latency(0, 0, Duration::from_micros(7));
        let report = |traffic_policy: serde_json::Value| {
            let mut group = group(0, SamplingPolicy::Unlimited);
            group.traffic_policy = serde_json::from_value(traffic_policy).unwrap();
            serde_json::to_value(build_results(&collector, &[group], false)).unwrap()
        };
        let plain = report(serde_json::json!({ "type": "poisson", "rate": 22498.0 }));
        let mut ramped = report(serde_json::json!({
            "type": "poisson", "rate": 22498.0,
            "warmup_ramp": { "start_rate": 1000.0, "duration": "2500ms" }
        }));
        assert_eq!(plain["traffic_groups"][0]["policy"], "poisson(22498)");
        // A reader finds one more key, and everything else as it was
        let ramp = ramped["traffic_groups"][0].as_object_mut().unwrap().remove("warmup_ramp");
        assert_eq!(ramp, Some(serde_json::json!({ "start_rate": 1000.0, "duration_secs": 2.5 })));
        assert_eq!(ramped, plain);

        // Results from before the two fields still parse, without a warm-up
        let results: DetailedExperimentResults = serde_json::from_value(plain).unwrap();
        assert_eq!(results.experiment.warmup_secs, None);
        assert_eq!(results.traffic_groups[0].warmup_ramp, None);
    }

    #[test]
    fn ordered_latency_reports_match_eager_reports_byte_for_byte() {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt, StatsRecorder};
        let groups = [group(0, SamplingPolicy::Unlimited), group(1, SamplingPolicy::None)];
        let report = |c: &TupleStatsCollector| {
            serde_json::to_vec(&build_results(c, &groups, false)).unwrap()
        };
        let worker = |ordered: bool, id: usize| {
            let mut c = TupleStatsCollector::with_start_time(
                SamplingPolicy::Unlimited,
                Duration::from_secs(1),
                0,
            );
            c.set_thread_id(id);
            c.set_keep_records(false);
            c.register_group_policy(0, SamplingPolicy::Unlimited);
            if ordered {
                assert!(c.use_ordered_samples(0, 32));
                c.reserve_ordered_samples(64);
            }
            c
        };
        let response = |c: &mut TupleStatsCollector, ns| {
            let d = Duration::from_nanos(ns);
            c.record_response(0, 1, 13, d, &LatencyBreakdown::user_space(d));
        };
        let pair = |id| [worker(true, id), worker(false, id)];
        let [mut a, mut b] = pair(0);
        assert_eq!(report(&a), report(&b));
        for ns in [65_536, 65_537] {
            for c in [&mut a, &mut b] {
                c.record_sent(0, None, false);
                c.record_tx_bytes(0, 1, 17);
                response(c, ns);
            }
            assert_eq!(report(&a), report(&b));
        }
        let exact = a.aggregate_global(Duration::from_secs(1));
        let service = a.latency_breakdown_global().service;
        assert_eq!(
            (exact.latency_p50.as_nanos(), service.p50.unwrap().as_nanos()),
            (65_537, 65_599)
        );
        assert_eq!(
            (exact.mean_latency.as_nanos(), service.mean.unwrap().as_nanos()),
            (65_537, 65_536)
        );
        let [mut a2, mut b2] = pair(1);
        for c in [&mut a2, &mut b2] {
            for ns in (0..100_002).rev().chain([0, 0, 1, 1, 65_537, 1 << 42, u64::MAX]) {
                response(c, ns);
            }
        }
        let mut a = TupleStatsCollector::merge(vec![a, a2]);
        let mut b = TupleStatsCollector::merge(vec![b, b2]);
        assert_eq!(report(&a), report(&b));
        for c in [&mut a, &mut b] {
            c.end_measurement(0);
            let first = c.measurement_window_ns().unwrap().0;
            c.end_measurement(first + 1_000_000);
            c.record_actual_load_loop(4_000, 5_000);
            response(c, 93);
        }
        assert_eq!(report(&a), report(&b));
        assert_eq!(a.ordered_sample_usage().unwrap().1 as u64, a.request_counts_global().completed);
        for c in [&mut a, &mut b] {
            let first = c.measurement_window_ns().unwrap().0;
            let latency = Duration::from_nanos(999);
            c.record_response_at(
                0,
                9,
                23,
                latency,
                &LatencyBreakdown::user_space(latency),
                ReceivedAt { ns: first, drained: false },
            );
            c.record_error_reply(0, 1, "ERR", Duration::from_micros(10));
            c.record_timed_out(0, 1, 3);
            c.record_late_responses(0, 1, 2);
            c.record_failed(0, 1, 1);
            c.register_group_policy(1, SamplingPolicy::None);
            c.record_response(1, 0, 50, latency, &LatencyBreakdown::user_space(Duration::ZERO));
        }
        assert!(a.ordered_sample_usage().is_none());
        assert_eq!(report(&a), report(&b));
    }

    #[test]
    fn group_latency_histograms_merge_connections_in_record_buckets() {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt};
        for policy in [SamplingPolicy::default(), SamplingPolicy::Unlimited] {
            let bucket = Duration::from_millis(500);
            let mut c = TupleStatsCollector::with_start_time(policy.clone(), bucket, 0);
            let groups = [group(0, policy)];
            c.end_measurement(1_500_000_000);
            for (i, latency) in [1000, 1000, 1000, 1010, 1010, 1010].into_iter().enumerate() {
                let d = Duration::from_nanos(latency);
                let ns = i as u64 * 300_000_000;
                let at = ReceivedAt { ns, drained: i == 5 };
                c.record_response_at(0, i % 2, 1, d, &LatencyBreakdown::user_space(d), at);
            }
            let report =
                |records| serde_json::to_value(build_results(&c, &groups, records)).unwrap();
            let stats = &report(true)["traffic_groups"][0]["stats"];
            let field = "latency_histogram_by_bucket";
            assert_eq!(
                stats[field],
                serde_json::json!([
                    {"time_secs": 0.0, "latency_histogram": [[1.0, 2]]},
                    {"time_secs": 0.5, "latency_histogram": [[1.0, 1], [1.01, 1]]},
                    {"time_secs": 1.0, "latency_histogram": [[1.01, 2]]}
                ])
            );
            assert_eq!(stats["latency_histogram"], serde_json::json!([[1.0, 3], [1.01, 3]]));
            assert!(report(false)["traffic_groups"][0]["stats"].get(field).is_none());
        }
    }

    #[test]
    fn records_use_their_own_collector_counts_and_preserve_numeric_latencies() {
        let policies = [
            SamplingPolicy::None,
            SamplingPolicy::Limited { max_samples: 0, rate: 1.0 },
            SamplingPolicy::Limited { max_samples: 8, rate: 0.0 },
            SamplingPolicy::Limited { max_samples: 2, rate: 1.0 },
            SamplingPolicy::Unlimited,
            SamplingPolicy::Limited { max_samples: 3, rate: 0.5 },
            SamplingPolicy::DdSketch { alpha: 0.01, max_bins: 1024 },
            SamplingPolicy::TDigest { compression: 100 },
            SamplingPolicy::HdrHistogram { sigfigs: 3, max_value_us: None },
        ];
        let groups: Vec<_> = policies
            .iter()
            .cloned()
            .enumerate()
            .map(|(id, policy)| group(id, policy))
            .collect();
        // Global sampling differs from some group policies, so its counts
        // cannot establish whether an individual entry has samples.
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(3600));
        for (id, policy) in policies.into_iter().enumerate() {
            collector.register_group_policy(id, policy);
        }
        for (group, count) in [(0, 1), (1, 2), (2, 3), (3, 5), (5, 128), (6, 4), (7, 4), (8, 4)] {
            for _ in 0..count {
                collector.record_latency(group, 0, Duration::from_micros(7));
            }
        }
        collector.record_latency(4, 0, Duration::ZERO);
        collector.record_error_reply(4, 1, "error", Duration::from_micros(5));
        collector.record_latency(4, 2, Duration::from_micros(11));
        collector.end_measurement(xylem_core::timing::time_ns());
        collector.record_latency(4, 3, Duration::from_micros(9));

        let results = build_results(&collector, &groups, true);
        assert_eq!(results.records.len(), collector.entries().count());
        assert!(results.global.latency.sample_count > 0);
        assert!(results.traffic_groups[4].stats.latency.sample_count > 0);
        for (key, entry) in collector.entries() {
            let record = record(&results, key.group_id, key.connection_id);
            let percentiles = entry.latency.percentiles(&[0.5, 0.99, 0.999]);
            assert_eq!(record.thread_id, key.thread_id);
            assert_eq!(record.request_count, entry.request_count);
            assert_eq!(record.latency_sample_count, Some(entry.latency.count()));
            assert_eq!(
                record.percentile_sample_count,
                Some(entry.latency.percentile_sample_count())
            );
            assert_eq!(record.latency_mean_us, entry.latency.mean() as f64 / 1000.0);
            assert_eq!(record.latency_p50_us, percentiles[0] as f64 / 1000.0);
            assert_eq!(record.latency_p99_us, percentiles[1] as f64 / 1000.0);
            assert_eq!(record.latency_p999_us, percentiles[2] as f64 / 1000.0);
        }

        let check = |group, conn, requests, samples, percentiles, mean, p99, preview: &str| {
            let record = record(&results, group, conn);
            assert_eq!(record.request_count, requests);
            assert_eq!(record.latency_sample_count, Some(samples));
            assert_eq!(record.percentile_sample_count, Some(percentiles));
            assert_eq!(record.latency_mean_us, mean);
            assert_eq!(record.latency_p99_us, p99);
            assert!(record.format_preview().ends_with(preview), "{record:?}");
            let json = serde_json::to_value(record).unwrap();
            assert_eq!(json["latency_sample_count"], samples);
            assert_eq!(json["percentile_sample_count"], percentiles);
            assert_eq!(json["latency_mean_us"], mean);
            assert_eq!(json["latency_p99_us"], p99);
        };
        check(0, 0, 1, 0, 0, 0.0, 0.0, "p99=n/a");
        check(1, 0, 2, 2, 0, 7.0, 0.0, "p99=n/a");
        check(2, 0, 3, 0, 0, 0.0, 0.0, "p99=n/a");
        check(3, 0, 5, 5, 2, 7.0, 7.0, "p99=7.00μs");
        check(4, 0, 1, 1, 1, 0.0, 0.0, "p99=0.00μs");
        check(4, 1, 1, 0, 0, 0.0, 0.0, "p99=n/a");
        check(4, 2, 1, 1, 1, 11.0, 11.0, "p99=11.00μs");
        check(4, 3, 0, 1, 1, 9.0, 9.0, "p99=9.00μs");

        // A legacy record stays unknown even in a full result whose group and
        // global summaries have known percentile samples.
        let mut json = serde_json::to_value(&results).unwrap();
        assert!(json["global"].get("latency_histogram").is_none());
        for id in [0, 1, 2, 3, 5, 6, 7] {
            let stats = &json["traffic_groups"][id]["stats"];
            assert!(stats.get("latency_histogram").is_none());
            assert!(stats.get("latency_histogram_by_bucket").is_none());
        }
        let stats = &mut json["traffic_groups"][4]["stats"];
        let expected = [-694, 221, 241].map(|step| (1.01_f64.powi(step), 1));
        assert_eq!(stats["latency_histogram"], serde_json::json!(expected));
        stats.as_object_mut().unwrap().remove("latency_histogram");
        stats.as_object_mut().unwrap().remove("latency_histogram_by_bucket");
        let legacy_record = json["records"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|record| record["group_id"] == 4 && record["connection_id"] == 0)
            .unwrap()
            .as_object_mut()
            .unwrap();
        legacy_record.remove("latency_sample_count");
        legacy_record.remove("percentile_sample_count");
        let decoded: DetailedExperimentResults = serde_json::from_value(json).unwrap();
        assert!(decoded.global.latency.percentile_sample_count.unwrap() > 0);
        assert!(decoded.traffic_groups[4].stats.latency.percentile_sample_count.unwrap() > 0);
        assert!(decoded.traffic_groups[4].stats.latency_histogram.is_none());
        assert!(record(&decoded, 4, 0).format_preview().ends_with("p99=n/a"));
        assert!(record(&decoded, 4, 2).format_preview().ends_with("p99=11.00μs"));
        let reserialized = serde_json::to_value(&decoded).unwrap();
        let legacy_record = reserialized["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|record| record["group_id"] == 4 && record["connection_id"] == 0)
            .unwrap();
        assert!(legacy_record.get("latency_sample_count").is_none());
        assert!(legacy_record.get("percentile_sample_count").is_none());
        assert_eq!(legacy_record["latency_p99_us"], 0.0);

        for group in 6..=8 {
            let record = record(&results, group, 0);
            assert_eq!(
                (record.latency_sample_count, record.percentile_sample_count),
                (Some(4), Some(4))
            );
        }

        // The 50% filter is random, so check its actual entry counts instead
        // of assuming how many observations passed the filter.
        let sampled = record(&results, 5, 0);
        let sampled_count = sampled.latency_sample_count.unwrap();
        assert_eq!(sampled.request_count, 128);
        assert!(sampled_count <= 128);
        assert_eq!(sampled.percentile_sample_count, Some(sampled_count.min(3)));
        assert_eq!(sampled.latency_mean_us, if sampled_count == 0 { 0.0 } else { 7.0 });
        assert!(sampled.format_preview().ends_with(if sampled_count == 0 {
            "p99=n/a"
        } else {
            "p99=7.00μs"
        }));
        assert!(build_results(&collector, &groups, false).records.is_empty());
    }

    #[test]
    fn legacy_record_counts_are_unknown_omitted_and_used_for_preview() {
        let legacy = serde_json::json!({
            "time_secs": 1.0,
            "group_id": 2,
            "thread_id": 3,
            "connection_id": 4,
            "request_count": 9,
            "throughput_rps": 9.0,
            "throughput_mbps": 1.0,
            "latency_p50_us": 0.0,
            "latency_p99_us": 0.0,
            "latency_p999_us": 0.0,
            "latency_mean_us": 0.0
        });
        let decoded: StatsRecord = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!((decoded.latency_sample_count, decoded.percentile_sample_count), (None, None));
        assert_eq!(decoded.format_preview(), "  t=1.0s g=2 t3 c=4: 9 rps, p99=n/a");
        assert_eq!(serde_json::to_value(&decoded).unwrap(), legacy);

        // Even a nonzero legacy value is unavailable if either count is absent.
        for missing in ["latency_sample_count", "percentile_sample_count"] {
            let mut json = legacy.clone();
            json["latency_p99_us"] = serde_json::json!(42.0);
            json["latency_sample_count"] = serde_json::json!(1);
            json["percentile_sample_count"] = serde_json::json!(1);
            json.as_object_mut().unwrap().remove(missing);
            let record: StatsRecord = serde_json::from_value(json).unwrap();
            assert!(record.format_preview().ends_with("p99=n/a"));
            let round_trip = serde_json::to_value(record).unwrap();
            assert!(round_trip.get(missing).is_none());
            assert_eq!(round_trip["latency_p99_us"], 42.0);
        }

        for (samples, percentiles, expected) in [
            (Some(1), Some(1), "p99=0.00μs"),
            (Some(0), Some(1), "p99=n/a"),
            (Some(1), Some(0), "p99=n/a"),
            (None, Some(1), "p99=n/a"),
            (Some(1), None, "p99=n/a"),
            (None, None, "p99=n/a"),
        ] {
            let mut json = legacy.clone();
            json["latency_sample_count"] = serde_json::json!(samples);
            json["percentile_sample_count"] = serde_json::json!(percentiles);
            let record: StatsRecord = serde_json::from_value(json).unwrap();
            assert_eq!(
                (record.latency_sample_count, record.percentile_sample_count),
                (samples, percentiles)
            );
            assert!(record.format_preview().ends_with(expected));
            let round_trip = serde_json::to_value(record).unwrap();
            for (field, value) in
                [("latency_sample_count", samples), ("percentile_sample_count", percentiles)]
            {
                assert_eq!(round_trip.get(field).and_then(JsonValue::as_u64), value);
                assert_eq!(round_trip.get(field).is_none(), value.is_none());
            }
            for field in ["latency_p50_us", "latency_p99_us", "latency_p999_us", "latency_mean_us"]
            {
                assert_eq!(round_trip[field], legacy[field]);
            }
        }
    }

    #[test]
    fn a_group_that_lost_every_connection_before_the_window_is_in_the_results() {
        let groups = [group(0, SamplingPolicy::Unlimited), group(1, SamplingPolicy::Unlimited)];
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(3600));
        collector.record_latency(1, 0, Duration::from_micros(7));
        let mut results = build_results(&collector, &groups, false);
        assert_eq!(results.traffic_groups.len(), 1);
        let recorded = serde_json::to_value(&results.traffic_groups[0]).unwrap();
        let mut lost = LostConnections::default();
        lost.record("Connection closed by peer");
        let lost = BTreeMap::from([(0, lost), (1, LostConnections::default())]);
        results.include_groups(lost.keys().copied(), &collector, &groups);
        // The other group is as it was
        let ids: Vec<_> = results.traffic_groups.iter().map(|group| group.id).collect();
        assert_eq!(ids, [0, 1]);
        assert_eq!(serde_json::to_value(&results.traffic_groups[1]).unwrap(), recorded);
        results.set_lost_connections(lost);
        results.set_connection_addrs([(0, vec![connection(0, 0, (16, 0), (0, 0))])]);
        let group = &results.traffic_groups[0];
        assert_eq!((group.name.as_str(), group.connection_addrs.len()), ("group-0", 1));
        assert_eq!(group.lost_connections.as_ref().map(|lost| lost.count), Some(1));
        assert_eq!(group.stats.requests, RequestCounts::default());
        // Zero counts, and no value in place of an unknown one
        let latency = &group.stats.latency;
        assert_eq!((latency.sample_count, latency.min_us, latency.max_us), (0, None, None));
        assert_eq!((group.stats.total_requests, group.stats.throughput_rps), (0, 0.0));
    }

    #[test]
    fn unsent_arrivals_keep_a_group_without_bytes_or_latency_in_the_report() {
        use xylem_core::stats::StatsRecorder;

        let groups = [group(0, SamplingPolicy::Unlimited), group(1, SamplingPolicy::Unlimited)];
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
        collector.record_unsent_with_write_blocked(0, 0, 3, false, 2);
        collector.record_latency(1, 0, Duration::from_micros(7));
        let results = build_results(&collector, &groups, true);
        let group = &results.traffic_groups[0];
        assert_eq!(group.id, 0);
        assert_eq!((group.stats.tx_bytes, group.stats.latency.sample_count), (0, 0));
        assert_eq!(results.records.len(), 1);
        assert_eq!(results.records[0].group_id, 1);

        let check = |json, expected| {
            let report: DetailedExperimentResults = serde_json::from_value(json).unwrap();
            for counts in [&report.global.requests, &report.traffic_groups[0].stats.requests] {
                assert_eq!((counts.unsent, counts.write_blocked_unsent), (3, expected));
            }
            assert_eq!(report.traffic_groups[1].stats.requests.write_blocked_unsent, 0);
        };
        let mut json = serde_json::to_value(&results).unwrap();
        check(json.clone(), 2);
        // Older reports omit the field at both levels.
        for (path, expected) in [
            ("/global/requests", 2),
            ("/traffic_groups/0/stats/requests", 2),
            ("/traffic_groups/1/stats/requests", 0),
        ] {
            let counts = json.pointer_mut(path).unwrap().as_object_mut().unwrap();
            assert_eq!(counts.remove("write_blocked_unsent").unwrap(), expected);
        }
        check(json, 0);
    }

    #[test]
    #[should_panic(expected = "traffic group 1 lost connections and is not in the results")]
    fn losses_of_a_group_that_is_not_in_the_results_are_a_bug() {
        let groups = [group(0, SamplingPolicy::Unlimited), group(1, SamplingPolicy::Unlimited)];
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(3600));
        collector.record_latency(0, 0, Duration::from_micros(7));
        let mut results = build_results(&collector, &groups, false);
        results.set_lost_connections(BTreeMap::from([(1, LostConnections::default())]));
    }

    #[test]
    fn connections_of_a_group_that_recorded_nothing_stay_out_like_the_group() {
        let groups = [group(0, SamplingPolicy::Unlimited), group(1, SamplingPolicy::Unlimited)];
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(3600));
        collector.record_latency(0, 0, Duration::from_micros(7));
        // Group 1 sent nothing in the run, like a low-rate group
        let mut results = build_results(&collector, &groups, false);
        let ids: Vec<_> = results.traffic_groups.iter().map(|group| group.id).collect();
        assert_eq!(ids, [0]);
        results.set_connection_addrs([(
            0,
            vec![connection(0, 0, (16, 8), (16, 8)), connection(1, 1, (16, 8), (16, 8))],
        )]);
        let json = serde_json::to_value(&results).unwrap();
        assert_eq!(json["traffic_groups"].as_array().unwrap().len(), 1);
        assert_eq!(
            json["traffic_groups"][0]["connection_addrs"],
            serde_json::json!([{
                "thread_id": 0,
                "connection_id": 0,
                "local_addr": null,
                "window_bytes_sent": 16,
                "window_bytes_received": 8,
                "window_requests_completed": 0,
                "bytes_sent": 16,
                "bytes_received": 8,
                "requests_sent": 0
            }])
        );
    }

    /// Connection `connection_id` of group `group_id`, which moved `bytes`
    /// in all and `window` in its measurement window, `(sent, received)`
    fn connection(
        group_id: usize,
        connection_id: usize,
        bytes: (u64, u64),
        window: (u64, u64),
    ) -> ConnectionReport {
        use xylem_core::connection::ConnectionBytes;
        ConnectionReport {
            group_id,
            connection_id,
            local_addr: None,
            bytes: ConnectionBytes { sent: bytes.0, received: bytes.1 },
            window_bytes: Some(ConnectionBytes { sent: window.0, received: window.1 }),
            window_requests_completed: Some(0),
            requests_sent: 0,
            stalled: false,
        }
    }

    #[test]
    fn every_connection_reports_its_window_and_total_bytes_after_its_address() {
        let groups = [group(0, SamplingPolicy::Unlimited)];
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(3600));
        collector.record_latency(0, 0, Duration::from_micros(7));
        let mut results = build_results(&collector, &groups, false);
        // Counts past 2^31 and 2^32 keep every bit
        let mut first = connection(0, 0, (5 << 30, 3 << 30), (1 << 32, 1 << 31));
        first.local_addr = Some("10.0.0.2:40112".parse().unwrap());
        first.window_requests_completed = Some((1 << 32) + 5);
        first.requests_sent = (1 << 33) + 7;
        // Only a stalled connection says so
        let mut stalled = connection(0, 0, (300, 200), (100, 50));
        stalled.window_requests_completed = Some(1);
        stalled.requests_sent = 3;
        stalled.stalled = true;
        results.set_connection_addrs([
            (1, vec![stalled]),
            (0, vec![connection(0, 1, (24, 16), (0, 0)), first]),
        ]);
        let entries: Vec<_> = results.traffic_groups[0]
            .connection_addrs
            .iter()
            .map(|entry| serde_json::to_string(entry).unwrap())
            .collect();
        assert_eq!(
            entries,
            [
                r#"{"thread_id":0,"connection_id":0,"local_addr":"10.0.0.2:40112","#.to_owned()
                    + r#""window_bytes_sent":4294967296,"window_bytes_received":2147483648,"#
                    + r#""window_requests_completed":4294967301,"#
                    + r#""bytes_sent":5368709120,"bytes_received":3221225472,"#
                    + r#""requests_sent":8589934599}"#,
                r#"{"thread_id":0,"connection_id":1,"local_addr":null,"#.to_owned()
                    + r#""window_bytes_sent":0,"window_bytes_received":0,"#
                    + r#""window_requests_completed":0,"#
                    + r#""bytes_sent":24,"bytes_received":16,"requests_sent":0}"#,
                r#"{"thread_id":1,"connection_id":0,"local_addr":null,"#.to_owned()
                    + r#""window_bytes_sent":100,"window_bytes_received":50,"#
                    + r#""window_requests_completed":1,"#
                    + r#""bytes_sent":300,"bytes_received":200,"requests_sent":3,"stalled":true}"#,
            ]
        );
        let json = serde_json::to_value(&results).unwrap();
        let decoded: DetailedExperimentResults = serde_json::from_value(json).unwrap();
        assert_eq!(
            decoded.traffic_groups[0].connection_addrs,
            results.traffic_groups[0].connection_addrs
        );
    }

    #[test]
    fn legacy_connection_window_completions_are_unknown_and_omitted() {
        let mut json = serde_json::json!({
            "thread_id": 0,
            "connection_id": 1,
            "local_addr": null,
            "window_bytes_sent": 16,
            "window_bytes_received": 8,
            "bytes_sent": 32,
            "bytes_received": 16,
            "requests_sent": 2
        });
        let legacy: ConnectionAddr = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(legacy.window_requests_completed, None);
        assert_eq!(serde_json::to_value(legacy).unwrap(), json);

        json["window_requests_completed"] = serde_json::json!(0);
        let measured: ConnectionAddr = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(measured.window_requests_completed, Some(0));
        assert_eq!(serde_json::to_value(measured).unwrap(), json);
    }

    fn report_connection(report: ConnectionReport) {
        let groups = [group(0, SamplingPolicy::Unlimited)];
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(3600));
        collector.record_latency(0, 0, Duration::from_micros(7));
        let mut results = build_results(&collector, &groups, false);
        results.set_connection_addrs([(2, vec![report])]);
    }

    #[test]
    #[should_panic(expected = "thread 2, connection 1: no measurement window")]
    fn a_connection_without_a_window_is_a_bug() {
        let mut report = connection(0, 1, (0, 0), (0, 0));
        report.window_bytes = None;
        report_connection(report);
    }

    #[test]
    #[should_panic(expected = "thread 2, connection 1: no measurement window")]
    fn a_connection_without_a_window_completion_count_is_a_bug() {
        let mut report = connection(0, 1, (0, 0), (0, 0));
        report.window_requests_completed = None;
        report_connection(report);
    }
}
