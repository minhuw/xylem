//! Statistics collection and analysis

use serde::{Deserialize, Serialize};
use std::time::Duration;

pub mod breakdown;
mod cost;
pub use cost::PhaseCost;
#[cfg(test)]
mod legacy_tuple_collector;
pub mod policy;
pub mod requests;
pub mod tuple_collector;

// Re-export main types
pub use breakdown::{
    BreakdownClock, BreakdownStats, BreakdownSummary, KernelSplit, LatencyBreakdown, PartSummary,
    SplitMiss, SplitMissCounts,
};
pub use policy::SamplingPolicy;
pub use requests::{
    ErrorKindCounts, RequestCounts, SendLagStats, SendLagSummary, UnblockedLateSends,
    WorkerSendLagSummary, LATE_SEND_THRESHOLD, MAX_ERROR_KINDS, MAX_ERROR_KIND_LEN,
    OTHER_ERROR_KIND, UNSENT_WALK_CAP,
};
pub use tuple_collector::{
    ConnectionStats, LatencyStorage, OperationEntry, OperationStats, StatsEntry, StatsKey,
    TimeSeriesPoint, TupleStatsCollector, MAX_PREALLOC_SAMPLES,
};

pub(crate) const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// Project a monotonic timestamp from a paired wall and monotonic clock sample.
pub(crate) fn project_unix_us((wall_us, mono_ns): (u64, u64), at_ns: u64) -> Option<u64> {
    let unix_us = if at_ns >= mono_ns {
        wall_us.checked_add((at_ns - mono_ns) / 1_000)
    } else {
        wall_us.checked_sub((mono_ns - at_ns) / 1_000)
    };
    unix_us.filter(|&us| us <= MAX_SAFE_INTEGER)
}

/// When a response recorded some time after its receive was received; see
/// [`StatsRecorder::record_response_at`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReceivedAt {
    /// The receive time (a `timing::time_ns` value), which places the
    /// response in its time bucket
    pub ns: u64,
    /// Received after [`StatsRecorder::end_measurement`]: the request
    /// completed during the drain
    pub drained: bool,
}

/// Trait for statistics collectors used by Worker
///
/// `TupleStatsCollector` implements this trait and groups stats by
/// (time_bucket, group_id, connection_id).
pub trait StatsRecorder: Send {
    /// Both the group and global distributions keep all samples, with no per-connection records.
    fn unlimited_totals(&self, _group: usize) -> bool {
        false
    }

    /// Record a latency sample of a request completed by a successful response
    ///
    /// A latency recorded after [`Self::end_measurement`] belongs to a request
    /// that completed during the drain: it counts toward the latency
    /// distribution and the completed requests, but not toward throughput.
    ///
    /// # Arguments
    /// * `group_id` - Traffic group ID
    /// * `connection_id` - Connection ID within the group
    /// * `latency` - Measured latency
    fn record_latency(&mut self, group_id: usize, connection_id: usize, latency: Duration);

    /// Name the operations of a traffic group's protocol
    /// ([`xylem_common::Protocol::operations`]), by index; the worker calls
    /// it once per group, before the run
    fn register_operations(&mut self, _group_id: usize, _names: &'static [&'static str]) {}

    /// Record a measurement request of `operation` (see
    /// [`xylem_common::RequestMeta::operation`]) completed by an error reply
    /// of `kind`
    ///
    /// It counts as completed and toward throughput like a successful
    /// response, and in the errors by kind. Its latency is kept apart from
    /// the latency distribution of successful responses; it is `None` for a
    /// response that the connection's end cut short and for received data that
    /// answers no request, which have none.
    fn record_error_reply(
        &mut self,
        _group_id: usize,
        _connection_id: usize,
        _operation: Option<u8>,
        _kind: &str,
        _latency: Option<Duration>,
    ) {
    }

    /// Record where the latency of a completed request went (see
    /// [`LatencyBreakdown`]); called with each [`Self::record_latency`], so
    /// never for an error reply (see [`Self::record_error_reply`]), whose
    /// latency stays out of the breakdown as it stays out of the latency
    fn record_breakdown(
        &mut self,
        _group_id: usize,
        _connection_id: usize,
        _breakdown: &LatencyBreakdown,
    ) {
    }

    /// Record a request of `operation` (see
    /// [`xylem_common::RequestMeta::operation`]) completed by a successful
    /// response of `bytes` bytes: [`Self::record_rx_bytes`],
    /// [`Self::record_latency`] and [`Self::record_breakdown`] of it in one
    /// call, its latency also counted in its operation's
    fn record_response(
        &mut self,
        group_id: usize,
        connection_id: usize,
        _operation: Option<u8>,
        bytes: usize,
        latency: Duration,
        breakdown: &LatencyBreakdown,
    ) {
        self.record_rx_bytes(group_id, connection_id, bytes);
        self.record_latency(group_id, connection_id, latency);
        self.record_breakdown(group_id, connection_id, breakdown);
    }

    /// Record a request completed by a successful response like
    /// [`Self::record_response`], but some time after it was received, as
    /// `received` says: the worker records a response whose kernel TX
    /// timestamp came after it once the stamp arrived. It counts where and
    /// as a response recorded at its receive would: in its receive's time
    /// bucket, and toward throughput unless `received.drained`, even when
    /// recorded after [`Self::end_measurement`].
    #[allow(clippy::too_many_arguments)]
    fn record_response_at(
        &mut self,
        group_id: usize,
        connection_id: usize,
        operation: Option<u8>,
        bytes: usize,
        latency: Duration,
        breakdown: &LatencyBreakdown,
        received: ReceivedAt,
    );

    /// Record transmitted bytes
    fn record_tx_bytes(&mut self, group_id: usize, connection_id: usize, bytes: usize);

    /// Record received bytes
    fn record_rx_bytes(&mut self, group_id: usize, connection_id: usize, bytes: usize);

    /// Size owner-local statistics from the timed warmup's successful data
    /// replies. Called only when a prepared measurement start was requested.
    /// Work that takes long is left to [`Self::prepare_after_warmup_step`].
    fn prepare_after_warmup(&mut self, _responses: u64, _elapsed: Duration, _duration: Duration) {}

    /// Do the next short part of the work that [`Self::prepare_after_warmup`]
    /// left; returns whether there is more. The worker polls its transport
    /// between two parts, and measures only once none is left.
    fn prepare_after_warmup_step(&mut self) -> bool {
        false
    }

    /// Mark the shared start of measurement (a `timing::time_ns` value) as
    /// the epoch of the time buckets.
    fn start_measurement(&mut self, _start_ns: u64) {}

    /// Start open-loop throughput at the scheduled epoch even if the first send is late.
    fn start_open_loop_measurement(&mut self, start_ns: u64) {
        self.start_measurement(start_ns);
    }

    /// Mark the end of the measurement loop (a `timing::time_ns` value).
    /// Responses drained after it still count toward latency, not throughput.
    fn end_measurement(&mut self, _end_ns: u64) {}

    /// Record a worker load-loop interval in Unix microseconds, including missing samples.
    fn record_actual_load_loop_samples(&mut self, _start_us: Option<u64>, _end_us: Option<u64>) {}

    /// Pair the loop start in Unix µs with its monotonic midpoint and bracket width in ns.
    fn record_measurement_anchor(&mut self, _anchor: (u64, u64), _bracket_ns: u64) {}

    /// Do some of the work that recording will need soon, at `now_ns` (a
    /// `timing::time_ns` value); returns whether there was any. The worker
    /// calls it while no send is due for a while.
    fn prepare(&mut self, _now_ns: u64) -> bool {
        false
    }

    /// Record a measurement request that was sent, with its lag behind its
    /// intended time (`None` for a closed loop) and whether its write was blocked
    fn record_sent(&mut self, _group: usize, _id: usize, _lag: Option<Duration>, _blocked: bool) {}

    /// Count an unblocked late send in [`RequestCounts::pdu_wait_upper_estimate`]
    fn record_pdu_wait_upper_estimate(&mut self, _group: usize) {}

    /// Record an open-loop one-way write completed during measurement, with
    /// its lag behind the intended send time and whether the write blocked.
    /// Existing recorders ignore these writes.
    fn record_one_way_sent(&mut self, _group: usize, _id: usize, _lag: Duration, _blocked: bool) {}

    /// Record a completed lookup that found none of its keys
    fn record_miss(&mut self, _group_id: usize) {}

    /// Record measurement requests that timed out: their request timeout
    /// expired, or they were still pending when the drain deadline passed
    fn record_timed_out(&mut self, _group_id: usize, _connection_id: usize, _count: u64) {}

    /// Record responses that arrived after their measurement request timed out
    fn record_late_responses(&mut self, _group_id: usize, _connection_id: usize, _count: u64) {}

    /// Record measurement requests pending on a connection that closed or failed
    fn record_failed(&mut self, _group_id: usize, _connection_id: usize, _count: u64) {}

    /// Record intended sends before the end of the window that were never
    /// sent; `capped` when counting stopped at its cap
    fn record_unsent(
        &mut self,
        _group_id: usize,
        _connection_id: usize,
        _count: u64,
        _capped: bool,
    ) {
    }

    /// Record `count` unsent requests as in [`Self::record_unsent`], including
    /// the `write_blocked` subset defined by [`RequestCounts::write_blocked_unsent`].
    /// If `capped`, both counts cover only the arrivals counted before the cap.
    /// The default forwards the total and cap flag to existing recorders.
    fn record_unsent_with_write_blocked(
        &mut self,
        group_id: usize,
        connection_id: usize,
        count: u64,
        capped: bool,
        write_blocked: u64,
    ) {
        debug_assert!(write_blocked <= count);
        self.record_unsent(group_id, connection_id, count, capped);
    }

    /// Count an accepted two-way timed warmup request toward backlog only.
    fn record_warmup_sent(&mut self, _group_id: usize) {}

    /// Count an in-window reply to a warmup request toward throughput and RX bytes only.
    fn record_warmup_response(
        &mut self,
        group_id: usize,
        connection_id: usize,
        _operation: Option<u8>,
        bytes: usize,
    ) {
        self.record_rx_bytes(group_id, connection_id, bytes);
    }

    /// Count matched replies, including warmup, before any wait for TX timestamps.
    fn record_receipts(&mut self, _group_id: usize, _count: u64) {}

    /// Capture and return the two-way backlog at a finished bucket boundary.
    fn sample_backlog(&mut self, _group_id: usize) -> u64 {
        0
    }
}

// Implement StatsRecorder for TupleStatsCollector (uses all dimensions)
impl StatsRecorder for TupleStatsCollector {
    fn unlimited_totals(&self, group: usize) -> bool {
        self.has_unlimited_totals(group)
    }

    fn record_latency(&mut self, group_id: usize, connection_id: usize, latency: Duration) {
        TupleStatsCollector::record_latency(self, group_id, connection_id, latency);
    }

    fn register_operations(&mut self, group_id: usize, names: &'static [&'static str]) {
        TupleStatsCollector::register_operations(self, group_id, names);
    }

    fn record_error_reply(
        &mut self,
        group_id: usize,
        connection_id: usize,
        operation: Option<u8>,
        kind: &str,
        latency: Option<Duration>,
    ) {
        TupleStatsCollector::record_operation_error_reply(
            self,
            group_id,
            connection_id,
            operation,
            kind,
            latency,
        );
    }

    fn record_breakdown(
        &mut self,
        group_id: usize,
        _connection_id: usize,
        breakdown: &LatencyBreakdown,
    ) {
        TupleStatsCollector::record_breakdown(self, group_id, breakdown);
    }

    fn record_response(
        &mut self,
        group_id: usize,
        connection_id: usize,
        operation: Option<u8>,
        bytes: usize,
        latency: Duration,
        breakdown: &LatencyBreakdown,
    ) {
        TupleStatsCollector::record_operation_response(
            self,
            group_id,
            connection_id,
            operation,
            bytes,
            latency,
            breakdown,
        );
    }

    fn record_response_at(
        &mut self,
        group_id: usize,
        connection_id: usize,
        operation: Option<u8>,
        bytes: usize,
        latency: Duration,
        breakdown: &LatencyBreakdown,
        received: ReceivedAt,
    ) {
        TupleStatsCollector::record_operation_response_at(
            self,
            group_id,
            connection_id,
            operation,
            bytes,
            latency,
            breakdown,
            received,
        );
    }

    fn record_tx_bytes(&mut self, group_id: usize, connection_id: usize, bytes: usize) {
        TupleStatsCollector::record_tx_bytes(self, group_id, connection_id, bytes);
    }

    fn record_rx_bytes(&mut self, group_id: usize, connection_id: usize, bytes: usize) {
        TupleStatsCollector::record_rx_bytes(self, group_id, connection_id, bytes);
    }

    fn prepare_after_warmup(&mut self, responses: u64, elapsed: Duration, duration: Duration) {
        self.reserve_from_warmup(responses, elapsed, duration);
    }

    fn prepare_after_warmup_step(&mut self) -> bool {
        self.touch_reservation()
    }

    fn start_measurement(&mut self, start_ns: u64) {
        TupleStatsCollector::start_measurement(self, start_ns);
    }

    fn start_open_loop_measurement(&mut self, start_ns: u64) {
        TupleStatsCollector::start_open_loop_measurement(self, start_ns);
    }

    fn end_measurement(&mut self, end_ns: u64) {
        TupleStatsCollector::end_measurement(self, end_ns);
    }

    fn record_actual_load_loop_samples(&mut self, start_us: Option<u64>, end_us: Option<u64>) {
        TupleStatsCollector::record_actual_load_loop_samples(self, start_us, end_us);
    }

    fn record_measurement_anchor(&mut self, anchor: (u64, u64), bracket_ns: u64) {
        self.measurement_epoch = project_unix_us(anchor, self.experiment_start_ns())
            .filter(|&us| us != 0)
            .map(|us| (bracket_ns, us));
    }

    fn prepare(&mut self, now_ns: u64) -> bool {
        self.prepare_next_bucket(now_ns) || self.stock_sample_block()
    }

    fn record_sent(&mut self, group: usize, _id: usize, lag: Option<Duration>, blocked: bool) {
        TupleStatsCollector::record_sent(self, group, lag, blocked);
    }

    fn record_pdu_wait_upper_estimate(&mut self, group: usize) {
        self.request_counts_mut(group).pdu_wait_upper_estimate += 1;
    }

    fn record_one_way_sent(&mut self, group: usize, _id: usize, lag: Duration, blocked: bool) {
        let counts = self.request_counts_mut(group);
        counts.one_way_sent += 1;
        counts.one_way_blocked_late += u64::from(blocked && lag > LATE_SEND_THRESHOLD);
    }

    fn record_miss(&mut self, group_id: usize) {
        TupleStatsCollector::record_miss(self, group_id);
    }

    fn record_timed_out(&mut self, group_id: usize, _connection_id: usize, count: u64) {
        self.request_counts_mut(group_id).timed_out += count;
    }

    fn record_late_responses(&mut self, group_id: usize, _connection_id: usize, count: u64) {
        self.request_counts_mut(group_id).late_responses += count;
    }

    fn record_failed(&mut self, group_id: usize, _connection_id: usize, count: u64) {
        self.request_counts_mut(group_id).failed += count;
    }

    fn record_unsent(&mut self, group_id: usize, connection_id: usize, count: u64, capped: bool) {
        self.record_unsent_with_write_blocked(group_id, connection_id, count, capped, 0);
    }

    fn record_unsent_with_write_blocked(
        &mut self,
        group_id: usize,
        _connection_id: usize,
        count: u64,
        capped: bool,
        write_blocked: u64,
    ) {
        debug_assert!(write_blocked <= count);
        let counts = self.request_counts_mut(group_id);
        counts.unsent += count;
        counts.write_blocked_unsent += write_blocked;
        counts.unsent_capped |= capped;
    }

    fn record_warmup_sent(&mut self, group_id: usize) {
        TupleStatsCollector::record_warmup_sent(self, group_id);
    }

    fn record_warmup_response(
        &mut self,
        group: usize,
        connection: usize,
        operation: Option<u8>,
        bytes: usize,
    ) {
        TupleStatsCollector::record_warmup_response(self, group, connection, operation, bytes);
    }

    fn record_receipts(&mut self, group_id: usize, count: u64) {
        TupleStatsCollector::record_receipts(self, group_id, count);
    }

    fn sample_backlog(&mut self, group_id: usize) -> u64 {
        TupleStatsCollector::sample_backlog(self, group_id)
    }
}

/// Aggregated statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregatedStats {
    pub latency_p50: Duration,
    pub latency_p95: Duration,
    pub latency_p99: Duration,
    pub latency_p999: Duration,
    pub latency_p9999: Duration,
    pub latency_p99999: Duration,
    /// Exact mean of every recorded latency; zero when none were recorded.
    pub mean_latency: Duration,
    /// Smallest recorded latency; `None` when none were recorded.
    pub min_latency: Option<Duration>,
    /// Largest recorded latency; `None` when none were recorded.
    pub max_latency: Option<Duration>,
    /// Sample standard deviation; `None` with fewer than two latencies.
    pub std_dev: Option<Duration>,
    /// Half-width of the 95% confidence interval of the mean
    /// (1.96 * std_dev / sqrt(n)); `None` with fewer than two latencies.
    pub confidence_interval: Option<Duration>,
    /// Number of latencies recorded, after any sampling rate.
    pub latency_sample_count: u64,
    /// Retained percentile samples for reservoir policies, or total represented
    /// observation weight for sketches and histograms, after aggregation.
    /// Unknown for older serialized summaries that did not include this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percentile_sample_count: Option<u64>,
    /// Latencies a bounded HDR histogram recorded at its `max_value_us`;
    /// `None` unless the policy sets that bound.
    pub clamped_samples: Option<u64>,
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
    /// Requests completed inside the measurement window, which throughput
    /// counts. Requests completed during the drain are excluded.
    pub total_requests: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct ExistingRecorder {
        sent: u64,
        unsent: Vec<(usize, usize, u64, bool)>,
    }

    impl StatsRecorder for ExistingRecorder {
        fn record_latency(&mut self, _: usize, _: usize, _: Duration) {}
        fn record_response_at(
            &mut self,
            _: usize,
            _: usize,
            _: Option<u8>,
            _: usize,
            _: Duration,
            _: &LatencyBreakdown,
            _: ReceivedAt,
        ) {
        }
        fn record_tx_bytes(&mut self, _: usize, _: usize, _: usize) {}
        fn record_rx_bytes(&mut self, _: usize, _: usize, _: usize) {}
        fn record_sent(&mut self, _: usize, _: usize, _: Option<Duration>, _: bool) {
            self.sent += 1;
        }
        fn record_unsent(&mut self, group: usize, id: usize, count: u64, capped: bool) {
            self.unsent.push((group, id, count, capped));
        }
    }

    #[test]
    fn existing_recorders_ignore_one_way_writes() {
        let mut recorder = ExistingRecorder::default();
        recorder.record_one_way_sent(2, 5, Duration::from_millis(1), true);
        assert_eq!(recorder.sent, 0);
        assert!(recorder.unsent.is_empty());
    }

    #[test]
    fn existing_recorders_keep_unsent_counts_and_cap_flags() {
        let mut recorder = ExistingRecorder::default();
        recorder.record_unsent_with_write_blocked(2, 5, 4, false, 3);
        recorder.record_unsent_with_write_blocked(3, 7, 2, true, 1);
        assert_eq!(recorder.unsent, [(2, 5, 4, false), (3, 7, 2, true)]);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "write_blocked <= count")]
    fn default_recorder_rejects_more_write_blocked_than_unsent() {
        ExistingRecorder::default().record_unsent_with_write_blocked(0, 0, 1, false, 2);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "write_blocked <= count")]
    fn collector_rejects_more_write_blocked_than_unsent_even_when_capped() {
        TupleStatsCollector::default().record_unsent_with_write_blocked(0, 0, 1, true, 2);
    }
}
