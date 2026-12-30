//! Latency breakdown: where each request's latency went
//!
//! A request's latency is its send lag (recorded at the send, see
//! [`super::SendLagStats`]) plus its service latency, from the actual send
//! to the actual receive. A kernel split requires TX and RX timestamps on
//! the same clock with RX at or after TX. Each split records three durations.
//!
//! - `network_server` is RX minus TX, also used for service latency. Its
//!   boundaries depend on the timestamp source (see [`BreakdownClock`]).
//! - `user_round_trip` measures cycles from send completion to the user-space
//!   receive sample. For built-in transports the worker samples once as a
//!   nonempty poll returns. Replies to sends accepted after that sample share
//!   a later sample per read. Direct receives sample at read completion.
//! - `host_stack` is the residual `user_round_trip - network_server`. If
//!   negative, it is clamped to zero and counted in
//!   [`BreakdownSummary::host_stack_clamped`]. The two original durations
//!   stay unchanged. Even without clamping, percentiles do not add up.
//!
//! Each duration uses one clock. A missing timestamp, a clock mismatch or
//! a reversed pair leaves the request without a split, so service uses the
//! captured user-space cycles. [`BreakdownStats`] counts each [`SplitMiss`].

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use xylem_transport::{KernelClock, Timestamp};

/// Clock that requests' service latencies were measured in
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BreakdownClock {
    /// User-space cycles: no kernel split
    UserSpace,
    /// Kernel software timestamps (CLOCK_REALTIME)
    KernelSoftware,
    /// NIC hardware timestamps (the NIC's PHC)
    NicHardware,
    /// The host stack samples scheduled TX on the caller's clock before NIC
    /// DMA, distinct from hardware TX completion. A fitted calibration
    /// converts hardware RX to that same clock.
    NicCalibrated,
    /// Different requests of the scope used different clocks
    Mixed,
}

impl BreakdownClock {
    fn bit(self) -> u8 {
        match self {
            BreakdownClock::UserSpace => 1,
            BreakdownClock::KernelSoftware => 2,
            BreakdownClock::NicHardware => 4,
            BreakdownClock::NicCalibrated => 8,
            BreakdownClock::Mixed => 15,
        }
    }

    /// The clock of a scope whose requests used the clocks in `bits`
    fn from_bits(bits: u8) -> Option<Self> {
        match bits {
            0 => None,
            1 => Some(BreakdownClock::UserSpace),
            2 => Some(BreakdownClock::KernelSoftware),
            4 => Some(BreakdownClock::NicHardware),
            8 => Some(BreakdownClock::NicCalibrated),
            _ => Some(BreakdownClock::Mixed),
        }
    }
}

/// The kernel split of one request's round trip
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KernelSplit {
    /// Clock of both kernel timestamps
    pub clock: KernelClock,
    /// Kernel round trip: kernel RX timestamp minus kernel TX timestamp
    pub network_server: Duration,
    /// User-space round trip minus the kernel round trip, zero if negative
    pub host_stack: Duration,
    /// Cycles from send completion to the user-space receive sample.
    /// Equals `network_server + host_stack` unless `network_server` alone
    /// exceeds this interval.
    pub user_round_trip: Duration,
}

/// Why a request's round trip has no kernel split
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitMiss {
    /// The send had no kernel TX timestamp; the receive had one
    Tx,
    /// The receive had no kernel RX timestamp; the send had one
    Rx,
    /// Neither had a kernel timestamp, as with user-space timestamps
    TxAndRx,
    /// Both had one, from different clocks
    ClockMismatch,
    /// RX preceded TX on the same clock
    Reversed,
}

/// Where one completed request's latency went, apart from its send lag
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatencyBreakdown {
    /// Actual receive minus actual send, in the clock the latency uses: the
    /// kernel round trip with a kernel split, the user-space one otherwise
    pub service: Duration,
    /// Present for same-clock kernel timestamps with RX at or after TX
    pub kernel: Option<KernelSplit>,
    /// Why there is no kernel split; `None` exactly when `kernel` is set
    pub miss: Option<SplitMiss>,
    /// TCP handshake duration before sending this request (user-space cycles),
    /// present only on the first request after a reconnect
    pub connect: Option<Duration>,
    /// Combined TCP handshake + request round trip (user-space cycles),
    /// present only on the first request after a reconnect
    pub connect_request: Option<Duration>,
}

impl LatencyBreakdown {
    /// The breakdown of a request sent at `send` whose response was
    /// received at `recv`
    ///
    /// `send` holds the send's own cycles and, once reported, its kernel TX
    /// timestamp (see [`Timestamp::with_kernel`]).
    #[inline]
    pub fn between(send: &Timestamp, recv: &Timestamp) -> Self {
        let miss = match (send.kernel(), recv.kernel()) {
            (Some(tx), Some(rx)) if tx.clock != rx.clock => SplitMiss::ClockMismatch,
            (Some(_), Some(_)) => {
                if let Some((clock, kernel_rtt)) = recv.kernel_duration_since(send) {
                    let user_rtt = recv.cycles_duration_since(send);
                    return Self {
                        service: kernel_rtt,
                        kernel: Some(KernelSplit {
                            clock,
                            network_server: kernel_rtt,
                            host_stack: user_rtt.saturating_sub(kernel_rtt),
                            user_round_trip: user_rtt,
                        }),
                        miss: None,
                        connect: None,
                        connect_request: None,
                    };
                }
                SplitMiss::Reversed
            }
            (None, Some(_)) => SplitMiss::Tx,
            (Some(_), None) => SplitMiss::Rx,
            (None, None) => SplitMiss::TxAndRx,
        };
        Self {
            service: recv.cycles_duration_since(send),
            kernel: None,
            miss: Some(miss),
            connect: None,
            connect_request: None,
        }
    }

    /// The breakdown of a request measured in user-space cycles alone,
    /// whose send and receive had no kernel timestamp
    pub fn user_space(service: Duration) -> Self {
        Self {
            service,
            kernel: None,
            miss: Some(SplitMiss::TxAndRx),
            connect: None,
            connect_request: None,
        }
    }

    pub(super) fn is_plain_service(&self, latency: Duration) -> bool {
        self.service == latency
            && self.kernel.is_none()
            && self.miss == Some(SplitMiss::TxAndRx)
            && self.connect.is_none()
            && self.connect_request.is_none()
    }

    /// Attach TCP connect and combined connect+request durations (SW cycles)
    #[inline]
    pub fn with_connect(mut self, connect: Duration, connect_request: Duration) -> Self {
        self.connect = Some(connect);
        self.connect_request = Some(connect_request);
        self
    }

    /// The clock the service latency was measured in
    pub fn clock(&self) -> BreakdownClock {
        match self.kernel.map(|split| split.clock) {
            None => BreakdownClock::UserSpace,
            Some(KernelClock::Realtime) => BreakdownClock::KernelSoftware,
            Some(KernelClock::NicHardware) => BreakdownClock::NicHardware,
            Some(KernelClock::NicCalibrated) => BreakdownClock::NicCalibrated,
        }
    }
}

/// Durations of one part of the breakdown, in nanoseconds
///
/// Stored like send lags: every duration is exact in the mean and maximum;
/// percentiles come from an HDR histogram with three significant digits.
#[derive(Debug, Clone)]
pub struct PartStats {
    count: u64,
    sum_ns: u128,
    max_ns: u64,
    histogram: Histogram<u64>,
}

impl Default for PartStats {
    fn default() -> Self {
        Self {
            count: 0,
            sum_ns: 0,
            max_ns: 0,
            histogram: Histogram::new(3).expect("valid HDR histogram precision"),
        }
    }
}

impl PartStats {
    /// Record one duration
    #[inline]
    pub fn record(&mut self, duration: Duration) {
        let ns = duration.as_nanos().min(u64::MAX as u128) as u64;
        self.record_ns(ns);
    }

    fn record_ns(&mut self, ns: u64) {
        self.count += 1;
        self.sum_ns = self.sum_ns.saturating_add(ns as u128);
        self.max_ns = self.max_ns.max(ns);
        if self.histogram.record(ns).is_err() {
            // Only a value beyond any resize fails; keep it at the top.
            self.histogram.saturating_record(ns);
        }
    }

    /// Add another part's durations to these
    pub fn merge(&mut self, other: &Self) {
        self.count += other.count;
        self.sum_ns = self.sum_ns.saturating_add(other.sum_ns);
        self.max_ns = self.max_ns.max(other.max_ns);
        self.histogram.add(&other.histogram).expect("auto-resizing histograms merge");
    }

    /// Summarize the recorded durations
    pub fn summary(&self) -> PartSummary {
        let recorded = self.count > 0;
        let quantile =
            |q: f64| recorded.then(|| Duration::from_nanos(self.histogram.value_at_quantile(q)));
        PartSummary {
            sample_count: self.count,
            mean: recorded.then(|| Duration::from_nanos((self.sum_ns / self.count as u128) as u64)),
            p50: quantile(0.5),
            p99: quantile(0.99),
            p999: quantile(0.999),
            max: recorded.then(|| Duration::from_nanos(self.max_ns)),
        }
    }
}

/// Summary of one part; the values are `None` when nothing was recorded
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartSummary {
    pub sample_count: u64,
    pub mean: Option<Duration>,
    pub p50: Option<Duration>,
    pub p99: Option<Duration>,
    pub p999: Option<Duration>,
    pub max: Option<Duration>,
}

/// Requests without a kernel split, by cause
///
/// A request with neither kernel timestamp counts in both `tx` and `rx`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitMissCounts {
    /// Requests whose send had no kernel TX timestamp
    pub tx: u64,
    /// Requests whose receive had no kernel RX timestamp
    pub rx: u64,
    /// Requests whose send and receive had kernel timestamps of different
    /// clocks
    pub clock_mismatch: u64,
    /// Requests whose RX timestamp preceded TX on the same clock
    #[serde(default)]
    pub reversed: u64,
}

impl SplitMissCounts {
    #[inline]
    fn record(&mut self, miss: SplitMiss) {
        match miss {
            SplitMiss::Tx => self.tx += 1,
            SplitMiss::Rx => self.rx += 1,
            SplitMiss::TxAndRx => {
                self.tx += 1;
                self.rx += 1;
            }
            SplitMiss::ClockMismatch => self.clock_mismatch += 1,
            SplitMiss::Reversed => self.reversed += 1,
        }
    }

    fn merge(&mut self, other: &Self) {
        self.tx += other.tx;
        self.rx += other.rx;
        self.clock_mismatch += other.clock_mismatch;
        self.reversed += other.reversed;
    }
}

/// Latency breakdowns of a scope's completed measurement requests
#[derive(Debug, Clone, Default)]
pub struct BreakdownStats {
    /// [`BreakdownClock::bit`]s of the clocks the requests used
    clocks: u8,
    service: PartStats,
    /// Recorded only for requests with a kernel split, like `network_server`
    /// and `user_round_trip`
    host_stack: PartStats,
    host_stack_clamped: u64,
    network_server: PartStats,
    user_round_trip: PartStats,
    /// TCP connect latency (SW cycles), allocated lazily only when connections reconnect
    connect: Option<PartStats>,
    /// Combined TCP connect + request round trip (SW cycles), allocated lazily
    connect_request: Option<PartStats>,
    /// Requests without a kernel split, by cause
    missing: SplitMissCounts,
}

impl BreakdownStats {
    pub(super) fn record_user_service_ns(&mut self, ns: u64) {
        self.clocks |= BreakdownClock::UserSpace.bit();
        self.missing.record(SplitMiss::TxAndRx);
        self.service.record_ns(ns);
    }

    /// Record one request's breakdown
    #[inline]
    pub fn record(&mut self, breakdown: &LatencyBreakdown) {
        self.clocks |= breakdown.clock().bit();
        self.service.record(breakdown.service);
        if let Some(split) = breakdown.kernel {
            self.host_stack.record(split.host_stack);
            self.host_stack_clamped += u64::from(split.network_server > split.user_round_trip);
            self.network_server.record(split.network_server);
            self.user_round_trip.record(split.user_round_trip);
        }
        if let Some(connect) = breakdown.connect {
            self.connect.get_or_insert_with(PartStats::default).record(connect);
        }
        if let Some(connect_request) = breakdown.connect_request {
            self.connect_request
                .get_or_insert_with(PartStats::default)
                .record(connect_request);
        }
        if let Some(miss) = breakdown.miss {
            self.missing.record(miss);
        }
    }

    /// Add another scope's breakdowns to these
    pub fn merge(&mut self, other: &Self) {
        self.clocks |= other.clocks;
        self.service.merge(&other.service);
        self.host_stack.merge(&other.host_stack);
        self.host_stack_clamped += other.host_stack_clamped;
        self.network_server.merge(&other.network_server);
        self.user_round_trip.merge(&other.user_round_trip);
        if let Some(other_connect) = &other.connect {
            self.connect.get_or_insert_with(PartStats::default).merge(other_connect);
        }
        if let Some(other_connect_request) = &other.connect_request {
            self.connect_request
                .get_or_insert_with(PartStats::default)
                .merge(other_connect_request);
        }
        self.missing.merge(&other.missing);
    }

    /// Summarize the recorded breakdowns
    pub fn summary(&self) -> BreakdownSummary {
        let kernel_split_count = self.network_server.count;
        let split = |part: &PartStats| (kernel_split_count > 0).then(|| part.summary());
        let opt_part = |part: &Option<PartStats>| {
            part.as_ref().filter(|p| p.count > 0).map(PartStats::summary)
        };
        BreakdownSummary {
            clock: BreakdownClock::from_bits(self.clocks),
            kernel_split_count,
            kernel_split_missing: self.missing,
            service: self.service.summary(),
            host_stack: split(&self.host_stack),
            host_stack_clamped: self.host_stack_clamped,
            network_server: split(&self.network_server),
            user_round_trip: split(&self.user_round_trip),
            connect: opt_part(&self.connect),
            connect_request: opt_part(&self.connect_request),
        }
    }
}

/// Summary of a scope's latency breakdowns
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BreakdownSummary {
    /// Clock of the service latencies; `None` when no request completed
    pub clock: Option<BreakdownClock>,
    /// Requests whose round trip had a kernel split
    pub kernel_split_count: u64,
    /// Requests whose round trip had none, by cause
    pub kernel_split_missing: SplitMissCounts,
    pub service: PartSummary,
    /// `None` when no request had a kernel split
    pub host_stack: Option<PartSummary>,
    /// Splits where `network_server` exceeded `user_round_trip`, leaving a
    /// negative host residual that was recorded as zero
    pub host_stack_clamped: u64,
    /// `None` when no request had a kernel split
    pub network_server: Option<PartSummary>,
    /// The original user-space round trips of split requests, including
    /// those whose host residual was clamped. `None` without a kernel split.
    pub user_round_trip: Option<PartSummary>,
    /// TCP handshake latency before sending the request (SW cycles);
    /// `None` when no request reconnected
    pub connect: Option<PartSummary>,
    /// Combined TCP handshake + request round trip (SW cycles);
    /// `None` when no request reconnected
    pub connect_request: Option<PartSummary>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use xylem_transport::KernelTimestamp;

    fn kernel(nanos: u64, clock: KernelClock) -> KernelTimestamp {
        KernelTimestamp { nanos, clock }
    }

    /// Leave room for a 1 ns kernel interval and a positive host residual.
    fn round_trip() -> (Timestamp, Timestamp) {
        let send = Timestamp::now();
        loop {
            let recv = Timestamp::now();
            if recv.cycles_duration_since(&send) > Duration::from_nanos(1) {
                return (send, recv);
            }
        }
    }

    #[test]
    fn same_clock_splits_the_round_trip() {
        let (send, recv) = round_trip();
        let user_rtt = recv.cycles_duration_since(&send);
        for (clock, expected) in [
            (KernelClock::Realtime, BreakdownClock::KernelSoftware),
            (KernelClock::NicHardware, BreakdownClock::NicHardware),
            (KernelClock::NicCalibrated, BreakdownClock::NicCalibrated),
        ] {
            let send = send.with_kernel(kernel(0, clock));
            for (nanos, host_stack) in [
                (0, user_rtt),
                (1, user_rtt - Duration::from_nanos(1)),
                (u64::MAX, Duration::ZERO),
            ] {
                let recv = recv.with_kernel(kernel(nanos, clock));
                let breakdown = LatencyBreakdown::between(&send, &recv);
                let kernel_rtt = Duration::from_nanos(nanos);
                assert_eq!(breakdown.service, kernel_rtt);
                assert_eq!(breakdown.service, recv.duration_since(&send), "the latency's clock");
                assert_eq!(
                    breakdown.kernel,
                    Some(KernelSplit {
                        clock,
                        network_server: kernel_rtt,
                        host_stack,
                        user_round_trip: user_rtt,
                    })
                );
                assert_eq!(breakdown.clock(), expected);
                assert_eq!(breakdown.miss, None);
            }
        }
    }

    #[test]
    fn reversed_timestamps_use_cycles_and_count_only_reversals() {
        let (send, recv) = round_trip();
        let user_rtt = recv.cycles_duration_since(&send);
        let mut stats = BreakdownStats::default();
        for clock in [KernelClock::Realtime, KernelClock::NicHardware, KernelClock::NicCalibrated] {
            let send = send.with_kernel(kernel(u64::MAX, clock));
            for rx in [u64::MAX - 1, 0] {
                let recv = recv.with_kernel(kernel(rx, clock));
                let breakdown = LatencyBreakdown::between(&send, &recv);
                assert_eq!(breakdown.service, user_rtt);
                assert_eq!(breakdown.service, recv.duration_since(&send));
                assert_eq!(breakdown.clock(), BreakdownClock::UserSpace);
                assert_eq!(breakdown.kernel, None);
                assert_eq!(breakdown.miss, Some(SplitMiss::Reversed));
                assert!(!breakdown.is_plain_service(user_rtt));
                stats.record(&breakdown);
            }
        }
        let summary = stats.summary();
        assert_eq!(summary.service.sample_count, 6);
        assert_eq!(summary.service.mean, Some(user_rtt));
        assert_eq!(summary.kernel_split_count, 0);
        assert_eq!(
            summary.kernel_split_missing,
            SplitMissCounts { reversed: 6, ..Default::default() }
        );
        assert_eq!(summary.host_stack_clamped, 0);
        assert_eq!(summary.host_stack, None);
        assert_eq!(summary.network_server, None);
        assert_eq!(summary.user_round_trip, None);
    }

    #[test]
    fn no_or_mixed_kernel_timestamps_have_no_split() {
        use KernelClock::{NicCalibrated as Cal, NicHardware as Hw, Realtime as Sw};
        let (send, recv) = round_trip();
        let user_rtt = recv.cycles_duration_since(&send);
        for (send_clock, recv_clock, miss) in [
            (None, None, SplitMiss::TxAndRx),
            (Some(Sw), None, SplitMiss::Rx),
            (None, Some(Sw), SplitMiss::Tx),
            (Some(Hw), None, SplitMiss::Rx),
            (None, Some(Hw), SplitMiss::Tx),
            (Some(Sw), Some(Hw), SplitMiss::ClockMismatch),
            (Some(Hw), Some(Sw), SplitMiss::ClockMismatch),
            (Some(Cal), None, SplitMiss::Rx),
            (None, Some(Cal), SplitMiss::Tx),
            (Some(Cal), Some(Sw), SplitMiss::ClockMismatch),
            (Some(Sw), Some(Cal), SplitMiss::ClockMismatch),
            (Some(Cal), Some(Hw), SplitMiss::ClockMismatch),
            (Some(Hw), Some(Cal), SplitMiss::ClockMismatch),
        ] {
            // Even a numerically smaller RX is incomparable across clocks.
            let send = send_clock.map_or(send, |clock| send.with_kernel(kernel(2_000, clock)));
            let recv = recv_clock.map_or(recv, |clock| recv.with_kernel(kernel(1_000, clock)));
            let breakdown = LatencyBreakdown::between(&send, &recv);
            assert_eq!(
                breakdown,
                LatencyBreakdown {
                    service: user_rtt,
                    kernel: None,
                    miss: Some(miss),
                    connect: None,
                    connect_request: None,
                },
                "{send_clock:?} -> {recv_clock:?}"
            );
            assert_eq!(breakdown.clock(), BreakdownClock::UserSpace);
        }
        assert_eq!(LatencyBreakdown::user_space(user_rtt), LatencyBreakdown::between(&send, &recv));
    }

    #[test]
    fn requests_without_a_split_count_by_cause_and_merge() {
        let (send, recv) = round_trip();
        let sw = |ts: Timestamp, nanos| ts.with_kernel(kernel(nanos, KernelClock::Realtime));
        let hw = |ts: Timestamp, nanos| ts.with_kernel(kernel(nanos, KernelClock::NicHardware));
        let mut stats = BreakdownStats::default();
        for (send, recv, times) in [
            (sw(send, 1_000), sw(recv, 2_000), 5),
            (send, sw(recv, 2_000), 4),
            (sw(send, 1_000), recv, 3),
            (send, recv, 2),
            (hw(send, 1_000), sw(recv, 2_000), 1),
            (sw(send, 2_001), sw(recv, 2_000), 6),
        ] {
            for _ in 0..times {
                stats.record(&LatencyBreakdown::between(&send, &recv));
            }
        }
        let summary = stats.summary();
        assert_eq!(summary.kernel_split_count, 5);
        assert_eq!(summary.service.sample_count, 21);
        // Requests missing both timestamps count in both tx and rx.
        let missing = SplitMissCounts {
            tx: 4 + 2,
            rx: 3 + 2,
            clock_mismatch: 1,
            reversed: 6,
        };
        assert_eq!(summary.kernel_split_missing, missing);

        let mut other = BreakdownStats::default();
        other.record(&LatencyBreakdown::between(&send, &sw(recv, 2_000)));
        for _ in 0..2 {
            other.record(&LatencyBreakdown::between(&hw(send, 2_001), &hw(recv, 2_000)));
        }
        stats.merge(&other);
        let merged = SplitMissCounts {
            tx: missing.tx + 1,
            reversed: missing.reversed + 2,
            ..missing
        };
        assert_eq!(stats.summary().kernel_split_missing, merged);
    }

    #[test]
    fn split_miss_counts_accept_legacy_data_and_emit_reversed() {
        let legacy = serde_json::json!({"tx": 1, "rx": 2, "clock_mismatch": 3});
        let counts: SplitMissCounts = serde_json::from_value(legacy).unwrap();
        assert_eq!(
            counts,
            SplitMissCounts {
                tx: 1,
                rx: 2,
                clock_mismatch: 3,
                reversed: 0,
            }
        );
        for reversed in [0, 4] {
            let counts = SplitMissCounts { reversed, ..counts };
            let value = serde_json::to_value(counts).unwrap();
            assert_eq!(value["reversed"], reversed);
            assert_eq!(serde_json::from_value::<SplitMissCounts>(value).unwrap(), counts);
        }
    }

    #[test]
    fn host_stack_saturates_when_the_kernel_round_trip_is_longer() {
        // Identical captured cycles, kernel timestamps 1 ms apart.
        let ts = Timestamp::now();
        let send = ts.with_kernel(kernel(1_000_000, KernelClock::Realtime));
        let recv = ts.with_kernel(kernel(2_000_000, KernelClock::Realtime));
        assert_eq!(recv.cycles_duration_since(&send), Duration::ZERO);
        let breakdown = LatencyBreakdown::between(&send, &recv);
        assert_eq!(breakdown.service, Duration::from_millis(1));
        let split = breakdown.kernel.unwrap();
        assert_eq!(split.network_server, Duration::from_millis(1));
        assert_eq!(split.host_stack, Duration::ZERO);
        // The user-space round trip stays unsaturated: less than the sum
        assert_eq!(split.user_round_trip, recv.cycles_duration_since(&send));
        assert!(split.user_round_trip < split.network_server + split.host_stack);
        let mut stats = BreakdownStats::default();
        stats.record(&breakdown);
        assert_eq!(stats.summary().host_stack_clamped, 1);
        // Equal timestamps and equal cycles give a genuine zero residual.
        stats.record(&LatencyBreakdown::between(&send, &send));
        let summary = stats.summary();
        assert_eq!(summary.kernel_split_count, 2);
        assert_eq!(summary.host_stack_clamped, 1);
        assert_eq!(summary.host_stack.unwrap().max, Some(Duration::ZERO));
    }

    #[test]
    fn host_stack_clamp_count_is_strict_and_merges() {
        let (send, recv) = round_trip();
        let user_rtt = recv.cycles_duration_since(&send);
        let ns = user_rtt.as_nanos() as u64;
        let clock = KernelClock::NicCalibrated;
        let send = send.with_kernel(kernel(0, clock));
        let mut stats = BreakdownStats::default();
        for (network_ns, host_ns, clamped) in [(ns - 1, 1, 0), (ns, 0, 0), (ns + 1, 0, 1)] {
            let recv = recv.with_kernel(kernel(network_ns, clock));
            let breakdown = LatencyBreakdown::between(&send, &recv);
            let split = breakdown.kernel.unwrap();
            assert_eq!(breakdown.service, Duration::from_nanos(network_ns));
            assert_eq!(split.network_server, breakdown.service);
            assert_eq!(split.user_round_trip, user_rtt);
            assert_eq!(split.host_stack, Duration::from_nanos(host_ns));
            stats.record(&breakdown);
            assert_eq!(stats.summary().host_stack_clamped, clamped);
        }
        let other = stats.clone();
        stats.merge(&other);
        let summary = stats.summary();
        assert_eq!(summary.kernel_split_count, 6);
        assert_eq!(summary.kernel_split_missing, SplitMissCounts::default());
        assert_eq!(summary.host_stack_clamped, 2);
        assert_eq!(summary.host_stack.unwrap().sample_count, 6);
        assert_eq!(summary.network_server.unwrap().mean, Some(user_rtt));
        assert_eq!(summary.user_round_trip.unwrap().mean, Some(user_rtt));
    }

    #[test]
    fn user_round_trip_is_recorded_unsaturated_for_split_requests_only() {
        let sw = |ts: Timestamp, nanos| ts.with_kernel(kernel(nanos, KernelClock::Realtime));
        let (send, recv) = round_trip();
        let long = recv.cycles_duration_since(&send);
        let unsaturated = LatencyBreakdown::between(&sw(send, 1_000_000), &sw(recv, 1_000_001));
        let split = unsaturated.kernel.unwrap();
        assert_eq!(split.user_round_trip, long);
        assert_eq!(split.user_round_trip, split.network_server + split.host_stack);
        // Reuse one cycle sample for a zero user interval and a clamped host residual.
        let recv = send;
        let short = recv.cycles_duration_since(&send);
        let saturated = LatencyBreakdown::between(&sw(send, 1_000_000), &sw(recv, 2_000_000));
        let split = saturated.kernel.unwrap();
        assert_eq!(split.host_stack, Duration::ZERO);
        assert_eq!(split.user_round_trip, short);
        assert!(split.user_round_trip < split.network_server + split.host_stack);

        let mut stats = BreakdownStats::default();
        stats.record(&unsaturated);
        stats.record(&saturated);
        // A request without a split adds nothing to the part
        stats.record(&LatencyBreakdown::user_space(Duration::from_secs(1)));
        let rtt = stats.summary().user_round_trip.unwrap();
        let ns = |duration: Duration| duration.as_nanos() as u64;
        assert_eq!(rtt.sample_count, 2);
        assert_eq!(rtt.max, Some(Duration::from_nanos(ns(long))));
        assert_eq!(rtt.mean, Some(Duration::from_nanos((ns(long) + ns(short)) / 2)));
    }

    fn user(us: u64) -> LatencyBreakdown {
        LatencyBreakdown::user_space(Duration::from_micros(us))
    }

    fn split(clock: KernelClock, host_us: u64, network_us: u64) -> LatencyBreakdown {
        LatencyBreakdown {
            service: Duration::from_micros(network_us),
            kernel: Some(KernelSplit {
                clock,
                network_server: Duration::from_micros(network_us),
                host_stack: Duration::from_micros(host_us),
                user_round_trip: Duration::from_micros(host_us + network_us),
            }),
            miss: None,
            connect: None,
            connect_request: None,
        }
    }

    #[test]
    fn summary_without_requests_or_split() {
        assert_eq!(BreakdownStats::default().summary(), BreakdownSummary::default());
        let mut stats = BreakdownStats::default();
        for us in 1..=1000 {
            stats.record(&user(us));
        }
        let summary = stats.summary();
        assert_eq!(summary.clock, Some(BreakdownClock::UserSpace));
        assert_eq!(summary.kernel_split_count, 0);
        assert_eq!(summary.host_stack_clamped, 0);
        assert_eq!((summary.host_stack, summary.network_server), (None, None));
        assert_eq!(summary.user_round_trip, None);
        let service = summary.service;
        assert_eq!(service.sample_count, 1000);
        assert_eq!(service.mean, Some(Duration::from_nanos(500_500)));
        assert_eq!(service.max, Some(Duration::from_millis(1)));
        let within = |value: Option<Duration>, us: u64| {
            let value = value.unwrap();
            let expected = Duration::from_micros(us);
            assert!(value.abs_diff(expected) <= expected / 500, "{value:?} vs {expected:?}");
        };
        within(service.p50, 500);
        within(service.p99, 990);
        within(service.p999, 999);
    }

    #[test]
    fn merging_across_threads_keeps_exact_means_maxima_and_clocks() {
        // Thread 0 splits every request in kernel software timestamps
        let mut first = BreakdownStats::default();
        for us in 1..=10 {
            first.record(&split(KernelClock::Realtime, us, 10 * us));
        }
        // Thread 1 measured one request in user-space cycles alone
        let mut second = BreakdownStats::default();
        second.record(&split(KernelClock::Realtime, 50, 500));
        second.record(&user(700));

        let only_first = first.summary();
        assert_eq!(only_first.clock, Some(BreakdownClock::KernelSoftware));
        assert_eq!(only_first.kernel_split_count, 10);

        first.merge(&second);
        let summary = first.summary();
        assert_eq!(summary.clock, Some(BreakdownClock::Mixed));
        assert_eq!(summary.kernel_split_count, 11);
        assert_eq!(summary.service.sample_count, 12);
        assert_eq!(summary.service.max, Some(Duration::from_micros(700)));
        assert_eq!(summary.service.mean, Some(Duration::from_nanos((550 + 500 + 700) * 1000 / 12)));
        let host = summary.host_stack.unwrap();
        assert_eq!((host.sample_count, host.max), (11, Some(Duration::from_micros(50))));
        assert_eq!(host.mean, Some(Duration::from_micros(105) / 11));
        let network = summary.network_server.unwrap();
        assert_eq!((network.sample_count, network.max), (11, Some(Duration::from_micros(500))));
        let rtt = summary.user_round_trip.unwrap();
        assert_eq!((rtt.sample_count, rtt.max), (11, Some(Duration::from_micros(550))));
        assert_eq!(rtt.mean, Some(Duration::from_micros(55 + 550 + 50 + 500) / 11));

        // Hardware and software splits in one scope are mixed too
        let mut hw = BreakdownStats::default();
        hw.record(&split(KernelClock::NicHardware, 1, 2));
        assert_eq!(hw.summary().clock, Some(BreakdownClock::NicHardware));
        let mut sw = BreakdownStats::default();
        sw.record(&split(KernelClock::Realtime, 1, 2));
        hw.merge(&sw);
        assert_eq!(hw.summary().clock, Some(BreakdownClock::Mixed));
        // Merging an empty scope changes nothing
        let before = hw.summary();
        hw.merge(&BreakdownStats::default());
        assert_eq!(hw.summary(), before);
    }

    #[test]
    fn connect_and_connect_request_are_lazy_and_merge_without_altering_network_server() {
        let mut persistent = BreakdownStats::default();
        persistent.record(&split(KernelClock::NicHardware, 5, 20));
        let p = persistent.summary();
        assert_eq!(p.connect, None);
        assert_eq!(p.connect_request, None);

        let mut a = BreakdownStats::default();
        a.record(
            &split(KernelClock::NicHardware, 5, 20)
                .with_connect(Duration::from_micros(100), Duration::from_micros(125)),
        );
        let mut b = BreakdownStats::default();
        b.record(
            &split(KernelClock::NicHardware, 10, 40)
                .with_connect(Duration::from_micros(200), Duration::from_micros(250)),
        );
        // Merge into an initially-persistent stats scope as well
        persistent.merge(&a);
        persistent.merge(&b);
        let s = persistent.summary();
        let connect = s.connect.unwrap();
        assert_eq!(connect.sample_count, 2);
        assert_eq!(connect.mean, Some(Duration::from_micros(150)));
        assert_eq!(connect.max, Some(Duration::from_micros(200)));
        let cr = s.connect_request.unwrap();
        assert_eq!(cr.sample_count, 2);
        assert_eq!(cr.mean, Some(Duration::from_nanos(187_500)));
        assert_eq!(cr.max, Some(Duration::from_micros(250)));
        // Pure HW request-only network_server is untouched by connect latency
        let net = s.network_server.unwrap();
        assert_eq!(net.sample_count, 3);
        assert_eq!(net.max, Some(Duration::from_micros(40)));
    }
}
