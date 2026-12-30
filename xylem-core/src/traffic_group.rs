//! Traffic group abstraction for flexible load generation
//!
//! Traffic groups enable mimicking Lancet's throughput/latency agent separation
//! with much more flexibility. Each group can have:
//! - Its own connection pool
//! - Independent traffic policy
//! - Configurable sampling policy for latency measurement
//! - Explicit thread affinity
//! - Per-group protocol configuration (keys, operations, etc.)

use crate::scheduler::{
    AdaptivePolicy, FixedRatePolicy, GroupDispatchScheduler, GroupPolicyScheduler,
    PatternAwarePolicy, PoissonPolicy, Policy, PolicyScheduler, UniformPolicyScheduler,
};
use crate::stats::SamplingPolicy;
use crate::workload::LoadPattern;
use crate::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Traffic group configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TrafficGroupConfig {
    /// Group name for identification
    pub name: String,
    /// Protocol for this group (redis, memcached-binary, memcached-ascii, http, http2, grpc, masstree, dns, nvme-tcp, clickhouse, xylem-echo, stream)
    pub protocol: String,
    /// Target address for this group (e.g., "127.0.0.1:6379" or "/var/run/redis.sock")
    pub target: String,
    /// Transport layer: tcp, udp, unix, ntcp or rdma (defaults to "tcp"); the
    /// last two need a build with the feature of that name
    #[serde(default = "default_transport")]
    pub transport: String,
    /// Thread IDs this group runs on
    pub threads: Vec<usize>,
    /// Number of connections per thread
    pub connections_per_thread: usize,
    /// Maximum pending requests per connection
    #[serde(default = "default_max_pending")]
    pub max_pending_per_connection: usize,
    /// Maximum requests per connection before closing and reconnecting.
    /// `None` keeps connections persistent for the whole run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_requests_per_connection: Option<u64>,
    /// How long a request may wait for its response before it times out,
    /// frees its pipeline slot, and counts as timed out without a latency
    /// (e.g., "500ms"). Only for transport "udp", where it defaults to 1s;
    /// stream transports retransmit and never time out requests.
    #[serde(
        default,
        with = "crate::duration::option",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<String>"))]
    pub request_timeout: Option<Duration>,
    /// What an error reply (a Redis error, an HTTP 4xx or 5xx, ...) does:
    /// "count" it in `requests.errors` (default), or "abort" the run
    #[serde(default)]
    pub on_error: OnError,
    /// Source of the send and receive timestamps latencies are measured
    /// with: "user" (default), "kernel", or `{ hardware = "<interface>" }`.
    /// Only for transports "tcp" and "udp" on Linux; traffic groups that
    /// share a thread must use the same source.
    #[serde(default, skip_serializing_if = "TimestampSourceConfig::is_user")]
    pub timestamps: TimestampSourceConfig,
    /// Traffic policy configuration (rate control)
    pub traffic_policy: PolicyConfig,
    /// Latency sampling policy
    #[serde(default)]
    pub sampling_policy: SamplingPolicy,
    /// Protocol-specific configuration as a JSON value.
    /// Each protocol factory interprets this according to its own schema.
    /// The core is protocol-agnostic - this value is passed directly to the protocol factory.
    #[serde(default)]
    pub protocol_config: Option<serde_json::Value>,
}

fn default_transport() -> String {
    "tcp".to_string()
}

/// What an error reply does to a run
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum OnError {
    /// Complete the request and count the reply in `requests.errors` and
    /// `requests.errors_by_kind`, with its latency in `error_latency`
    #[default]
    Count,
    /// Fail the run, naming the group, connection and reply
    Abort,
}

/// Source of a traffic group's send and receive timestamps
///
/// Built-in transports sample user-space cycles at send completion. The
/// worker samples once when a nonempty poll returns, before TX lookup or
/// parsing. If a read answers sends accepted after that sample, the worker
/// takes one later sample while processing those replies. Direct receives
/// sample at read completion.
/// Kernel or NIC timestamps split the round trip in the latency breakdown
/// when both are present on the same clock and RX is at or after TX.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum TimestampSourceConfig {
    /// User-space cycle counts only (default)
    #[default]
    User,
    /// Kernel software timestamps (SO_TIMESTAMPING) of every send and receive
    Kernel,
    /// NIC hardware timestamps of this interface, which must already have
    /// hardware timestamping switched on: the run fails otherwise, and never
    /// switches it on or falls back to another source
    Hardware(String),
    /// The NIC timestamps of a user-space stack that owns the NIC (transport
    /// "ntcp" with backend "dpdk"): RX hardware timestamps converted to the
    /// user-space clock, and the time the stack queued each request to the
    /// NIC
    Nic,
}

impl TimestampSourceConfig {
    /// Whether this is the default, user-space timestamps
    pub fn is_user(&self) -> bool {
        *self == TimestampSourceConfig::User
    }

    /// Whether the group's kernel sockets take kernel timestamps
    /// (`SO_TIMESTAMPING`): `"kernel"` or `{ hardware = "<interface>" }`
    pub fn is_kernel(&self) -> bool {
        matches!(self, TimestampSourceConfig::Kernel | TimestampSourceConfig::Hardware(_))
    }
}

impl std::fmt::Display for TimestampSourceConfig {
    /// The source as written in a profile
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TimestampSourceConfig::User => f.write_str("\"user\""),
            TimestampSourceConfig::Kernel => f.write_str("\"kernel\""),
            TimestampSourceConfig::Nic => f.write_str("\"nic\""),
            TimestampSourceConfig::Hardware(interface) => {
                write!(f, "{{ hardware = {interface:?} }}")
            }
        }
    }
}

/// Request timeout of a UDP traffic group that sets none
pub const DEFAULT_UDP_REQUEST_TIMEOUT: Duration = Duration::from_secs(1);

impl TrafficGroupConfig {
    /// The request timeout in effect: the configured one, else
    /// [`DEFAULT_UDP_REQUEST_TIMEOUT`] for transport "udp", else none
    pub fn effective_request_timeout(&self) -> Option<Duration> {
        self.request_timeout
            .or((self.transport == "udp").then_some(DEFAULT_UDP_REQUEST_TIMEOUT))
    }
}

fn default_max_pending() -> usize {
    10
}

/// A gradual start of a Poisson group: its rate rises linearly to the policy's
/// `rate` during the warm-up, and its arrivals stay Poisson
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WarmupRamp {
    /// Rate at the start of the warm-up in requests per second, from 0 to `rate`
    pub start_rate: f64,
    /// Time from the start of the warm-up until the full rate, at most
    /// `experiment.warmup`
    #[serde(with = "crate::duration")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub duration: Duration,
}

/// Policy configuration for traffic groups
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "kebab-case", deny_unknown_fields)]
pub enum PolicyConfig {
    /// Closed-loop policy (max throughput)
    #[serde(deserialize_with = "crate::strict::unit_variant")]
    ClosedLoop,
    /// Fixed-rate policy
    FixedRate {
        /// Rate in requests per second
        rate: f64,
        /// How arrivals reach the connections: "connection" (default) or "group"
        #[serde(default, skip_serializing_if = "Dispatch::is_connection")]
        dispatch: Dispatch,
    },
    /// Poisson policy
    Poisson {
        /// Average rate in requests per second
        rate: f64,
        /// How arrivals reach the connections: "connection" (default) or "group"
        #[serde(default, skip_serializing_if = "Dispatch::is_connection")]
        dispatch: Dispatch,
        /// Start below `rate` and reach it during the warm-up
        #[serde(default, skip_serializing_if = "Option::is_none")]
        warmup_ramp: Option<WarmupRamp>,
    },
    /// Adaptive policy
    Adaptive {
        /// Initial rate in requests per second
        initial_rate: f64,
        /// Target latency in microseconds
        target_latency_us: u64,
        /// Minimum rate (fallback)
        #[serde(default = "default_min_rate")]
        min_rate: f64,
        /// Maximum rate (cap)
        #[serde(default = "default_max_rate")]
        max_rate: f64,
        /// How arrivals reach the connections: "connection" (default) or "group"
        #[serde(default, skip_serializing_if = "Dispatch::is_connection")]
        dispatch: Dispatch,
    },
    /// Sinusoidal pattern - varies rate following a sine wave (e.g., diurnal patterns)
    Sinusoidal {
        /// Base rate (center of oscillation) in requests per second
        base_rate: f64,
        /// Amplitude - how much rate varies above/below base
        amplitude: f64,
        /// Period duration (e.g., "60s", "24h")
        #[serde(with = "crate::duration")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        period: std::time::Duration,
        /// Optional phase shift
        #[serde(default, with = "crate::duration::option")]
        #[cfg_attr(feature = "schema", schemars(with = "Option<String>"))]
        phase_shift: Option<std::time::Duration>,
        /// How arrivals reach the connections: "connection" (default) or "group"
        #[serde(default, skip_serializing_if = "Dispatch::is_connection")]
        dispatch: Dispatch,
    },
    /// Ramp pattern - linearly increase/decrease rate over time
    Ramp {
        /// Starting rate in requests per second
        start_rate: f64,
        /// Ending rate in requests per second
        end_rate: f64,
        /// Ramp duration
        #[serde(with = "crate::duration")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        duration: std::time::Duration,
        /// How arrivals reach the connections: "connection" (default) or "group"
        #[serde(default, skip_serializing_if = "Dispatch::is_connection")]
        dispatch: Dispatch,
    },
    /// Spike pattern - sudden burst of traffic
    Spike {
        /// Normal baseline rate in requests per second
        normal_rate: f64,
        /// Peak rate during spike
        spike_rate: f64,
        /// When the spike starts
        #[serde(with = "crate::duration")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        spike_start: std::time::Duration,
        /// How long the spike lasts
        #[serde(with = "crate::duration")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        spike_duration: std::time::Duration,
        /// How arrivals reach the connections: "connection" (default) or "group"
        #[serde(default, skip_serializing_if = "Dispatch::is_connection")]
        dispatch: Dispatch,
    },
    /// Sawtooth pattern - repeated ramps (ramp up, instant drop, repeat)
    Sawtooth {
        /// Minimum rate (start of ramp)
        min_rate: f64,
        /// Maximum rate (end of ramp)
        max_rate: f64,
        /// Period for one complete cycle
        #[serde(with = "crate::duration")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        period: std::time::Duration,
        /// How arrivals reach the connections: "connection" (default) or "group"
        #[serde(default, skip_serializing_if = "Dispatch::is_connection")]
        dispatch: Dispatch,
    },
}

/// How a rate-driven traffic group's arrivals reach its connections
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum Dispatch {
    /// Every connection runs its own share of the group's arrivals and sends
    /// them itself; an arrival due while its connection's pipeline is full
    /// waits for that connection (default)
    #[default]
    Connection,
    /// Every thread runs one arrival process, its share of the group's rate,
    /// and sends each arrival on the connection idle longest; an arrival due
    /// while no connection is idle waits for the first to free up and counts
    /// as a late send
    Group,
}

impl Dispatch {
    /// Whether this is the default, per-connection dispatch
    pub fn is_connection(&self) -> bool {
        *self == Dispatch::Connection
    }
}

impl std::fmt::Display for Dispatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Dispatch::Connection => "connection",
            Dispatch::Group => "group",
        })
    }
}

fn default_min_rate() -> f64 {
    100.0
}

fn default_max_rate() -> f64 {
    10_000_000.0
}

/// One of the `share` Poisson processes that make up `rate`, its arrivals
/// drawn from `seed`
fn poisson_policy(
    rate: f64,
    warmup_ramp: Option<WarmupRamp>,
    share: f64,
    seed: Option<u64>,
) -> Result<PoissonPolicy> {
    let policy = PoissonPolicy::with_seed(rate / share, seed)?;
    let Some(ramp) = warmup_ramp else {
        return Ok(policy);
    };
    let ramp_seed = seed.map(crate::seed::poisson_ramp_seed);
    Ok(policy.with_warmup_ramp(ramp.start_rate / share, ramp.duration, ramp_seed)?)
}

impl PolicyConfig {
    /// The gradual start of the policy's rate, if it has one
    pub fn warmup_ramp(&self) -> Option<WarmupRamp> {
        match self {
            PolicyConfig::Poisson { warmup_ramp, .. } => *warmup_ramp,
            _ => None,
        }
    }

    /// How arrivals reach the connections; closed loop has no arrivals and
    /// dispatches per connection
    pub fn dispatch(&self) -> Dispatch {
        match self {
            PolicyConfig::ClosedLoop => Dispatch::Connection,
            PolicyConfig::FixedRate { dispatch, .. }
            | PolicyConfig::Poisson { dispatch, .. }
            | PolicyConfig::Adaptive { dispatch, .. }
            | PolicyConfig::Sinusoidal { dispatch, .. }
            | PolicyConfig::Ramp { dispatch, .. }
            | PolicyConfig::Spike { dispatch, .. }
            | PolicyConfig::Sawtooth { dispatch, .. } => *dispatch,
        }
    }

    /// Create the policy scheduler of one thread entry's connections of `group`
    ///
    /// The group's connections are numbered across its threads, this entry's
    /// from `group.first_connection`, and share the configured rate:
    /// - Fixed rate: connection `c` of `N` sends its `k`-th request at
    ///   `start + ⌊(c + k·N)·10⁹/rate⌋` ns, so the group's merged stream is
    ///   evenly spaced at `rate`.
    /// - Poisson: each connection is a Poisson process at `rate/N`. With a
    ///   `seed`, connection `c` of group `g` draws from
    ///   [`crate::seed::poisson_seed`]`(seed, g, c)`; without one, from OS entropy.
    ///   A warm-up ramp drops arrivals of each process, by a draw of its own
    ///   ([`crate::seed::poisson_ramp_seed`]), and leaves those after it alone.
    /// - Adaptive and the patterns: each connection runs at `1/N` of the
    ///   configured rates and starts `c/N` of a request into its schedule.
    ///
    /// With group dispatch, the thread entries instead play the role of the
    /// connections: entry `t` of `T` (its position in the group's threads)
    /// runs one arrival process by the same rules with `t` of `T`, which its
    /// connections share (see [`crate::scheduler::dispatch`]). Its Poisson
    /// seed is [`crate::seed::poisson_dispatch_seed`]`(seed, g, t)`.
    pub fn create_scheduler(
        &self,
        group: &TrafficGroup,
        seed: Option<u64>,
    ) -> Result<Box<dyn PolicyScheduler>> {
        if self.dispatch() == Dispatch::Group {
            let threads = group.threads.len().max(1);
            let thread = group.first_connection / group.connections_per_thread.max(1);
            let policy = self.arrival_policy(group.id, thread, threads, seed)?;
            return Ok(Box::new(GroupDispatchScheduler::new(policy)));
        }
        let connections = group.total_connections().max(1);
        let num_connections = connections as f64;
        let first = group.first_connection;

        match self {
            PolicyConfig::ClosedLoop => Ok(Box::new(UniformPolicyScheduler::closed_loop())),
            PolicyConfig::FixedRate { rate, .. } => {
                let rate = *rate;
                Ok(Box::new(GroupPolicyScheduler::new(first, move |c| {
                    Box::new(FixedRatePolicy::striped(rate, c, connections))
                })))
            }
            PolicyConfig::Poisson { rate, warmup_ramp, .. } => {
                let (rate, warmup_ramp) = (*rate, *warmup_ramp);
                // Validate the rates once, not on every connection
                poisson_policy(rate, warmup_ramp, num_connections, Some(0))?;
                let group_id = group.id;
                Ok(Box::new(GroupPolicyScheduler::new(first, move |c| {
                    let seed = seed.map(|seed| crate::seed::poisson_seed(seed, group_id, c));
                    Box::new(
                        poisson_policy(rate, warmup_ramp, num_connections, seed)
                            .expect("rates already validated"),
                    )
                })))
            }
            PolicyConfig::Adaptive {
                initial_rate,
                target_latency_us,
                min_rate,
                max_rate,
                ..
            } => {
                let target_latency = Duration::from_micros(*target_latency_us);
                let per_conn_initial = *initial_rate / num_connections;
                let per_conn_min = *min_rate / num_connections;
                let per_conn_max = *max_rate / num_connections;
                Ok(Box::new(GroupPolicyScheduler::new(first, move |c| {
                    Box::new(
                        AdaptivePolicy::new(
                            per_conn_initial,
                            target_latency,
                            per_conn_min,
                            per_conn_max,
                        )
                        .with_phase(c, connections),
                    )
                })))
            }
            PolicyConfig::Sinusoidal {
                base_rate,
                amplitude,
                period,
                phase_shift,
                ..
            } => {
                let per_conn_base = *base_rate / num_connections;
                let per_conn_amplitude = *amplitude / num_connections;
                let pattern = crate::workload::SinusoidalPattern::new(
                    per_conn_base,
                    per_conn_amplitude,
                    *period,
                );
                let pattern = if let Some(ps) = phase_shift {
                    pattern.with_phase_shift(*ps)
                } else {
                    pattern
                };
                Ok(pattern_scheduler(Arc::new(pattern), first, connections))
            }
            PolicyConfig::Ramp { start_rate, end_rate, duration, .. } => {
                let per_conn_start = *start_rate / num_connections;
                let per_conn_end = *end_rate / num_connections;
                let pattern =
                    crate::workload::RampPattern::new(per_conn_start, per_conn_end, *duration);
                Ok(pattern_scheduler(Arc::new(pattern), first, connections))
            }
            PolicyConfig::Spike {
                normal_rate,
                spike_rate,
                spike_start,
                spike_duration,
                ..
            } => {
                let per_conn_normal = *normal_rate / num_connections;
                let per_conn_spike = *spike_rate / num_connections;
                let pattern = crate::workload::SpikePattern::new(
                    per_conn_normal,
                    per_conn_spike,
                    *spike_start,
                    *spike_duration,
                );
                Ok(pattern_scheduler(Arc::new(pattern), first, connections))
            }
            PolicyConfig::Sawtooth { min_rate, max_rate, period, .. } => {
                let per_conn_min = *min_rate / num_connections;
                let per_conn_max = *max_rate / num_connections;
                let pattern =
                    crate::workload::SawtoothPattern::new(per_conn_min, per_conn_max, *period);
                Ok(pattern_scheduler(Arc::new(pattern), first, connections))
            }
        }
    }

    /// The arrival process of thread entry `thread` of the `threads` of
    /// traffic group `group_id` under group dispatch: its share of the
    /// configured rates, by the rules a connection's share follows under
    /// per-connection dispatch
    fn arrival_policy(
        &self,
        group_id: usize,
        thread: usize,
        threads: usize,
        seed: Option<u64>,
    ) -> Result<Box<dyn Policy>> {
        let share = threads as f64;
        let pattern = |pattern: Arc<dyn LoadPattern>| -> Box<dyn Policy> {
            let start_ns = crate::timing::time_ns();
            Box::new(PatternAwarePolicy::new(pattern, start_ns).with_phase(thread, threads))
        };
        Ok(match self {
            PolicyConfig::ClosedLoop => {
                return Err(crate::Error::Config(
                    "closed-loop traffic has no arrivals to dispatch".to_string(),
                ))
            }
            PolicyConfig::FixedRate { rate, .. } => {
                Box::new(FixedRatePolicy::striped(*rate, thread, threads))
            }
            PolicyConfig::Poisson { rate, warmup_ramp, .. } => {
                let seed =
                    seed.map(|seed| crate::seed::poisson_dispatch_seed(seed, group_id, thread));
                Box::new(poisson_policy(*rate, *warmup_ramp, share, seed)?)
            }
            PolicyConfig::Adaptive {
                initial_rate,
                target_latency_us,
                min_rate,
                max_rate,
                ..
            } => Box::new(
                AdaptivePolicy::new(
                    *initial_rate / share,
                    Duration::from_micros(*target_latency_us),
                    *min_rate / share,
                    *max_rate / share,
                )
                .with_phase(thread, threads),
            ),
            PolicyConfig::Sinusoidal {
                base_rate,
                amplitude,
                period,
                phase_shift,
                ..
            } => {
                let sine = crate::workload::SinusoidalPattern::new(
                    *base_rate / share,
                    *amplitude / share,
                    *period,
                );
                pattern(Arc::new(match phase_shift {
                    Some(shift) => sine.with_phase_shift(*shift),
                    None => sine,
                }))
            }
            PolicyConfig::Ramp { start_rate, end_rate, duration, .. } => {
                pattern(Arc::new(crate::workload::RampPattern::new(
                    *start_rate / share,
                    *end_rate / share,
                    *duration,
                )))
            }
            PolicyConfig::Spike {
                normal_rate,
                spike_rate,
                spike_start,
                spike_duration,
                ..
            } => pattern(Arc::new(crate::workload::SpikePattern::new(
                *normal_rate / share,
                *spike_rate / share,
                *spike_start,
                *spike_duration,
            ))),
            PolicyConfig::Sawtooth { min_rate, max_rate, period, .. } => {
                pattern(Arc::new(crate::workload::SawtoothPattern::new(
                    *min_rate / share,
                    *max_rate / share,
                    *period,
                )))
            }
        })
    }

    /// Upper-bound average arrival rate (requests/sec) over `duration` for
    /// open-loop policies, used to preallocate per-thread sample buffers.
    /// Returns `None` for closed-loop (rate depends on server speed).
    pub fn expected_rate(&self, duration: std::time::Duration) -> Option<f64> {
        let rate = match self {
            PolicyConfig::ClosedLoop => return None,
            PolicyConfig::FixedRate { rate, .. } | PolicyConfig::Poisson { rate, .. } => *rate,
            PolicyConfig::Adaptive { initial_rate, max_rate, .. } => initial_rate.max(*max_rate),
            PolicyConfig::Sinusoidal { base_rate, amplitude, .. } => base_rate + amplitude.abs(),
            PolicyConfig::Ramp { start_rate, end_rate, .. } => start_rate.max(*end_rate),
            PolicyConfig::Spike {
                normal_rate, spike_rate, spike_duration, ..
            } => {
                let total = duration.as_secs_f64();
                if total > 0.0 {
                    let spike = spike_duration.as_secs_f64().min(total);
                    (normal_rate * (total - spike) + spike_rate * spike) / total
                } else {
                    normal_rate.max(*spike_rate)
                }
            }
            PolicyConfig::Sawtooth { min_rate, max_rate, .. } => min_rate.max(*max_rate),
        };
        (rate.is_finite() && rate > 0.0).then_some(rate)
    }

    /// Expected number of latency samples per worker thread over `duration`,
    /// including 25% headroom plus a 4096-sample floor. Returns `None` for
    /// policies without a configured rate (closed-loop) or non-positive totals.
    pub fn expected_samples_per_thread(
        &self,
        duration: std::time::Duration,
        threads: usize,
    ) -> Option<usize> {
        let rate = self.expected_rate(duration)?;
        let per_thread = (rate / threads.max(1) as f64) * duration.as_secs_f64();
        let raw = (per_thread * 1.25).ceil();
        if !raw.is_finite() || raw <= 0.0 {
            return None;
        }
        let count = if raw >= usize::MAX as f64 {
            usize::MAX
        } else {
            raw as usize
        };
        Some(count.saturating_add(4096))
    }
}

/// Pattern policies for connections `first, first + 1, ...` of `connections`.
/// The pattern starts when the worker anchors the schedules.
fn pattern_scheduler(
    pattern: Arc<dyn LoadPattern>,
    first: usize,
    connections: usize,
) -> Box<dyn PolicyScheduler> {
    let start_ns = crate::timing::time_ns();
    Box::new(GroupPolicyScheduler::new(first, move |c| {
        Box::new(PatternAwarePolicy::new(Arc::clone(&pattern), start_ns).with_phase(c, connections))
    }))
}

/// Traffic group metadata
#[derive(Debug, Clone)]
pub struct TrafficGroup {
    /// Group ID (index)
    pub id: usize,
    /// Group name
    pub name: String,
    /// Protocol for this group
    pub protocol: String,
    /// Target address for this group
    pub target: String,
    /// Transport layer for this group
    pub transport: String,
    /// Threads this group runs on
    pub threads: Vec<usize>,
    /// Connections per thread
    pub connections_per_thread: usize,
    /// Group-wide number of this thread entry's first connection: its
    /// position in `threads` times `connections_per_thread`, so entries never
    /// overlap, even for a thread listed twice. Zero from [`Self::from_config`].
    pub first_connection: usize,
    /// Max pending per connection
    pub max_pending_per_connection: usize,
    /// Sampling policy
    pub sampling_policy: SamplingPolicy,
    /// Protocol-specific configuration
    pub protocol_config: Option<serde_json::Value>,
}

impl TrafficGroup {
    /// Create from config
    pub fn from_config(id: usize, config: &TrafficGroupConfig) -> Self {
        Self {
            id,
            name: config.name.clone(),
            protocol: config.protocol.clone(),
            target: config.target.clone(),
            transport: config.transport.clone(),
            threads: config.threads.clone(),
            connections_per_thread: config.connections_per_thread,
            first_connection: 0,
            max_pending_per_connection: config.max_pending_per_connection,
            sampling_policy: config.sampling_policy.clone(),
            protocol_config: config.protocol_config.clone(),
        }
    }

    /// Get total connection count for this group
    pub fn total_connections(&self) -> usize {
        self.threads.len() * self.connections_per_thread
    }
}

/// Mapping from thread ID to groups that run on that thread
#[derive(Debug, Default, Clone)]
pub struct ThreadGroupAssignment {
    /// Map: thread_id -> Vec<(group_id, group_metadata)>
    assignments: HashMap<usize, Vec<(usize, TrafficGroup)>>,
}

impl ThreadGroupAssignment {
    /// Create assignment from group configs
    ///
    /// Each entry's [`TrafficGroup::first_connection`] numbers its connections
    /// after those of the entries before it in the group's `threads`.
    pub fn from_configs(configs: &[TrafficGroupConfig]) -> Self {
        let mut assignments: HashMap<usize, Vec<(usize, TrafficGroup)>> = HashMap::new();

        for (group_id, config) in configs.iter().enumerate() {
            let group = TrafficGroup::from_config(group_id, config);

            for (position, &thread_id) in config.threads.iter().enumerate() {
                let mut entry = group.clone();
                entry.first_connection = position * config.connections_per_thread;
                assignments.entry(thread_id).or_default().push((group_id, entry));
            }
        }

        Self { assignments }
    }

    /// Get groups assigned to a thread
    pub fn get_groups_for_thread(&self, thread_id: usize) -> Option<&Vec<(usize, TrafficGroup)>> {
        self.assignments.get(&thread_id)
    }

    /// Get total number of threads needed
    pub fn max_thread_id(&self) -> Option<usize> {
        self.assignments.keys().max().copied()
    }

    /// Get all thread IDs that have groups
    pub fn thread_ids(&self) -> Vec<usize> {
        let mut ids: Vec<_> = self.assignments.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Validate thread IDs are non-empty
    ///
    /// Thread IDs represent CPU cores for pinning. They can be any non-negative
    /// values and don't need to be contiguous starting from 0.
    pub fn validate(&self) -> Result<()> {
        let thread_ids = self.thread_ids();

        if thread_ids.is_empty() {
            return Err(crate::Error::Config(
                "No traffic groups assigned to any threads".to_string(),
            ));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_traffic_group_from_config() {
        let config = TrafficGroupConfig {
            name: "test-group".to_string(),
            protocol: "redis".to_string(),
            target: "127.0.0.1:6379".to_string(),
            transport: "tcp".to_string(),
            threads: vec![0, 1, 2],
            connections_per_thread: 10,
            max_pending_per_connection: 5,
            max_requests_per_connection: None,
            request_timeout: None,
            on_error: OnError::Count,
            timestamps: TimestampSourceConfig::User,
            traffic_policy: PolicyConfig::ClosedLoop,
            sampling_policy: SamplingPolicy::default(),
            protocol_config: None,
        };

        let group = TrafficGroup::from_config(0, &config);
        assert_eq!(group.id, 0);
        assert_eq!(group.name, "test-group");
        assert_eq!(group.transport, "tcp");
        assert_eq!(group.threads, vec![0, 1, 2]);
        assert_eq!(group.total_connections(), 30); // 3 threads * 10 conns
    }

    #[test]
    fn test_thread_group_assignment() {
        let configs = vec![
            TrafficGroupConfig {
                name: "latency".to_string(),
                protocol: "redis".to_string(),
                target: "127.0.0.1:6379".to_string(),
                transport: "tcp".to_string(),
                threads: vec![0, 1],
                connections_per_thread: 5,
                max_pending_per_connection: 1,
                max_requests_per_connection: None,
                request_timeout: None,
                on_error: OnError::Count,
                timestamps: TimestampSourceConfig::User,
                traffic_policy: PolicyConfig::Poisson {
                    rate: 1000.0,
                    dispatch: Dispatch::Connection,
                    warmup_ramp: None,
                },
                sampling_policy: SamplingPolicy::Unlimited,
                protocol_config: Some(serde_json::json!({
                    "keys": {"strategy": "zipfian", "n": 1000000, "theta": 0.99, "value_size": 64}
                })),
            },
            TrafficGroupConfig {
                name: "throughput".to_string(),
                protocol: "redis".to_string(),
                target: "127.0.0.1:6380".to_string(),
                transport: "tcp".to_string(),
                threads: vec![2, 3, 4],
                connections_per_thread: 20,
                max_pending_per_connection: 32,
                max_requests_per_connection: None,
                request_timeout: None,
                on_error: OnError::Count,
                timestamps: TimestampSourceConfig::User,
                traffic_policy: PolicyConfig::ClosedLoop,
                sampling_policy: SamplingPolicy::Limited { max_samples: 10_000, rate: 0.01 },
                protocol_config: Some(serde_json::json!({
                    "keys": {"strategy": "random", "max": 10000000, "value_size": 128}
                })),
            },
        ];

        let assignment = ThreadGroupAssignment::from_configs(&configs);

        // Thread 0 should have group 0
        let thread0_groups = assignment.get_groups_for_thread(0).unwrap();
        assert_eq!(thread0_groups.len(), 1);
        assert_eq!(thread0_groups[0].0, 0); // group_id

        // Thread 2 should have group 1
        let thread2_groups = assignment.get_groups_for_thread(2).unwrap();
        assert_eq!(thread2_groups.len(), 1);
        assert_eq!(thread2_groups[0].0, 1); // group_id

        assert_eq!(assignment.max_thread_id(), Some(4));
        assert_eq!(assignment.thread_ids(), vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn test_validation_success() {
        let configs = vec![
            TrafficGroupConfig {
                name: "g1".to_string(),
                protocol: "redis".to_string(),
                target: "127.0.0.1:6379".to_string(),
                transport: "tcp".to_string(),
                threads: vec![0, 1],
                connections_per_thread: 5,
                max_pending_per_connection: 1,
                max_requests_per_connection: None,
                request_timeout: None,
                on_error: OnError::Count,
                timestamps: TimestampSourceConfig::User,
                traffic_policy: PolicyConfig::ClosedLoop,
                sampling_policy: SamplingPolicy::default(),
                protocol_config: None,
            },
            TrafficGroupConfig {
                name: "g2".to_string(),
                protocol: "redis".to_string(),
                target: "127.0.0.1:6380".to_string(),
                transport: "tcp".to_string(),
                threads: vec![2],
                connections_per_thread: 10,
                max_pending_per_connection: 1,
                max_requests_per_connection: None,
                request_timeout: None,
                on_error: OnError::Count,
                timestamps: TimestampSourceConfig::User,
                traffic_policy: PolicyConfig::ClosedLoop,
                sampling_policy: SamplingPolicy::default(),
                protocol_config: None,
            },
        ];

        let assignment = ThreadGroupAssignment::from_configs(&configs);
        assert!(assignment.validate().is_ok());
    }

    #[test]
    fn test_validation_allows_non_contiguous_threads() {
        // Non-contiguous thread IDs are now allowed for CPU pinning to specific cores
        let configs = vec![
            TrafficGroupConfig {
                name: "g1".to_string(),
                protocol: "redis".to_string(),
                target: "127.0.0.1:6379".to_string(),
                transport: "tcp".to_string(),
                threads: vec![2, 3], // Pin to cores 2, 3
                connections_per_thread: 5,
                max_pending_per_connection: 1,
                max_requests_per_connection: None,
                request_timeout: None,
                on_error: OnError::Count,
                timestamps: TimestampSourceConfig::User,
                traffic_policy: PolicyConfig::ClosedLoop,
                sampling_policy: SamplingPolicy::default(),
                protocol_config: None,
            },
            TrafficGroupConfig {
                name: "g2".to_string(),
                protocol: "redis".to_string(),
                target: "127.0.0.1:6380".to_string(),
                transport: "tcp".to_string(),
                threads: vec![5], // Pin to core 5
                connections_per_thread: 10,
                max_pending_per_connection: 1,
                max_requests_per_connection: None,
                request_timeout: None,
                on_error: OnError::Count,
                timestamps: TimestampSourceConfig::User,
                traffic_policy: PolicyConfig::ClosedLoop,
                sampling_policy: SamplingPolicy::default(),
                protocol_config: None,
            },
        ];

        let assignment = ThreadGroupAssignment::from_configs(&configs);
        // Should succeed - non-contiguous IDs allowed
        assert!(assignment.validate().is_ok());
        assert_eq!(assignment.thread_ids(), vec![2, 3, 5]);
    }

    fn group(
        name: &str,
        threads: Vec<usize>,
        connections: usize,
        policy: PolicyConfig,
    ) -> TrafficGroupConfig {
        TrafficGroupConfig {
            name: name.to_string(),
            protocol: "xylem-echo".to_string(),
            target: "127.0.0.1:9999".to_string(),
            transport: "tcp".to_string(),
            threads,
            connections_per_thread: connections,
            max_pending_per_connection: 1,
            max_requests_per_connection: None,
            request_timeout: None,
            on_error: OnError::Count,
            timestamps: TimestampSourceConfig::User,
            traffic_policy: policy,
            sampling_policy: SamplingPolicy::default(),
            protocol_config: None,
        }
    }

    /// A policy's first `sends` intended times when it is anchored at `start`
    /// and each request goes out on time
    fn intended_times(
        policy: &mut dyn crate::scheduler::Policy,
        start: u64,
        sends: usize,
    ) -> Vec<u64> {
        policy.anchor(start);
        policy.next_send_time(start - 1_000_000);
        (0..sends)
            .map(|_| {
                let intended = policy.intended_send_time().unwrap();
                policy.on_request_sent(intended);
                intended
            })
            .collect()
    }

    /// Every connection's first `sends` intended times, per group, built per
    /// thread entry the way the CLI builds them and anchored at `start`
    fn group_schedules(
        configs: &[TrafficGroupConfig],
        seed: Option<u64>,
        start: u64,
        sends: usize,
    ) -> HashMap<usize, Vec<Vec<u64>>> {
        let assignment = ThreadGroupAssignment::from_configs(configs);
        let mut schedules: HashMap<usize, Vec<Vec<u64>>> = HashMap::new();
        for thread_id in assignment.thread_ids() {
            for (group_id, entry) in assignment.get_groups_for_thread(thread_id).unwrap() {
                let mut scheduler =
                    configs[*group_id].traffic_policy.create_scheduler(entry, seed).unwrap();
                // A pool numbers each group's connections from zero
                for index in 0..entry.connections_per_thread {
                    let times = intended_times(&mut *scheduler.assign_policy(index), start, sends);
                    schedules.entry(*group_id).or_default().push(times);
                }
            }
        }
        schedules
    }

    #[test]
    fn fixed_rate_connections_of_every_thread_and_group_merge_into_even_streams() {
        let start = 1_000_000_000;
        // Thread 1 carries both groups, and group 1 lists it twice
        let configs = vec![
            group(
                "a",
                vec![0, 1, 2],
                3,
                PolicyConfig::FixedRate {
                    rate: 90_000.0,
                    dispatch: Dispatch::Connection,
                },
            ),
            group(
                "b",
                vec![1, 3, 1],
                2,
                PolicyConfig::FixedRate {
                    rate: 12_345.5,
                    dispatch: Dispatch::Connection,
                },
            ),
        ];
        let assignment = ThreadGroupAssignment::from_configs(&configs);
        let firsts: Vec<_> = assignment
            .get_groups_for_thread(1)
            .unwrap()
            .iter()
            .map(|(g, e)| (*g, e.first_connection))
            .collect();
        assert_eq!(firsts, vec![(0, 3), (1, 0), (1, 4)]);

        // Group a: 9 connections, 111,112 sends each, about 1e6 in all
        let schedules = group_schedules(&configs, None, start, 111_112);
        for (group_id, (numerator, denominator)) in [(0, (90_000u128, 1u128)), (1, (24_691, 2))] {
            let mut merged: Vec<u64> = schedules[&group_id].iter().flatten().copied().collect();
            merged.sort_unstable();
            let expected: Vec<u64> = (0..merged.len() as u128)
                .map(|j| start + (j * 1_000_000_000 * denominator / numerator) as u64)
                .collect();
            assert!(
                merged == expected,
                "group {group_id}: first difference at send {:?}",
                merged.iter().zip(&expected).position(|(a, b)| a != b)
            );
        }
        // The last of group a's 1,000,008 sends is exactly where the rate puts it
        assert_eq!(schedules[&0].iter().flatten().max(), Some(&(start + 11_111_188_888)));
    }

    #[test]
    fn seeded_poisson_groups_repeat_and_every_connection_has_its_own_stream() {
        let start = 1_000_000_000;
        let configs = vec![
            group(
                "a",
                vec![0, 1],
                2,
                PolicyConfig::Poisson {
                    rate: 4_000.0,
                    dispatch: Dispatch::Connection,
                    warmup_ramp: None,
                },
            ),
            group(
                "b",
                vec![1],
                2,
                PolicyConfig::Poisson {
                    rate: 4_000.0,
                    dispatch: Dispatch::Connection,
                    warmup_ramp: None,
                },
            ),
        ];
        let schedules = group_schedules(&configs, Some(7), start, 100);
        assert_eq!(schedules, group_schedules(&configs, Some(7), start, 100));
        assert_ne!(schedules, group_schedules(&configs, Some(8), start, 100));
        let mut streams: Vec<_> = schedules.values().flatten().collect();
        assert_eq!(streams.len(), 6);
        streams.sort();
        streams.dedup();
        assert_eq!(streams.len(), 6, "no two connections share a stream");
        // Without a seed, every run differs
        assert_ne!(
            group_schedules(&configs, None, start, 100),
            group_schedules(&configs, None, start, 100)
        );
    }

    #[test]
    fn every_policy_variant_rejects_unknown_keys() {
        for policy in [
            serde_json::json!({ "type": "closed-loop" }),
            serde_json::json!({ "type": "fixed-rate", "rate": 1.0 }),
            serde_json::json!({ "type": "poisson", "rate": 1.0 }),
            serde_json::json!({ "type": "adaptive", "initial_rate": 1.0, "target_latency_us": 10 }),
            serde_json::json!({
                "type": "sinusoidal", "base_rate": 1.0, "amplitude": 1.0, "period": "1s"
            }),
            serde_json::json!({
                "type": "ramp", "start_rate": 1.0, "end_rate": 2.0, "duration": "1s"
            }),
            serde_json::json!({
                "type": "spike", "normal_rate": 1.0, "spike_rate": 2.0,
                "spike_start": "1s", "spike_duration": "1s"
            }),
            serde_json::json!({
                "type": "sawtooth", "min_rate": 1.0, "max_rate": 2.0, "period": "1s"
            }),
        ] {
            serde_json::from_value::<PolicyConfig>(policy.clone()).unwrap();
            let mut with_unknown = policy.clone();
            with_unknown["bogus"] = 1.into();
            let error = serde_json::from_value::<PolicyConfig>(with_unknown).unwrap_err();
            assert!(error.to_string().contains("unknown field `bogus`"), "{policy}: {error}");
        }
    }

    /// A sinusoidal policy's `period` read from `text`, and as it writes it back
    fn read_period(text: &str) -> serde_json::Result<(Duration, String)> {
        let policy: PolicyConfig = serde_json::from_value(serde_json::json!({
            "type": "sinusoidal", "base_rate": 1.0, "amplitude": 1.0, "period": text
        }))?;
        let written = serde_json::to_value(&policy)?["period"].as_str().unwrap().to_string();
        let PolicyConfig::Sinusoidal { period, .. } = policy else {
            panic!("{policy:?}")
        };
        Ok((period, written))
    }

    #[test]
    fn durations_take_every_unit_name() {
        const DAY: u64 = 86_400;
        let units: [(&[&str], Duration, &str); 10] = [
            (&["nanos", "nsec", "ns"], Duration::from_nanos(2), "2ns"),
            (&["usec", "us", "µs"], Duration::from_micros(2), "2us"),
            (&["millis", "msec", "ms"], Duration::from_millis(2), "2ms"),
            (&["seconds", "second", "secs", "sec", "s"], Duration::from_secs(2), "2s"),
            (&["minutes", "minute", "mins", "min", "m"], Duration::from_secs(120), "2m"),
            (&["hours", "hour", "hrs", "hr", "h"], Duration::from_secs(7_200), "2h"),
            (&["days", "day", "d"], Duration::from_secs(2 * DAY), "2days"),
            (&["weeks", "week", "wks", "wk", "w"], Duration::from_secs(14 * DAY), "14days"),
            // 30.44 and 365.25 days
            (&["months", "month", "M"], Duration::from_secs(2 * 2_630_016), "2months"),
            (
                &["years", "year", "yrs", "yr", "y"],
                Duration::from_secs(2 * 31_557_600),
                "2years",
            ),
        ];
        for (names, value, written) in units {
            for name in names {
                for text in [format!("2{name}"), format!("2 {name}")] {
                    assert_eq!(read_period(&text).unwrap(), (value, written.into()), "{text}");
                }
            }
        }
    }

    #[test]
    fn durations_are_read_and_written_back_with_the_same_value() {
        for (text, value, written) in [
            ("0", Duration::ZERO, "0s"),
            ("0s", Duration::ZERO, "0s"),
            ("1ns", Duration::from_nanos(1), "1ns"),
            ("30s", Duration::from_secs(30), "30s"),
            ("90s", Duration::from_secs(90), "1m 30s"),
            ("1m 30s", Duration::from_secs(90), "1m 30s"),
            ("1h30m", Duration::from_secs(5_400), "1h 30m"),
            ("1hour 12min 5s", Duration::from_secs(4_325), "1h 12m 5s"),
            ("5s 1h 5s", Duration::from_secs(3_610), "1h 10s"),
            ("1day", Duration::from_secs(86_400), "1day"),
            ("1.5s", Duration::from_millis(1_500), "1s 500ms"),
            ("0.5d", Duration::from_secs(43_200), "12h"),
            (" 10 ms ", Duration::from_millis(10), "10ms"),
            ("1 000ms", Duration::from_secs(1), "1s"),
            ("1s 2ms 3us 4ns", Duration::new(1, 2_003_004), "1s 2ms 3us 4ns"),
            (
                "18446744073709551615s 999999999ns",
                Duration::MAX,
                "584542046090years 7months 15days 17h 5m 3s 999ms 999us 999ns",
            ),
        ] {
            assert_eq!(read_period(text).unwrap(), (value, written.into()), "{text}");
            assert_eq!(read_period(written).unwrap(), (value, written.into()), "{written}");
        }
    }

    #[test]
    fn malformed_durations_are_refused_with_the_text_and_a_reason() {
        for (text, reason) in [
            ("", "it is empty"),
            (" ", "it is empty"),
            ("30", "expected a unit such as s or ms at the end"),
            ("1h 5", "expected a unit such as s or ms at the end"),
            ("s", "expected a digit, found 's'"),
            ("-1s", "expected a digit, found '-'"),
            (".5s", "expected a digit, found '.'"),
            ("PT1H", "expected a digit, found 'P'"),
            ("1.s", "expected a digit, found 's'"),
            ("1,5s", "expected a unit such as s or ms, found ','"),
            ("1:30:00", "expected a unit such as s or ms, found ':'"),
            ("30x", "unknown unit \"x\""),
            ("30S", "unknown unit \"S\""),
            ("5milliseconds", "unknown unit \"milliseconds\""),
            ("1.5ns", "the fraction is too fine for ns"),
            ("0.0001h", "the fraction is too fine for h"),
            ("18446744073709551616s", "a number is too large"),
            ("18446744073709551615s 1000000000ns", "the sum is too large"),
        ] {
            let error = read_period(text).unwrap_err().to_string();
            let expected = format!("invalid value: string {text:?}, expected a duration ({reason}");
            assert!(error.starts_with(&expected), "{text:?}: {error}");
        }
    }

    #[test]
    fn optional_durations_may_be_missing_or_null() {
        let policy = serde_json::json!({
            "type": "sinusoidal", "base_rate": 1.0, "amplitude": 1.0, "period": "1m"
        });
        let read = |phase_shift: Option<serde_json::Value>| {
            let mut policy = policy.clone();
            if let Some(value) = phase_shift {
                policy["phase_shift"] = value;
            }
            let policy: PolicyConfig = serde_json::from_value(policy).unwrap();
            let written = serde_json::to_value(&policy).unwrap()["phase_shift"].clone();
            let PolicyConfig::Sinusoidal { phase_shift, .. } = policy else {
                panic!("{policy:?}")
            };
            (phase_shift, written)
        };
        assert_eq!(read(None), (None, serde_json::Value::Null));
        assert_eq!(read(Some(serde_json::Value::Null)), (None, serde_json::Value::Null));
        assert_eq!(read(Some("15 sec".into())), (Some(Duration::from_secs(15)), "15s".into()));
    }

    #[test]
    fn every_rate_policy_takes_a_dispatch_mode_and_closed_loop_none() {
        for policy in [
            serde_json::json!({ "type": "fixed-rate", "rate": 1.0 }),
            serde_json::json!({ "type": "poisson", "rate": 1.0 }),
            serde_json::json!({ "type": "adaptive", "initial_rate": 1.0, "target_latency_us": 10 }),
            serde_json::json!({
                "type": "sinusoidal", "base_rate": 1.0, "amplitude": 1.0, "period": "1s"
            }),
            serde_json::json!({
                "type": "ramp", "start_rate": 1.0, "end_rate": 2.0, "duration": "1s"
            }),
            serde_json::json!({
                "type": "spike", "normal_rate": 1.0, "spike_rate": 2.0,
                "spike_start": "1s", "spike_duration": "1s"
            }),
            serde_json::json!({
                "type": "sawtooth", "min_rate": 1.0, "max_rate": 2.0, "period": "1s"
            }),
        ] {
            // The default is per-connection dispatch, and it is not written out
            let config: PolicyConfig = serde_json::from_value(policy.clone()).unwrap();
            assert_eq!(config.dispatch(), Dispatch::Connection);
            assert_eq!(serde_json::to_value(&config).unwrap().get("dispatch"), None);
            let mut group = policy.clone();
            group["dispatch"] = "group".into();
            let config: PolicyConfig = serde_json::from_value(group.clone()).unwrap();
            assert_eq!(config.dispatch(), Dispatch::Group, "{policy}");
            assert_eq!(serde_json::to_value(&config).unwrap()["dispatch"], "group");
            group["dispatch"] = "thread".into();
            assert!(serde_json::from_value::<PolicyConfig>(group).is_err());
        }
        let closed = serde_json::json!({ "type": "closed-loop", "dispatch": "group" });
        let error = serde_json::from_value::<PolicyConfig>(closed).unwrap_err();
        assert!(error.to_string().contains("unknown field `dispatch`"), "{error}");
    }

    /// Every thread entry's group-dispatch arrival process, built the way the
    /// CLI builds them, with its first `sends` intended times anchored at `start`
    fn dispatch_schedules(
        config: &TrafficGroupConfig,
        seed: Option<u64>,
        start: u64,
        sends: usize,
    ) -> Vec<Vec<u64>> {
        let configs = [config.clone()];
        let assignment = ThreadGroupAssignment::from_configs(&configs);
        let mut schedules = Vec::new();
        for thread_id in assignment.thread_ids() {
            for (_, entry) in assignment.get_groups_for_thread(thread_id).unwrap() {
                let mut scheduler = config.traffic_policy.create_scheduler(entry, seed).unwrap();
                assert_eq!(scheduler.assign_policy(0).name(), "ClosedLoop");
                let mut policy = scheduler.dispatch_policy().expect("group dispatch");
                schedules.push(intended_times(&mut *policy, start, sends));
            }
        }
        schedules
    }

    #[test]
    fn group_dispatch_runs_one_arrival_process_per_thread_sharing_the_rate() {
        let start = 1_000_000_000;
        let fixed = PolicyConfig::FixedRate { rate: 4_000.0, dispatch: Dispatch::Group };
        // Each thread's arrivals take every other slot of the 4000 req/s
        // stream, however many connections the thread has
        let schedules = dispatch_schedules(&group("a", vec![0, 1], 8, fixed), None, start, 3);
        assert_eq!(
            schedules,
            [
                [start, start + 500_000, start + 1_000_000],
                [start + 250_000, start + 750_000, start + 1_250_000]
            ]
        );

        let poisson = group(
            "a",
            vec![0, 1],
            8,
            PolicyConfig::Poisson {
                rate: 4_000.0,
                dispatch: Dispatch::Group,
                warmup_ramp: None,
            },
        );
        let schedules = dispatch_schedules(&poisson, Some(7), start, 20_000);
        assert_eq!(schedules, dispatch_schedules(&poisson, Some(7), start, 20_000));
        assert_ne!(schedules[0], schedules[1], "every thread has its own stream");
        for times in &schedules {
            // 2000 req/s per thread: 20,000 arrivals take about 10 s
            let span = (times[times.len() - 1] - start) as f64 / 1e9;
            assert!((9.7..10.3).contains(&span), "{span} s");
        }
    }

    #[test]
    fn a_warmup_ramp_leaves_the_arrivals_after_it_alone_in_both_dispatch_modes() {
        let start = 1_000_000_000;
        let policy = |dispatch: &str, ramp: Option<serde_json::Value>| -> PolicyConfig {
            let mut policy =
                serde_json::json!({ "type": "poisson", "rate": 4_000.0, "dispatch": dispatch });
            if let Some(ramp) = ramp {
                policy["warmup_ramp"] = ramp;
            }
            serde_json::from_value(policy).unwrap()
        };
        // Every process of the group: one per connection, or one per thread
        let processes = |policy: PolicyConfig, seed: Option<u64>| {
            let config = group("a", vec![0, 1], 4, policy);
            match config.traffic_policy.dispatch() {
                Dispatch::Connection => {
                    group_schedules(&[config], seed, start, 6_000).remove(&0).unwrap()
                }
                Dispatch::Group => dispatch_schedules(&config, seed, start, 24_000),
            }
        };
        let ramp = |start_rate: f64| {
            Some(serde_json::json!({ "start_rate": start_rate, "duration": "2s" }))
        };
        // Times up to 8 s after the start, which every process reaches
        let (ramp_end, end) = (start + 2_000_000_000, start + 8_000_000_000);
        let between = |times: &[u64], from: u64, to: u64| -> Vec<u64> {
            assert!(*times.last().unwrap() > end);
            times.iter().copied().filter(|ns| (from..to).contains(ns)).collect()
        };
        for (dispatch, count) in [("connection", 8), ("group", 2)] {
            for seed in [1, 7, 42] {
                let plain = processes(policy(dispatch, None), Some(seed));
                let ramped = processes(policy(dispatch, ramp(200.0)), Some(seed));
                assert_eq!((plain.len(), ramped.len()), (count, count));
                let (mut plain_ramping, mut ramping) = (0, 0);
                for (plain, ramped) in plain.iter().zip(&ramped) {
                    assert_eq!(between(ramped, ramp_end, end), between(plain, ramp_end, end));
                    plain_ramping += between(plain, start, ramp_end).len();
                    ramping += between(ramped, start, ramp_end).len();
                }
                // 8000 arrivals become (200 + 4000) / 2 * 2 s = 4200, give or
                // take five standard deviations
                assert!(plain_ramping.abs_diff(8_000) < 450, "{dispatch}: {plain_ramping}");
                assert!(ramping.abs_diff(4_200) < 330, "{dispatch}: {ramping}");
                // Each process draws its arrivals from its own seed, and what the
                // ramp drops from another one derived from it
                for (index, ramped) in ramped.iter().enumerate() {
                    let seed = match dispatch {
                        "group" => crate::seed::poisson_dispatch_seed(seed, 0, index),
                        _ => crate::seed::poisson_seed(seed, 0, index),
                    };
                    let mut policy = PoissonPolicy::with_seed(4_000.0 / count as f64, Some(seed))
                        .unwrap()
                        .with_warmup_ramp(
                            200.0 / count as f64,
                            Duration::from_secs(2),
                            Some(crate::seed::poisson_ramp_seed(seed)),
                        )
                        .unwrap();
                    assert_ne!(crate::seed::poisson_ramp_seed(seed), seed);
                    assert_eq!(&intended_times(&mut policy, start, ramped.len()), ramped);
                }
                // A ramp from the full rate changes nothing
                assert_eq!(processes(policy(dispatch, ramp(4_000.0)), Some(seed)), plain);
            }
            let unseeded = || processes(policy(dispatch, ramp(200.0)), None);
            assert_ne!(unseeded(), unseeded());
        }
    }

    #[test]
    fn traffic_groups_reject_unknown_keys() {
        let group = serde_json::json!({
            "name": "main", "protocol": "redis", "target": "127.0.0.1:6379", "threads": [0],
            "connections_per_thread": 1, "traffic_policy": { "type": "closed-loop" }
        });
        serde_json::from_value::<TrafficGroupConfig>(group.clone()).unwrap();
        let mut with_unknown = group;
        with_unknown["sampling_rate"] = 0.5.into();
        let error = serde_json::from_value::<TrafficGroupConfig>(with_unknown).unwrap_err();
        assert!(error.to_string().contains("unknown field `sampling_rate`"), "{error}");
    }

    #[test]
    fn expected_rate_and_samples_per_thread_cover_all_policies() {
        let dur = Duration::from_secs(10);

        // Closed-loop has no configured rate.
        let closed = PolicyConfig::ClosedLoop;
        assert_eq!(closed.expected_rate(dur), None);
        assert_eq!(closed.expected_samples_per_thread(dur, 4), None);

        // FixedRate and Poisson use their configured rate.
        let fixed = PolicyConfig::FixedRate {
            rate: 80_000.0,
            dispatch: Dispatch::Connection,
        };
        assert_eq!(fixed.expected_rate(dur), Some(80_000.0));
        // (80_000 / 4) * 10 * 1.25 + 4096 = 250_000 + 4096
        assert_eq!(fixed.expected_samples_per_thread(dur, 4), Some(254_096));
        assert_eq!(fixed.expected_samples_per_thread(Duration::ZERO, 4), None);

        let poisson = PolicyConfig::Poisson {
            rate: 40_000.0,
            dispatch: Dispatch::Group,
            warmup_ramp: None,
        };
        assert_eq!(poisson.expected_rate(dur), Some(40_000.0));
        // (40_000 / 2) * 10 * 1.25 + 4096 = 250_000 + 4096
        assert_eq!(poisson.expected_samples_per_thread(dur, 2), Some(254_096));
        // threads == 0 clamps to 1
        assert_eq!(poisson.expected_samples_per_thread(dur, 0), Some(504_096));

        // Adaptive takes max(initial_rate, max_rate).
        let adaptive = PolicyConfig::Adaptive {
            initial_rate: 10_000.0,
            target_latency_us: 500,
            min_rate: 1_000.0,
            max_rate: 50_000.0,
            dispatch: Dispatch::Connection,
        };
        assert_eq!(adaptive.expected_rate(dur), Some(50_000.0));
        assert_eq!(adaptive.expected_samples_per_thread(dur, 5), Some(129_096));

        // Sinusoidal takes base_rate + |amplitude|.
        let sinusoidal = PolicyConfig::Sinusoidal {
            base_rate: 20_000.0,
            amplitude: -5_000.0,
            period: Duration::from_secs(5),
            phase_shift: None,
            dispatch: Dispatch::Connection,
        };
        assert_eq!(sinusoidal.expected_rate(dur), Some(25_000.0));
        assert_eq!(sinusoidal.expected_samples_per_thread(dur, 1), Some(316_596));

        // Ramp takes max(start_rate, end_rate).
        let ramp = PolicyConfig::Ramp {
            start_rate: 30_000.0,
            end_rate: 10_000.0,
            duration: Duration::from_secs(10),
            dispatch: Dispatch::Connection,
        };
        assert_eq!(ramp.expected_rate(dur), Some(30_000.0));
        assert_eq!(ramp.expected_samples_per_thread(dur, 3), Some(129_096));

        // Spike computes time-weighted average over duration (or max when duration is zero).
        let spike = PolicyConfig::Spike {
            normal_rate: 10_000.0,
            spike_rate: 90_000.0,
            spike_start: Duration::from_secs(3),
            spike_duration: Duration::from_secs(2),
            dispatch: Dispatch::Connection,
        };
        // (10_000 * 8 + 90_000 * 2) / 10 = 26_000
        assert_eq!(spike.expected_rate(dur), Some(26_000.0));
        assert_eq!(spike.expected_rate(Duration::ZERO), Some(90_000.0));
        assert_eq!(spike.expected_samples_per_thread(dur, 2), Some(166_596));

        // Sawtooth takes max(min_rate, max_rate).
        let sawtooth = PolicyConfig::Sawtooth {
            min_rate: 5_000.0,
            max_rate: 15_000.0,
            period: Duration::from_secs(2),
            dispatch: Dispatch::Connection,
        };
        assert_eq!(sawtooth.expected_rate(dur), Some(15_000.0));
        assert_eq!(sawtooth.expected_samples_per_thread(dur, 1), Some(191_596));

        // Non-positive or non-finite rates yield None.
        let zero = PolicyConfig::FixedRate {
            rate: 0.0,
            dispatch: Dispatch::Connection,
        };
        assert_eq!(zero.expected_rate(dur), None);
        assert_eq!(zero.expected_samples_per_thread(dur, 1), None);
    }
}
