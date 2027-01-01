//! Configuration file support for Xylem
//!
//! This module provides TOML-based configuration for reproducible load testing experiments.
//! Configuration files are the primary interface for Xylem, with CLI arguments available
//! for quick overrides.

use crate::thresholds::{Threshold, ValidityConfig};
use anyhow::{anyhow, bail, Context, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use xylem_core::stats::SamplingPolicy;
use xylem_core::traffic_group::{PolicyConfig, TimestampSourceConfig};
use xylem_protocols::{configs::key_width, MemcachedConfig};

mod keys;
pub mod ntcp;
pub mod rdma;
pub use ntcp::{NtcpBackend, NtcpConfig, NtcpEndpoint};
pub use rdma::RdmaConfig;

/// Top-level profile configuration
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProfileConfig {
    pub experiment: ExperimentConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan: Option<ScanConfig>,
    /// Traffic groups configuration
    pub traffic_groups: Vec<xylem_core::traffic_group::TrafficGroupConfig>,
    pub output: OutputConfig,
    /// Optional request dump configuration for recording all requests
    #[serde(default)]
    pub request_dump: Option<xylem_core::request_dump::DumpConfig>,
    /// Statistics collection configuration
    #[serde(default)]
    pub stats: StatsConfig,
    /// User-space TCP settings, required when a group uses transport "ntcp"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ntcp: Option<NtcpConfig>,
    /// Settings of the groups with transport "rdma"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rdma: Option<RdmaConfig>,
    /// Pass/fail limits on the results: a metric, optionally filtered to a
    /// traffic group, and its expressions, as in
    /// `"latency{group=api}" = ["p99 < 250us"]`
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub thresholds: BTreeMap<String, Vec<String>>,
    /// Checks that the run applied its configured load
    #[serde(default)]
    pub validity: ValidityConfig,
    /// Report how the run ended, independently of the verdict
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<OutcomeConfig>,
    /// Typed protocol_config of each traffic group, in group order.
    /// Empty until `validate` succeeds; not part of the profile format.
    #[serde(skip)]
    pub protocol_configs: Vec<ProtocolConfig>,
    /// The parsed `thresholds`, in key order. Empty until `validate`
    /// succeeds; not part of the profile format.
    #[serde(skip)]
    pub threshold_checks: Vec<Threshold>,
}

/// Successive total rates on one set of connections.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScanConfig {
    pub rates: Option<Vec<f64>>,
    pub search_from: Option<f64>,
    /// Estimated peak aggregate rate in requests per second for the search
    pub peak_hint: Option<f64>,
    /// Check for carryover between loads during the search
    #[serde(default)]
    pub check_carryover: bool,
    #[serde(default, with = "xylem_core::duration::option")]
    #[schemars(with = "Option<String>")]
    pub max_duration: Option<Duration>,
    pub accuracy: Option<f64>,
    /// Apply the latency accuracy target to each operation. Requires scan.accuracy
    /// and a protocol that tags operations.
    #[serde(default)]
    pub latency_per_operation: bool,
}

/// Run outcome limits, all fractions from 0 to 1. Requires records, 10 to 10,000 buckets and validity checks.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OutcomeConfig {
    /// Largest growth in open requests per second as a share of the offered rate
    pub max_backlog_growth: f64,
    /// Least share of the window a thread must spend in empty polls. When omitted, 0.05
    /// where measured. A value above 0 makes a run without the measurement invalid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_idle_ratio: Option<f64>,
    /// Largest share of the window a thread may spend waiting for a CPU
    #[serde(default = "per_mille::<10>")]
    pub max_cpu_wait_ratio: f64,
    /// Largest share of the window the smallest bucket median may span
    #[serde(default = "per_mille::<20>")]
    pub max_request_window_ratio: f64,
    /// Least share of offered requests the group must complete inside the window
    #[serde(default = "per_mille::<970>")]
    pub min_throughput_ratio: f64,
    /// Largest allowed share of client late sends in a group (default 0.005).
    /// Computed as `(unblocked_late_sends - pdu_wait_upper_estimate) / sent`.
    #[serde(default = "per_mille::<5>")]
    pub max_unblocked_late_ratio: f64,
}

fn per_mille<const N: u16>() -> f64 {
    f64::from(N) / 1000.0
}

/// Experiment metadata
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExperimentConfig {
    /// Experiment name
    pub name: String,
    /// Optional description
    #[serde(default)]
    pub description: Option<String>,
    /// Random seed for reproducibility. Without it, the run draws one and
    /// reports it like a configured one.
    #[serde(default)]
    pub seed: Option<u64>,
    /// Experiment duration. Optional when every traffic group is a `"stream"`
    /// group with a finite `bytes` limit; when both `duration` and `bytes` are
    /// set, whichever is reached first ends the measurement window.
    #[serde(
        default,
        with = "xylem_core::duration::option",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<String>")]
    pub duration: Option<Duration>,
    /// Optional time-based warm-up before the measurement window begins
    /// (default 0s). Traffic sent/received during warm-up is excluded from
    /// statistics; byte streams remain continuous across the boundary.
    #[serde(with = "xylem_core::duration", default)]
    #[schemars(with = "String")]
    pub warmup: Duration,
    /// Optional quiescent hold after the last response is drained, before
    /// closing connections (default 0s). Keeps connections open while polling
    /// the transport without sending new requests.
    #[serde(with = "xylem_core::duration", default)]
    #[schemars(with = "String")]
    pub idle_hold: Duration,
    /// Longest wait for pending responses after the measurement window
    /// (default 1s). Requests still pending then count as timed out.
    #[serde(with = "xylem_core::duration", default = "default_drain_timeout")]
    #[schemars(with = "String")]
    pub drain_timeout: Duration,
    /// Longest time a connection may take to set up (default 10s), counted
    /// from the start of its connect: a connection whose protocol setup
    /// (such as Redis AUTH or the HTTP/2 preface) has not finished by then
    /// fails the run. Also the longest a thread may receive nothing while
    /// it preloads (such as an insert phase)
    #[serde(with = "xylem_core::duration", default = "default_setup_timeout")]
    #[schemars(with = "String")]
    pub setup_timeout: Duration,
    /// With kernel or hardware timestamps, how long the latency sample of a
    /// response that arrived before its request's TX timestamp waits for
    /// the stamp, counted from the receive (default 10ms). The request
    /// completes at once; a sample whose stamp has not arrived by then is
    /// measured in cycles and counts in `kernel_split_missing.tx`
    #[serde(with = "xylem_core::duration", default = "default_tx_timestamp_timeout")]
    #[schemars(with = "String")]
    pub tx_timestamp_timeout: Duration,
    /// Busy-poll: for this many microseconds after each send and each poll
    /// that finds a ready connection, every worker thread polls without
    /// waiting, then waits in its poll as without it. Unset (the default)
    /// turns it off. While spinning, a thread keeps its core at 100%.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub busy_poll_us: Option<u64>,
    /// Bind each worker thread's memory to the NUMA node of the CPU it is
    /// pinned to (default true), from the thread's first allocation, before
    /// it builds its connections, buffers and statistics. Memory then stays
    /// on the thread's node, and the kernel's NUMA balancing no longer
    /// pauses the thread to scan it. The binding replaces any policy the
    /// process started with, such as numactl's. Ignored when the threads
    /// are not pinned and on a host with a single NUMA node. If the kernel
    /// refuses the binding (a container or seccomp may), the run fails; set
    /// false to run without it.
    #[serde(default = "default_numa_membind")]
    pub numa_membind: bool,
}

impl ExperimentConfig {
    /// The busy-poll budget of every worker thread; see
    /// [`xylem_core::threading::Worker::set_busy_poll`]
    pub fn busy_poll(&self) -> Option<Duration> {
        self.busy_poll_us.map(Duration::from_micros)
    }
}

fn default_drain_timeout() -> Duration {
    xylem_core::threading::DEFAULT_DRAIN_TIMEOUT
}

fn default_setup_timeout() -> Duration {
    xylem_core::threading::DEFAULT_SETUP_TIMEOUT
}

fn default_tx_timestamp_timeout() -> Duration {
    xylem_core::connection::DEFAULT_TX_TIMESTAMP_TIMEOUT
}

fn default_numa_membind() -> bool {
    true
}

/// Re-export KeysConfig from xylem-protocols for use in config files
pub use xylem_protocols::KeysConfig;

/// Output configuration
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OutputConfig {
    /// Output format: json, html, both, or human
    #[serde(default = "default_output_format")]
    pub format: OutputFormat,
    /// Output file path (for json/html, extensions will be added automatically)
    pub file: PathBuf,
    /// Reserved for real-time updates; must be false (not supported by the CLI).
    #[serde(default)]
    pub real_time: bool,
    /// HTML chart configuration
    #[serde(default)]
    pub html: HtmlOutputConfig,
}

/// Output format options
#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    /// JSON format with per-group breakdown.
    /// Use `[stats] include_records = true` to include per-second per-connection records.
    #[default]
    Json,
    /// HTML report with visualizations
    Html,
    /// Both JSON and HTML
    Both,
    /// Human-readable console output only (no file)
    Human,
}

fn default_output_format() -> OutputFormat {
    OutputFormat::Json
}

/// HTML output configuration
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HtmlOutputConfig {
    /// Chart library; only "chartjs" is currently supported.
    #[serde(default = "default_chart_library")]
    pub library: String,
    /// Theme; only "light" is currently supported.
    #[serde(default = "default_theme")]
    pub theme: String,
}

impl Default for HtmlOutputConfig {
    fn default() -> Self {
        Self {
            library: default_chart_library(),
            theme: default_theme(),
        }
    }
}

fn default_chart_library() -> String {
    "chartjs".to_string()
}

fn default_theme() -> String {
    "light".to_string()
}

/// Statistics collection configuration
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StatsConfig {
    /// Time bucket duration for per-second per-connection records
    #[serde(default = "default_bucket_duration", with = "xylem_core::duration")]
    #[schemars(with = "String")]
    pub bucket_duration: Duration,
    /// Include per-second per-connection records in JSON output
    #[serde(default)]
    pub include_records: bool,
    /// Global latency sampling policy for the aggregated collector.
    /// If unset, the first traffic group's policy is used (current behavior).
    /// Set to "none" to disable global latency recording.
    #[serde(default)]
    pub sampling_policy: Option<xylem_core::stats::SamplingPolicy>,
}

impl Default for StatsConfig {
    fn default() -> Self {
        Self {
            bucket_duration: default_bucket_duration(),
            include_records: false,
            sampling_policy: None,
        }
    }
}

fn default_bucket_duration() -> Duration {
    Duration::from_secs(1)
}

/// Protocols a traffic group can name
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProtocolKind {
    Redis,
    MemcachedBinary,
    MemcachedAscii,
    Http,
    Http2,
    Grpc,
    Masstree,
    Dns,
    NvmeTcp,
    ClickHouse,
    Stream,
    XylemEcho,
}

/// Every accepted traffic group protocol name. The invalid-protocol error lists
/// the names in this order.
const PROTOCOLS: [(&str, ProtocolKind); 12] = [
    ("redis", ProtocolKind::Redis),
    ("memcached-binary", ProtocolKind::MemcachedBinary),
    ("memcached-ascii", ProtocolKind::MemcachedAscii),
    ("http", ProtocolKind::Http),
    ("http2", ProtocolKind::Http2),
    ("grpc", ProtocolKind::Grpc),
    ("masstree", ProtocolKind::Masstree),
    ("dns", ProtocolKind::Dns),
    ("nvme-tcp", ProtocolKind::NvmeTcp),
    ("clickhouse", ProtocolKind::ClickHouse),
    ("stream", ProtocolKind::Stream),
    ("xylem-echo", ProtocolKind::XylemEcho), // Test protocol
];

/// A traffic group's protocol_config parsed as the typed config of its protocol.
/// `ProfileConfig::validate` parses each group once and workers build protocols from it.
#[derive(Debug, Clone)]
pub enum ProtocolConfig {
    Redis(xylem_protocols::RedisConfig),
    MemcachedBinary(xylem_protocols::MemcachedConfig),
    MemcachedAscii(xylem_protocols::MemcachedConfig),
    Http(xylem_protocols::HttpConfig),
    Http2(xylem_protocols::Http2Config),
    Grpc(xylem_protocols::GrpcConfig),
    Masstree(xylem_protocols::MasstreeConfig),
    Dns(xylem_protocols::DnsConfig),
    NvmeTcp(xylem_protocols::NvmeTcpConfig),
    ClickHouse(xylem_protocols::ClickHouseConfig),
    Stream(xylem_protocols::StreamConfig),
    XylemEcho(xylem_protocols::XylemEchoConfig),
}

impl ProfileConfig {
    /// Load profile from TOML file. Every unknown or removed key is reported
    /// at once; they stop loading before any other check.
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;
        let context = || format!("Failed to parse config file: {}", path.display());

        let value: toml::Value = toml::from_str(&content).with_context(context)?;
        check_keys(&value).with_context(context)?;
        // Parse the text again, not the value, so that errors point at a line
        let config: ProfileConfig = toml::from_str(&content).with_context(context)?;

        // Validate explicitly or use from_file_with_overrides() to validate after overrides.
        Ok(config)
    }

    /// Load profile from TOML file with --set style overrides
    pub fn from_file_with_overrides<P: AsRef<Path>>(path: P, overrides: &[String]) -> Result<Self> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;

        // Parse TOML to Value for manipulation
        let mut value: toml::Value = toml::from_str(&content)
            .with_context(|| format!("Failed to parse config file: {}", path.display()))?;

        // Apply each override
        for override_str in overrides {
            let (key, val) = parse_key_value(override_str)
                .with_context(|| format!("Invalid override format: {}", override_str))?;

            set_toml_path(&mut value, &key, &val)
                .with_context(|| format!("Invalid --set {}", override_str))?;
        }
        check_keys(&value).with_context(|| {
            format!("Failed to parse config file: {} (with --set overrides)", path.display())
        })?;

        // Deserialize modified TOML to ProfileConfig
        let mut config: ProfileConfig = value
            .try_into()
            .with_context(|| "Failed to deserialize modified configuration")?;

        // Validate the final configuration
        config.validate()?;
        Ok(config)
    }

    /// Validate configuration and parse each group's protocol_config into `protocol_configs`
    ///
    /// Every independent problem is reported at once, one per line. Checks
    /// that a problem makes meaningless are skipped: an invalid transport
    /// skips the group's timestamps and mixed-transport and mixed-timestamps
    /// checks, an unknown protocol skips
    /// the group's UDP and protocol_config checks, unknown keys in a
    /// protocol_config skip parsing it, a protocol_config that fails to parse
    /// skips its UDP size check, and the thread assignment is only checked
    /// when nothing else failed, since it can only repeat the group errors.
    /// `ntcp.retained_receive_packets` is held against the threads' connections
    /// when nothing else failed.
    pub fn validate(&mut self) -> Result<()> {
        if let Some(scan) = &self.scan {
            let [group] = self.traffic_groups.as_slice() else {
                bail!("[scan] requires exactly one traffic group");
            };
            if !matches!(
                group.traffic_policy,
                PolicyConfig::FixedRate { .. } | PolicyConfig::Poisson { .. }
            ) || !matches!(group.transport.as_str(), "tcp" | "unix" | "ntcp")
                || group.max_requests_per_connection.is_some()
                || self.outcome.is_none()
                || !self.thresholds.is_empty()
                || !matches!(self.output.format, OutputFormat::Json)
            {
                bail!("[scan] requires fixed-rate or poisson, persistent tcp, unix or ntcp connections, [outcome], JSON output and no [thresholds]");
            }
            let ramp = group.traffic_policy.warmup_ramp();
            if scan.rates.is_some() == scan.search_from.is_some()
                || scan.search_from.is_some() && (scan.accuracy.is_none() || ramp.is_some())
            {
                bail!("[scan] requires either rates or search_from with accuracy and without warmup_ramp");
            }
            if let Some(a) = scan.accuracy {
                if !(0.0 < a && a < 1.0) || group.timestamps.is_kernel() {
                    bail!("[scan] accuracy must be between 0 and 1, with user or nic timestamps");
                }
            } else if scan.latency_per_operation {
                bail!("[scan] latency_per_operation requires accuracy");
            }
            let duration = self.experiment.duration;
            let bucket = self.stats.bucket_duration;
            if scan.search_from.is_some() {
                if duration != Some(Duration::from_secs(60)) || bucket != Duration::from_secs(1) {
                    bail!("[scan] search_from requires experiment.duration = 60s and stats.bucket_duration = 1s");
                }
                if scan.peak_hint.is_some_and(|r| !r.is_finite() || r <= 0.0) {
                    bail!("[scan] peak_hint must be a positive finite rate");
                }
            } else if scan.peak_hint.is_some() || scan.check_carryover {
                bail!("[scan] peak_hint and check_carryover require search_from");
            } else if scan.accuracy.is_some() {
                let block = bucket.as_nanos() * 48;
                if block == 0 || duration.is_none_or(|d| !d.as_nanos().is_multiple_of(block)) {
                    bail!("[scan] accuracy with rates requires a multiple of 48 buckets");
                }
            }
            let valid =
                |&r: &f64| r.is_finite() && r > 0.0 && ramp.is_none_or(|v| v.start_rate <= r);
            let rates = scan.rates.as_deref().unwrap_or(scan.search_from.as_slice());
            if rates.is_empty() || !rates.iter().all(valid) {
                bail!("[scan] rates must list positive finite rates at least as high as warmup_ramp.start_rate");
            }
        }
        let mut errors = Vec::new();
        if self.output.real_time {
            errors.push(anyhow!("output.real_time is not supported by the CLI; use false"));
        }
        if self.output.html.library != "chartjs" {
            errors.push(anyhow!("output.html.library only supports 'chartjs'"));
        }
        if self.output.html.theme != "light" {
            errors.push(anyhow!("output.html.theme only supports 'light'"));
        }

        // Experiment validation
        if self.experiment.name.is_empty() {
            errors.push(anyhow!("Experiment name cannot be empty"));
        }
        if let Some(duration) = self.experiment.duration {
            if duration.is_zero() {
                errors.push(anyhow!("Experiment duration must be > 0"));
            }
        }
        if self.experiment.setup_timeout.is_zero() {
            errors.push(anyhow!("experiment.setup_timeout must be > 0"));
        }
        if self.experiment.tx_timestamp_timeout.is_zero() {
            errors.push(anyhow!("experiment.tx_timestamp_timeout must be > 0"));
        }
        if self.experiment.busy_poll_us == Some(0) {
            errors.push(anyhow!(
                "experiment.busy_poll_us must be > 0; leave it unset to turn busy polling off"
            ));
        }
        if matches!(
            self.stats.sampling_policy.as_ref(),
            Some(SamplingPolicy::TDigest { compression: 0 })
        ) {
            errors.push(anyhow!("stats.sampling_policy.compression must be > 0 for t-digest"));
        }

        if let Some(Err(error)) = self.rdma.as_ref().map(RdmaConfig::validate) {
            errors.push(error);
        }

        let mut valid_transports = vec!["tcp", "udp", "unix"];
        if ntcp::SUPPORTED {
            valid_transports.push(ntcp::TRANSPORT);
        }
        if rdma::SUPPORTED {
            valid_transports.push(rdma::TRANSPORT);
        }

        // Traffic groups validation
        if self.traffic_groups.is_empty() {
            errors.push(anyhow!("At least one traffic group must be defined"));
        }

        // Track transport per thread for validation
        let mut thread_transports: std::collections::HashMap<usize, (&str, usize, &str)> =
            std::collections::HashMap::new();
        // And the timestamp source, which a thread's connection group shares
        let mut thread_timestamps: std::collections::HashMap<
            usize,
            (&TimestampSourceConfig, usize, &str),
        > = std::collections::HashMap::new();

        let mut protocol_configs = Vec::with_capacity(self.traffic_groups.len());

        for (i, group) in self.traffic_groups.iter().enumerate() {
            if matches!(&group.sampling_policy, SamplingPolicy::TDigest { compression: 0 }) {
                errors.push(anyhow!(
                    "Traffic group {} '{}': sampling_policy.compression must be > 0 for t-digest",
                    i,
                    group.name
                ));
            }

            // Validate target address
            if group.target.is_empty() {
                errors.push(anyhow!(
                    "Traffic group {} '{}' must have a target address",
                    i,
                    group.name
                ));
            }

            // Validate transport
            if let Err(error) = ntcp::check_supported(group, i) {
                errors.push(error);
            }
            if let Err(error) = rdma::validate(group, i) {
                errors.push(error);
            }
            let valid_transport = valid_transports.contains(&group.transport.as_str());
            if !valid_transport {
                errors.push(anyhow!(
                    "Invalid transport '{}' for traffic group {} '{}'. Valid options: {}",
                    group.transport,
                    i,
                    group.name,
                    valid_transports.join(", ")
                ));
            }

            // Validate protocol
            let protocol = PROTOCOLS.iter().find(|(name, _)| *name == group.protocol);
            if protocol.is_none() {
                let names: Vec<&str> = PROTOCOLS.iter().map(|(name, _)| *name).collect();
                let mut error = format!(
                    "Invalid protocol '{}' for traffic group {} '{}'. Valid options: {}",
                    group.protocol,
                    i,
                    group.name,
                    names.join(", ")
                );
                if let Some(message) = keys::removed_protocol(&group.protocol) {
                    error = format!("{error}. {message}");
                }
                errors.push(anyhow!(error));
            }

            if valid_transport {
                validate_timestamps(group, i, &mut errors);
            }

            if group.threads.is_empty() {
                errors.push(anyhow!(
                    "Traffic group {} '{}' must have at least one thread",
                    i,
                    group.name
                ));
            }
            if group.connections_per_thread == 0 {
                errors.push(anyhow!(
                    "Traffic group {} '{}' connections_per_thread must be > 0",
                    i,
                    group.name
                ));
            }
            if group.max_pending_per_connection == 0 {
                errors.push(anyhow!(
                    "Traffic group {} '{}' max_pending_per_connection must be > 0",
                    i,
                    group.name
                ));
            }
            if group.max_requests_per_connection == Some(0) {
                errors.push(anyhow!(
                    "Traffic group {} '{}' max_requests_per_connection must be >= 1",
                    i,
                    group.name
                ));
            }
            if valid_transport
                && group.max_requests_per_connection.is_some()
                && !matches!(group.transport.as_str(), "tcp" | "ntcp")
            {
                errors.push(anyhow!(
                    "Traffic group {} '{}' max_requests_per_connection is only supported on the \
                     tcp and ntcp transports",
                    i,
                    group.name
                ));
            }

            // Rate-based policies need a positive rate. Pattern policies accept
            // zero, which pauses sending by design.
            let rates: &[(f64, &str)] = match &group.traffic_policy {
                PolicyConfig::FixedRate { rate, .. } | PolicyConfig::Poisson { rate, .. } => {
                    &[(*rate, "rate")]
                }
                PolicyConfig::Adaptive { initial_rate, min_rate, max_rate, .. } => &[
                    (*initial_rate, "initial_rate"),
                    (*min_rate, "min_rate"),
                    (*max_rate, "max_rate"),
                ],
                PolicyConfig::ClosedLoop
                | PolicyConfig::Sinusoidal { .. }
                | PolicyConfig::Ramp { .. }
                | PolicyConfig::Spike { .. }
                | PolicyConfig::Sawtooth { .. } => &[],
            };
            for &(rate, field) in rates {
                if let Err(error) = validate_positive_rate(rate, field, i, &group.name) {
                    errors.push(error);
                }
            }
            if let PolicyConfig::Poisson { rate, warmup_ramp: Some(ramp), .. } =
                &group.traffic_policy
            {
                if !ramp.start_rate.is_finite() || !(0.0..=*rate).contains(&ramp.start_rate) {
                    errors.push(anyhow!(
                        "Traffic group {} '{}' traffic_policy.warmup_ramp.start_rate must be \
                         from 0 to the policy's rate",
                        i,
                        group.name
                    ));
                }
                // A ramp must never reach into the measurement window
                if ramp.duration.is_zero() || ramp.duration > self.experiment.warmup {
                    errors.push(anyhow!(
                        "Traffic group {} '{}' traffic_policy.warmup_ramp.duration must be > 0 \
                         and at most experiment.warmup ({:?})",
                        i,
                        group.name,
                        self.experiment.warmup
                    ));
                }
            }

            // Validate all groups on the same thread use the same transport
            let threads = if valid_transport {
                &group.threads[..]
            } else {
                &[]
            };
            for &thread_id in threads {
                match thread_transports.get(&thread_id) {
                    Some((existing_transport, existing_group_idx, existing_group_name))
                        if *existing_transport != group.transport.as_str() =>
                    {
                        errors.push(anyhow!(
                            "Thread {} has mixed transports: group {} '{}' uses '{}' but group {} '{}' uses '{}'. \
                             All traffic groups on the same thread must use the same transport.",
                            thread_id,
                            existing_group_idx,
                            existing_group_name,
                            existing_transport,
                            i,
                            group.name,
                            group.transport
                        ));
                    }
                    None => {
                        thread_transports
                            .insert(thread_id, (group.transport.as_str(), i, group.name.as_str()));
                    }
                    _ => {} // Same transport, nothing to do
                }
                match thread_timestamps.get(&thread_id) {
                    Some((existing, existing_group_idx, existing_group_name))
                        if **existing != group.timestamps =>
                    {
                        errors.push(anyhow!(
                            "Thread {} has mixed timestamp sources: group {} '{}' uses {} but \
                             group {} '{}' uses {}. All traffic groups on the same thread share \
                             their sockets' timestamping and must use the same timestamps.",
                            thread_id,
                            existing_group_idx,
                            existing_group_name,
                            existing,
                            i,
                            group.name,
                            group.timestamps
                        ));
                    }
                    None => {
                        thread_timestamps.insert(thread_id, (&group.timestamps, i, &group.name));
                    }
                    _ => {}
                }
            }

            // The remaining checks need the group's protocol
            let Some(&(_, protocol)) = protocol else {
                continue;
            };
            validate_udp(group, protocol, i, &mut errors);
            if protocol == ProtocolKind::Dns
                && group.max_pending_per_connection > xylem_protocols::dns::ID_COUNT
            {
                errors.push(anyhow!(
                    "Traffic group {} '{}' max_pending_per_connection {} exceeds the {} DNS \
                     message IDs of a connection",
                    i,
                    group.name,
                    group.max_pending_per_connection,
                    xylem_protocols::dns::ID_COUNT
                ));
            }
            if protocol == ProtocolKind::Masstree
                && group.max_pending_per_connection > xylem_protocols::masstree::ID_COUNT
            {
                errors.push(anyhow!(
                    "Traffic group {} '{}' max_pending_per_connection {} exceeds the {} Masstree \
                     sequence numbers of a connection",
                    i,
                    group.name,
                    group.max_pending_per_connection,
                    xylem_protocols::masstree::ID_COUNT
                ));
            }
            if protocol == ProtocolKind::NvmeTcp
                && group.max_pending_per_connection > xylem_protocols::nvme_tcp::MAX_QUEUE_DEPTH
            {
                errors.push(anyhow!(
                    "Traffic group {} '{}' max_pending_per_connection {} exceeds the {} \
                     commands an NVMe/TCP I/O queue can have in flight",
                    i,
                    group.name,
                    group.max_pending_per_connection,
                    xylem_protocols::nvme_tcp::MAX_QUEUE_DEPTH
                ));
            }
            if protocol == ProtocolKind::ClickHouse && group.max_pending_per_connection != 1 {
                errors.push(anyhow!(
                    "Traffic group {} '{}' max_pending_per_connection is {}, but the ClickHouse \
                     native protocol runs one query at a time per connection; set it to 1",
                    i,
                    group.name,
                    group.max_pending_per_connection
                ));
            }

            // Key-value protocols (Redis, Memcached) require protocol_config with keys
            // HTTP and XylemEcho have sensible defaults and don't require protocol_config
            let requires_protocol_config = matches!(
                protocol,
                ProtocolKind::Redis | ProtocolKind::MemcachedBinary | ProtocolKind::MemcachedAscii
            );

            if requires_protocol_config && group.protocol_config.is_none() {
                errors.push(anyhow!(
                    "Traffic group {} '{}' has no protocol_config. \
                     For {} protocol, set traffic_groups[{}].protocol_config with keys configuration.",
                    i,
                    group.name,
                    group.protocol,
                    i
                ));
                continue;
            }

            // Reject unknown and removed keys, every one of them, before parsing
            if let Some(pc) = &group.protocol_config {
                let problems = keys::check_protocol_config(protocol, pc, i, &group.name);
                if !problems.is_empty() {
                    errors.extend(problems.into_iter().map(anyhow::Error::msg));
                    continue;
                }
            }

            // Parse protocol_config once as the appropriate typed struct.
            // This validates the structure, provides better error messages,
            // and gives workers the config they build protocols from.
            let protocol_config = match parse_protocol_config(
                protocol,
                group.protocol_config.as_ref(),
                i,
                &group.name,
            ) {
                Ok(protocol_config) => protocol_config,
                Err(error) => {
                    errors.push(error);
                    continue;
                }
            };
            if let ProtocolConfig::Http(http_config) = &protocol_config {
                if !http_config.keep_alive && group.max_requests_per_connection != Some(1) {
                    errors.push(anyhow!(
                        "Traffic group {} '{}' HTTP keep_alive = false requires \
                         max_requests_per_connection = 1",
                        i,
                        group.name
                    ));
                }
            }
            if group.transport == "udp" {
                if let Err(error) = validate_udp_request_size(&protocol_config, i, &group.name) {
                    errors.push(error);
                }
            }
            protocol_configs.push(protocol_config);
        }

        if self.scan.is_some()
            && matches!(protocol_configs.as_slice(), [ProtocolConfig::Stream(s)]
            if s.direction == xylem_protocols::StreamDirection::Recv || s.bytes.is_some())
        {
            bail!("[scan] cannot set the rate of a receiving or byte-limited stream");
        }
        if self.experiment.duration.is_none() {
            let all_byte_limited = !protocol_configs.is_empty()
                && protocol_configs.len() == self.traffic_groups.len()
                && protocol_configs
                    .iter()
                    .all(|pc| matches!(pc, ProtocolConfig::Stream(s) if s.bytes.is_some()));
            if !all_byte_limited {
                errors.push(anyhow!(
                    "experiment.duration is required unless all traffic groups have a finite byte limit"
                ));
            }
        }

        // Validate thread assignment
        if errors.is_empty() {
            let assignment = xylem_core::traffic_group::ThreadGroupAssignment::from_configs(
                &self.traffic_groups,
            );
            if let Err(error) = assignment.validate() {
                errors.push(error.into());
            }
        }

        if let Err(error) = ntcp::validate(self.ntcp.as_ref(), &self.traffic_groups) {
            errors.push(error);
        }

        // Output validation - format is now an enum, so always valid

        self.validity.validate(&mut errors);
        if let Some(o) = &self.outcome {
            for (key, value) in [
                ("max_backlog_growth", o.max_backlog_growth),
                ("min_idle_ratio", o.min_idle_ratio.unwrap_or_default()),
                ("max_cpu_wait_ratio", o.max_cpu_wait_ratio),
                ("max_request_window_ratio", o.max_request_window_ratio),
                ("min_throughput_ratio", o.min_throughput_ratio),
                ("max_unblocked_late_ratio", o.max_unblocked_late_ratio),
            ] {
                if !(0.0..=1.0).contains(&value) {
                    errors.push(anyhow!("outcome.{key} must be between 0 and 1, got {value}"));
                }
            }
            if !self.validity.enabled {
                errors.push(anyhow!("[outcome] requires [validity] enabled = true"));
            }
            if !self.stats.include_records {
                errors.push(anyhow!("[outcome] requires [stats] include_records = true"));
            }
            // The growth compares every pair of buckets
            let bucket = self.stats.bucket_duration;
            if self.experiment.duration.is_none_or(|d| d / 10 < bucket || d / 10_000 > bucket) {
                errors
                    .push(anyhow!("[outcome] requires duration of 10 to 10,000 × bucket_duration"));
            }
        }
        let threshold_checks =
            match crate::thresholds::parse_thresholds(&self.thresholds, &self.traffic_groups) {
                Ok(threshold_checks) => threshold_checks,
                Err(error) => {
                    errors.push(error);
                    Vec::new()
                }
            };

        combine(errors)?;
        self.protocol_configs = protocol_configs;
        self.threshold_checks = threshold_checks;
        // Counts each thread's connections, which takes the parsed
        // protocol_configs
        ntcp::check_retained_receive_packets(self)
    }
}

/// ntcp connection slots of a thread beyond two per connection that
/// reconnects (`max_requests_per_connection`)
///
/// A connection that answered its last request holds its slot until its
/// close handshake is done (in TIME-WAIT it holds none), about a round trip
/// on a lossless path: less than its successor lives, hence the second slot.
/// These are for closes that wait for a retransmission (200 ms or more) or
/// for a descheduled server while their successors come and go. A connect
/// without a free slot fails the run.
pub const RECONNECT_SPARE_SLOTS: usize = 256;

/// Connection slots the stack of an ntcp thread or the context of an RDMA
/// thread needs: one for each connection it opens, including protocol control
/// connections (`Protocol::connection_roles`), and if any reconnect, another
/// for each that does and [`RECONNECT_SPARE_SLOTS`]
pub fn member_max_connections(
    config: &ProfileConfig,
    groups: &[(usize, xylem_core::traffic_group::TrafficGroup)],
) -> Result<usize> {
    let mut total = 0;
    let mut reconnecting = 0;
    for (group_id, g) in groups {
        let group_config = &config.traffic_groups[*group_id];
        let protocol = crate::multi_protocol::MultiProtocol::from_config(
            &config.protocol_configs[*group_id],
            &group_config.target,
            &group_config.transport,
            g.max_pending_per_connection,
            None,
        )?;
        let connections =
            xylem_core::threading::Protocol::connection_roles(&protocol, g.connections_per_thread)
                .len();
        total += connections;
        if group_config.max_requests_per_connection.is_some() {
            reconnecting += connections;
        }
    }
    if reconnecting > 0 {
        total += reconnecting + RECONNECT_SPARE_SLOTS;
    }
    Ok(total)
}

/// Reject the unknown and removed keys of a whole profile, all of them at once
fn check_keys(profile: &toml::Value) -> Result<()> {
    let profile = serde_json::to_value(profile).context("Failed to read the profile's keys")?;
    combine(keys::check_profile(&profile).into_iter().map(anyhow::Error::msg).collect())
}

/// Fail with every error in `errors`: a single error as it is, several as
/// a list with one error per line, and the further lines of an error that
/// has several (such as the invalid thresholds) indented below it
fn combine(mut errors: Vec<anyhow::Error>) -> Result<()> {
    match errors.len() {
        0 => Ok(()),
        1 => Err(errors.remove(0)),
        count => {
            let lines: Vec<String> = errors
                .iter()
                .map(|error| format!("  - {}", format!("{error:#}").replace('\n', "\n    ")))
                .collect();
            bail!("The profile has {} errors:\n{}", count, lines.join("\n"))
        }
    }
}

/// Protocols that work over transport "udp": each frames its requests and
/// responses as datagrams and matches responses by a request ID
const UDP_PROTOCOLS: [ProtocolKind; 4] = [
    ProtocolKind::MemcachedAscii,
    ProtocolKind::MemcachedBinary,
    ProtocolKind::Dns,
    ProtocolKind::XylemEcho,
];

/// Check a group's transport "udp" and request_timeout settings
fn validate_udp(
    group: &xylem_core::traffic_group::TrafficGroupConfig,
    protocol: ProtocolKind,
    index: usize,
    errors: &mut Vec<anyhow::Error>,
) {
    if group.transport == "udp" && !UDP_PROTOCOLS.contains(&protocol) {
        let names: Vec<&str> = PROTOCOLS
            .iter()
            .filter(|(_, kind)| UDP_PROTOCOLS.contains(kind))
            .map(|(name, _)| *name)
            .collect();
        errors.push(anyhow!(
            "Traffic group {} '{}': protocol '{}' does not support transport 'udp'. \
             Protocols that support UDP: {}",
            index,
            group.name,
            group.protocol,
            names.join(", ")
        ));
    }
    if let Some(timeout) = group.request_timeout {
        if group.transport != "udp" {
            errors.push(anyhow!(
                "Traffic group {} '{}' sets request_timeout, which only transport 'udp' \
                 supports; '{}' retransmits lost data and never times out requests",
                index,
                group.name,
                group.transport
            ));
        } else if timeout.is_zero() {
            errors.push(anyhow!(
                "Traffic group {} '{}' request_timeout must be > 0",
                index,
                group.name
            ));
        }
    }
}

/// Transports that can take kernel or NIC timestamps
const TIMESTAMPING_TRANSPORTS: [&str; 2] = ["tcp", "udp"];

/// Longest interface name the kernel accepts (IFNAMSIZ less the NUL)
const MAX_INTERFACE_NAME: usize = 15;

/// Check a group's timestamps setting: "nic" needs transport "ntcp" (whose
/// backend `ntcp::validate` checks), anything else but "user" needs Linux and
/// transport "tcp" or "udp". Whether a hardware interface has timestamping
/// switched on is checked when the run starts, not here.
fn validate_timestamps(
    group: &xylem_core::traffic_group::TrafficGroupConfig,
    index: usize,
    errors: &mut Vec<anyhow::Error>,
) {
    if group.timestamps.is_user() {
        return;
    }
    if group.timestamps == TimestampSourceConfig::Nic {
        if group.transport != ntcp::TRANSPORT {
            let instead = if group.transport == rdma::TRANSPORT {
                "has none, only \"user\""
            } else {
                "takes { hardware = \"INTERFACE\" } for NIC timestamps"
            };
            errors.push(anyhow!(
                "Traffic group {} '{}' sets timestamps = \"nic\", which only transport 'ntcp' \
                 with backend \"dpdk\" supports; transport '{}' {}",
                index,
                group.name,
                group.transport,
                instead
            ));
        }
        return;
    }
    if !TIMESTAMPING_TRANSPORTS.contains(&group.transport.as_str()) {
        let ntcp_hint = if group.transport == ntcp::TRANSPORT {
            " (or \"nic\" with ntcp.backend = \"dpdk\")"
        } else {
            ""
        };
        errors.push(anyhow!(
            "Traffic group {} '{}' sets timestamps = {}, which only transports 'tcp' and 'udp' \
             support; '{}' has no kernel timestamps. Remove timestamps or set it to \
             \"user\"{}.",
            index,
            group.name,
            group.timestamps,
            group.transport,
            ntcp_hint
        ));
        return;
    }
    if !cfg!(target_os = "linux") {
        errors.push(anyhow!(
            "Traffic group {} '{}' sets timestamps = {}, which needs Linux (SO_TIMESTAMPING)",
            index,
            group.name,
            group.timestamps
        ));
        return;
    }
    if let TimestampSourceConfig::Hardware(interface) = &group.timestamps {
        if interface.is_empty()
            || interface.len() > MAX_INTERFACE_NAME
            || interface.contains(['\0', '/'])
            || interface.chars().any(char::is_whitespace)
        {
            errors.push(anyhow!(
                "Traffic group {} '{}' timestamps.hardware {:?} is not a network interface name \
                 (1 to {} bytes, no '/', NUL or whitespace)",
                index,
                group.name,
                interface,
                MAX_INTERFACE_NAME
            ));
        }
    }
}

/// Over UDP a memcached request must fit one datagram, which bounds its value size
fn validate_udp_request_size(config: &ProtocolConfig, index: usize, name: &str) -> Result<()> {
    let (ProtocolConfig::MemcachedAscii(config) | ProtocolConfig::MemcachedBinary(config)) = config
    else {
        return Ok(());
    };
    let max = xylem_protocols::memcached::MAX_UDP_VALUE_SIZE;
    let insert_size = config
        .insert_phase
        .as_ref()
        .and_then(|insert| insert.value_size.as_ref())
        .map(xylem_protocols::InsertValueSizeConfig::max_size);
    let sizes = config.value_size.as_ref().map(|sizes| sizes.max_size());
    for size in [Some(config.keys.value_size()), insert_size, sizes].into_iter().flatten() {
        if size > max {
            bail!(
                "Traffic group {} '{}': value size {} does not fit one memcached UDP \
                 datagram; over UDP the largest value size is {}",
                index,
                name,
                size,
                max
            );
        }
    }
    if config.verify {
        bail!("Traffic group {index} '{name}': Memcached verify mode is not supported over UDP");
    }
    // memcached answers a multi-get over UDP with a datagram per value, each
    // marked as a whole response, so where the response ends is unknown
    let operations = config.operations_used().with_context(|| {
        format!("Traffic group {} '{}' has invalid Memcached protocol_config", index, name)
    })?;
    if operations
        .iter()
        .any(|op| matches!(op, xylem_protocols::memcached::MemcachedOp::MultiGet { .. }))
    {
        bail!(
            "Traffic group {} '{}': mget is not supported over UDP, where memcached sends \
             each value of a multi-get as a response of its own",
            index,
            name
        );
    }
    Ok(())
}

/// Reject a traffic policy rate that is not > 0 (NaN fails too)
fn validate_positive_rate(
    rate: f64,
    field: &str,
    group_idx: usize,
    group_name: &str,
) -> Result<()> {
    if rate > 0.0 {
        return Ok(());
    }
    bail!(
        "Traffic group {} '{}' traffic_policy.{} must be > 0",
        group_idx,
        group_name,
        field
    );
}

/// Parse protocol_config as the typed struct of the group's protocol
fn parse_protocol_config(
    protocol: ProtocolKind,
    pc: Option<&serde_json::Value>,
    group_idx: usize,
    group_name: &str,
) -> Result<ProtocolConfig> {
    match protocol {
        ProtocolKind::Redis => {
            let config: xylem_protocols::RedisConfig =
                parse_typed_config(pc, "Redis", group_idx, group_name)
                    .map_err(|e| anyhow::anyhow!(redact_auth(pc, &e.to_string())))?;
            // Check auth, db and resp now, including that password_env is set
            config.connection_setup().with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid Redis protocol_config",
                    group_idx, group_name
                )
            })?;
            Ok(ProtocolConfig::Redis(config))
        }
        ProtocolKind::MemcachedBinary | ProtocolKind::MemcachedAscii => {
            let config: MemcachedConfig =
                parse_typed_config(pc, "Memcached", group_idx, group_name)?;
            let binary = protocol == ProtocolKind::MemcachedBinary;
            config.validate_verify(binary).with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid Memcached protocol_config",
                    group_idx, group_name
                )
            })?;
            key_width(config.key_size, &config.keys, &config.operations, &config.insert_phase)?;
            Ok(if binary {
                ProtocolConfig::MemcachedBinary(config)
            } else {
                ProtocolConfig::MemcachedAscii(config)
            })
        }
        ProtocolKind::Http => {
            let config: xylem_protocols::HttpConfig =
                parse_typed_config(pc, "HTTP", group_idx, group_name)?;
            config.validate_verify().with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid HTTP protocol_config",
                    group_idx, group_name
                )
            })?;
            Ok(ProtocolConfig::Http(config))
        }
        ProtocolKind::Http2 => {
            let config: xylem_protocols::Http2Config =
                parse_typed_config(pc, "HTTP/2", group_idx, group_name)?;
            config.validate().with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid HTTP/2 protocol_config",
                    group_idx, group_name
                )
            })?;
            Ok(ProtocolConfig::Http2(config))
        }
        ProtocolKind::Grpc => {
            // call has no default: an omitted protocol_config lacks it
            let empty = serde_json::Value::Object(Default::default());
            let config: xylem_protocols::GrpcConfig =
                parse_config_value(pc.unwrap_or(&empty), "gRPC", group_idx, group_name)?;
            // Reads the request messages, so a missing file fails here
            config.validate().with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid gRPC protocol_config",
                    group_idx, group_name
                )
            })?;
            Ok(ProtocolConfig::Grpc(config))
        }
        ProtocolKind::Masstree => {
            let config: xylem_protocols::MasstreeConfig =
                parse_typed_config(pc, "Masstree", group_idx, group_name)?;
            config.validate_verify().with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid Masstree protocol_config",
                    group_idx, group_name
                )
            })?;
            key_width(config.key_size, &config.keys, &config.operations, &config.insert_phase)?;
            Ok(ProtocolConfig::Masstree(config))
        }
        ProtocolKind::Dns => {
            let config: xylem_protocols::DnsConfig =
                parse_typed_config(pc, "DNS", group_idx, group_name)?;
            config.validate().with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid DNS protocol_config",
                    group_idx, group_name
                )
            })?;
            Ok(ProtocolConfig::Dns(config))
        }
        ProtocolKind::NvmeTcp => {
            // subnqn has no default: an omitted protocol_config lacks it
            let empty = serde_json::Value::Object(Default::default());
            let config: xylem_protocols::NvmeTcpConfig =
                parse_config_value(pc.unwrap_or(&empty), "NVMe/TCP", group_idx, group_name)?;
            config.validate().with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid NVMe/TCP protocol_config",
                    group_idx, group_name
                )
            })?;
            Ok(ProtocolConfig::NvmeTcp(config))
        }
        ProtocolKind::ClickHouse => {
            // A query has no default: an omitted protocol_config lacks it
            let empty = serde_json::Value::Object(Default::default());
            let pc = pc.unwrap_or(&empty);
            let config: xylem_protocols::ClickHouseConfig =
                parse_config_value(pc, "ClickHouse", group_idx, group_name)
                    .map_err(|e| anyhow::anyhow!(redact_auth(Some(pc), &e.to_string())))?;
            // Check the queries, and that password_env is set
            config.validate().and_then(|()| config.resolve_password()).with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid ClickHouse protocol_config",
                    group_idx, group_name
                )
            })?;
            Ok(ProtocolConfig::ClickHouse(config))
        }
        ProtocolKind::Stream => {
            let config: xylem_protocols::StreamConfig =
                parse_typed_config(pc, "Stream", group_idx, group_name)?;
            config.validate().with_context(|| {
                format!(
                    "Traffic group {} '{}' has invalid Stream protocol_config",
                    group_idx, group_name
                )
            })?;
            Ok(ProtocolConfig::Stream(config))
        }
        ProtocolKind::XylemEcho => {
            let config = parse_typed_config(pc, "XylemEcho", group_idx, group_name)?;
            Ok(ProtocolConfig::XylemEcho(config))
        }
    }
}

/// The secret values of a protocol_config: every string under its `auth`
/// (Redis), except a username, and its `password` (ClickHouse)
fn auth_secrets(pc: Option<&serde_json::Value>) -> Vec<String> {
    fn collect(value: &serde_json::Value, secrets: &mut Vec<String>) {
        match value {
            serde_json::Value::String(text) if !text.is_empty() => secrets.push(text.clone()),
            serde_json::Value::Array(items) => items.iter().for_each(|item| collect(item, secrets)),
            serde_json::Value::Object(fields) => fields
                .iter()
                .filter(|(name, _)| !matches!(name.as_str(), "username" | "password_env"))
                .for_each(|(_, field)| collect(field, secrets)),
            _ => {}
        }
    }
    let mut secrets = Vec::new();
    for key in ["auth", "password"] {
        if let Some(value) = pc.and_then(|pc| pc.get(key)) {
            collect(value, &mut secrets);
        }
    }
    secrets
}

/// `message` without the secret values of `pc`. Parse errors can quote a
/// value, for example when `auth` is a string instead of a table.
fn redact_auth(pc: Option<&serde_json::Value>, message: &str) -> String {
    auth_secrets(pc).iter().fold(message.to_string(), |message, secret| {
        message.replace(secret.as_str(), "<redacted>")
    })
}

/// A copy of a protocol_config that is safe to log: its `password` and the
/// secret values of its `auth` are replaced
pub fn redacted_protocol_config(pc: &serde_json::Value) -> serde_json::Value {
    let mut pc = pc.clone();
    if let Some(password) = pc.get_mut("password") {
        *password = serde_json::Value::String("<redacted>".to_string());
    }
    if let Some(auth) = pc.get_mut("auth") {
        *auth = match auth {
            serde_json::Value::Object(fields) => serde_json::Value::Object(
                fields
                    .iter()
                    .map(|(name, value)| {
                        let value = if matches!(name.as_str(), "username" | "password_env") {
                            value.clone()
                        } else {
                            serde_json::Value::String("<redacted>".to_string())
                        };
                        (name.clone(), value)
                    })
                    .collect(),
            ),
            _ => serde_json::Value::String("<redacted>".to_string()),
        };
    }
    pc
}

/// Parse protocol_config as `T`; an omitted protocol_config uses `T`'s defaults
fn parse_typed_config<T>(
    pc: Option<&serde_json::Value>,
    label: &str,
    group_idx: usize,
    group_name: &str,
) -> Result<T>
where
    T: serde::de::DeserializeOwned + Default,
{
    let Some(pc) = pc else {
        return Ok(T::default());
    };
    parse_config_value(pc, label, group_idx, group_name)
}

/// Parse protocol_config as `T`, which has no defaults for everything
fn parse_config_value<T>(
    pc: &serde_json::Value,
    label: &str,
    group_idx: usize,
    group_name: &str,
) -> Result<T>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(pc.clone()).map_err(|e| {
        anyhow::anyhow!(
            "Traffic group {} '{}' has invalid {} protocol_config: {}",
            group_idx,
            group_name,
            label,
            e
        )
    })
}

/// Parse a "key=value" string into (key, value) tuple
fn parse_key_value(override_str: &str) -> Result<(String, String)> {
    let parts: Vec<&str> = override_str.splitn(2, '=').collect();
    if parts.len() != 2 {
        bail!("Invalid override format '{}'. Expected 'key=value'", override_str);
    }
    Ok((parts[0].to_string(), parts[1].to_string()))
}

/// Set a value in TOML using dot-notation path
fn set_toml_path(root: &mut toml::Value, path: &str, value_str: &str) -> Result<()> {
    let parts = parse_path(path)?;

    if parts.is_empty() {
        bail!("Empty path");
    }
    // Every key must exist in the profile format, so a typo is no silent no-op
    let profile = serde_json::to_value(&*root).context("Failed to read the profile's keys")?;
    keys::check_set_path(&profile, &parts)?;

    // Navigate to the parent of the target field
    let mut current = root;
    for (i, part) in parts.iter().enumerate() {
        let is_last = i == parts.len() - 1;

        match part {
            PathSegment::Key(key) => {
                if is_last {
                    // Set the value
                    let parsed_value = parse_value(value_str)?;
                    if let toml::Value::Table(table) = current {
                        table.insert(key.clone(), parsed_value);
                    } else {
                        bail!("Cannot set key '{}' on non-table value", key);
                    }
                    return Ok(());
                } else {
                    // Navigate deeper
                    let toml::Value::Table(table) = current else {
                        bail!("Cannot navigate through non-table value at key '{}'", key);
                    };

                    if !table.contains_key(key) {
                        // Create intermediate table if it doesn't exist
                        table.insert(key.clone(), toml::Value::Table(Default::default()));
                    }
                    current = table.get_mut(key).unwrap();
                }
            }
            PathSegment::Index(idx) => {
                if let toml::Value::Array(arr) = current {
                    if *idx >= arr.len() {
                        bail!("Array index {} out of bounds (length: {})", idx, arr.len());
                    }
                    if is_last {
                        // Set array element
                        let parsed_value = parse_value(value_str)?;
                        arr[*idx] = parsed_value;
                        return Ok(());
                    } else {
                        current = &mut arr[*idx];
                    }
                } else {
                    bail!("Cannot index non-array value");
                }
            }
            PathSegment::Append => {
                if is_last {
                    if let toml::Value::Array(arr) = current {
                        let parsed_value = parse_value(value_str)?;
                        arr.push(parsed_value);
                        return Ok(());
                    } else {
                        bail!("Cannot append to non-array value");
                    }
                } else {
                    bail!("Append operation '+' can only be at the end of path");
                }
            }
        }
    }

    Ok(())
}

/// Parse a path string into segments (handles "key", "0", "+")
fn parse_path(path: &str) -> Result<Vec<PathSegment>> {
    let mut segments = Vec::new();

    for part in path.split('.') {
        if part.is_empty() {
            continue;
        }

        if part == "+" {
            segments.push(PathSegment::Append);
        } else if let Ok(idx) = part.parse::<usize>() {
            segments.push(PathSegment::Index(idx));
        } else {
            segments.push(PathSegment::Key(part.to_string()));
        }
    }

    Ok(segments)
}

/// Path segment types
enum PathSegment {
    Key(String),
    Index(usize),
    Append,
}

/// Parse a string value with type inference
fn parse_value(value_str: &str) -> Result<toml::Value> {
    let trimmed = value_str.trim();

    // Boolean
    if trimmed == "true" {
        return Ok(toml::Value::Boolean(true));
    }
    if trimmed == "false" {
        return Ok(toml::Value::Boolean(false));
    }

    // Integer (no decimal point, no scientific notation)
    if let Ok(int_val) = trimmed.parse::<i64>() {
        return Ok(toml::Value::Integer(int_val));
    }

    // Float (has decimal point or scientific notation)
    if let Ok(float_val) = trimmed.parse::<f64>() {
        return Ok(toml::Value::Float(float_val));
    }

    // Array (starts with '[' and ends with ']')
    if trimmed.starts_with('[') && trimmed.ends_with(']') {
        // Try to parse as TOML array
        let array_toml = format!("value = {}", trimmed);
        if let Ok(toml::Value::Table(mut table)) = toml::from_str::<toml::Value>(&array_toml) {
            if let Some(value) = table.remove("value") {
                return Ok(value);
            }
        }
        bail!("Failed to parse array: {}", trimmed);
    }

    // Inline table (starts with '{' and ends with '}')
    if trimmed.starts_with('{') && trimmed.ends_with('}') {
        // Try to parse as TOML inline table
        let table_toml = format!("value = {}", trimmed);
        if let Ok(toml::Value::Table(mut table)) = toml::from_str::<toml::Value>(&table_toml) {
            if let Some(value) = table.remove("value") {
                return Ok(value);
            }
        }
        bail!("Failed to parse inline table: {}", trimmed);
    }

    // String (everything else, strip quotes if present)
    let string_val = if (trimmed.starts_with('"') && trimmed.ends_with('"'))
        || (trimmed.starts_with('\'') && trimmed.ends_with('\''))
    {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    };

    Ok(toml::Value::String(string_val.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use xylem_core::stats::SamplingPolicy;
    use xylem_protocols::workload::KeyGeneration;

    /// Helper to extract KeysConfig from protocol_config
    fn get_keys_config(
        config: &xylem_core::traffic_group::TrafficGroupConfig,
    ) -> Option<KeysConfig> {
        config
            .protocol_config
            .as_ref()
            .and_then(|pc| pc.get("keys").and_then(|v| serde_json::from_value(v.clone()).ok()))
    }

    fn redis_bench_profile() -> ProfileConfig {
        ProfileConfig::from_file("../tests/redis/redis-bench.toml").unwrap()
    }

    #[test]
    fn tdigest_zero_compression_is_rejected_for_global_policy() {
        let mut config = redis_bench_profile();
        config.stats.sampling_policy = Some(SamplingPolicy::TDigest { compression: 0 });
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            "stats.sampling_policy.compression must be > 0 for t-digest"
        );
    }

    #[test]
    fn tdigest_zero_compression_is_rejected_for_each_group() {
        for (index, name) in [(0, "latency-agent"), (1, "throughput-agent")] {
            let mut config = redis_bench_profile();
            config.traffic_groups[index].sampling_policy =
                SamplingPolicy::TDigest { compression: 0 };
            assert_eq!(
                config.validate().unwrap_err().to_string(),
                format!(
                    "Traffic group {index} '{name}': sampling_policy.compression must be > 0 for t-digest"
                )
            );
        }
    }

    #[test]
    fn busy_poll_is_off_by_default_and_takes_a_positive_budget_in_microseconds() {
        let path = "../tests/redis/redis-bench.toml";
        let config = ProfileConfig::from_file_with_overrides(path, &[]).unwrap();
        assert_eq!((config.experiment.busy_poll_us, config.experiment.busy_poll()), (None, None));

        let set = ["experiment.busy_poll_us=50".to_string()];
        let config = ProfileConfig::from_file_with_overrides(path, &set).unwrap();
        assert_eq!(config.experiment.busy_poll(), Some(Duration::from_micros(50)));

        let set = ["experiment.busy_poll_us=0".to_string()];
        let error = ProfileConfig::from_file_with_overrides(path, &set).unwrap_err().to_string();
        assert_eq!(
            error,
            "experiment.busy_poll_us must be > 0; leave it unset to turn busy polling off"
        );
        for value in ["-1", "\"50us\"", "true"] {
            let set = [format!("experiment.busy_poll_us={value}")];
            assert!(ProfileConfig::from_file_with_overrides(path, &set).is_err(), "{value}");
        }
    }

    #[test]
    fn setup_timeout_defaults_to_ten_seconds_and_must_be_positive() {
        let path = "../tests/redis/redis-bench.toml";
        let config = ProfileConfig::from_file_with_overrides(path, &[]).unwrap();
        assert_eq!(config.experiment.setup_timeout, Duration::from_secs(10));

        let set = ["experiment.setup_timeout=\"250ms\"".to_string()];
        let config = ProfileConfig::from_file_with_overrides(path, &set).unwrap();
        assert_eq!(config.experiment.setup_timeout, Duration::from_millis(250));

        let set = ["experiment.setup_timeout=\"0s\"".to_string()];
        let error = ProfileConfig::from_file_with_overrides(path, &set).unwrap_err().to_string();
        assert_eq!(error, "experiment.setup_timeout must be > 0");
    }

    #[test]
    fn tx_timestamp_timeout_defaults_to_ten_milliseconds_and_must_be_positive() {
        let path = "../tests/redis/redis-bench.toml";
        let config = ProfileConfig::from_file_with_overrides(path, &[]).unwrap();
        assert_eq!(config.experiment.tx_timestamp_timeout, Duration::from_millis(10));

        let set = ["experiment.tx_timestamp_timeout=\"2ms\"".to_string()];
        let config = ProfileConfig::from_file_with_overrides(path, &set).unwrap();
        assert_eq!(config.experiment.tx_timestamp_timeout, Duration::from_millis(2));

        let set = ["experiment.tx_timestamp_timeout=\"0s\"".to_string()];
        let error = ProfileConfig::from_file_with_overrides(path, &set).unwrap_err().to_string();
        assert_eq!(error, "experiment.tx_timestamp_timeout must be > 0");
    }

    #[test]
    fn numa_membind_defaults_to_on_and_takes_a_bool() {
        let path = "../tests/redis/redis-bench.toml";
        let config = ProfileConfig::from_file_with_overrides(path, &[]).unwrap();
        assert!(config.experiment.numa_membind);

        let set = ["experiment.numa_membind=false".to_string()];
        let config = ProfileConfig::from_file_with_overrides(path, &set).unwrap();
        assert!(!config.experiment.numa_membind);

        for value in ["0", "\"no\""] {
            let set = [format!("experiment.numa_membind={value}")];
            assert!(ProfileConfig::from_file_with_overrides(path, &set).is_err(), "{value}");
        }
    }

    #[test]
    fn tdigest_errors_are_aggregated_before_group_validation_continues() {
        let mut config = redis_bench_profile();
        config.experiment.duration = Some(Duration::ZERO);
        config.stats.sampling_policy = Some(SamplingPolicy::TDigest { compression: 0 });
        for group in &mut config.traffic_groups {
            group.sampling_policy = SamplingPolicy::TDigest { compression: 0 };
        }
        config.traffic_groups[0].protocol = "invalid".into();
        config.traffic_groups[1].protocol_config = None;

        let error = config.validate().unwrap_err().to_string();
        assert!(error.starts_with("The profile has 6 errors:\n"), "{error}");
        for expected in [
            "Experiment duration must be > 0",
            "stats.sampling_policy.compression must be > 0 for t-digest",
            "Traffic group 0 'latency-agent': sampling_policy.compression must be > 0 for t-digest",
            "Invalid protocol 'invalid' for traffic group 0 'latency-agent'",
            "Traffic group 1 'throughput-agent': sampling_policy.compression must be > 0 for t-digest",
            "Traffic group 1 'throughput-agent' has no protocol_config",
        ] {
            assert!(error.contains(expected), "{expected}: {error}");
        }
    }

    #[test]
    fn tdigest_default_one_and_large_compression_are_accepted() {
        let mut config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-bench.toml",
            &[
                r#"stats.sampling_policy={ type = "t-digest" }"#.into(),
                r#"traffic_groups.0.sampling_policy={ type = "t-digest" }"#.into(),
                r#"traffic_groups.1.sampling_policy={ type = "t-digest", compression = 1 }"#.into(),
            ],
        )
        .unwrap();
        assert_eq!(
            config.stats.sampling_policy,
            Some(SamplingPolicy::TDigest { compression: 1000 })
        );
        assert_eq!(
            config.traffic_groups[0].sampling_policy,
            SamplingPolicy::TDigest { compression: 1000 }
        );
        assert_eq!(
            config.traffic_groups[1].sampling_policy,
            SamplingPolicy::TDigest { compression: 1 }
        );

        config.stats.sampling_policy = Some(SamplingPolicy::TDigest { compression: 1 });
        config.traffic_groups[0].sampling_policy =
            SamplingPolicy::TDigest { compression: usize::MAX };
        config.validate().unwrap();
    }

    #[test]
    fn tdigest_overrides_are_validated_after_all_changes() {
        let path = "../tests/redis/redis-bench.toml";
        let error = ProfileConfig::from_file_with_overrides(
            path,
            &[
                "stats.sampling_policy.type=t-digest".into(),
                "stats.sampling_policy.compression=0".into(),
                "traffic_groups.0.sampling_policy.type=t-digest".into(),
                "traffic_groups.0.sampling_policy.compression=0".into(),
                r#"traffic_groups.1.sampling_policy={ type = "t-digest", compression = 0 }"#.into(),
            ],
        )
        .unwrap_err()
        .to_string();
        assert!(error.starts_with("The profile has 3 errors:\n"), "{error}");
        for expected in [
            "stats.sampling_policy.compression must be > 0 for t-digest",
            "Traffic group 0 'latency-agent': sampling_policy.compression must be > 0 for t-digest",
            "Traffic group 1 'throughput-agent': sampling_policy.compression must be > 0 for t-digest",
        ] {
            assert!(error.contains(expected), "{expected}: {error}");
        }

        // An override can also repair a bad value in the file before validation.
        let source = std::fs::read_to_string(path).unwrap();
        let source = source.replace("type = \"unlimited\"", "type = \"t-digest\"\ncompression = 0");
        let source =
            format!("{source}\nsampling_policy = {{ type = \"t-digest\", compression = 0 }}\n");
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), source).unwrap();
        let error = ProfileConfig::from_file_with_overrides(file.path(), &[]).unwrap_err();
        assert!(error.to_string().starts_with("The profile has 2 errors:\n"), "{error}");
        let config = ProfileConfig::from_file_with_overrides(
            file.path(),
            &[
                "stats.sampling_policy.compression=1".into(),
                "traffic_groups.0.sampling_policy.compression=1".into(),
            ],
        )
        .unwrap();
        assert_eq!(config.stats.sampling_policy, Some(SamplingPolicy::TDigest { compression: 1 }));
        assert_eq!(
            config.traffic_groups[0].sampling_policy,
            SamplingPolicy::TDigest { compression: 1 }
        );
    }

    #[test]
    fn tdigest_schema_has_positive_compression_for_global_and_group_policies() {
        let generated = serde_json::to_value(schemars::schema_for!(ProfileConfig)).unwrap();
        let checked_in: serde_json::Value =
            serde_json::from_str(include_str!("../../schema/profile.schema.json")).unwrap();
        for schema in [&generated, &checked_in] {
            let definitions = &schema["$defs"];
            assert_eq!(
                definitions["StatsConfig"]["properties"]["sampling_policy"]["anyOf"][0]["$ref"],
                "#/$defs/SamplingPolicy"
            );
            assert_eq!(
                definitions["TrafficGroupConfig"]["properties"]["sampling_policy"]["$ref"],
                "#/$defs/SamplingPolicy"
            );
            let variant = definitions["SamplingPolicy"]["oneOf"]
                .as_array()
                .unwrap()
                .iter()
                .find(|variant| variant["properties"]["type"]["const"] == "t-digest")
                .unwrap();
            let compression = &variant["properties"]["compression"];
            assert_eq!(compression["type"], "integer");
            assert_eq!(compression["minimum"], 1);
            assert_eq!(compression["default"], 1000);
            assert!(compression.get("maximum").is_none());
            assert!(!variant["required"].as_array().unwrap().contains(&"compression".into()));
        }
    }

    #[test]
    fn unsupported_options_are_rejected_after_overrides() {
        let path = "../tests/redis/redis-get-zipfian.toml";
        for (option, expected) in [
            // Parquet streaming was removed; its section gets a migration message.
            ("stats.streaming.path=stats.parquet", "stats.streaming was removed"),
            ("output.real_time=true", "output.real_time"),
            ("output.html.library=plotly", "output.html.library"),
            ("output.html.theme=dark", "output.html.theme"),
        ] {
            let error =
                ProfileConfig::from_file_with_overrides(path, &[option.into()]).expect_err(option);
            assert!(format!("{error:#}").contains(expected), "{option}: {error:#}");
        }
        ProfileConfig::from_file_with_overrides(
            path,
            &[
                "output.real_time=false".into(),
                "output.html.library=chartjs".into(),
                "output.html.theme=light".into(),
            ],
        )
        .unwrap();
    }

    #[test]
    fn test_load_redis_zipfian_profile() {
        let config = ProfileConfig::from_file("../tests/redis/redis-get-zipfian.toml")
            .expect("Failed to load redis-get-zipfian profile");

        assert_eq!(config.experiment.name, "redis-get-zipfian");
        assert_eq!(config.experiment.seed, Some(42));
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(30)));

        assert_eq!(config.traffic_groups.len(), 1);
        assert_eq!(config.traffic_groups[0].name, "main");
        assert_eq!(config.traffic_groups[0].protocol, "redis");
        assert_eq!(config.traffic_groups[0].target, "127.0.0.1:6379");
        assert_eq!(config.traffic_groups[0].transport, "tcp");
        assert_eq!(config.traffic_groups[0].threads, vec![0, 1, 2, 3]);
        assert_eq!(config.traffic_groups[0].connections_per_thread, 25);
    }

    #[test]
    fn test_load_memcached_ramp_profile() {
        let config = ProfileConfig::from_file("../profiles/memcached-ramp.toml")
            .expect("Failed to load memcached-ramp profile");

        assert_eq!(config.experiment.name, "memcached-ramp-load");
        assert_eq!(config.experiment.seed, Some(12345));
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(60)));

        assert_eq!(config.traffic_groups.len(), 1);
        assert_eq!(config.traffic_groups[0].protocol, "memcached-binary");
        let threads: Vec<usize> = (0..8).collect();
        assert_eq!(config.traffic_groups[0].threads, threads);
    }

    #[test]
    fn test_load_http_spike_profile() {
        let config = ProfileConfig::from_file("../profiles/http-spike.toml")
            .expect("Failed to load http-spike profile");

        assert_eq!(config.experiment.name, "http-spike-test");
        assert_eq!(config.experiment.seed, Some(99999));
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(120)));

        assert_eq!(config.traffic_groups.len(), 1);
        assert_eq!(config.traffic_groups[0].protocol, "http");
        let threads: Vec<usize> = (0..16).collect();
        assert_eq!(config.traffic_groups[0].threads, threads);
    }

    #[test]
    fn test_load_poisson_heterogeneous_profile() {
        let config = ProfileConfig::from_file("../profiles/poisson-heterogeneous.toml")
            .expect("Failed to load poisson-heterogeneous profile");

        assert_eq!(config.experiment.name, "poisson-heterogeneous");
        assert_eq!(config.experiment.seed, Some(7777));

        assert_eq!(config.traffic_groups.len(), 2);
        assert_eq!(config.traffic_groups[0].name, "slow-poisson");
        assert_eq!(config.traffic_groups[1].name, "fast-poisson");
    }

    #[test]
    fn test_load_closed_loop_profile() {
        let config = ProfileConfig::from_file("../profiles/closed-loop-max-throughput.toml")
            .expect("Failed to load closed-loop-max-throughput profile");

        assert_eq!(config.experiment.name, "closed-loop-max-throughput");
        assert_eq!(config.experiment.seed, Some(1234567890));
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(30)));

        assert_eq!(config.traffic_groups.len(), 1);
        assert_eq!(config.traffic_groups[0].protocol, "memcached-binary");
        let threads: Vec<usize> = (0..16).collect();
        assert_eq!(config.traffic_groups[0].threads, threads);
    }

    #[test]
    fn test_load_latency_agent_profile() {
        let config = ProfileConfig::from_file("../profiles/latency-agent.toml")
            .expect("Failed to load latency-agent profile");

        assert_eq!(config.experiment.name, "latency-agent-separation");
        assert_eq!(config.experiment.seed, Some(42));
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(10)));

        assert_eq!(config.traffic_groups[0].protocol, "redis");

        assert_eq!(config.traffic_groups.len(), 2);

        let latency_agent = &config.traffic_groups[0];
        assert_eq!(latency_agent.name, "latency-agent");
        assert_eq!(latency_agent.threads, vec![0, 1]);
        assert_eq!(latency_agent.connections_per_thread, 10);
        assert_eq!(latency_agent.max_pending_per_connection, 1);
        match &latency_agent.sampling_policy {
            SamplingPolicy::Unlimited => {}
            _ => panic!("Expected Unlimited sampling policy for latency agent"),
        }

        let throughput_agent = &config.traffic_groups[1];
        assert_eq!(throughput_agent.name, "throughput-agent");
        assert_eq!(throughput_agent.threads, vec![2, 3, 4, 5, 6, 7]);
        assert_eq!(throughput_agent.connections_per_thread, 25);
        assert_eq!(throughput_agent.max_pending_per_connection, 32);
        match &throughput_agent.sampling_policy {
            SamplingPolicy::Limited { rate, .. } => {
                assert!((rate - 0.01).abs() < 0.001, "Expected 1% sampling rate");
            }
            _ => panic!("Expected Limited sampling policy for throughput agent"),
        }
    }

    #[test]
    fn test_load_redis_bench_profile() {
        let config = ProfileConfig::from_file("../tests/redis/redis-bench.toml")
            .expect("Failed to load redis-bench profile");

        assert_eq!(config.experiment.name, "redis-bench");
        assert_eq!(config.experiment.seed, Some(42));
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(30)));

        assert_eq!(config.traffic_groups.len(), 2);
        assert_eq!(config.traffic_groups[0].protocol, "redis");

        let latency_agent = &config.traffic_groups[0];
        assert_eq!(latency_agent.name, "latency-agent");
        assert_eq!(latency_agent.threads, vec![0]);
        assert_eq!(latency_agent.connections_per_thread, 10);
        assert_eq!(latency_agent.max_pending_per_connection, 1);
        match &latency_agent.sampling_policy {
            SamplingPolicy::Unlimited => {}
            _ => panic!("Expected Unlimited sampling policy for latency agent"),
        }

        let throughput_agent = &config.traffic_groups[1];
        assert_eq!(throughput_agent.name, "throughput-agent");
        assert_eq!(throughput_agent.threads, vec![1, 2, 3]);
        assert_eq!(throughput_agent.connections_per_thread, 25);
        assert_eq!(throughput_agent.max_pending_per_connection, 32);
        match &throughput_agent.sampling_policy {
            SamplingPolicy::Limited { rate, .. } => {
                assert!((rate - 0.01).abs() < 0.001, "Expected 1% sampling rate");
            }
            _ => panic!("Expected Limited sampling policy for throughput agent"),
        }
    }

    #[test]
    fn test_config_with_overrides() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &[
                "traffic_groups.0.target=192.168.1.100:6379".to_string(),
                "experiment.duration=60s".to_string(),
                "experiment.seed=999".to_string(),
            ],
        )
        .expect("Failed to apply overrides");

        assert_eq!(config.traffic_groups[0].target, "192.168.1.100:6379");
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(60)));
        assert_eq!(config.experiment.seed, Some(999));

        assert_eq!(config.experiment.name, "redis-get-zipfian");
        assert_eq!(config.traffic_groups[0].protocol, "redis");
    }

    #[test]
    fn test_config_with_cli_target_override() {
        let profile = r#"
[experiment]
name = "cli-target-test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "results/test.json"
"#;

        use std::io::Write;
        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(profile.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let config = ProfileConfig::from_file(tmpfile.path()).unwrap();
        assert_eq!(config.traffic_groups[0].target, "127.0.0.1:6379");

        let config = ProfileConfig::from_file_with_overrides(
            tmpfile.path(),
            &["traffic_groups.0.target=192.168.1.100:6379".to_string()],
        )
        .expect("Failed to apply target override");

        assert_eq!(config.traffic_groups[0].target, "192.168.1.100:6379");
    }

    /// A one-group profile with `group` (protocol, transport, extra lines)
    fn udp_profile(protocol: &str, transport: &str, extra: &str) -> Result<ProfileConfig> {
        // xylem-echo and http take no keys
        let keys = match protocol {
            "xylem-echo" | "http" => "",
            "dns" => "[[traffic_groups.protocol_config.names]]\nname = \"a.test.\"",
            _ => {
                "[traffic_groups.protocol_config.keys]\nstrategy = \"sequential\"\nvalue_size = 64"
            }
        };
        let profile = format!(
            r#"
[experiment]
name = "udp"
duration = "1s"

[[traffic_groups]]
name = "main"
protocol = "{protocol}"
target = "127.0.0.1:11211"
transport = "{transport}"
threads = [0]
connections_per_thread = 1
{extra}

{keys}

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "results/test.json"
"#
        );
        let mut config: ProfileConfig = toml::from_str(&profile)?;
        config.validate()?;
        Ok(config)
    }

    #[test]
    fn fixed_key_size_checks_every_range_at_profile_load() {
        use serde_json::json;
        for protocol in ["memcached-ascii", "memcached-binary", "masstree"] {
            let mut p = udp_profile(protocol, "tcp", "").unwrap();
            let mut pc = json!({"key_size": 10,
                "keys": {"strategy": "random", "max": 1000000, "value_size": 64}});
            let mut check = |pc: &serde_json::Value| {
                p.traffic_groups[0].protocol_config = Some(pc.clone());
                p.validate().map_err(|e| e.to_string())
            };
            check(&pc).unwrap();
            pc["keys"]["max"] = json!(1000001);
            let error = "key_size 10 with prefix \"key:\" needs 11 bytes";
            assert_eq!(check(&pc).unwrap_err(), error);
            pc["keys"]["max"] = json!(1);
            pc["insert_phase"] = json!({"key_count": 1000001});
            assert_eq!(check(&pc).unwrap_err(), error);
            pc["keys"] = json!({"strategy": "sequential", "value_size": 64});
            assert!(check(&pc).unwrap_err().contains("sequential"));
        }
    }

    #[test]
    fn udp_is_accepted_only_for_protocols_that_support_it() {
        for protocol in ["memcached-ascii", "memcached-binary", "dns", "xylem-echo"] {
            let config = udp_profile(protocol, "udp", "").unwrap();
            let group = &config.traffic_groups[0];
            assert_eq!(group.request_timeout, None);
            assert_eq!(group.effective_request_timeout(), Some(Duration::from_secs(1)));
        }
        for protocol in ["redis", "http", "masstree"] {
            let error = udp_profile(protocol, "udp", "").unwrap_err().to_string();
            assert!(
                error.contains(&format!("protocol '{protocol}' does not support transport 'udp'"))
            );
            assert!(
                error.contains("memcached-binary, memcached-ascii, dns, xylem-echo"),
                "{error}"
            );
        }
        // Stream transports have no request timeout
        let config = udp_profile("memcached-ascii", "tcp", "").unwrap();
        assert_eq!(config.traffic_groups[0].effective_request_timeout(), None);
    }

    #[test]
    fn clickhouse_protocol_config_is_checked() {
        let profile = |transport: &str, extra: &str| {
            let profile = format!(
                r#"
[experiment]
name = "clickhouse"
duration = "1s"

[[traffic_groups]]
name = "main"
protocol = "clickhouse"
target = "127.0.0.1:9000"
transport = "{transport}"
threads = [0]
connections_per_thread = 2
{extra}

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "results/test.json"
"#
            );
            let mut config: ProfileConfig = toml::from_str(&profile).unwrap();
            config.validate().map(|()| config).map_err(|error| format!("{error:#}"))
        };
        let config = profile(
            "tcp",
            r#"max_pending_per_connection = 1
protocol_config = { queries = [{ sql = "SELECT 1", weight = 2 }, { sql = "SELECT 2" }], user = "bench", settings = { max_threads = 1 } }"#,
        )
        .unwrap();
        let [ProtocolConfig::ClickHouse(clickhouse)] = &config.protocol_configs[..] else {
            panic!("{:?}", config.protocol_configs);
        };
        assert_eq!(clickhouse.user, "bench");
        assert_eq!(clickhouse.weighted_queries().unwrap().len(), 2);

        for (transport, extra, expected) in [
            ("tcp", "max_pending_per_connection = 1", "needs a query or queries"),
            (
                "tcp",
                "protocol_config = { query = \"SELECT 1\" }",
                "max_pending_per_connection is 10, but the ClickHouse native protocol runs one \
                 query at a time per connection; set it to 1",
            ),
            (
                "tcp",
                "max_pending_per_connection = 1\nprotocol_config = { query = \"SELECT 1\", compression = true }",
                "unknown field `compression`",
            ),
            (
                "tcp",
                "max_pending_per_connection = 1\nprotocol_config = { query = \"SELECT 1\", password_env = \"XYLEM_CONFIG_TEST_UNSET\" }",
                "environment variable XYLEM_CONFIG_TEST_UNSET is not set",
            ),
            (
                "udp",
                "max_pending_per_connection = 1\nprotocol_config = { query = \"SELECT 1\" }",
                "protocol 'clickhouse' does not support transport 'udp'",
            ),
        ] {
            let error = profile(transport, extra).unwrap_err();
            assert!(error.contains(expected), "{extra}: {error}");
        }

        // The password never shows in errors or logs
        let error = profile(
            "tcp",
            "max_pending_per_connection = 1\nprotocol_config = { query = \"SELECT 1\", password = [\"s3cret\"] }",
        )
        .unwrap_err();
        assert!(error.contains("invalid ClickHouse protocol_config"), "{error}");
        assert!(!error.contains("s3cret"), "{error}");
        let pc = serde_json::json!({ "query": "SELECT 1", "password": "s3cret" });
        assert_eq!(
            redacted_protocol_config(&pc),
            serde_json::json!({ "query": "SELECT 1", "password": "<redacted>" })
        );
    }

    #[test]
    fn nvme_tcp_protocol_config_is_checked() {
        let profile = |transport: &str, extra: &str| {
            let profile = format!(
                r#"
[experiment]
name = "nvme"
duration = "1s"

[[traffic_groups]]
name = "main"
protocol = "nvme-tcp"
target = "127.0.0.1:4420"
transport = "{transport}"
threads = [0]
connections_per_thread = 2
{extra}

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "results/test.json"
"#
            );
            let mut config: ProfileConfig = toml::from_str(&profile).unwrap();
            config.validate().map(|()| config).map_err(|error| format!("{error:#}"))
        };
        let config = profile(
            "tcp",
            r#"max_pending_per_connection = 32
protocol_config = { subnqn = "nqn.test", block_size = 65536, read_percent = 70 }"#,
        )
        .unwrap();
        let [ProtocolConfig::NvmeTcp(nvme)] = &config.protocol_configs[..] else {
            panic!("{:?}", config.protocol_configs);
        };
        assert_eq!((nvme.block_size, nvme.read_percent), (65536, 70));

        for (transport, extra, expected) in [
            ("tcp", "", "missing field `subnqn`"),
            (
                "tcp",
                r#"protocol_config = { subnqn = "n", read_percent = 101 }"#,
                "read_percent",
            ),
            ("tcp", r#"protocol_config = { subnqn = "n", queue_depth = 4 }"#, "queue_depth"),
            (
                "tcp",
                "max_pending_per_connection = 65536\nprotocol_config = { subnqn = \"n\" }",
                "exceeds the 65535 commands an NVMe/TCP I/O queue",
            ),
            (
                "udp",
                r#"protocol_config = { subnqn = "n" }"#,
                "protocol 'nvme-tcp' does not support transport 'udp'",
            ),
        ] {
            let error = profile(transport, extra).unwrap_err();
            assert!(error.contains(expected), "{extra}: {error}");
        }
    }

    #[test]
    fn http2_and_grpc_protocol_configs_are_checked() {
        let profile = |protocol: &str, transport: &str, extra: &str| {
            let profile = format!(
                r#"
[experiment]
name = "h2"
duration = "1s"

[[traffic_groups]]
name = "main"
protocol = "{protocol}"
target = "127.0.0.1:50051"
transport = "{transport}"
threads = [0]
connections_per_thread = 2
{extra}

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "results/test.json"
"#
            );
            let mut config: ProfileConfig = toml::from_str(&profile).unwrap();
            config.validate().map(|()| config).map_err(|error| format!("{error:#}"))
        };
        let config = profile("http2", "tcp", "").unwrap();
        let [ProtocolConfig::Http2(http2)] = &config.protocol_configs[..] else {
            panic!("{:?}", config.protocol_configs);
        };
        assert_eq!((http2.method.as_str(), http2.path.as_str()), ("GET", "/"));
        let config = profile(
            "grpc",
            "tcp",
            r#"protocol_config = { call = "a.B/C", request_hex = "0a00", metadata = { x-k = "v" } }"#,
        )
        .unwrap();
        let [ProtocolConfig::Grpc(grpc)] = &config.protocol_configs[..] else {
            panic!("{:?}", config.protocol_configs);
        };
        assert_eq!(grpc.messages().unwrap(), [vec![0, 0, 0, 0, 2, 0x0a, 0]]);

        for (protocol, transport, extra, expected) in [
            (
                "http2",
                "tcp",
                r#"protocol_config = { method = "PATCH" }"#,
                "Unknown HTTP/2 method",
            ),
            ("http2", "tcp", r#"protocol_config = { host = "x" }"#, "host"),
            ("http2", "udp", "", "protocol 'http2' does not support transport 'udp'"),
            ("grpc", "tcp", "", "missing field `call`"),
            ("grpc", "tcp", r#"protocol_config = { call = "Say" }"#, "full method name"),
            (
                "grpc",
                "tcp",
                r#"protocol_config = { call = "a.B/C", request_file = "/nonexistent/x.bin" }"#,
                "Cannot read gRPC request_file",
            ),
            ("grpc", "udp", r#"protocol_config = { call = "a.B/C" }"#, "does not support"),
        ] {
            let error = profile(protocol, transport, extra).unwrap_err();
            assert!(error.contains(expected), "{protocol} {extra}: {error}");
        }
    }

    #[test]
    fn dns_protocol_config_is_checked() {
        let config = udp_profile("dns", "tcp", "max_pending_per_connection = 65536").unwrap();
        assert!(matches!(&config.protocol_configs[..], [ProtocolConfig::Dns(_)]));
        let error = udp_profile("dns", "tcp", "max_pending_per_connection = 65537").unwrap_err();
        assert!(format!("{error:#}").contains("exceeds the 65536 DNS message IDs"), "{error:#}");

        let profile = |protocol_config: &str| {
            let profile = format!(
                r#"
[experiment]
name = "dns"
duration = "1s"

[[traffic_groups]]
name = "main"
protocol = "dns"
target = "127.0.0.1:53"
threads = [0]
connections_per_thread = 1
protocol_config = {protocol_config}

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "results/test.json"
"#
            );
            let mut config: ProfileConfig = toml::from_str(&profile).unwrap();
            config.validate().map_err(|error| format!("{error:#}"))
        };
        profile(r#"{ names = [{ name = "a.test." }], qtypes = [{ qtype = "MX" }] }"#).unwrap();
        profile(r#"{ queries = [{ name = "a.test.", qtype = "MX", weight = 2 }] }"#).unwrap();
        for (protocol_config, expected) in [
            ("{}", "names must list at least one entry"),
            (r#"{ names = [{ name = "a..test" }] }"#, "empty label"),
            (
                r#"{ names = [{ name = "a.test" }], qtypes = [{ qtype = "AXFR" }] }"#,
                "out of scope",
            ),
            (r#"{ names = [{ pattern = "{key}.test" }] }"#, "a pattern needs keys"),
            (r#"{ names = [{ name = "a.test" }], edns = { udp_size = 100 } }"#, ">= 512"),
            (r#"{ names = [{ name = "a.test" }], nxdomain = "ignore" }"#, "unknown variant"),
            (
                r#"{ queries = [{ name = "a.test", qtype = "A" }], qtypes = [{ qtype = "A" }] }"#,
                "set either queries, or names and qtypes",
            ),
            (r#"{ queries = [{ name = "a.test" }] }"#, "missing field `qtype`"),
            (
                r#"{ queries = [{ name = "a.test", qtype = "A", type = "A" }] }"#,
                "unknown field",
            ),
        ] {
            let error = profile(protocol_config).unwrap_err();
            assert!(error.contains(expected), "{protocol_config}: {error}");
        }
    }

    #[test]
    fn request_timeout_is_parsed_and_checked() {
        let config = udp_profile("xylem-echo", "udp", r#"request_timeout = "250ms""#).unwrap();
        let group = &config.traffic_groups[0];
        assert_eq!(group.effective_request_timeout(), Some(Duration::from_millis(250)));
        let error = udp_profile("xylem-echo", "tcp", r#"request_timeout = "250ms""#).unwrap_err();
        assert!(error.to_string().contains("only transport 'udp'"), "{error}");
        let error = udp_profile("xylem-echo", "udp", r#"request_timeout = "0s""#).unwrap_err();
        assert!(error.to_string().contains("request_timeout must be > 0"), "{error}");
    }

    const KERNEL: &str = r#"timestamps = "kernel""#;
    const HARDWARE: &str = r#"timestamps = { hardware = "data0" }"#;

    #[test]
    fn timestamps_parse_for_tcp_and_udp_and_default_to_user() {
        use TimestampSourceConfig::{Hardware, Kernel, User};
        for transport in ["tcp", "udp"] {
            let config = udp_profile("xylem-echo", transport, "").unwrap();
            assert_eq!(config.traffic_groups[0].timestamps, User);
            for (line, expected) in [
                (r#"timestamps = "user""#, User),
                (KERNEL, Kernel),
                (HARDWARE, Hardware("data0".to_string())),
            ] {
                // Validation does not probe the interface: that is the run's job
                let result = udp_profile("xylem-echo", transport, line);
                if cfg!(target_os = "linux") || expected.is_user() {
                    assert_eq!(result.unwrap().traffic_groups[0].timestamps, expected);
                } else {
                    let error = result.unwrap_err().to_string();
                    assert!(error.contains("needs Linux"), "{error}");
                }
            }
        }
        for line in [
            r#"timestamps = "nic""#,
            r#"timestamps = "hardware""#,
            r#"timestamps = { hardware = 1 }"#,
            r#"timestamps = { software = "lo" }"#,
            "timestamps = true",
        ] {
            let error = udp_profile("xylem-echo", "tcp", line).unwrap_err();
            assert!(format!("{error:#}").contains("timestamps"), "{line}: {error:#}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn timestamps_round_trip_and_the_default_is_not_written() {
        let config = udp_profile("xylem-echo", "tcp", "").unwrap();
        let value = toml::Value::try_from(&config).unwrap();
        assert!(value["traffic_groups"][0].get("timestamps").is_none());
        for line in [KERNEL, HARDWARE] {
            let config = udp_profile("xylem-echo", "udp", line).unwrap();
            let value = toml::Value::try_from(&config).unwrap();
            let parsed: ProfileConfig = value.try_into().unwrap();
            assert_eq!(parsed.traffic_groups[0].timestamps, config.traffic_groups[0].timestamps);
        }
        assert_eq!(
            config.traffic_groups[0].timestamps.to_string(),
            r#""user""#,
            "written as in a profile"
        );
        let hardware = udp_profile("xylem-echo", "tcp", HARDWARE).unwrap();
        assert_eq!(hardware.traffic_groups[0].timestamps.to_string(), r#"{ hardware = "data0" }"#);
    }

    #[test]
    fn timestamps_are_rejected_for_unix_and_ntcp() {
        for line in [KERNEL, HARDWARE] {
            let error = udp_profile("xylem-echo", "unix", line).unwrap_err().to_string();
            assert!(error.contains("only transports 'tcp' and 'udp' support"), "{error}");
            assert!(error.contains("'unix' has no kernel timestamps"), "{error}");
            // ntcp is a transport only in builds with its feature
            let error = udp_profile("xylem-echo", "ntcp", line).unwrap_err().to_string();
            if ntcp::SUPPORTED {
                assert!(error.contains("'ntcp' has no kernel timestamps"), "{error}");
                assert!(error.contains("\"nic\" with ntcp.backend = \"dpdk\""), "{error}");
            }
        }
        udp_profile("xylem-echo", "unix", r#"timestamps = "user""#).unwrap();
    }

    #[test]
    fn nic_timestamps_are_only_for_ntcp() {
        for transport in ["tcp", "udp", "unix"] {
            let error = udp_profile("xylem-echo", transport, r#"timestamps = "nic""#)
                .unwrap_err()
                .to_string();
            assert!(error.contains("only transport 'ntcp' with backend \"dpdk\""), "{error}");
        }
    }

    #[test]
    fn rdma_needs_its_feature() {
        let result = udp_profile("xylem-echo", "rdma", "");
        if rdma::SUPPORTED {
            assert_eq!(result.unwrap().traffic_groups[0].transport, "rdma");
        } else {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("built without RDMA support"), "{error}");
            assert!(error.contains("--features rdma"), "{error}");
        }
    }

    #[test]
    fn rdma_slots_fit_the_wire_format() {
        let slots = |value: &str| toml::from_str::<RdmaConfig>(&format!("slots = {value}"));
        assert_eq!(toml::from_str::<RdmaConfig>("").unwrap().slots, None);
        assert_eq!(slots("65535").unwrap().slots.unwrap().get(), 65535);
        for value in ["0", "65536", "-1"] {
            assert!(slots(value).is_err(), "{value}");
        }
    }

    #[test]
    fn rdma_messages_fit_the_wire_format() {
        let check = |text: &str| toml::from_str::<RdmaConfig>(text).unwrap().validate();
        check("max_message = 64\nwait_limit = 0").unwrap();
        let error = check("max_message = 63").unwrap_err().to_string();
        assert!(error.contains("rdma.max_message is 63, but must be at least 64"), "{error}");
    }

    #[test]
    fn rdma_rejects_what_it_cannot_do() {
        if !rdma::SUPPORTED {
            return;
        }
        for (line, message) in [
            (KERNEL, "'rdma' has no kernel timestamps"),
            (HARDWARE, "'rdma' has no kernel timestamps"),
            (r#"timestamps = "nic""#, "transport 'rdma' has none, only \"user\""),
            (
                "max_requests_per_connection = 5",
                "max_requests_per_connection is only supported on the tcp and ntcp transports",
            ),
            (r#"request_timeout = "1s""#, "never times out requests"),
        ] {
            let error = udp_profile("xylem-echo", "rdma", line).unwrap_err().to_string();
            assert!(error.contains(message), "{line}: {error}");
        }
        udp_profile("xylem-echo", "rdma", r#"timestamps = "user""#).unwrap();
    }

    #[test]
    fn timestamps_errors_are_reported_with_the_other_errors() {
        let extra = format!("{KERNEL}\nmax_pending_per_connection = 0");
        let error = udp_profile("xylem-echo", "unix", &extra).unwrap_err().to_string();
        assert!(error.starts_with("The profile has 2 errors:\n"), "{error}");
        assert!(error.contains("'unix' has no kernel timestamps"), "{error}");
        assert!(error.contains("max_pending_per_connection must be > 0"), "{error}");
        // An invalid transport is reported alone, without a timestamps error
        let error = udp_profile("xylem-echo", "pigeon", KERNEL).unwrap_err().to_string();
        assert!(error.starts_with("Invalid transport 'pigeon'"), "{error}");
        assert!(!error.contains("timestamps"), "{error}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn hardware_interface_names_are_checked() {
        // As TOML strings
        for name in [r#""""#, r#""sixteen-chars-xx""#, r#""eth/0""#, r#""eth 0""#, r#""a\u0000b""#]
        {
            let line = format!("timestamps = {{ hardware = {name} }}");
            let error = udp_profile("xylem-echo", "tcp", &line).unwrap_err().to_string();
            assert!(error.contains("is not a network interface name"), "{name}: {error}");
        }
        udp_profile("xylem-echo", "tcp", r#"timestamps = { hardware = "fifteen-chars-x" }"#)
            .unwrap();
    }

    #[test]
    fn groups_sharing_a_thread_must_share_timestamps() {
        let profile = |second: &str, threads: &str| {
            let mut config = udp_profile("xylem-echo", "tcp", "").unwrap();
            let mut value = toml::Value::try_from(&config).unwrap();
            let mut group = value["traffic_groups"][0].clone();
            group["name"] = toml::Value::String("second".into());
            group["threads"] =
                toml::from_str::<toml::Value>(&format!("t = {threads}")).unwrap()["t"].clone();
            if let Some(timestamps) =
                toml::from_str::<toml::Value>(second).unwrap().get("timestamps")
            {
                group.as_table_mut().unwrap().insert("timestamps".into(), timestamps.clone());
            }
            value["traffic_groups"].as_array_mut().unwrap().push(group);
            config = value.try_into().unwrap();
            config.validate()
        };
        let error = profile(KERNEL, "[0]").unwrap_err().to_string();
        assert!(error.contains("Thread 0 has mixed timestamp sources"), "{error}");
        assert!(error.contains(r#"group 0 'main' uses "user""#), "{error}");
        assert!(error.contains(r#"group 1 'second' uses "kernel""#), "{error}");
        // On other threads, or with the same source, groups may differ or agree
        let other_thread = profile(KERNEL, "[1]");
        assert_eq!(other_thread.is_ok(), cfg!(target_os = "linux"), "{other_thread:?}");
        profile(r#"timestamps = "user""#, "[0]").unwrap();
    }

    #[test]
    fn on_error_defaults_to_count_and_accepts_abort() {
        use xylem_core::traffic_group::OnError;
        let config = udp_profile("xylem-echo", "tcp", "").unwrap();
        assert_eq!(config.traffic_groups[0].on_error, OnError::Count);
        let config = udp_profile("xylem-echo", "tcp", r#"on_error = "abort""#).unwrap();
        assert_eq!(config.traffic_groups[0].on_error, OnError::Abort);
        let error = udp_profile("xylem-echo", "tcp", r#"on_error = "ignore""#).unwrap_err();
        assert!(error.to_string().contains("unknown variant `ignore`"), "{error}");
    }

    #[test]
    fn scan_search_options_and_timing() {
        let mut config = redis_bench_profile();
        config.traffic_groups.truncate(1);
        config.outcome = Some(toml::from_str("max_backlog_growth = 0.001").unwrap());
        let check = |scan: &str, seconds, bucket_ms| -> Result<ScanConfig> {
            let mut profile = config.clone();
            profile.experiment.duration = Some(Duration::from_secs(seconds));
            profile.stats.bucket_duration = Duration::from_millis(bucket_ms);
            profile.scan = Some(toml::from_str(scan).unwrap());
            profile.validate()?;
            Ok(profile.scan.unwrap())
        };

        let search = "search_from = 1000.0\naccuracy = 0.05";
        let scan = check(search, 60, 1000).unwrap();
        assert_eq!(scan.peak_hint, None);
        assert!(!scan.check_carryover);
        assert!(check(search, 48, 1000).is_err());
        assert!(check(search, 60, 500).is_err());
        assert!(check("peak_hint = 2000.0\naccuracy = 0.05", 60, 1000).is_err());
        for value in ["0.0", "-1.0", "inf", "nan"] {
            let error = check(&format!("{search}\npeak_hint = {value}"), 60, 1000).unwrap_err();
            assert!(error.to_string().contains("peak_hint"), "{value}: {error}");
        }

        let rates = "rates = [1000.0]\naccuracy = 0.05";
        check(rates, 96, 1000).unwrap();
        assert!(check(rates, 60, 1000).is_err());
        for option in ["peak_hint = 2000.0", "check_carryover = true"] {
            check(&format!("{search}\n{option}"), 60, 1000).unwrap();
            assert!(check(&format!("{rates}\n{option}"), 96, 1000).is_err(), "{option}");
        }
    }

    #[test]
    fn scan_allows_depth_two_stream_sends_but_rejects_tcp_reconnects() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for dispatch in ["connection", "group"] {
            for (scan, duration) in [
                ("", "48s"),
                ("scan = { rates = [1000.0] }", "48s"),
                ("scan = { search_from = 1000.0, accuracy = 0.05 }", "60s"),
            ] {
                let load = |protocol: &str, option: &str| {
                    let text = format!(
                        r#"
{scan}
experiment = {{ name = "outcome", duration = "{duration}" }}
stats = {{ bucket_duration = "1s", include_records = true }}
outcome = {{ max_backlog_growth = 0.001 }}
output = {{ format = "json", file = "out.json" }}
[[traffic_groups]]
name = "test"
target = "127.0.0.1:1"
protocol = "{protocol}"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 2
traffic_policy = {{ type = "fixed-rate", rate = 1000.0, dispatch = "{dispatch}" }}
{option}
"#
                    );
                    std::fs::write(file.path(), text).unwrap();
                    ProfileConfig::from_file_with_overrides(file.path(), &[])
                };
                let stream = load("stream", "protocol_config = { direction = 'send' }").unwrap();
                assert!(matches!(stream.protocol_configs.as_slice(), [ProtocolConfig::Stream(s)]
                    if s.direction == xylem_protocols::StreamDirection::Send && s.bytes.is_none()));
                let group = &stream.traffic_groups[0];
                assert_eq!(group.max_pending_per_connection, 2);
                assert_eq!(group.traffic_policy.dispatch().to_string(), dispatch);

                let echo = load("xylem-echo", "max_requests_per_connection = 1");
                if scan.is_empty() {
                    let echo = echo.unwrap();
                    let group = &echo.traffic_groups[0];
                    assert_eq!(group.max_requests_per_connection, Some(1));
                    assert_eq!(group.max_pending_per_connection, 2);
                } else {
                    let err = echo.unwrap_err().to_string();
                    assert!(err.contains("persistent tcp"), "{err}");
                }
            }
        }
    }

    #[test]
    fn max_requests_per_connection_and_http_keep_alive_are_validated() {
        // Default is None (persistent connections)
        let config = udp_profile("xylem-echo", "tcp", "").unwrap();
        assert_eq!(config.traffic_groups[0].max_requests_per_connection, None);

        // max_requests_per_connection = 0 is rejected
        let error =
            udp_profile("xylem-echo", "tcp", "max_requests_per_connection = 0").unwrap_err();
        assert!(
            error.to_string().contains("max_requests_per_connection must be >= 1"),
            "{error}"
        );

        // Transports other than tcp and ntcp reject max_requests_per_connection
        for transport in ["udp", "unix"] {
            let error = udp_profile("xylem-echo", transport, "max_requests_per_connection = 1")
                .unwrap_err();
            assert!(
                error.to_string().contains(
                    "max_requests_per_connection is only supported on the tcp and ntcp transports"
                ),
                "{transport}: {error}"
            );
        }

        // HTTP helper
        let http_profile = |extra_group: &str, extra_proto: &str| {
            let toml = format!(
                r#"
[experiment]
name = "http-close"
duration = "1s"

[output]
format = "human"
file = "out.json"

[[traffic_groups]]
name = "api"
protocol = "http"
target = "127.0.0.1:8080"
transport = "tcp"
threads = [0]
connections_per_thread = 1
{extra_group}
traffic_policy = {{ type = "closed-loop" }}
protocol_config = {{ method = "GET", path = "/"{extra_proto} }}
"#
            );
            let mut config: ProfileConfig = toml::from_str(&toml).unwrap();
            config.validate()?;
            Ok::<_, anyhow::Error>(config)
        };

        // keep_alive = false without max_requests_per_connection = 1 fails
        for extra_group in ["", "max_requests_per_connection = 2"] {
            let error = http_profile(extra_group, ", keep_alive = false").unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("HTTP keep_alive = false requires max_requests_per_connection = 1"),
                "{extra_group}: {error}"
            );
        }

        // keep_alive = false with max_requests_per_connection = 1 succeeds
        let config =
            http_profile("max_requests_per_connection = 1", ", keep_alive = false").unwrap();
        assert_eq!(config.traffic_groups[0].max_requests_per_connection, Some(1));
        assert!(matches!(
            &config.protocol_configs[0],
            ProtocolConfig::Http(http) if !http.keep_alive
        ));

        // keep_alive = true (default) with max_requests_per_connection >= 1 succeeds
        let config = http_profile("max_requests_per_connection = 5", "").unwrap();
        assert_eq!(config.traffic_groups[0].max_requests_per_connection, Some(5));
    }

    #[test]
    fn memcached_udp_values_must_fit_one_datagram() {
        let max = xylem_protocols::memcached::MAX_UDP_VALUE_SIZE;
        let at = |size: usize| {
            let config = udp_profile("memcached-ascii", "udp", "").unwrap();
            let mut value = toml::Value::try_from(&config).unwrap();
            value["traffic_groups"][0]["protocol_config"]["keys"]["value_size"] =
                toml::Value::Integer(size as i64);
            let mut config: ProfileConfig = value.try_into().unwrap();
            config.validate()
        };
        at(max).unwrap();
        let error = at(max + 1).unwrap_err().to_string();
        assert!(error.contains("does not fit one memcached UDP datagram"), "{error}");

        // Every size a value_size distribution can draw, and multi-gets
        let with = |protocol_config: serde_json::Value| {
            let config = udp_profile("memcached-binary", "udp", "").unwrap();
            let mut value = toml::Value::try_from(&config).unwrap();
            let extra: toml::Value = serde_json::from_value(protocol_config).unwrap();
            let pc = value["traffic_groups"][0]["protocol_config"].as_table_mut().unwrap();
            pc.extend(extra.as_table().unwrap().clone());
            let mut config: ProfileConfig = value.try_into().unwrap();
            config.validate()
        };
        let weighted = |size: usize| {
            serde_json::json!({ "value_size": { "strategy": "weighted",
                "sizes": [{ "size": 1, "weight": 1.0 }, { "size": size, "weight": 0.001 }] } })
        };
        with(weighted(max)).unwrap();
        let error = with(weighted(max + 1)).unwrap_err().to_string();
        assert!(error.contains(&format!("value size {} does not fit", max + 1)), "{error}");
        let insert_fixed = |size: usize| serde_json::json!({ "insert_phase": { "key_count": 10, "value_size": size } });
        with(insert_fixed(max)).unwrap();
        let error = with(insert_fixed(max + 1)).unwrap_err().to_string();
        assert!(error.contains(&format!("value size {} does not fit", max + 1)), "{error}");
        let insert_dist = |size: usize| {
            serde_json::json!({ "insert_phase": { "key_count": 10, "value_size": {
                "strategy": "weighted",
                "sizes": [{ "size": 1, "weight": 1.0 }, { "size": size, "weight": 0.001 }]
            } } })
        };
        with(insert_dist(max)).unwrap();
        let error = with(insert_dist(max + 1)).unwrap_err().to_string();
        assert!(error.contains(&format!("value size {} does not fit", max + 1)), "{error}");
        let mix = |name: &str| {
            serde_json::json!({ "operations": { "strategy": "weighted", "commands": [
                { "name": "get", "weight": 1.0 }, { "name": name, "weight": 1.0 }] } })
        };
        with(mix("delete")).unwrap();
        let error = with(mix("mget")).unwrap_err().to_string();
        assert!(error.contains("mget is not supported over UDP"), "{error}");
    }

    #[test]
    fn memcached_verify_needs_the_ascii_dialect_over_a_stream() {
        let check = |protocol, transport| {
            udp_profile(protocol, transport, "protocol_config.verify = true")
                .map_err(|error| format!("{error:#}"))
        };
        check("memcached-ascii", "tcp").unwrap();
        let error = check("memcached-binary", "tcp").unwrap_err();
        assert!(error.contains("'main'"), "{error}");
        assert!(error.contains("verify mode supports only memcached-ascii"), "{error}");
        let error = check("memcached-ascii", "udp").unwrap_err();
        assert!(error.contains("'main'"), "{error}");
        assert!(error.contains("verify mode is not supported over UDP"), "{error}");
    }

    #[test]
    fn test_config_validation_missing_target() {
        let profile_without_target = r#"
[experiment]
name = "no-target-test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = ""
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "results/test.json"
"#;

        use std::io::Write;
        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(profile_without_target.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let mut config = ProfileConfig::from_file(tmpfile.path()).unwrap();

        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("must have a target address"));
    }

    #[test]
    fn a_warmup_ramp_must_end_within_the_warmup_and_start_at_most_at_the_rate() {
        let parse = |warmup: &str, traffic_policy: &str| {
            toml::from_str::<ProfileConfig>(&format!(
                r#"
[experiment]
name = "ramp-test"
duration = "10s"
{warmup}

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
{traffic_policy}

[output]
format = "json"
file = "/tmp/test.json"
"#
            ))
        };
        let poisson =
            |ramp: &str| format!("type = \"poisson\"\nrate = 1000.0\nwarmup_ramp = {ramp}");
        let warmup = "warmup = \"4s\"";

        for ramp in [
            "{ start_rate = 50.0, duration = \"2s\" }",
            "{ start_rate = 0, duration = \"4s\" }",
            "{ start_rate = 1000.0, duration = \"1ms\" }",
        ] {
            for dispatch in ["connection", "group"] {
                let policy = format!("{}\ndispatch = \"{dispatch}\"", poisson(ramp));
                parse(warmup, &policy).unwrap().validate().expect(ramp);
            }
        }

        let start_rate = "start_rate must be from 0 to the policy's rate";
        let duration = "duration must be > 0 and at most experiment.warmup";
        for (warmup, ramp, error) in [
            (warmup, "{ start_rate = -1.0, duration = \"2s\" }", start_rate.to_string()),
            (warmup, "{ start_rate = 1000.5, duration = \"2s\" }", start_rate.to_string()),
            (warmup, "{ start_rate = nan, duration = \"2s\" }", start_rate.to_string()),
            (warmup, "{ start_rate = inf, duration = \"2s\" }", start_rate.to_string()),
            (warmup, "{ start_rate = 50.0, duration = \"0s\" }", format!("{duration} (4s)")),
            (
                warmup,
                "{ start_rate = 50.0, duration = \"4001ms\" }",
                format!("{duration} (4s)"),
            ),
            // Without a warm-up there is nothing to ramp in
            ("", "{ start_rate = 50.0, duration = \"2s\" }", format!("{duration} (0ns)")),
        ] {
            let found =
                parse(warmup, &poisson(ramp)).unwrap().validate().expect_err(ramp).to_string();
            let expected = format!("Traffic group 0 'main' traffic_policy.warmup_ramp.{error}");
            assert_eq!(found, expected, "{ramp}");
        }

        // Unknown and missing keys, and the key under another policy
        for policy in [
            poisson("{ start_rate = 50.0, duration = \"2s\", end_rate = 5.0 }"),
            poisson("{ start_rate = 50.0 }"),
            poisson("{ duration = \"2s\" }"),
            "type = \"fixed-rate\"\nrate = 1000.0\n\
             warmup_ramp = { start_rate = 50.0, duration = \"2s\" }"
                .to_string(),
            "type = \"closed-loop\"\nwarmup_ramp = { start_rate = 50.0, duration = \"2s\" }"
                .to_string(),
        ] {
            assert!(parse(warmup, &policy).is_err(), "{policy}");
        }
    }

    #[test]
    fn test_validation_rejects_non_positive_rate() {
        let profile = |traffic_policy: &str| -> ProfileConfig {
            let toml_str = format!(
                r#"
[experiment]
name = "rate-test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
{traffic_policy}

[output]
format = "json"
file = "/tmp/test.json"
"#
            );
            toml::from_str(&toml_str).expect("TOML should parse")
        };

        let rejected = [
            ("type = \"fixed-rate\"\nrate = 0", "traffic_policy.rate"),
            ("type = \"fixed-rate\"\nrate = -1.0", "traffic_policy.rate"),
            ("type = \"fixed-rate\"\nrate = nan", "traffic_policy.rate"),
            ("type = \"poisson\"\nrate = 0", "traffic_policy.rate"),
            (
                "type = \"adaptive\"\ninitial_rate = 0\ntarget_latency_us = 1000",
                "traffic_policy.initial_rate",
            ),
            (
                "type = \"adaptive\"\ninitial_rate = 1000.0\ntarget_latency_us = 1000\nmin_rate = 0",
                "traffic_policy.min_rate",
            ),
            (
                "type = \"adaptive\"\ninitial_rate = 1000.0\ntarget_latency_us = 1000\nmax_rate = 0",
                "traffic_policy.max_rate",
            ),
        ];
        for (traffic_policy, field) in rejected {
            let err = profile(traffic_policy).validate().expect_err(traffic_policy).to_string();
            assert_eq!(err, format!("Traffic group 0 'main' {field} must be > 0"));
        }

        // Positive rates pass, and a pattern policy may pause at zero.
        let accepted = [
            "type = \"fixed-rate\"\nrate = 1000.0",
            "type = \"poisson\"\nrate = 1000.0",
            "type = \"adaptive\"\ninitial_rate = 1000.0\ntarget_latency_us = 1000",
            "type = \"ramp\"\nstart_rate = 0\nend_rate = 1000.0\nduration = \"5s\"",
        ];
        for traffic_policy in accepted {
            profile(traffic_policy).validate().expect(traffic_policy);
        }
    }

    #[test]
    fn test_invalid_config_validation() {
        let config = ProfileConfig::from_file("../tests/redis/redis-get-zipfian.toml")
            .expect("Failed to load profile");

        assert_eq!(config.experiment.name, "redis-get-zipfian");
    }

    #[test]
    fn test_key_generation_conversion() {
        let config = ProfileConfig::from_file("../tests/redis/redis-get-zipfian.toml")
            .expect("Failed to load profile");

        let keys_config = get_keys_config(&config.traffic_groups[0])
            .expect("Expected keys config in protocol_config");

        let key_gen = keys_config
            .to_key_gen(config.experiment.seed)
            .expect("Failed to convert to KeyGeneration");

        match key_gen {
            KeyGeneration::Zipfian(_) => {}
            _ => panic!("Expected Zipfian distribution"),
        }
    }

    #[test]
    fn test_value_size_extraction() {
        let config = ProfileConfig::from_file("../tests/redis/redis-get-zipfian.toml")
            .expect("Failed to load profile");

        let keys_config = get_keys_config(&config.traffic_groups[0])
            .expect("Expected keys config in protocol_config");
        let value_size = keys_config.value_size();
        assert_eq!(value_size, 64);
    }

    #[test]
    fn test_seed_reproducibility() {
        let config = ProfileConfig::from_file("../tests/redis/redis-get-zipfian.toml")
            .expect("Failed to load profile");

        let master_seed = config.experiment.seed;
        assert_eq!(master_seed, Some(42));

        let keys = get_keys_config(&config.traffic_groups[0])
            .expect("Expected keys config in protocol_config");

        let key_gen1 = keys.to_key_gen(master_seed).expect("Failed to create key generation 1");
        let key_gen2 = keys.to_key_gen(master_seed).expect("Failed to create key generation 2");

        match (&key_gen1, &key_gen2) {
            (KeyGeneration::Zipfian(_), KeyGeneration::Zipfian(_)) => {}
            _ => panic!("Expected Zipfian distribution"),
        }
    }

    #[test]
    fn test_all_key_strategies() {
        let sequential_config = r#"
[experiment]
name = "test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 100
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "test.json"
"#;

        use std::io::Write;
        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(sequential_config.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let config = ProfileConfig::from_file(tmpfile.path()).unwrap();
        let keys_config = get_keys_config(&config.traffic_groups[0]).unwrap();
        let key_gen = keys_config.to_key_gen(None).unwrap();

        match key_gen {
            KeyGeneration::Sequential { start, .. } => {
                assert_eq!(start, 100);
            }
            _ => panic!("Expected Sequential"),
        }

        let random_config = sequential_config.replace(
            r#"strategy = "sequential"
start = 100"#,
            r#"strategy = "random"
max = 10000"#,
        );

        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(random_config.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let config = ProfileConfig::from_file(tmpfile.path()).unwrap();
        let keys_config = get_keys_config(&config.traffic_groups[0]).unwrap();
        let key_gen = keys_config.to_key_gen(Some(12345)).unwrap();

        match key_gen {
            KeyGeneration::Random { max, .. } => {
                assert_eq!(max, 10000);
            }
            _ => panic!("Expected Random"),
        }

        let rr_config = sequential_config.replace(
            r#"strategy = "sequential"
start = 100"#,
            r#"strategy = "round-robin"
max = 5000"#,
        );

        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(rr_config.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let config = ProfileConfig::from_file(tmpfile.path()).unwrap();
        let keys_config = get_keys_config(&config.traffic_groups[0]).unwrap();
        let key_gen = keys_config.to_key_gen(None).unwrap();

        match key_gen {
            KeyGeneration::RoundRobin { max, .. } => {
                assert_eq!(max, 5000);
            }
            _ => panic!("Expected RoundRobin"),
        }
    }

    #[test]
    fn test_all_protocols_valid() {
        let protocols = vec!["redis", "memcached-binary", "memcached-ascii", "http", "xylem-echo"];

        for protocol in protocols {
            // http and xylem-echo take no keys
            let keys = match protocol {
                "http" | "xylem-echo" => "",
                _ => "[traffic_groups.protocol_config.keys]\nstrategy = \"sequential\"\nvalue_size = 64",
            };
            let config_str = format!(
                r#"
[experiment]
name = "test-{protocol}"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "{protocol}"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 1

{keys}

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "test.json"
"#
            );

            use std::io::Write;
            let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
            tmpfile.write_all(config_str.as_bytes()).unwrap();
            tmpfile.flush().unwrap();

            let config = ProfileConfig::from_file(tmpfile.path())
                .unwrap_or_else(|_| panic!("Failed to parse config for protocol: {}", protocol));
            assert_eq!(config.traffic_groups[0].protocol.as_str(), protocol);
        }
    }

    #[test]
    fn test_invalid_protocol() {
        let config_str = r#"
[experiment]
name = "test-invalid"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "invalid_protocol"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "test.json"
"#;

        use std::io::Write;
        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(config_str.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let mut config = ProfileConfig::from_file(tmpfile.path()).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Invalid") && err_msg.contains("protocol"),
            "Error message should contain 'Invalid' and 'protocol', got: {}",
            err_msg
        );
    }

    #[test]
    fn test_duration_parsing() {
        let config_str = r#"
[experiment]
name = "test-duration"
duration = "2m30s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "test.json"
"#;

        use std::io::Write;
        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(config_str.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let config = ProfileConfig::from_file(tmpfile.path()).unwrap();
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(150)));
    }

    #[test]
    fn experiment_durations_default_when_missing_and_are_written_as_text() {
        let config: ExperimentConfig = toml::from_str("name = \"defaults\"").unwrap();
        assert_eq!(config.duration, None);
        assert_eq!(config.warmup, Duration::ZERO);
        assert_eq!(config.idle_hold, Duration::ZERO);
        assert_eq!(config.drain_timeout, Duration::from_secs(1));
        assert_eq!(config.setup_timeout, Duration::from_secs(10));
        assert_eq!(config.tx_timestamp_timeout, Duration::from_millis(10));
        let written = toml::Value::try_from(&config).unwrap();
        assert!(written.get("duration").is_none(), "{written}");
        assert_eq!(written["warmup"].as_str(), Some("0s"));
        assert_eq!(written["tx_timestamp_timeout"].as_str(), Some("10ms"));

        let config: ExperimentConfig =
            toml::from_str("name = \"set\"\nduration = \"90 seconds\"\nwarmup = \"1.5s\"").unwrap();
        assert_eq!(config.duration, Some(Duration::from_secs(90)));
        assert_eq!(config.warmup, Duration::from_millis(1_500));
        let written = toml::Value::try_from(&config).unwrap();
        assert_eq!(written["duration"].as_str(), Some("1m 30s"));
        assert_eq!(written["warmup"].as_str(), Some("1s 500ms"));

        let path = "../tests/redis/redis-bench.toml";
        let set = ["experiment.duration=30x".to_string()];
        let error = ProfileConfig::from_file_with_overrides(path, &set).unwrap_err();
        assert!(format!("{error:#}").contains("unknown unit \"x\""), "{error:#}");
    }

    #[test]
    fn test_seed_none_vs_some() {
        let no_seed_config = r#"
[experiment]
name = "no-seed"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = 1

[traffic_groups.protocol_config.keys]
strategy = "random"
max = 1000
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "test.json"
"#;

        use std::io::Write;
        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(no_seed_config.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let config = ProfileConfig::from_file(tmpfile.path()).unwrap();
        assert_eq!(config.experiment.seed, None);

        let with_seed = no_seed_config.replace(
            r#"[experiment]
name = "no-seed"
duration = "10s""#,
            r#"[experiment]
name = "with-seed"
seed = 999
duration = "10s""#,
        );

        let mut tmpfile = tempfile::NamedTempFile::new().unwrap();
        tmpfile.write_all(with_seed.as_bytes()).unwrap();
        tmpfile.flush().unwrap();

        let config = ProfileConfig::from_file(tmpfile.path()).unwrap();
        assert_eq!(config.experiment.seed, Some(999));

        let config = ProfileConfig::from_file_with_overrides(
            tmpfile.path(),
            &["experiment.seed=12345".to_string()],
        )
        .unwrap();
        assert_eq!(config.experiment.seed, Some(12345));
    }

    #[test]
    fn test_set_simple_field() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &["experiment.seed=42".to_string()],
        )
        .unwrap();
        assert_eq!(config.experiment.seed, Some(42));
    }

    #[test]
    fn test_set_nested_field() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &["traffic_groups.0.protocol_config.keys.n=5000".to_string()],
        )
        .unwrap();

        let keys_config = get_keys_config(&config.traffic_groups[0]);
        match keys_config {
            Some(KeysConfig::Zipfian { n, .. }) => {
                assert_eq!(n, 5000);
            }
            _ => panic!("Expected Zipfian keys config"),
        }
    }

    #[test]
    fn test_set_array_index() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-bench.toml",
            &["traffic_groups.0.sampling_policy.type=unlimited".to_string()],
        )
        .unwrap();

        match &config.traffic_groups[0].sampling_policy {
            SamplingPolicy::Unlimited => {}
            _ => panic!("Expected Unlimited sampling policy after override"),
        }
    }

    #[test]
    fn test_set_array_value() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-bench.toml",
            &["traffic_groups.0.threads=[0,1,2,3]".to_string()],
        )
        .unwrap();

        assert_eq!(config.traffic_groups[0].threads, vec![0, 1, 2, 3]);
    }

    #[test]
    fn test_set_multiple_overrides() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &[
                "traffic_groups.0.target=192.168.1.100:6379".to_string(),
                "experiment.duration=5m".to_string(),
                "experiment.seed=999".to_string(),
                "traffic_groups.0.connections_per_thread=8".to_string(),
            ],
        )
        .unwrap();

        assert_eq!(config.traffic_groups[0].target, "192.168.1.100:6379");
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(300)));
        assert_eq!(config.experiment.seed, Some(999));
        assert_eq!(config.traffic_groups[0].connections_per_thread, 8);
    }

    #[test]
    fn test_set_type_inference_integer() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &["experiment.seed=12345".to_string()],
        )
        .unwrap();
        assert_eq!(config.experiment.seed, Some(12345));
    }

    #[test]
    fn test_set_type_inference_float() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-bench.toml",
            &["traffic_groups.1.sampling_policy.rate=0.75".to_string()],
        )
        .expect("Failed to load redis-bench.toml with overrides");

        match &config.traffic_groups[1].sampling_policy {
            SamplingPolicy::Limited { rate, .. } => {
                assert!((rate - 0.75).abs() < 0.001, "Expected 75% sampling rate");
            }
            _ => panic!("Expected Limited sampling policy"),
        }
    }

    #[test]
    fn test_set_type_inference_boolean() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &["stats.include_records=true".to_string()],
        )
        .unwrap();
        assert!(config.stats.include_records);
    }

    #[test]
    fn test_set_type_inference_string() {
        // The Redis protocol_config does not fit http, so replace it too
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &[
                "traffic_groups.0.protocol=http".to_string(),
                "traffic_groups.0.protocol_config={}".to_string(),
            ],
        )
        .unwrap();
        assert_eq!(config.traffic_groups[0].protocol, "http");
    }

    #[test]
    fn test_set_invalid_path() {
        let result = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &["nonexistent.field=value".to_string()],
        );
        let error = format!("{:#}", result.unwrap_err());
        assert!(
            error.starts_with(
                "Invalid --set nonexistent.field=value: unknown field `nonexistent` at the top level"
            ),
            "{error}"
        );
    }

    #[test]
    fn set_paths_must_name_keys_and_indexes_that_exist() {
        let path = "../tests/redis/redis-bench.toml";
        for (set, expected) in [
            (
                "experiment.duraton=1s",
                "Invalid --set experiment.duraton=1s: unknown field `duraton` in experiment \
                 (did you mean `duration`?); expected one of `busy_poll_us`, `description`, \
                 `drain_timeout`, `duration`, `idle_hold`, `name`, `numa_membind`, `seed`, \
                 `setup_timeout`, `tx_timestamp_timeout`, `warmup`",
            ),
            ("experimnt.seed=1", "unknown field `experimnt` at the top level (did you mean `experiment`?)"),
            ("traffic_groups.1.traffic_policy.rat=5", "in traffic_groups[1].traffic_policy (did you mean `rate`?)"),
            (
                "traffic_groups.0.protocol_config.keys.thetaa=1",
                "unknown field `thetaa` in traffic_groups[0].protocol_config.keys (did you mean `theta`?)",
            ),
            // The keys of the group's protocol, not of another
            ("traffic_groups.0.protocol_config.method=GET", "unknown field `method` in traffic_groups[0].protocol_config"),
            (
                "traffic_groups.2.target=127.0.0.1:1",
                "Invalid --set traffic_groups.2.target=127.0.0.1:1: index 2 is out of bounds for \
                 traffic_groups (length: 2)",
            ),
            ("traffic_groups.0.threads.3=1", "index 3 is out of bounds for traffic_groups[0].threads (length: 1)"),
            ("experiment.name.short=x", "experiment.name is not a table"),
            ("experiment.+=x", "experiment is not an array"),
            ("stats.streaming.path=x", "stats.streaming was removed with Parquet stats streaming"),
            (
                "traffic_groups.0.sampling_rate=0.5",
                "Traffic group 0 'latency-agent': sampling_rate was replaced by sampling_policy",
            ),
        ] {
            let error = ProfileConfig::from_file_with_overrides(path, &[set.into()]).unwrap_err();
            let error = format!("{error:#}");
            assert!(error.starts_with(&format!("Invalid --set {set}: ")), "{set}: {error}");
            assert!(error.contains(expected), "{set}: {error}");
        }

        // Keys the file leaves unset, appends, tables and variant fields still work
        let config = ProfileConfig::from_file_with_overrides(
            path,
            &[
                "traffic_groups.0.threads.+=4".into(),
                "request_dump.directory=/tmp/dumps".into(),
                "traffic_groups.1.sampling_policy={ type = \"dd-sketch\" }".into(),
                "traffic_groups.0.traffic_policy.type=fixed-rate".into(),
                "traffic_groups.0.traffic_policy.rate=1000".into(),
                "traffic_groups.0.protocol_config.insert_phase.key_count=10".into(),
            ],
        )
        .unwrap();
        assert_eq!(config.traffic_groups[0].threads, vec![0, 4]);
        assert!(config.request_dump.is_some());
        assert!(matches!(
            config.traffic_groups[1].sampling_policy,
            SamplingPolicy::DdSketch { .. }
        ));
        assert!(
            matches!(config.traffic_groups[0].traffic_policy, PolicyConfig::FixedRate { rate, .. } if rate == 1000.0)
        );
    }

    /// A valid profile with every table a profile can have, and one group
    /// per protocol
    const EVERY_TABLE: &str = r#"
[experiment]
name = "every-table"
duration = "1s"

[output]
file = "/tmp/every-table.json"
html = { library = "chartjs" }

[stats]
sampling_policy = { type = "hdr-histogram" }

[request_dump]
directory = "/tmp/every-table-dumps"
rotation = { size = 1024 }

[ntcp]
endpoints = [{ ifname = "ntcp0", local_ip = "10.0.0.2" }]

[rdma]
slots = 512
max_message = 8192
wait_limit = 0

[ntcp.dpdk]
device = "0000:05:00.0"
eal_args = ["--in-memory"]
local_ips = ["10.0.0.3"]
prefix_len = 24
gateway = "10.0.0.1"

[ntcp.af_xdp]
ifname = "eth0"
mode = "generic"
local_ips = ["10.0.0.4"]
prefix_len = 24
gateway = "10.0.0.1"

[ntcp.mlx5]
device = "data1"
local_ips = ["10.0.0.5"]
prefix_len = 24
gateway = "10.0.0.1"

[thresholds]
latency = ["p99 < 1s"]
"requests.errors{group=redis}" = ["rate < 0.01"]

[validity]
skip = ["late_sends"]

[[traffic_groups]]
name = "redis"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1
traffic_policy = { type = "fixed-rate", rate = 100.0 }
sampling_policy = { type = "limited" }

[traffic_groups.protocol_config]
auth = { password = "pw" }
insert_phase = { key_count = 10 }
keys = { strategy = "zipfian", n = 10, theta = 0.99, value_size = 8 }
operations = { strategy = "weighted", commands = [{ name = "scan", weight = 1.0, params = { count = 5 } }] }

[traffic_groups.protocol_config.value_size]
strategy = "per_command"
commands = { set = { distribution = "fixed", size = 8 } }
default = { strategy = "fixed", size = 8 }

[[traffic_groups]]
name = "memcached"
protocol = "memcached-ascii"
target = "127.0.0.1:11211"
threads = [0]
connections_per_thread = 1
traffic_policy = { type = "closed-loop" }
sampling_policy = { type = "unlimited" }

[traffic_groups.protocol_config]
keys = { strategy = "round-robin", max = 10, value_size = 8 }
insert_phase = {}

[traffic_groups.protocol_config.operations]
strategy = "weighted"
commands = [{ name = "mget", weight = 1.0, params = { count = 2 } }, { name = "set", weight = 1.0 }]

[traffic_groups.protocol_config.value_size]
strategy = "weighted"
sizes = [{ size = 8, weight = 0.9 }, { size = 64, weight = 0.1 }]

[[traffic_groups]]
name = "http"
protocol = "http"
target = "127.0.0.1:80"
threads = [0]
connections_per_thread = 1
traffic_policy = { type = "closed-loop" }
protocol_config = { method = "GET" }

[[traffic_groups]]
name = "masstree"
protocol = "masstree"
target = "127.0.0.1:2117"
threads = [0]
connections_per_thread = 1
traffic_policy = { type = "closed-loop" }
protocol_config = { scan = { count = 5 }, operations = { strategy = "weighted", commands = [{ name = "scan", weight = 1.0, params = { count = 2 } }] } }

[[traffic_groups]]
name = "echo"
protocol = "xylem-echo"
target = "127.0.0.1:9999"
threads = [0]
connections_per_thread = 1
traffic_policy = { type = "closed-loop" }
protocol_config = {}
"#;

    /// Set `key = value` in the table of `profile` at the dotted `path`
    fn insert(profile: &mut toml::Value, path: &str, key: &str, value: toml::Value) {
        let mut table = profile;
        for step in path.split('.').filter(|step| !step.is_empty()) {
            table = match step.parse::<usize>() {
                Ok(index) => &mut table[index],
                Err(_) => &mut table[step],
            };
        }
        table.as_table_mut().unwrap().insert(key.into(), value);
    }

    /// `EVERY_TABLE` with `key = value` added to the table at the dotted `path`
    fn every_table_with(path: &str, key: &str, value: toml::Value) -> toml::Value {
        let mut profile: toml::Value = toml::from_str(EVERY_TABLE).unwrap();
        insert(&mut profile, path, key, value);
        profile
    }

    #[test]
    fn unknown_keys_are_rejected_at_every_level() {
        let profile: toml::Value = toml::from_str(EVERY_TABLE).unwrap();
        check_keys(&profile).unwrap();
        let mut config: ProfileConfig = toml::from_str(EVERY_TABLE).unwrap();
        config.validate().unwrap();

        for (path, location) in [
            ("", "at the top level"),
            ("experiment", "in experiment"),
            ("output", "in output"),
            ("output.html", "in output.html"),
            ("stats", "in stats"),
            ("stats.sampling_policy", "in stats.sampling_policy"),
            ("request_dump", "in request_dump"),
            ("request_dump.rotation", "in request_dump.rotation"),
            ("ntcp", "in ntcp"),
            ("ntcp.endpoints.0", "in ntcp.endpoints[0]"),
            ("rdma", "in rdma"),
            ("validity", "in validity"),
            ("traffic_groups.0", "in traffic_groups[0]"),
            // A struct variant and a unit variant of each tagged enum
            ("traffic_groups.0.traffic_policy", "in traffic_groups[0].traffic_policy"),
            ("traffic_groups.1.traffic_policy", "in traffic_groups[1].traffic_policy"),
            ("traffic_groups.0.sampling_policy", "in traffic_groups[0].sampling_policy"),
            ("traffic_groups.1.sampling_policy", "in traffic_groups[1].sampling_policy"),
            ("traffic_groups.0.protocol_config", "in traffic_groups[0].protocol_config"),
            (
                "traffic_groups.0.protocol_config.auth",
                "in traffic_groups[0].protocol_config.auth",
            ),
            (
                "traffic_groups.0.protocol_config.keys",
                "in traffic_groups[0].protocol_config.keys",
            ),
            (
                "traffic_groups.0.protocol_config.insert_phase",
                "in traffic_groups[0].protocol_config.insert_phase",
            ),
            (
                "traffic_groups.0.protocol_config.value_size",
                "in traffic_groups[0].protocol_config.value_size",
            ),
            (
                "traffic_groups.0.protocol_config.value_size.commands.set",
                "in traffic_groups[0].protocol_config.value_size.commands.set",
            ),
            (
                "traffic_groups.0.protocol_config.value_size.default",
                "in traffic_groups[0].protocol_config.value_size.default",
            ),
            (
                "traffic_groups.0.protocol_config.operations",
                "in traffic_groups[0].protocol_config.operations",
            ),
            (
                "traffic_groups.0.protocol_config.operations.commands.0",
                "in traffic_groups[0].protocol_config.operations.commands[0]",
            ),
            (
                "traffic_groups.0.protocol_config.operations.commands.0.params",
                "in traffic_groups[0].protocol_config.operations.commands[0].params",
            ),
            ("traffic_groups.1.protocol_config", "in traffic_groups[1].protocol_config"),
            (
                "traffic_groups.1.protocol_config.keys",
                "in traffic_groups[1].protocol_config.keys",
            ),
            (
                "traffic_groups.1.protocol_config.insert_phase",
                "in traffic_groups[1].protocol_config.insert_phase",
            ),
            (
                "traffic_groups.1.protocol_config.operations",
                "in traffic_groups[1].protocol_config.operations",
            ),
            (
                "traffic_groups.1.protocol_config.operations.commands.0",
                "in traffic_groups[1].protocol_config.operations.commands[0]",
            ),
            (
                "traffic_groups.1.protocol_config.operations.commands.0.params",
                "in traffic_groups[1].protocol_config.operations.commands[0].params",
            ),
            (
                "traffic_groups.1.protocol_config.value_size",
                "in traffic_groups[1].protocol_config.value_size",
            ),
            (
                "traffic_groups.1.protocol_config.value_size.sizes.0",
                "in traffic_groups[1].protocol_config.value_size.sizes[0]",
            ),
            ("traffic_groups.2.protocol_config", "in traffic_groups[2].protocol_config"),
            ("traffic_groups.3.protocol_config", "in traffic_groups[3].protocol_config"),
            (
                "traffic_groups.3.protocol_config.scan",
                "in traffic_groups[3].protocol_config.scan",
            ),
            (
                "traffic_groups.3.protocol_config.operations.commands.0.params",
                "in traffic_groups[3].protocol_config.operations.commands[0].params",
            ),
            ("traffic_groups.4.protocol_config", "in traffic_groups[4].protocol_config"),
        ] {
            let profile = every_table_with(path, "bogus", toml::Value::Integer(1));
            let error = format!("{:#}", check_keys(&profile).unwrap_err());
            let expected = format!("unknown field `bogus` {location}");
            assert!(error.starts_with(&expected), "{path}: {error}");
            // Without the key check, serde or validation rejects it too
            let text = toml::to_string(&profile).unwrap();
            let parsed = toml::from_str::<ProfileConfig>(&text).map(|mut config| config.validate());
            assert!(!matches!(parsed, Ok(Ok(()))), "{path}: accepted without the key check");
        }
    }

    #[test]
    fn removed_keys_give_their_migration_message() {
        let table = |text: &str| -> toml::Value { toml::from_str(text).unwrap() };
        let string = |text: &str| toml::Value::String(text.into());
        for (path, key, value, expected) in [
            (
                "",
                "target",
                table("address = \"x\""),
                "The top-level [target] section was removed",
            ),
            ("", "workload", table(""), "The top-level [workload] section was removed"),
            ("stats", "streaming", table("path = \"x\""), "stats.streaming was removed"),
            (
                "stats.sampling_policy",
                "type",
                string("adaptive"),
                "The adaptive sampling policy was removed",
            ),
            (
                "traffic_groups.1",
                "sampling_rate",
                toml::Value::Float(0.5),
                "Traffic group 1 'memcached': sampling_rate was replaced by sampling_policy",
            ),
            (
                "traffic_groups.0.sampling_policy",
                "type",
                string("adaptive"),
                "Traffic group 0 'redis': the adaptive sampling policy was removed",
            ),
            (
                "traffic_groups.0.protocol_config",
                "data_import",
                table("file = \"x.csv\""),
                "Traffic group 0 'redis': data_import is not supported for redis protocol. \
                 Remove protocol_config.data_import.",
            ),
        ] {
            let profile = every_table_with(path, key, value);
            let error = format!("{:#}", check_keys(&profile).unwrap_err());
            assert!(error.starts_with(expected), "{path}.{key}: {error}");
        }
    }

    #[test]
    fn validation_reports_every_independent_error() {
        let mut profile = every_table_with("experiment", "name", toml::Value::String("".into()));
        profile["experiment"]["duration"] = toml::Value::String("0s".into());
        insert(&mut profile, "output.html", "theme", toml::Value::String("dark".into()));
        profile["traffic_groups"][0]["target"] = toml::Value::String("".into());
        profile["traffic_groups"][0]["traffic_policy"]["rate"] = toml::Value::Float(0.0);
        insert(
            &mut profile,
            "traffic_groups.2",
            "transport",
            toml::Value::String("pigeon".into()),
        );
        insert(
            &mut profile,
            "traffic_groups.3.protocol_config",
            "scna",
            toml::Value::Integer(1),
        );
        let mut config: ProfileConfig = profile.try_into().unwrap();
        let error = config.validate().unwrap_err().to_string();
        let expected = [
            "The profile has 7 errors:",
            "  - output.html.theme only supports 'light'",
            "  - Experiment name cannot be empty",
            "  - Experiment duration must be > 0",
            "  - Traffic group 0 'redis' must have a target address",
            "  - Traffic group 0 'redis' traffic_policy.rate must be > 0",
            "  - Invalid transport 'pigeon' for traffic group 2 'http'. Valid options: tcp, udp, unix",
            "  - unknown field `scna` in traffic_groups[3].protocol_config (did you mean `scan`?)",
        ];
        let lines: Vec<&str> = error.lines().collect();
        assert_eq!(lines.len(), expected.len(), "{error}");
        for (line, expected) in lines.iter().zip(expected) {
            assert!(line.starts_with(expected), "{line} does not start with {expected}");
        }

        // An unknown protocol skips the checks that need the protocol
        let mut profile: toml::Value = toml::from_str(EVERY_TABLE).unwrap();
        profile["traffic_groups"][0]["protocol"] = toml::Value::String("redis-cluster".into());
        insert(
            &mut profile,
            "traffic_groups.0.protocol_config",
            "bogus",
            toml::Value::Integer(1),
        );
        let mut config: ProfileConfig = profile.try_into().unwrap();
        let error = config.validate().unwrap_err().to_string();
        assert!(
            error.starts_with("Invalid protocol 'redis-cluster' for traffic group 0"),
            "{error}"
        );
        assert!(error.contains("Redis Cluster support was removed"), "{error}");
        assert_eq!(error.lines().count(), 1, "{error}");
    }

    #[test]
    fn loading_reports_every_unknown_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("profile.toml");
        let mut profile = every_table_with("experiment", "durationn", toml::Value::Integer(1));
        insert(&mut profile, "traffic_groups.1.traffic_policy", "rate", toml::Value::Float(5.0));
        let keys = "traffic_groups.0.protocol_config.keys";
        insert(&mut profile, keys, "valu_size", toml::Value::Integer(1));
        std::fs::write(&path, toml::to_string(&profile).unwrap()).unwrap();
        let error = format!("{:#}", ProfileConfig::from_file(&path).unwrap_err());
        assert!(error.contains("The profile has 3 errors:\n"), "{error}");
        for expected in [
            "  - unknown field `durationn` in experiment (did you mean `duration`?)",
            "  - unknown field `rate` in traffic_groups[1].traffic_policy; expected one of `type`",
            "  - unknown field `valu_size` in traffic_groups[0].protocol_config.keys (did you mean `value_size`?)",
        ] {
            assert!(error.contains(expected), "{expected}: {error}");
        }
    }

    #[test]
    fn the_timestamps_table_rejects_unknown_keys() {
        let timestamps = |text: &str| -> toml::Value {
            toml::from_str::<toml::Value>(&format!("t = {text}")).unwrap()["t"].clone()
        };
        let with_timestamps =
            |text: &str| every_table_with("traffic_groups.0", "timestamps", timestamps(text));
        check_keys(&with_timestamps(r#""kernel""#)).unwrap();
        check_keys(&with_timestamps(r#"{ hardware = "eth0" }"#)).unwrap();
        for (text, expected) in [
            (
                r#"{ hardware = "eth0", bogus = 1 }"#,
                "unknown field `bogus` in traffic_groups[0].timestamps; expected one of `hardware`",
            ),
            (
                r#"{ hardwre = "eth0" }"#,
                "unknown field `hardwre` in traffic_groups[0].timestamps (did you mean `hardware`?)",
            ),
        ] {
            let profile = with_timestamps(text);
            let error = format!("{:#}", check_keys(&profile).unwrap_err());
            assert!(error.starts_with(expected), "{text}: {error}");
            // serde rejects it too, without the key check
            let text = toml::to_string(&profile).unwrap();
            assert!(toml::from_str::<ProfileConfig>(&text).is_err(), "{text}");
        }
    }

    #[test]
    fn threshold_metrics_are_keys_the_key_check_accepts_and_thresholds_check() {
        // [thresholds] is a map: the key check takes any metric name
        let metric = "latency_breakdown.network_server_us{group=echo}";
        let profile = every_table_with("thresholds", metric, toml::Value::Array(vec![]));
        check_keys(&profile).unwrap();
        let profile =
            every_table_with("thresholds", "latncy", toml::Value::Array(vec!["p99 < 1ms".into()]));
        check_keys(&profile).unwrap();
        // and the thresholds parser rejects an unknown one, with the other errors
        let mut profile = profile;
        profile["experiment"]["duration"] = toml::Value::String("0s".into());
        let mut config: ProfileConfig = profile.try_into().unwrap();
        let error = config.validate().unwrap_err().to_string();
        let expected = [
            "The profile has 2 errors:",
            "  - Experiment duration must be > 0",
            "  - Invalid thresholds:",
            "      \"latncy\": unknown metric 'latncy'; metrics: throughput, ",
        ];
        let lines: Vec<&str> = error.lines().collect();
        assert_eq!(lines.len(), expected.len(), "{error}");
        for (line, expected) in lines.iter().zip(expected) {
            assert!(line.starts_with(expected), "{line} does not start with {expected}");
        }
        assert!(config.threshold_checks.is_empty());
        // A threshold's expressions are its own parser's to check: a list of
        // strings, which serde enforces
        let profile = every_table_with("thresholds", "latency", toml::Value::Integer(1));
        check_keys(&profile).unwrap();
        let text = toml::to_string(&profile).unwrap();
        assert!(toml::from_str::<ProfileConfig>(&text).is_err());
    }

    #[test]
    fn validity_rejects_unknown_keys_and_reports_every_bad_limit() {
        let profile = every_table_with("validity", "max_unsnet_ratio", toml::Value::Float(0.1));
        let error = format!("{:#}", check_keys(&profile).unwrap_err());
        assert!(
            error.starts_with(
                "unknown field `max_unsnet_ratio` in validity (did you mean `max_unsent_ratio`?)"
            ),
            "{error}"
        );
        let text = toml::to_string(&profile).unwrap();
        let error = toml::from_str::<ProfileConfig>(&text).unwrap_err().to_string();
        assert!(error.contains("unknown field `max_unsnet_ratio`"), "{error}");

        let mut profile = every_table_with("validity", "max_unsent_ratio", toml::Value::Float(2.0));
        insert(&mut profile, "validity", "max_late_send_ratio", toml::Value::Float(-1.0));
        let mut config: ProfileConfig = profile.try_into().unwrap();
        let error = config.validate().unwrap_err().to_string();
        assert!(error.starts_with("The profile has 2 errors:\n"), "{error}");
        assert!(error.contains("validity.max_unsent_ratio must be a fraction"), "{error}");
        assert!(error.contains("validity.max_late_send_ratio must be a fraction"), "{error}");
    }

    #[test]
    fn redis_command_params_are_checked_against_their_command() {
        let mut profile: toml::Value = toml::from_str(EVERY_TABLE).unwrap();
        let commands = toml::from_str::<toml::Value>(
            r#"commands = [
                { name = "scan", weight = 1.0, params = { cursor = 0, count = 5, patern = "k*" } },
                { name = "custom", weight = 1.0, params = { template = "GET __key__", count = 1 } },
                { name = "get", weight = 1.0, params = { count = 1 } },
            ]"#,
        )
        .unwrap();
        profile["traffic_groups"][0]["protocol_config"]["operations"]["commands"] =
            commands["commands"].clone();
        let error = format!("{:#}", check_keys(&profile).unwrap_err());
        let params = "in traffic_groups[0].protocol_config.operations.commands";
        for expected in [
            format!("unknown field `patern` {params}[0].params (did you mean `pattern`?); expected one of `cursor`, `count`, `pattern`"),
            format!("unknown field `count` {params}[1].params; expected one of `template`"),
            format!("unknown field `count` {params}[2].params, which takes no fields"),
        ] {
            assert!(error.contains(&expected), "{expected}: {error}");
        }
    }

    /// Shell completion offers only paths that `--set` accepts
    #[test]
    fn completion_paths_are_valid_set_paths() {
        let mut profile =
            serde_json::to_value(toml::from_str::<toml::Value>(EVERY_TABLE).unwrap()).unwrap();
        profile["scan"] = serde_json::json!({"rates":[1000]});
        for path in crate::completions::get_config_paths() {
            let segments = parse_path(&path).unwrap();
            // A protocol_config path needs to fit one protocol
            let valid = PROTOCOLS.iter().any(|(protocol, _)| {
                profile["traffic_groups"][0]["protocol"] = (*protocol).into();
                keys::check_set_path(&profile, &segments).is_ok()
            });
            assert!(valid, "--set rejects completion path {path}");
        }
    }

    #[test]
    fn test_set_invalid_format() {
        let result = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &["invalid_no_equals".to_string()],
        );
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Invalid override format"));
    }

    #[test]
    fn test_set_array_out_of_bounds() {
        let result = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-bench.toml",
            &["traffic_groups.999.sampling_rate=0.5".to_string()],
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_set_duration_string() {
        let config = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &["experiment.duration=2h".to_string()],
        )
        .unwrap();
        assert_eq!(config.experiment.duration, Some(Duration::from_secs(7200)));
    }

    #[test]
    fn redis_cluster_is_an_unknown_protocol() {
        let err = ProfileConfig::from_file_with_overrides(
            "../tests/redis/redis-get-zipfian.toml",
            &["traffic_groups.0.protocol=redis-cluster".to_string()],
        )
        .unwrap_err();
        assert!(
            format!("{err:#}").contains(
                "Invalid protocol 'redis-cluster' for traffic group 0 'main'. Valid options: \
                 redis, memcached-binary, memcached-ascii, http, http2, grpc, masstree, dns, \
                 nvme-tcp, clickhouse, stream, xylem-echo. \
                 Redis Cluster support was removed"
            ),
            "{err:#}"
        );
    }

    #[test]
    fn redis_data_import_fails_validation() {
        let toml_str = r#"
[experiment]
name = "test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.protocol_config.data_import]
file = "/tmp/test.csv"

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "/tmp/test.json"
"#;
        let mut config: ProfileConfig = toml::from_str(toml_str).expect("TOML should parse");
        let err = config.validate().expect_err("redis data_import must fail validation");
        assert_eq!(
            err.to_string(),
            "Traffic group 0 'main': data_import is not supported for redis protocol. \
             Remove protocol_config.data_import."
        );
    }

    #[test]
    fn invalid_masstree_protocol_config_fails_validation() {
        let profile = |protocol_config: &str| -> ProfileConfig {
            let toml_str = format!(
                r#"
[experiment]
name = "test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "masstree"
target = "127.0.0.1:2117"
threads = [0]
connections_per_thread = 1

[traffic_groups.protocol_config]
{protocol_config}

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "/tmp/test.json"
"#
            );
            toml::from_str(&toml_str).expect("TOML should parse")
        };

        let err = profile("operation = 5").validate().expect_err("operation must be a string");
        let err = err.to_string();
        assert!(
            err.starts_with("Traffic group 0 'main' has invalid Masstree protocol_config: "),
            "Error should name the invalid Masstree protocol_config: {}",
            err
        );

        // A valid config is kept, parsed, with the validated profile.
        let mut config = profile("operation = \"set\"");
        config.validate().expect("valid masstree protocol_config");
        match &config.protocol_configs[..] {
            [ProtocolConfig::Masstree(masstree)] => {
                assert_eq!(masstree.operation.as_deref(), Some("set"))
            }
            other => panic!("Expected one Masstree protocol config, got {:?}", other),
        }
    }

    #[test]
    fn masstree_max_pending_per_connection_is_bounded_by_sequence_numbers() {
        let profile = |max_pending: usize| {
            let toml_str = format!(
                r#"
[experiment]
name = "test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "masstree"
target = "127.0.0.1:2117"
threads = [0]
connections_per_thread = 1
max_pending_per_connection = {max_pending}

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "/tmp/test.json"
"#
            );
            let mut config: ProfileConfig = toml::from_str(&toml_str).expect("TOML should parse");
            config.validate().map_err(|error| format!("{error:#}"))
        };

        profile(65536).expect("max_pending_per_connection = 65536 should pass for masstree");
        let error = profile(65537).expect_err("max_pending_per_connection = 65537 should fail");
        assert!(
            error.contains("exceeds the 65536 Masstree sequence numbers"),
            "unexpected error: {error}"
        );
    }

    fn redis_profile(protocol_config: &str) -> ProfileConfig {
        let toml_str = format!(
            r#"
[experiment]
name = "test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1

[traffic_groups.protocol_config]
{protocol_config}

[traffic_groups.protocol_config.keys]
strategy = "sequential"
value_size = 8

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "/tmp/test.json"
"#
        );
        toml::from_str(&toml_str).expect("TOML should parse")
    }

    #[test]
    fn redis_connection_setup_is_parsed_and_validated() {
        let mut config = redis_profile(
            "auth = { username = \"bench\", password = \"s3cret\" }\ndb = 3\nresp = 3",
        );
        config.validate().expect("valid Redis connection setup");
        let [ProtocolConfig::Redis(redis)] = &config.protocol_configs[..] else {
            panic!("Expected one Redis protocol config");
        };
        assert_eq!((redis.db, redis.resp), (Some(3), Some(3)));
        assert_eq!(redis.connection_setup().unwrap().step_names(), ["AUTH", "SELECT", "HELLO"]);
        // Debug output of the validated profile never shows the password
        assert!(!format!("{:?}", config.protocol_configs).contains("s3cret"));

        // The variable password_env names must exist when the run starts
        let mut config = redis_profile(
            "auth = { password_env = \"XYLEM_TEST_REDIS_PASSWORD_THAT_IS_NEVER_SET\" }",
        );
        let err = format!("{:#}", config.validate().unwrap_err());
        assert!(
            err.starts_with("Traffic group 0 'main' has invalid Redis protocol_config"),
            "{err}"
        );
        assert!(
            err.contains(
                "environment variable XYLEM_TEST_REDIS_PASSWORD_THAT_IS_NEVER_SET is not set"
            ),
            "{err}"
        );

        for (protocol_config, expected) in [
            ("resp = 4", "Redis resp must be 2 or 3, got 4"),
            ("db = 2147483648", "Redis db must be at most 2147483647, got 2147483648"),
            ("db = -1", "invalid value: integer `-1`"),
            ("auth = { password = \"s3cret\", password_env = \"X\" }", "set exactly one"),
            ("auth = { username = \"bench\" }", "needs a password or password_env"),
            ("auth = { pasword = \"s3cret\" }", "unknown field `pasword`"),
        ] {
            let err = format!("{:#}", redis_profile(protocol_config).validate().unwrap_err());
            assert!(err.contains(expected), "{protocol_config}: {err}");
            assert!(!err.contains("s3cret"), "{protocol_config}: {err}");
        }
    }

    #[test]
    fn redis_auth_secrets_are_redacted_from_errors_and_logs() {
        // A parse error that would quote the value names no password
        let err = redis_profile("auth = \"s3cret\"").validate().unwrap_err().to_string();
        assert!(err.contains("invalid Redis protocol_config"), "{err}");
        assert!(!err.contains("s3cret"), "{err}");

        let pc = serde_json::json!({
            "auth": { "username": "bench", "password": "s3cret", "password_env": "PW" },
            "db": 3,
        });
        assert_eq!(
            redacted_protocol_config(&pc),
            serde_json::json!({
                "auth": { "username": "bench", "password": "<redacted>", "password_env": "PW" },
                "db": 3,
            })
        );
        let pc = serde_json::json!({ "auth": "s3cret" });
        assert_eq!(redacted_protocol_config(&pc), serde_json::json!({ "auth": "<redacted>" }));
        let pc = serde_json::json!({ "keys": { "strategy": "sequential" } });
        assert_eq!(redacted_protocol_config(&pc), pc);
    }

    #[test]
    fn test_request_dump_config_parsing() {
        let toml_str = r#"
[experiment]
name = "test-request-dump"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "/tmp/test.json"

[request_dump]
directory = "/tmp/xylem_dumps"
prefix = "redis_requests"
encoding = "utf8"
rotation = "hourly"
max_files = 24
"#;
        let config: ProfileConfig = toml::from_str(toml_str).expect("TOML should parse");
        assert!(config.request_dump.is_some());

        let dump_config = config.request_dump.unwrap();
        assert_eq!(dump_config.directory.to_str().unwrap(), "/tmp/xylem_dumps");
        assert_eq!(dump_config.prefix, "redis_requests");
        assert_eq!(dump_config.encoding, xylem_core::request_dump::DataEncoding::Utf8Lossy);
        assert_eq!(dump_config.rotation, xylem_core::request_dump::RotationPolicy::Hourly);
        assert_eq!(dump_config.max_files, Some(24));
    }

    #[test]
    fn test_request_dump_size_rotation() {
        let toml_str = r#"
[experiment]
name = "test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "/tmp/test.json"

[request_dump]
directory = "/tmp/dumps"
rotation = { size = 10485760 }
"#;
        let config: ProfileConfig = toml::from_str(toml_str).expect("TOML should parse");
        assert!(config.request_dump.is_some());

        let dump_config = config.request_dump.unwrap();
        assert_eq!(dump_config.rotation, xylem_core::request_dump::RotationPolicy::Size(10485760));
    }

    #[test]
    fn test_request_dump_defaults() {
        let toml_str = r#"
[experiment]
name = "test"
duration = "10s"

[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 1

[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 64

[traffic_groups.traffic_policy]
type = "closed-loop"

[output]
format = "json"
file = "/tmp/test.json"

[request_dump]
directory = "/tmp/dumps"
"#;
        let config: ProfileConfig = toml::from_str(toml_str).expect("TOML should parse");
        assert!(config.request_dump.is_some());

        let dump_config = config.request_dump.unwrap();
        // Check defaults
        assert_eq!(dump_config.prefix, "xylem_requests");
        assert_eq!(dump_config.encoding, xylem_core::request_dump::DataEncoding::Hex);
        assert_eq!(dump_config.rotation, xylem_core::request_dump::RotationPolicy::Never);
        assert_eq!(dump_config.max_files, None);
    }

    #[test]
    fn stream_config_validation_and_optional_duration() {
        // Omitting duration is valid when all groups are byte-limited streams
        let valid_byte_limited = r#"
[experiment]
name = "stream-bytes"
warmup = "100ms"
idle_hold = "250ms"

[[traffic_groups]]
name = "sink"
protocol = "stream"
target = "127.0.0.1:9000"
transport = "tcp"
threads = [0]
connections_per_thread = 1

[traffic_groups.traffic_policy]
type = "closed-loop"

[traffic_groups.protocol_config]
direction = "send"
chunk_size = 65536
bytes = 1048576

[output]
format = "json"
file = "out.json"
"#;
        let mut config: ProfileConfig = toml::from_str(valid_byte_limited).unwrap();
        config.validate().unwrap();
        assert_eq!(config.experiment.duration, None);
        assert_eq!(config.experiment.warmup, Duration::from_millis(100));
        assert_eq!(config.experiment.idle_hold, Duration::from_millis(250));

        // Omitting duration fails if stream has no bytes limit
        let missing_limit = valid_byte_limited.replace("bytes = 1048576\n", "");
        let mut config: ProfileConfig = toml::from_str(&missing_limit).unwrap();
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("experiment.duration is required unless all traffic groups have a finite byte limit"),
            "{err}"
        );

        // Stream over UDP is rejected
        let udp_stream = valid_byte_limited.replace("transport = \"tcp\"", "transport = \"udp\"");
        let mut config: ProfileConfig = toml::from_str(&udp_stream).unwrap();
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("does not support transport 'udp'"), "{err}");

        // Sub-second duration is accepted; zero duration is rejected
        let subsecond = valid_byte_limited
            .replace("name = \"stream-bytes\"", "name = \"stream-bytes\"\nduration = \"150ms\"")
            .replace("bytes = 1048576\n", "");
        let mut config: ProfileConfig = toml::from_str(&subsecond).unwrap();
        config.validate().unwrap();
        assert_eq!(config.experiment.duration, Some(Duration::from_millis(150)));

        let zero_dur = subsecond.replace("duration = \"150ms\"", "duration = \"0s\"");
        let mut config: ProfileConfig = toml::from_str(&zero_dur).unwrap();
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("Experiment duration must be > 0"), "{err}");
    }
}
