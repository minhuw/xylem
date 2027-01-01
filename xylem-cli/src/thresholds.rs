//! Pass/fail thresholds on the results, and checks that a run applied the
//! load it was configured with and measured it with the configured
//! timestamps
//!
//! A threshold compares a metric of the final results with a limit:
//! `"latency{group=api}" = ["p99 < 250us"]`. A metric is a path into a
//! `stats` object of the results JSON, the global one or a traffic group's,
//! so every numeric field there is a metric without this module naming it.
//! The global `close_linger_timeouts` metric sums worker teardown counts.
//! Paths are checked at load so a misspelled metric fails before the run.

use crate::config::{ProfileConfig, ProtocolConfig};
use crate::output::{
    BacklogGrowth, BreakdownPartStats, ConnectionAddr, DetailedExperimentResults, GlobalStats,
    GroupStats, LatencyBreakdownStats, LatencyStats, Outcome, SendLagStats, VerificationStats,
    WorkerThread,
};
use anyhow::{bail, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use xylem_core::stats::TupleStatsCollector;
use xylem_core::stats::{BreakdownClock, ErrorKindCounts, RequestCounts, LATE_SEND_THRESHOLD};
use xylem_core::threading::LostConnections;
use xylem_core::traffic_group::{PolicyConfig, TimestampSourceConfig, TrafficGroupConfig};

/// Outcome of a run, from its validity checks and thresholds
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Every validity check and threshold passed, or none applied
    #[default]
    Pass,
    /// The run is valid and a threshold failed
    ThresholdsFailed,
    /// A validity check failed: the results do not describe the configured
    /// load. Takes precedence over failed thresholds.
    InvalidRun,
}

impl Verdict {
    /// Exit status of the CLI: 0 pass, 2 thresholds failed, 3 invalid run
    pub fn exit_code(self) -> i32 {
        match self {
            Verdict::Pass => 0,
            Verdict::ThresholdsFailed => 2,
            Verdict::InvalidRun => 3,
        }
    }

    /// Label in the console summary and the HTML report
    pub fn label(self) -> &'static str {
        match self {
            Verdict::Pass => "PASS",
            Verdict::ThresholdsFailed => "THRESHOLDS FAILED",
            Verdict::InvalidRun => "INVALID RUN",
        }
    }
}

/// Ends the `field` of a rate threshold
const RATE_DIVISOR: &str = " / requests.sent";

const REQUEST_TIMEOUTS: &str = "requests.timed_out";
const CLOSE_TIMEOUTS: &str = "close_linger_timeouts";

/// `name`, followed by the filter of `group`: `latency{group=api}`
fn scoped(name: &str, group: Option<&str>) -> String {
    match group {
        Some(group) => format!("{name}{{group={group}}}"),
        None => name.to_string(),
    }
}

/// One evaluated threshold expression
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThresholdResult {
    /// The metric as configured, without its group filter
    pub metric: String,
    /// Traffic group the metric was read from; null for the global stats
    pub group: Option<String>,
    /// The expression as configured
    pub expression: String,
    /// The stats field compared, such as `latency.p999_us`; a rate divides
    /// its count by `requests.sent`
    pub field: String,
    /// The value compared, in the unit of its field (microseconds for
    /// durations) or a fraction for a rate; null when the run has no value,
    /// which fails the threshold
    pub observed: Option<f64>,
    pub ok: bool,
}

impl ThresholdResult {
    /// The threshold's key, as in the profile: `latency{group=api}`
    pub fn key(&self) -> String {
        scoped(&self.metric, self.group.as_deref())
    }

    /// The observed value with its unit, or `n/a`
    pub fn observed_text(&self) -> String {
        match self.observed {
            None => "n/a".to_string(),
            Some(value) if self.field.ends_with(RATE_DIVISOR) => format!("{value:.6}"),
            Some(value) if self.field.ends_with("_us") => format!("{value:.2} μs"),
            Some(value) if value.fract() == 0.0 => format!("{value:.0}"),
            Some(value) => format!("{value:.2}"),
        }
    }
}

/// Checks that a run applied its configured load, and measured it with
/// its configured timestamps
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ValidityCheck {
    /// Whether a traffic group sent at least one request (or transferred at
    /// least one byte for `stream` groups) during the measurement window
    RequestsSent,
    /// Fraction of a rate-driven group's intended sends that never went out
    Unsent,
    /// Fraction of a rate-driven group's sends that went out late
    LateSends,
    /// Fraction of the completed requests of a group with kernel, hardware or
    /// NIC timestamps that had a kernel split; fails at zero
    KernelSplit,
    /// Fraction of verified responses that failed opt-in payload verification;
    /// fails on any mismatch, missing coverage or zero verified responses
    Verification,
    /// Connections of a group that stood still when the run ended, with a
    /// request under way that is not in `requests.timed_out`; fails on any
    StalledConnections,
    /// Connections of a group whose peer ended them after setup (reset,
    /// closed, refused their reconnect, or stopped answering until their
    /// transport gave up); fails on any. It cannot be skipped.
    #[schemars(skip)]
    LostConnections,
    /// Received frames the client's NIC dropped (`rx_missed`), over every
    /// worker that measured them; fails on any. It cannot be skipped.
    #[schemars(skip)]
    NicRxMissed,
}

impl ValidityCheck {
    /// The check's name in the profile and the results
    pub fn name(self) -> &'static str {
        match self {
            ValidityCheck::RequestsSent => "requests_sent",
            ValidityCheck::Unsent => "unsent",
            ValidityCheck::LateSends => "late_sends",
            ValidityCheck::KernelSplit => "kernel_split",
            ValidityCheck::Verification => "verification",
            ValidityCheck::StalledConnections => "stalled_connections",
            ValidityCheck::LostConnections => "lost_connections",
            ValidityCheck::NicRxMissed => "nic_rx_missed",
        }
    }
}

/// One evaluated validity check
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValidityResult {
    pub check: ValidityCheck,
    /// Traffic group checked; null for a check of the whole run
    pub group: Option<String>,
    /// The fraction or count measured; null when the group recorded nothing
    pub observed: Option<f64>,
    /// Largest fraction that passes; for `kernel_split` and `requests_sent`,
    /// the threshold the observed value must exceed (0)
    pub limit: f64,
    pub ok: bool,
    /// Why the check failed; omitted when it passed
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A fraction as a percentage with two decimals
fn percent(fraction: f64) -> String {
    format!("{:.2}%", fraction * 100.0)
}

impl ValidityResult {
    /// The check's name with its group: `unsent{group=api}`
    pub fn key(&self) -> String {
        scoped(self.check.name(), self.group.as_deref())
    }

    /// The observed fraction as a percentage (or count for `requests_sent`),
    /// or `n/a`
    pub fn observed_text(&self) -> String {
        match (self.check, self.observed) {
            (_, None) => "n/a".to_string(),
            (
                ValidityCheck::RequestsSent
                | ValidityCheck::StalledConnections
                | ValidityCheck::LostConnections
                | ValidityCheck::NicRxMissed,
                Some(value),
            ) => format!("{value:.0}"),
            (_, Some(value)) => percent(value),
        }
    }

    /// The limit as a percentage; `> 0.00%` for `kernel_split` and `> 0` for
    /// `requests_sent`, which the observed value must exceed
    pub fn limit_text(&self) -> String {
        match self.check {
            ValidityCheck::KernelSplit => format!("> {}", percent(self.limit)),
            ValidityCheck::RequestsSent => format!("> {:.0}", self.limit),
            ValidityCheck::StalledConnections
            | ValidityCheck::LostConnections
            | ValidityCheck::NicRxMissed => format!("{:.0}", self.limit),
            _ => percent(self.limit),
        }
    }
}

/// Checks that a run applied the load it was configured with, and measured
/// it with the timestamps it was configured with. "requests_sent" applies to
/// every traffic group and fails when it sent no requests (or transferred no
/// bytes for `stream` groups). "unsent" and "late_sends" apply to every
/// traffic group with a rate-driven traffic policy (a closed loop has no
/// schedule to fall behind); "kernel_split" to every traffic group with
/// `timestamps = "kernel"`, `{ hardware = ... }` or `"nic"` that completed a
/// request: it fails when none of them had a kernel split. "stalled_connections" fails
/// when a connection of any traffic group stood still at the end of the run.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ValidityConfig {
    /// Run the checks (default true). With false, only "lost_connections"
    /// and "nic_rx_missed" run: a connection the peer ended after setup, or
    /// a received frame the client's NIC dropped, still makes the run
    /// invalid.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Largest fraction of a group's intended sends (`sent + one_way_sent + unsent`)
    /// that may remain unsent at the end of the window (default 0.001)
    #[serde(default = "default_max_unsent_ratio")]
    pub max_unsent_ratio: f64,
    /// Largest fraction of a group's sent requests that may lag their
    /// intended send time by more than 100 µs (default 0.01)
    #[serde(default = "default_max_late_send_ratio")]
    pub max_late_send_ratio: f64,
    /// Checks to leave out: "requests_sent", "unsent", "late_sends", "kernel_split", "verification",
    /// "stalled_connections"
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skip: Vec<ValidityCheck>,
}

fn default_enabled() -> bool {
    true
}

fn default_max_unsent_ratio() -> f64 {
    0.001
}

fn default_max_late_send_ratio() -> f64 {
    0.01
}

impl Default for ValidityConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            max_unsent_ratio: default_max_unsent_ratio(),
            max_late_send_ratio: default_max_late_send_ratio(),
            skip: Vec::new(),
        }
    }
}

impl ValidityConfig {
    /// Add an error to `errors` for each limit that is not a fraction from
    /// 0 to 1
    pub fn validate(&self, errors: &mut Vec<anyhow::Error>) {
        for (name, limit) in [
            ("max_unsent_ratio", self.max_unsent_ratio),
            ("max_late_send_ratio", self.max_late_send_ratio),
        ] {
            if !(0.0..=1.0).contains(&limit) {
                errors.push(anyhow::anyhow!(
                    "validity.{name} must be a fraction from 0 to 1, got {limit}"
                ));
            }
        }
        if self.skip.contains(&ValidityCheck::LostConnections) {
            errors.push(anyhow::anyhow!(
                "validity.skip cannot skip \"lost_connections\": a run that lost a connection \
                 measured fewer connections than configured"
            ));
        }
        if self.skip.contains(&ValidityCheck::NicRxMissed) {
            errors.push(anyhow::anyhow!(
                "validity.skip cannot skip \"nic_rx_missed\": frames the client's NIC dropped can \
                 cause the backlog and latency measured"
            ));
        }
    }

    /// The checks to run, with their limits; "lost_connections" always runs,
    /// as does "nic_rx_missed", which is not listed here
    fn checks(&self) -> Vec<(ValidityCheck, f64)> {
        if !self.enabled {
            return vec![(ValidityCheck::LostConnections, 0.0)];
        }
        [
            (ValidityCheck::RequestsSent, 0.0),
            (ValidityCheck::Unsent, self.max_unsent_ratio),
            (ValidityCheck::LateSends, self.max_late_send_ratio),
            (ValidityCheck::KernelSplit, 0.0),
            (ValidityCheck::Verification, 0.0),
            (ValidityCheck::StalledConnections, 0.0),
            (ValidityCheck::LostConnections, 0.0),
        ]
        .into_iter()
        .filter(|(check, _)| !self.skip.contains(check))
        .collect()
    }
}

/// Comparison operators of a threshold expression
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Lt,
    Le,
    Gt,
    Ge,
    Eq,
    Ne,
}

impl Op {
    fn holds(self, observed: f64, limit: f64) -> bool {
        match self {
            Op::Lt => observed < limit,
            Op::Le => observed <= limit,
            Op::Gt => observed > limit,
            Op::Ge => observed >= limit,
            Op::Eq => observed == limit,
            Op::Ne => observed != limit,
        }
    }
}

/// A threshold expression on one metric, checked against the probe stats
#[derive(Debug, Clone, PartialEq)]
pub struct Threshold {
    metric: String,
    group: Option<String>,
    expression: String,
    /// Path of the compared field in a stats object
    path: Vec<String>,
    /// Whether the field is divided by `requests.sent` of the same stats
    rate: bool,
    op: Op,
    /// Limit in the unit of the field: microseconds for a duration
    limit: f64,
}

impl Threshold {
    /// The stats field compared, as written in results
    fn field(&self) -> String {
        let field = self.path.join(".");
        if self.rate {
            format!("{field}{RATE_DIVISOR}")
        } else {
            field
        }
    }

    /// The value this threshold compares in `stats`, if the run has one
    fn observe(&self, stats: &Value) -> Option<f64> {
        // Older summaries may contain numeric placeholders in unavailable
        // duration fields, even for statistics needing two samples.
        if let [summary, field] = self.path.as_slice() {
            if matches!(summary.as_str(), "latency" | "error_latency") && field.ends_with("_us") {
                let summary = stats.get(summary)?;
                let samples = summary.get("sample_count")?.as_u64()?;
                if samples == 0
                    || (samples < 2
                        && matches!(field.as_str(), "std_dev_us" | "confidence_interval_us"))
                {
                    return None;
                }
                let percentile =
                    field.strip_prefix('p').and_then(|name| name.strip_suffix("_us")).is_some_and(
                        |digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
                    );
                if percentile && summary.get("percentile_sample_count")?.as_u64()? == 0 {
                    return None;
                }
            }
        }
        let value = lookup(stats, &self.path)?.as_f64()?;
        if !self.rate {
            return Some(value);
        }
        let sent = stats.get("requests")?.get("sent")?.as_f64()?;
        (sent > 0.0).then(|| value / sent)
    }
}

/// The field at `path` in `value`
fn lookup<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(value, |value, name| value.get(name))
}

/// Metric names that stand for a stats field
const ALIASES: [(&str, &str); 1] = [("throughput", "throughput_rps")];

/// Duration units and their length in microseconds
const DURATION_UNITS: [(&str, f64); 6] = [
    ("ns", 0.001),
    ("us", 1.0),
    ("µs", 1.0),
    ("μs", 1.0),
    ("ms", 1_000.0),
    ("s", 1_000_000.0),
];

/// Stats with every field present and numeric, which metric paths are
/// checked against at load. Struct literals, so the compiler asks for every
/// new stats field: give an `Option` `Some` and a map its keys, and the field
/// is a metric with no other change. Returns the global and group stats.
///
/// `requests.errors_by_kind` stays empty: its keys are the error kinds a
/// run meets, unknown at load, so its entries are no metrics (see
/// [`RUNTIME_KEYED`]); `requests.errors` counts them all.
fn probe_stats() -> (Value, Value) {
    let latency = LatencyStats {
        min_us: Some(0.0),
        max_us: Some(0.0),
        mean_us: 0.0,
        p50_us: 0.0,
        p95_us: 0.0,
        p99_us: 0.0,
        p999_us: 0.0,
        p9999_us: 0.0,
        p99999_us: 0.0,
        std_dev_us: Some(0.0),
        confidence_interval_us: Some(0.0),
        sample_count: 0,
        percentile_sample_count: Some(0),
        clamped_samples: Some(0),
    };
    let requests = RequestCounts {
        sent: 0,
        completed: 0,
        misses: 0,
        errors: 0,
        errors_by_kind: ErrorKindCounts::default(),
        timed_out: 0,
        late_responses: 0,
        failed: 0,
        late_sends: 0,
        unblocked_late_sends: 0,
        pdu_wait_upper_estimate: 0,
        one_way_sent: 0,
        one_way_blocked_late: 0,
        unsent: 0,
        write_blocked_unsent: 0,
        unsent_capped: false,
    };
    let send_lag = SendLagStats {
        sample_count: 0,
        mean_us: Some(0.0),
        p99_us: Some(0.0),
        max_us: Some(0.0),
        late_threshold_us: 0.0,
    };
    let part = BreakdownPartStats {
        sample_count: 0,
        mean_us: Some(0.0),
        p50_us: Some(0.0),
        p99_us: Some(0.0),
        p999_us: Some(0.0),
        max_us: Some(0.0),
    };
    let latency_breakdown = LatencyBreakdownStats {
        clock: Some(BreakdownClock::KernelSoftware),
        kernel_split_count: 0,
        kernel_split_missing: Some(Default::default()),
        host_stack_clamped: Some(0),
        service_us: part.clone(),
        host_stack_us: Some(part.clone()),
        network_server_us: Some(part.clone()),
        user_round_trip_us: Some(part.clone()),
        connect_us: Some(part.clone()),
        connect_request_us: Some(part),
    };
    let global = GlobalStats {
        total_requests: 0,
        throughput_rps: 0.0,
        throughput_mbps: 0.0,
        tx_bytes: 0,
        rx_bytes: 0,
        tx_mbps: 0.0,
        rx_mbps: 0.0,
        latency: latency.clone(),
        error_latency: latency.clone(),
        requests: requests.clone(),
        send_lag: send_lag.clone(),
        latency_breakdown: latency_breakdown.clone(),
        // A list, whose entries are no metrics
        operations: Vec::new(),
    };
    let group = GroupStats {
        total_requests: 0,
        throughput_rps: 0.0,
        throughput_mbps: 0.0,
        tx_bytes: 0,
        rx_bytes: 0,
        tx_mbps: 0.0,
        rx_mbps: 0.0,
        latency: latency.clone(),
        latency_histogram: None,
        latency_histogram_by_bucket: None,
        error_latency: latency,
        requests,
        send_lag,
        latency_breakdown,
    };
    (
        serde_json::to_value(global).expect("stats serialize"),
        serde_json::to_value(group).expect("stats serialize"),
    )
}

/// Whether an object summarizes durations, such as `latency`: it has
/// numeric fields in microseconds, which aggregations name
fn is_summary(fields: &Map<String, Value>) -> bool {
    fields.iter().any(|(name, value)| name.ends_with("_us") && value.is_number())
}

/// The aggregation that names a summary field: `p999_us` is `p99.9`
fn aggregation_name(field: &str) -> Option<String> {
    let name = field.strip_suffix("_us")?;
    let Some(digits) = name.strip_prefix('p').filter(|d| d.bytes().all(|b| b.is_ascii_digit()))
    else {
        return Some(name.to_string());
    };
    if digits.len() <= 2 {
        return Some(name.to_string());
    }
    Some(format!("p{}.{}", &digits[..2], &digits[2..]))
}

/// The summary field an aggregation names: `p99.9` and `p999` are `p999_us`,
/// `mean` is `mean_us`
fn aggregation_field(aggregation: &str) -> Option<String> {
    let percentile = aggregation
        .strip_prefix('p')
        .filter(|rest| rest.starts_with(|c: char| c.is_ascii_digit()));
    if let Some(percentile) = percentile {
        let (whole, fraction) = percentile.split_once('.').unwrap_or((percentile, "0"));
        let digits = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
        return (digits(whole) && digits(fraction))
            .then(|| format!("p{}_us", percentile.replace('.', "")));
    }
    let identifier = aggregation.starts_with(|c: char| c.is_ascii_lowercase())
        && aggregation
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    identifier.then(|| format!("{aggregation}_us"))
}

/// The aggregations of a summary, for error messages
fn aggregation_names(fields: &Map<String, Value>) -> String {
    let names: Vec<String> = fields
        .iter()
        .filter(|(_, value)| value.is_number())
        .filter_map(|(name, _)| aggregation_name(name))
        .collect();
    names.join(", ")
}

/// Every metric of a stats probe, for error messages: summaries and numeric
/// fields, except the fields of a summary that aggregations name
fn metric_names(probe: &Value) -> String {
    fn visit(fields: &Map<String, Value>, prefix: &str, summary: bool, names: &mut Vec<String>) {
        for (name, value) in fields {
            let path = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}.{name}")
            };
            match value {
                Value::Object(fields) if is_summary(fields) => {
                    names.push(path.clone());
                    visit(fields, &path, true, names);
                }
                Value::Object(fields) => visit(fields, &path, false, names),
                Value::Number(_) if !(summary && name.ends_with("_us")) => names.push(path),
                _ => {}
            }
        }
    }
    let mut names = Vec::new();
    if let Value::Object(fields) = probe {
        visit(fields, "", false, &mut names);
    }
    names.join(", ")
}

/// What a metric path names in the probe stats
enum Field<'a> {
    /// A summary of durations, such as `latency`; an aggregation picks a field
    Summary(&'a Map<String, Value>),
    /// A single number
    Number {
        /// In microseconds: the field name ends in `_us`
        duration: bool,
        /// An integer count, which `rate` can divide
        count: bool,
    },
}

/// Split a threshold key into its metric and the group of its filter:
/// `latency{group=api}` is `latency` of group `api`
fn parse_key(key: &str) -> Result<(String, Option<String>)> {
    let key = key.trim();
    let Some((metric, filter)) = key.split_once('{') else {
        return Ok((key.to_string(), None));
    };
    let Some(filter) = filter.strip_suffix('}') else {
        bail!("a filter ends with '}}', as in latency{{group=name}}");
    };
    let Some((label, group)) = filter.split_once('=') else {
        bail!("a filter is group=name, as in latency{{group=name}}");
    };
    if label.trim() != "group" {
        bail!("unknown filter '{}'; only group=name is supported", label.trim());
    }
    let group = group.trim();
    let group = group.strip_prefix('"').and_then(|g| g.strip_suffix('"')).unwrap_or(group);
    if group.is_empty() {
        bail!("the group filter names no group");
    }
    Ok((metric.trim().to_string(), Some(group.to_string())))
}

/// Check that a filter's group names exactly one traffic group
fn check_group(group: &str, groups: &[TrafficGroupConfig]) -> Result<()> {
    match groups.iter().filter(|g| g.name == group).count() {
        1 => Ok(()),
        0 => {
            let names: Vec<&str> = groups.iter().map(|g| g.name.as_str()).collect();
            bail!("unknown traffic group '{group}'; groups: {}", names.join(", "))
        }
        count => bail!(
            "traffic group name '{group}' is used by {count} groups; a filter needs a unique name"
        ),
    }
}

/// Stats maps whose keys a run names, such as each error kind: the probe
/// has none of their entries, so a threshold cannot be checked at load, and
/// a key the run never meets would have no value. Each is with the metric
/// to use instead.
const RUNTIME_KEYED: [(&str, &str); 1] = [("requests.errors_by_kind", "requests.errors")];

/// The path of a metric in the stats and what it names in `probe`
fn resolve<'a>(metric: &str, probe: &'a Value) -> Result<(Vec<String>, Field<'a>)> {
    let metric = ALIASES.iter().find(|(alias, _)| *alias == metric).map_or(metric, |(_, f)| f);
    for (map, instead) in RUNTIME_KEYED {
        if metric == map || metric.strip_prefix(map).is_some_and(|rest| rest.starts_with('.')) {
            bail!(
                "'{map}' is keyed by what the run meets, so its entries cannot be checked at \
                 load; use '{instead}'"
            );
        }
    }
    let path: Vec<String> = metric.split('.').map(str::to_string).collect();
    let unknown = || {
        anyhow::anyhow!("unknown metric '{metric}'; metrics: throughput, {}", metric_names(probe))
    };
    if path.iter().any(String::is_empty) {
        return Err(unknown());
    }
    let field = match lookup(probe, &path).ok_or_else(unknown)? {
        Value::Object(fields) if is_summary(fields) => Field::Summary(fields),
        Value::Object(fields) => {
            let names: Vec<String> = fields.keys().map(|name| format!("{metric}.{name}")).collect();
            bail!("'{metric}' is a group of metrics; name one: {}", names.join(", "))
        }
        Value::Number(number) => Field::Number {
            duration: metric.ends_with("_us"),
            count: number.is_u64() || number.is_i64(),
        },
        _ => bail!("'{metric}' is not a number"),
    };
    Ok((path, field))
}

/// Split an expression into its aggregation, operator and limit text:
/// `p99 < 250us` is `p99`, `<` and `250us`
fn split_expression(expression: &str) -> Result<(&str, Op, &str)> {
    let syntax = "write [aggregation] <op> <value>, with op <, <=, >, >=, == or !=";
    let Some(start) = expression.find(['<', '>', '=', '!']) else {
        bail!("no comparison; {syntax}");
    };
    let (aggregation, rest) = expression.split_at(start);
    let (op, width) = match rest.get(..2) {
        Some("<=") => (Op::Le, 2),
        Some(">=") => (Op::Ge, 2),
        Some("==") => (Op::Eq, 2),
        Some("!=") => (Op::Ne, 2),
        _ if rest.starts_with('<') => (Op::Lt, 1),
        _ if rest.starts_with('>') => (Op::Gt, 1),
        _ => bail!("unknown operator; {syntax}"),
    };
    Ok((aggregation.trim(), op, rest[width..].trim()))
}

/// Parse a limit, in microseconds for a duration
fn parse_limit(text: &str, duration: bool, what: &str) -> Result<f64> {
    let number_end = text.trim_end_matches(|c: char| !c.is_ascii_digit() && c != '.').len();
    let (number, unit) = (text[..number_end].trim(), text[number_end..].trim());
    let Ok(value) = number.parse::<f64>() else {
        bail!("'{text}' is not a number");
    };
    if !value.is_finite() {
        bail!("'{text}' is out of range");
    }
    match (duration, unit) {
        (true, "") => bail!("{what} is a duration; give a unit: ns, us, ms or s (as in 250us)"),
        (true, unit) => match DURATION_UNITS.iter().find(|(name, _)| *name == unit) {
            Some((_, micros)) => Ok(value * micros),
            None => bail!("unknown unit '{unit}'; durations take ns, us, ms or s"),
        },
        (false, "") => Ok(value),
        (false, unit) => bail!("{what} is a plain number; remove '{unit}'"),
    }
}

/// Parse one expression on a metric that resolved to `field` at `path`
fn parse_expression(
    metric: &str,
    expression: &str,
    mut path: Vec<String>,
    field: &Field,
) -> Result<(Vec<String>, bool, Op, f64)> {
    let (aggregation, op, limit) = split_expression(expression)?;
    if metric == CLOSE_TIMEOUTS && !aggregation.is_empty() {
        bail!(
            "'{metric}' counts connections whose close timed out; compare it directly (\"<= 0\")"
        );
    }
    let (rate, duration, what) = match field {
        Field::Summary(fields) => {
            if aggregation.is_empty() {
                bail!(
                    "'{metric}' is a summary; name an aggregation, as in \"p99 < 250us\": {}",
                    aggregation_names(fields)
                );
            }
            let name = aggregation_field(aggregation)
                .filter(|name| fields.get(name).is_some_and(Value::is_number));
            let Some(name) = name else {
                bail!(
                    "unknown aggregation '{aggregation}' for '{metric}'; aggregations: {}",
                    aggregation_names(fields)
                );
            };
            path.push(name);
            (false, true, format!("{metric} {aggregation}"))
        }
        Field::Number { duration, count } => match aggregation {
            "" => (false, *duration, format!("'{metric}'")),
            "rate" if *count => (true, false, format!("a rate of '{metric}'")),
            "rate" => bail!("rate divides a count by requests.sent; '{metric}' is not a count"),
            _ => bail!(
                "unknown aggregation '{aggregation}': '{metric}' is a single value; compare \
                 it directly (\"> 0\") or as a fraction of requests.sent (\"rate < 0.01\")"
            ),
        },
    };
    let limit = parse_limit(limit, duration, &what)?;
    Ok((path, rate, op, limit))
}

/// Parse a profile's `[thresholds]`, checking every metric, group and
/// expression; one error reports every invalid one
pub fn parse_thresholds(
    thresholds: &BTreeMap<String, Vec<String>>,
    groups: &[TrafficGroupConfig],
) -> Result<Vec<Threshold>> {
    let (mut global_probe, group_probe) = probe_stats();
    global_probe[CLOSE_TIMEOUTS] = 0.into();
    let mut parsed = Vec::new();
    let mut errors = Vec::new();
    for (key, expressions) in thresholds {
        let resolved = parse_key(key).and_then(|(metric, group)| {
            if let Some(group) = &group {
                if metric == CLOSE_TIMEOUTS {
                    bail!("'{metric}' is a global worker count and cannot be filtered by group");
                }
                check_group(group, groups)?;
            }
            let probe = if group.is_some() {
                &group_probe
            } else {
                &global_probe
            };
            let (path, field) = resolve(&metric, probe)?;
            Ok((metric, group, path, field))
        });
        let (metric, group, path, field) = match resolved {
            Ok(resolved) => resolved,
            Err(error) => {
                errors.push(format!("{key:?}: {error}"));
                continue;
            }
        };
        if expressions.is_empty() {
            errors.push(format!("{key:?}: no expressions"));
        }
        for expression in expressions {
            match parse_expression(&metric, expression, path.clone(), &field) {
                Ok((path, rate, op, limit)) => parsed.push(Threshold {
                    metric: metric.clone(),
                    group: group.clone(),
                    expression: expression.trim().to_string(),
                    path,
                    rate,
                    op,
                    limit,
                }),
                Err(error) => errors.push(format!("{key:?} = {expression:?}: {error}")),
            }
        }
    }
    if !errors.is_empty() {
        bail!("Invalid thresholds:\n  {}", errors.join("\n  "));
    }
    Ok(parsed)
}

/// Evaluate the profile's thresholds and validity checks against the final
/// results, record them in `results`, and return the verdict. A combined
/// report cannot establish coverage for reply verification. Use
/// [`evaluate_with_coverage`] when worker counts are available.
///
/// After deserialization, [`ProfileConfig::validate`] must succeed before
/// evaluation. It populates the typed protocol configurations and parsed thresholds.
pub fn evaluate(results: &mut DetailedExperimentResults, config: &ProfileConfig) -> Verdict {
    evaluate_with_coverage(results, config, &VerificationCoverage::new())
}

/// Per (group, worker), the number of measured replies accounted for by
/// verification or an exemption, and the independent target from stats.
pub type VerificationCoverage = BTreeMap<(usize, usize), (Option<u64>, u64)>;

/// Evaluate with worker evidence that is lost when reports are merged.
///
/// After deserialization, [`ProfileConfig::validate`] must succeed before
/// evaluation. It populates the typed protocol configurations and parsed thresholds.
pub fn evaluate_with_coverage(
    results: &mut DetailedExperimentResults,
    config: &ProfileConfig,
    coverage: &VerificationCoverage,
) -> Verdict {
    let close_timeouts: u128 = results
        .worker_threads
        .iter()
        .filter_map(|worker| worker.close_linger_timeouts)
        .map(u128::from)
        .sum();
    let mut global = serde_json::to_value(&results.global).expect("stats serialize");
    global[CLOSE_TIMEOUTS] = (close_timeouts as f64).into();
    let groups: Vec<(&str, Value)> = results
        .traffic_groups
        .iter()
        .map(|group| {
            let stats = serde_json::to_value(&group.stats).expect("stats serialize");
            (group.name.as_str(), stats)
        })
        .collect();
    let mut thresholds: Vec<ThresholdResult> = config
        .threshold_checks
        .iter()
        .map(|threshold| {
            let stats = match &threshold.group {
                None => Some(&global),
                Some(name) => groups.iter().find(|(group, _)| group == name).map(|(_, s)| s),
            };
            let observed = stats.and_then(|stats| threshold.observe(stats));
            ThresholdResult {
                metric: threshold.metric.clone(),
                group: threshold.group.clone(),
                expression: threshold.expression.clone(),
                field: threshold.field(),
                observed,
                ok: observed.is_some_and(|value| threshold.op.holds(value, threshold.limit)),
            }
        })
        .collect();
    let request_timeouts = u128::from(results.global.requests.timed_out);
    if request_timeouts > 0 {
        // A group's policy covers only its own observed timeouts. Any excess
        // in the global total (including timeouts from omitted groups) fails.
        let covered = results
            .traffic_groups
            .iter()
            .filter(|group| {
                config.threshold_checks.iter().any(|check| {
                    check.metric == REQUEST_TIMEOUTS && check.group.as_ref() == Some(&group.name)
                })
            })
            .map(|group| u128::from(group.stats.requests.timed_out))
            .sum();
        record_timeout_default(&mut thresholds, REQUEST_TIMEOUTS, request_timeouts, covered);
    }
    record_timeout_default(&mut thresholds, CLOSE_TIMEOUTS, close_timeouts, 0);
    let validity = check_validity(
        results,
        &config.validity,
        &config.traffic_groups,
        &config.protocol_configs,
        coverage,
    );

    let verdict = if validity.iter().any(|check| !check.ok) {
        Verdict::InvalidRun
    } else if thresholds.iter().any(|threshold| !threshold.ok) {
        Verdict::ThresholdsFailed
    } else {
        Verdict::Pass
    };
    results.verdict = verdict;
    results.thresholds = thresholds;
    results.validity = validity;
    verdict
}

/// Record a failed default only when no explicit global policy governs this metric.
fn record_timeout_default(
    thresholds: &mut Vec<ThresholdResult>,
    metric: &str,
    observed: u128,
    covered: u128,
) {
    if observed > covered && !thresholds.iter().any(|t| t.metric == metric && t.group.is_none()) {
        thresholds.push(ThresholdResult {
            metric: metric.into(),
            group: None,
            expression: format!("<= {covered}"),
            field: metric.into(),
            observed: Some(observed as f64),
            ok: false,
        });
    }
}

/// Run the validity checks on the client's NIC, whatever the configuration,
/// and on every traffic group they apply to
///
/// Warns about every group with kernel, hardware or NIC timestamps that split
/// some, but not all, of its completed requests' round trips, and about
/// one that split none if "kernel_split" does not run.
fn check_validity(
    results: &DetailedExperimentResults,
    validity: &ValidityConfig,
    groups: &[TrafficGroupConfig],
    protocol_configs: &[ProtocolConfig],
    coverage: &VerificationCoverage,
) -> Vec<ValidityResult> {
    let checks = validity.checks();
    let check_requests_sent = checks.iter().any(|&(check, _)| check == ValidityCheck::RequestsSent);
    let mut outcomes = Vec::from_iter(check_nic_rx_missed_validity(&results.worker_threads));
    for (id, group) in groups.iter().enumerate() {
        let group_result = results.traffic_groups.iter().find(|g| g.id == id);
        let stats = group_result.map(|g| &g.stats);
        if check_requests_sent {
            if let Some(outcome) =
                check_requests_sent_validity(group, protocol_configs.get(id), stats)
            {
                if let Some(ref reason) = outcome.reason {
                    tracing::error!("Invalid run: traffic group '{}': {}", group.name, reason);
                }
                outcomes.push(outcome);
            }
        }
        // A closed loop sends when a response frees its pipeline, so it has
        // no schedule to fall behind.
        let closed_loop = matches!(group.traffic_policy, PolicyConfig::ClosedLoop);
        for &(check, limit) in &checks {
            if matches!(
                check,
                ValidityCheck::RequestsSent
                    | ValidityCheck::KernelSplit
                    | ValidityCheck::Verification
                    | ValidityCheck::StalledConnections
                    | ValidityCheck::LostConnections
            ) || closed_loop
            {
                continue;
            }
            let requests = stats.map(|stats| &stats.requests);
            outcomes.push(check_group_validity(check, limit, &group.name, requests));
        }
        if let Some(outcome) = check_kernel_split_validity(
            group,
            stats.map(|stats| &stats.latency_breakdown),
            checks.iter().any(|&(check, _)| check == ValidityCheck::KernelSplit),
        ) {
            outcomes.push(outcome);
        }
        if let Some(outcome) = check_verification_validity(
            group,
            group_result.and_then(|g| g.verification.as_ref()),
            id,
            protocol_configs.get(id),
            coverage,
            checks.iter().any(|&(check, _)| check == ValidityCheck::Verification),
        ) {
            outcomes.push(outcome);
        }
        if checks.iter().any(|&(check, _)| check == ValidityCheck::StalledConnections) {
            let connections = group_result.map_or(&[][..], |g| &g.connection_addrs);
            outcomes.extend(check_stalled_connections_validity(group, connections));
        }
        if checks.iter().any(|&(check, _)| check == ValidityCheck::LostConnections) {
            if let Some(outcome) = check_lost_connections_validity(
                group,
                group_result.and_then(|g| g.lost_connections.as_ref()),
            ) {
                outcomes.push(outcome);
            }
        }
    }
    outcomes
}

/// Evaluate the validity check on the client NIC's receive drops: it fails
/// when any worker measured an `rx_missed` above 0, and passes silently
/// otherwise, also when `rx_missed` is null because the NIC does not measure it
fn check_nic_rx_missed_validity(workers: &[WorkerThread]) -> Option<ValidityResult> {
    let drops = workers.iter().filter_map(|worker| worker.nic_rx_drops.as_ref());
    let missed: u64 = drops.filter_map(|drops| drops.rx_missed).sum();
    if missed == 0 {
        return None;
    }
    let reason = format!("the client NIC dropped {missed} received frames (rx_missed)");
    tracing::error!("Invalid run: {reason}");
    Some(ValidityResult {
        check: ValidityCheck::NicRxMissed,
        group: None,
        observed: Some(missed as f64),
        limit: 0.0,
        ok: false,
        reason: Some(reason),
    })
}

/// Evaluate the stalled-connection validity check for one traffic group: it
/// fails when any of the group's connections stood still at the end of the
/// run, since the load then ran on fewer of them, and passes silently
/// otherwise, like "lost_connections"
fn check_stalled_connections_validity(
    group: &TrafficGroupConfig,
    connections: &[ConnectionAddr],
) -> Option<ValidityResult> {
    let stalled = connections.iter().filter(|connection| connection.stalled).count();
    if stalled == 0 {
        return None;
    }
    let reason = format!("{stalled} stalled connection(s) with an in-flight request at run end");
    tracing::error!("Invalid run: traffic group '{}': {}", group.name, reason);
    Some(ValidityResult {
        check: ValidityCheck::StalledConnections,
        group: Some(group.name.clone()),
        observed: Some(stalled as f64),
        limit: 0.0,
        ok: false,
        reason: Some(reason),
    })
}

/// Evaluate the lost-connection validity check for one traffic group: it
/// fails when the peer ended any of the group's connections after setup,
/// since the worker closes such a connection for good, and passes silently
/// otherwise, like "requests_sent"
fn check_lost_connections_validity(
    group: &TrafficGroupConfig,
    lost: Option<&LostConnections>,
) -> Option<ValidityResult> {
    let lost = lost.filter(|lost| lost.count > 0)?;
    let reason = format!(
        "the peer ended {} connection(s) after setup, which were not reconnected: {}",
        lost.count,
        lost.summary()
    );
    tracing::error!("Invalid run: traffic group '{}': {}", group.name, reason);
    Some(ValidityResult {
        check: ValidityCheck::LostConnections,
        group: Some(group.name.clone()),
        observed: Some(lost.count as f64),
        limit: 0.0,
        ok: false,
        reason: Some(reason),
    })
}

/// Evaluate the non-empty activity validity check for one traffic group.
/// Emits a failing `ValidityResult` only when the group sent no requests (or
/// transferred no bytes for `stream` groups), keeping passing runs' validity
/// output free of redundant entries.
fn check_requests_sent_validity(
    group: &TrafficGroupConfig,
    protocol_config: Option<&ProtocolConfig>,
    stats: Option<&GroupStats>,
) -> Option<ValidityResult> {
    let is_stream = matches!(protocol_config, Some(ProtocolConfig::Stream(_)))
        || group.protocol.eq_ignore_ascii_case("stream");
    let fail = |observed: Option<f64>, reason: &str| {
        Some(ValidityResult {
            check: ValidityCheck::RequestsSent,
            group: Some(group.name.clone()),
            observed,
            limit: 0.0,
            ok: false,
            reason: Some(reason.into()),
        })
    };
    let Some(stats) = stats else {
        let msg = if is_stream {
            "the group transferred no data"
        } else {
            "the group recorded no requests"
        };
        return fail(None, msg);
    };
    if is_stream {
        let transferred = stats.tx_bytes.saturating_add(stats.rx_bytes);
        if stats.requests.sent == 0 && transferred == 0 {
            return fail(Some(0.0), "the group transferred no data");
        }
        return None;
    }
    if stats.requests.sent == 0 {
        return fail(Some(0.0), "the group sent no requests");
    }
    None
}

/// Evaluate and log the kernel split validity check for one traffic group
fn check_kernel_split_validity(
    group: &TrafficGroupConfig,
    breakdown: Option<&LatencyBreakdownStats>,
    checked: bool,
) -> Option<ValidityResult> {
    let split = kernel_split(group, breakdown?)?;
    if let Some(reason) = &split.reason {
        if split.observed > 0.0 || !checked {
            tracing::warn!("Traffic group '{}': {}", group.name, reason);
        } else {
            tracing::error!("Invalid run: traffic group '{}': {}", group.name, reason);
        }
    }
    checked.then(|| ValidityResult {
        check: ValidityCheck::KernelSplit,
        group: Some(group.name.clone()),
        observed: Some(split.observed),
        limit: 0.0,
        ok: split.observed > 0.0,
        reason: split.reason.filter(|_| split.observed == 0.0),
    })
}

/// Evaluate and log the opt-in payload verification validity check for one traffic group
fn check_verification_validity(
    group: &TrafficGroupConfig,
    verification: Option<&VerificationStats>,
    id: usize,
    protocol: Option<&ProtocolConfig>,
    coverage: &VerificationCoverage,
    checked: bool,
) -> Option<ValidityResult> {
    // Only reply verifiers have a coverage target. Receiving streams count
    // bytes and NVMe reports errors separately.
    let verify_replies = match protocol {
        Some(ProtocolConfig::Http(c)) => c.verify,
        Some(ProtocolConfig::Dns(c)) => c.verify,
        Some(ProtocolConfig::MemcachedAscii(c)) => c.verify,
        Some(ProtocolConfig::Masstree(c)) => c.verify,
        _ => false,
    };
    let (observed, reason) = match verification {
        // Wrong answers in any phase take precedence over missing coverage.
        Some(v) if v.failures > 0 => {
            let ratio = v.failures as f64 / (v.verified + v.failures) as f64;
            (Some(ratio), Some(format_verification_failure(v)))
        }
        Some(v) if v.verified == 0 => {
            (None, Some("verification enabled but no responses were verified".to_string()))
        }
        None if verify_replies => (None, Some("verification enabled but report missing".into())),
        Some(_) if verify_replies => {
            let gap = group.threads.iter().find_map(|&thread| match coverage.get(&(id, thread)) {
                None => Some(format!("missing verification report from worker {thread}")),
                Some((None, _)) => Some(format!("inconsistent verification counters on worker {thread}")),
                Some((Some(n), expected)) if n != expected => Some(format!(
                    "verification accounted for {n} measured replies on worker {thread}, expected {expected}"
                )),
                _ => None,
            });
            (gap.is_none().then_some(0.0), gap)
        }
        Some(_) => (Some(0.0), None),
        None => return None,
    };
    if let Some(ref reason) = reason {
        if checked {
            tracing::error!("Invalid run: traffic group '{}': {}", group.name, reason);
        } else {
            tracing::warn!("Traffic group '{}': {}", group.name, reason);
        }
    }
    checked.then(|| ValidityResult {
        check: ValidityCheck::Verification,
        group: Some(group.name.clone()),
        observed,
        limit: 0.0,
        ok: reason.is_none(),
        reason,
    })
}

/// Format a human-readable failure reason for a traffic group's verification report
fn format_verification_failure(v: &VerificationStats) -> String {
    if let Some(ref m) = v.first_mismatch {
        let key = m.key.as_deref().unwrap_or("<none>");
        format!(
            "{} verification failure(s) (first: {} key={} offset={}: {})",
            v.failures, m.kind, key, m.offset, m.detail
        )
    } else {
        format!("{} verification failure(s)", v.failures)
    }
}

/// A group's kernel split: the fraction of its completed requests that had
/// one, and unless all had one, why the others had none
struct KernelSplitOutcome {
    observed: f64,
    reason: Option<String>,
}

/// The kernel split of a group with kernel or hardware timestamps that
/// completed requests, or of one with a user-space stack's NIC timestamps
/// that completed some without a split; `None` for any other group
fn kernel_split(
    group: &TrafficGroupConfig,
    breakdown: &LatencyBreakdownStats,
) -> Option<KernelSplitOutcome> {
    let nic = group.timestamps == TimestampSourceConfig::Nic;
    if !group.timestamps.is_kernel() && !nic {
        return None;
    }
    let completed = breakdown.service_us.sample_count;
    let split = breakdown.kernel_split_count;
    if completed == 0 {
        return None;
    }
    let observed = split as f64 / completed as f64;
    if split == completed {
        return (!nic).then_some(KernelSplitOutcome { observed, reason: None });
    }
    let missing = breakdown.kernel_split_missing.unwrap_or_default();
    let mut causes = Vec::new();
    if missing.tx > 0 {
        causes.push(format!("{} missing TX", missing.tx));
    }
    if missing.rx > 0 {
        causes.push(format!("{} missing RX", missing.rx));
    }
    if missing.clock_mismatch > 0 {
        causes.push(format!("{} clock mismatch", missing.clock_mismatch));
    }
    if missing.reversed > 0 {
        causes.push(format!("{} reversed (RX < TX)", missing.reversed));
    }
    let reason = format!(
        "{split}/{completed} completed requests had a kernel split (timestamps = {}): {}",
        group.timestamps,
        causes.join(", ")
    );
    Some(KernelSplitOutcome { observed, reason: Some(reason) })
}

/// Run one validity check on a group's request counts
fn check_group_validity(
    check: ValidityCheck,
    limit: f64,
    group: &str,
    requests: Option<&RequestCounts>,
) -> ValidityResult {
    let outcome = |observed: Option<f64>, reason: Option<String>| ValidityResult {
        check,
        group: Some(group.to_string()),
        observed,
        limit,
        ok: reason.is_none(),
        reason,
    };
    let Some(requests) = requests else {
        return outcome(None, Some("the group recorded no requests".into()));
    };
    let (count, total) = match check {
        ValidityCheck::Unsent => (requests.unsent, requests.offered()),
        ValidityCheck::LateSends => (requests.late_sends, requests.sent),
        ValidityCheck::RequestsSent
        | ValidityCheck::KernelSplit
        | ValidityCheck::Verification
        | ValidityCheck::StalledConnections
        | ValidityCheck::LostConnections
        | ValidityCheck::NicRxMissed => {
            unreachable!("check_validity checks these elsewhere")
        }
    };
    let observed = if total == 0 {
        0.0
    } else {
        count as f64 / total as f64
    };
    if observed <= limit {
        return outcome(Some(observed), None);
    }
    let reason = match check {
        ValidityCheck::Unsent => format!(
            "{count}{bound} of {total} intended sends never went out ({}, limit {})",
            percent(observed),
            percent(limit),
            bound = if requests.unsent_capped {
                " (a lower bound)"
            } else {
                ""
            },
        ),
        ValidityCheck::LateSends => format!(
            "{count} of {total} sends lagged >{} µs ({}, limit {})",
            LATE_SEND_THRESHOLD.as_micros(),
            percent(observed),
            percent(limit),
        ),
        ValidityCheck::RequestsSent
        | ValidityCheck::KernelSplit
        | ValidityCheck::Verification
        | ValidityCheck::StalledConnections
        | ValidityCheck::LostConnections
        | ValidityCheck::NicRxMissed => {
            unreachable!("check_validity checks these elsewhere")
        }
    };
    outcome(Some(observed), Some(reason))
}

/// Student's t for a two-sided 95% interval, as (degrees of freedom, t)
pub(crate) const T95: [(f64, f64); 14] = [
    (1.0, 12.71),
    (2.0, 4.303),
    (3.0, 3.182),
    (4.0, 2.776),
    (5.0, 2.571),
    (6.0, 2.447),
    (7.0, 2.365),
    (8.0, 2.306),
    (9.0, 2.262),
    (10.0, 2.228),
    (12.0, 2.179),
    (15.0, 2.131),
    (20.0, 2.086),
    (30.0, 2.042),
];

/// Theil–Sen backlog growth per arrival with its 95% interval, plus the
/// minimum median as a share of the window when three buckets have samples.
fn growth(
    stats: &TupleStatsCollector,
    id: usize,
    start: u64,
    end: u64,
    offered: f64,
) -> Option<(Option<f64>, BacklogGrowth)> {
    let (first_send, drain) = stats.measurement_window_ns()?;
    let epoch = stats.experiment_start_ns();
    let width = stats.bucket_duration().as_nanos() as u64;
    // Every boundary in (start, end] was captured before drain, even if
    // the bucket had no replies. Only the latency guard excludes the last bucket.
    let offset = start - epoch;
    let seconds = stats.bucket_duration().as_secs_f64();
    let bins: Vec<_> = stats
        .backlog_series(id)
        .iter()
        .enumerate()
        .take(((end - epoch) / width) as usize)
        .skip((offset / width) as usize)
        .map(|(i, &backlog)| ((i + 1) as f64 * seconds, backlog as f64))
        .collect();
    if bins.len() < 3 || offered <= 0.0 {
        return None;
    }
    let partial = start != first_send && !offset.is_multiple_of(width);
    let first = offset / width + u64::from(partial);
    let stop = (end.min(drain - 1) - epoch) / width;
    let mut entries = stats.entries().filter(|(k, _)| k.group_id == id).peekable();
    let mut shortest = u64::MAX;
    let mut sampled = 0;
    for p in stats.time_series_by_group(id) {
        let mut observed = false;
        while let Some((_, e)) = entries.next_if(|(k, _)| k.time_bucket == p.time_bucket) {
            observed |= e.all_latency().percentile_sample_count() > 0;
        }
        if observed && (first..stop).contains(&p.time_bucket) {
            sampled += 1;
            shortest = shortest.min(p.latency_p50_ns);
        }
    }
    let span = (sampled >= 3).then(|| shortest as f64 / (end - start) as f64);
    let (slope, half) = crate::scan::growth(&bins, false);
    let share = |v: f64| v / offered;
    let (low, high) = (share(slope - half), share(slope + half));
    Some((
        span,
        BacklogGrowth {
            group: id,
            growth: share(slope),
            low,
            high,
        },
    ))
}

impl crate::config::OutcomeConfig {
    pub fn classify(
        &self,
        r: &DetailedExperimentResults,
        config: &ProfileConfig,
        stats: &TupleStatsCollector,
        silent: &[u64],
    ) -> Outcome {
        let req = &r.global.requests;
        let groups = &r.traffic_groups;
        let duration = r.experiment.measured_duration_secs;
        let policy = |id: usize| &config.traffic_groups[id].traffic_policy;
        let open = groups.iter().filter(|g| !matches!(policy(g.id), PolicyConfig::ClosedLoop));
        let replies = |id: usize| !matches!(config.protocol_configs[id], ProtocolConfig::Stream(_));
        let series: Vec<_> = open
            .clone()
            .filter(|g| replies(g.id))
            .map(|g| {
                let (start, end) = stats.measurement_window_ns()?;
                let rate = g.stats.requests.offered() as f64 / duration;
                growth(stats, g.id, start, end, rate)
            })
            .collect();
        let backlog: Vec<_> = series.iter().flatten().map(|&(_, growth)| growth).collect();
        let result = |name: &str, reason: &str, observed, limit| Outcome {
            name: name.into(),
            reason: reason.into(),
            observed,
            limit,
            backlog_growth: backlog.clone(),
        };
        let hit = |name, reason, value, limit| result(name, reason, Some(value), Some(limit));
        let busy = groups
            .iter()
            .filter(|g| replies(g.id) && g.stats.requests.offered() >= 10 * g.connections as u64);
        let verified = groups.iter().filter_map(|g| g.verification.as_ref());
        let lost = groups.iter().filter_map(|g| g.lost_connections.as_ref());
        let conns = groups.iter().flat_map(|g| &g.connection_addrs);
        for (reason, count) in [
            // Each also counts as an error reply, which says less
            ("wrong answers", verified.map(|v| v.failures).sum()),
            ("error replies", req.errors),
            ("lost connections", lost.map(|l| l.count).sum()),
            ("failed requests", req.failed),
            ("stalled connections", conns.filter(|c| c.stalled).count() as u64),
            ("silent load connections", busy.map(|g| silent[g.id]).sum()),
        ] {
            if count > 0 {
                return hit("fault", reason, count as f64, 0.0);
            }
        }
        if req.misses > 0 {
            return hit("invalid", "GETs found nothing", req.misses as f64, 0.0);
        }
        let share = |ns: u64| ns as f64 / 1e9 / duration;
        for w in &r.worker_threads {
            let idle = w.ntcp_counters.as_ref().and_then(|n| n.empty_poll_ns).map(share);
            if idle.is_none() && self.min_idle_ratio.is_some_and(|x| x > 0.0) {
                return result(
                    "invalid",
                    "client idle time not measured",
                    None,
                    self.min_idle_ratio,
                );
            }
            let least = self.min_idle_ratio.unwrap_or(0.05);
            if let Some(idle) = idle.filter(|&x| x < least) {
                return hit("invalid", "client idle time", idle, least);
            }
            if let Some(wait) = w.window_wait_ns.map(share).filter(|&v| v > self.max_cpu_wait_ratio)
            {
                return hit("invalid", "CPU wait", wait, self.max_cpu_wait_ratio);
            }
        }
        let failed_check = |v: &ValidityResult| {
            result("invalid", v.reason.as_deref().unwrap(), v.observed, Some(v.limit))
        };
        // Frames the client lost can cause backlog, so they rule out a verdict
        // of overload, not only a good load.
        if let Some(v) = r.validity.iter().find(|v| v.check == ValidityCheck::NicRxMissed) {
            return failed_check(v);
        }
        let low = backlog.iter().map(|b| b.low).fold(f64::NEG_INFINITY, f64::max);
        if low > self.max_backlog_growth {
            return hit("over", "backlog growth, lower end", low, self.max_backlog_growth);
        }
        for g in open.clone() {
            let workers = r.worker_threads.iter().filter(|w| g.threads.contains(&w.thread_id));
            let cap: u64 = workers.map(|w| w.cap_blocked_sends).sum();
            if cap > 0 {
                return hit("over", "cap-blocked sends", cap as f64, 0.0);
            }
        }
        for measured in &series {
            let Some((Some(span), _)) = *measured else {
                return result("invalid", "backlog not measured", None, None);
            };
            let limit = self.max_request_window_ratio;
            if span > limit {
                return hit("invalid", "window too short", span, limit);
            }
        }
        if req.timed_out > 0 {
            return hit("fault", "timed out requests", req.timed_out as f64, 0.0);
        }
        let write_blocked = |ratio, limit| hit("failed", "write-blocked sends", ratio, limit);
        let v = &config.validity;
        let mut late = 0.0_f64;
        for g in open {
            let q = &g.stats.requests;
            let total = q.offered() as f64;
            if total == 0.0 {
                continue;
            }
            let sent = q.sent + q.one_way_sent;
            if sent > 0 {
                let blocked = q.late_sends - q.unblocked_late_sends + q.one_way_blocked_late;
                let blocked_late = blocked as f64 / sent as f64;
                if blocked_late > v.max_late_send_ratio {
                    return write_blocked(blocked_late, v.max_late_send_ratio);
                }
            }
            if q.sent > 0 {
                late = late.max(q.client_late_sends() as f64 / q.sent as f64);
            }
            // A capped unsent count gives only a lower bound on the denominator.
            if !q.unsent_capped {
                let blocked_unsent = q.write_blocked_unsent as f64 / total;
                if blocked_unsent > v.max_unsent_ratio {
                    return write_blocked(blocked_unsent, v.max_unsent_ratio);
                }
            }
            let ratio = g.stats.total_requests as f64 / total;
            if replies(g.id) && ratio < self.min_throughput_ratio {
                return hit("failed", "throughput", ratio, self.min_throughput_ratio);
            }
        }
        if late > self.max_unblocked_late_ratio {
            return hit("invalid", "unblocked late sends", late, self.max_unblocked_late_ratio);
        }
        if let Some(v) = r.validity.iter().find(|v| !v.ok) {
            return failed_check(v);
        }
        let high = backlog.iter().map(|b| b.high).fold(f64::NEG_INFINITY, f64::max);
        if high >= self.max_backlog_growth {
            return hit("undecided", "backlog growth, upper end", high, self.max_backlog_growth);
        }
        result("good", "no issues detected", None, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use xylem_core::stats::{SamplingPolicy, TupleStatsCollector};

    /// A validated profile with a fixed-rate group "api" and a closed-loop
    /// group "batch", followed by `extra` TOML
    fn profile(extra: &str) -> Result<ProfileConfig> {
        let text = format!(
            r#"
[experiment]
name = "thresholds"
duration = "1s"

[[traffic_groups]]
name = "api"
target = "127.0.0.1:9"
protocol = "xylem-echo"
threads = [0]
connections_per_thread = 1
traffic_policy = {{ type = "fixed-rate", rate = 1000.0 }}

[[traffic_groups]]
name = "batch"
target = "127.0.0.1:9"
protocol = "xylem-echo"
threads = [1]
connections_per_thread = 1
traffic_policy = {{ type = "closed-loop" }}

[output]
file = "unused"

{extra}
"#
        );
        let mut config: ProfileConfig = toml::from_str(&text)?;
        config.validate()?;
        Ok(config)
    }

    /// Stats of the test profile: group "api" completed 100 requests of
    /// 1..=100 µs, each with a kernel split of a 1 µs host stack, group
    /// "batch" 10 requests of 1..=10 ms with user-space timestamps only
    fn stats() -> TupleStatsCollector {
        use xylem_core::stats::{KernelSplit, LatencyBreakdown};
        let mut stats = TupleStatsCollector::new(SamplingPolicy::default(), Duration::from_secs(1));
        stats.register_group_policy(0, SamplingPolicy::default());
        stats.register_group_policy(1, SamplingPolicy::default());
        for us in 1..=100 {
            let latency = Duration::from_micros(us);
            stats.record_latency(0, 0, latency);
            let kernel = KernelSplit {
                clock: xylem_transport::KernelClock::Realtime,
                network_server: latency,
                host_stack: Duration::from_micros(1),
                user_round_trip: latency + Duration::from_micros(1),
            };
            stats.record_breakdown(
                0,
                &LatencyBreakdown {
                    service: latency,
                    kernel: Some(kernel),
                    miss: None,
                    connect: None,
                    connect_request: None,
                },
            );
        }
        for ms in 1..=10 {
            let latency = Duration::from_millis(ms);
            stats.record_latency(1, 0, latency);
            stats.record_breakdown(1, &LatencyBreakdown::user_space(latency));
        }
        stats
    }

    /// Results of `config`, from [`stats`]. Every request was sent on time.
    fn results(config: &ProfileConfig) -> DetailedExperimentResults {
        results_of(config, &stats())
    }

    /// Results of `config` from `stats`, with "api" and "batch" sending 100
    /// and 10 requests
    fn results_of(
        config: &ProfileConfig,
        stats: &TupleStatsCollector,
    ) -> DetailedExperimentResults {
        let mut results = DetailedExperimentResults::from_tuple_stats(
            "thresholds".into(),
            None,
            None,
            "127.0.0.1:9".into(),
            "xylem-echo".into(),
            "tcp".into(),
            Duration::from_secs(1),
            stats,
            &config.traffic_groups,
            false,
        );
        for (group, sent) in results.traffic_groups.iter_mut().zip([100, 10]) {
            group.stats.requests.sent = sent;
        }
        results.global.requests.sent = 110;
        results
    }

    #[test]
    fn outcome_requires_records_ten_buckets_validity_and_fractions() {
        let section = "[outcome]\nmax_backlog_growth = 0.001\n[stats]";
        let bad = |stats| profile(&format!("{section}\n{stats}")).unwrap_err().to_string();
        assert!(bad("bucket_duration = '100ms'").contains("include_records = true"));
        assert!(bad("include_records = true\nbucket_duration = '101ms'").contains("10 to 10,000 ×"));
        assert!(bad("include_records = true\nbucket_duration = '10us'").contains("10 to 10,000 ×"));
        assert!(profile("[outcome]\n[stats]\ninclude_records = true")
            .unwrap_err()
            .to_string()
            .contains("max_backlog_growth"));
        let valid = "include_records = true\nbucket_duration = '100ms'";
        assert!(bad(&format!("{valid}\n[validity]\nenabled = false")).contains("enabled = true"));
        for ratio in ["nan", "97"] {
            let text = format!("[outcome]\nmax_backlog_growth = {ratio}\n[stats]\n{valid}");
            assert!(profile(&text).unwrap_err().to_string().contains("outcome.max_backlog_growth"));
        }
    }

    const BUCKET: u64 = 500_000_000;

    fn measured(
        us: [u64; 10],
        policy: SamplingPolicy,
    ) -> (ProfileConfig, TupleStatsCollector, DetailedExperimentResults) {
        measured_backlog(us, [0; 10], policy)
    }

    fn measured_backlog(
        us: [u64; 10],
        backlog: [u64; 10],
        policy: SamplingPolicy,
    ) -> (ProfileConfig, TupleStatsCollector, DetailedExperimentResults) {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt};
        let mut c = profile("").unwrap();
        c.outcome = Some(toml::from_str("max_backlog_growth = 0.001").unwrap());
        c.traffic_groups[0].connections_per_thread = 2;
        c.experiment.duration = Some(Duration::from_secs(5));
        c.stats.bucket_duration = Duration::from_nanos(BUCKET);
        c.stats.include_records = true;
        c.validate().unwrap();
        let mut stats = TupleStatsCollector::with_start_time(policy, c.stats.bucket_duration, 0);
        // The first bucket covers 250 ms. Catch up after a pause in the next nonempty bucket.
        let mut due = 0;
        for (k, micros) in us.into_iter().enumerate() {
            due += if k == 0 { 50 } else { 100 };
            stats.record_backlog_sample(0, backlog[k]);
            if micros == 0 {
                continue;
            }
            let ns = (k as u64 * BUCKET).max(BUCKET / 2);
            let latency = Duration::from_micros(micros);
            let split = LatencyBreakdown::user_space(latency);
            let at = ReceivedAt { ns, drained: false };
            for i in 0..std::mem::take(&mut due) {
                stats.record_response_at(0, i % 2, 1, latency, &split, at);
            }
            if k == 0 {
                stats.record_response_at(1, 0, 1, latency, &split, at);
            }
        }
        stats.request_counts_mut(1).sent = 1;
        stats.request_counts_mut(0).sent = 950;
        stats.end_measurement(10 * BUCKET);
        let at = ReceivedAt { ns: 11 * BUCKET, drained: true };
        let latency = Duration::from_secs(2);
        let split = LatencyBreakdown::user_space(latency);
        for i in 0..due {
            stats.record_response_at(0, i % 2, 1, latency, &split, at);
        }
        let mut r = DetailedExperimentResults::from_tuple_stats(
            "run".into(),
            None,
            None,
            "host".into(),
            "xylem-echo".into(),
            "tcp".into(),
            Duration::from_secs(5),
            &stats,
            &c.traffic_groups,
            true,
        );
        r.worker_threads = workers_with_close_timeouts(&[None, None]);
        evaluate(&mut r, &c);
        (c, stats, r)
    }

    #[test]
    fn outcome_uses_growth_not_absolute_latency_or_one_pause() {
        let mut pause = [10; 10];
        pause[4] = 100;
        let mut first = [24; 10];
        first[0] = 10;
        for (backlog, name) in [([10; 10], "good"), (pause, "undecided"), (first, "undecided")] {
            let (c, stats, r) = measured_backlog([50_000; 10], backlog, SamplingPolicy::Unlimited);
            let outcome = c.outcome.as_ref().unwrap().classify(&r, &c, &stats, &[0, 0]);
            assert_eq!(outcome.name, name, "{outcome:?}");
            assert!(outcome.backlog_growth[0].growth.abs() < 1e-12, "{outcome:?}");
        }
    }

    #[test]
    fn growth_inside_a_longer_run() {
        let mut us = [1000; 10];
        let mut backlog = [0; 10];
        // The backlog spike in bucket 4 must widen the interval despite zero replies.
        us[2..7].copy_from_slice(&[10_000, 11_000, 0, 6500, 14_000]);
        backlog[2..7].copy_from_slice(&[20, 22, 34, 26, 28]);
        let (_, stats, _) = measured_backlog(us, backlog, SamplingPolicy::Unlimited);
        let (span, share) = growth(&stats, 0, 2 * BUCKET, 7 * BUCKET, 1000.).unwrap();
        assert_eq!(span, Some(0.0026));
        assert!((share.growth - 0.004).abs() < 1e-12);
        assert!(share.low < 0.0 && share.high > 0.01);
    }

    #[test]
    fn growth_interval_allows_for_dependent_buckets() {
        let backlog = [10, 12, 15, 14, 13, 16, 18, 17, 16, 0];
        let (_, stats, _) = measured_backlog([50_000; 10], backlog, SamplingPolicy::Unlimited);
        let (_, b) = growth(&stats, 0, BUCKET / 2, 9 * BUCKET, 200.).unwrap();
        // Worked out apart from this code, with the lag-1 autocorrelation of 0.139
        for (value, expected) in [(b.growth, 0.0075), (b.low, 0.001369641), (b.high, 0.013630359)] {
            assert!((value - expected).abs() < 1e-8, "{b:?}");
        }
    }

    #[test]
    fn outcome_first_match_wins_across_threads() {
        let mut us = std::array::from_fn(|k| 120_000 + k as u64 * 2000);
        us[9] = 1; // The last bucket would make the window look long enough.
        let backlog = std::array::from_fn(|k| k as u64);
        let (c, stats, mut r) = measured_backlog(us, backlog, SamplingPolicy::Unlimited);
        let mut limits = c.outcome.clone().unwrap();
        let judge = |limits: &crate::config::OutcomeConfig, r: &DetailedExperimentResults| {
            limits.classify(r, &c, &stats, &[0, 0])
        };
        r.global.requests.errors = 1;
        r.global.requests.misses = 7;
        r.worker_threads[1].window_wait_ns = Some(50_000_000);
        r.global.requests.timed_out = 1;
        r.worker_threads[0].cap_blocked_sends = 1;
        r.traffic_groups[0].stats.requests.late_sends = 9;
        r.traffic_groups[0].stats.requests.unblocked_late_sends = 9;
        r.traffic_groups[1].verification = Some(VerificationStats {
            verified: 9,
            failures: 1,
            first_mismatch: None,
        });
        let wrong = judge(&limits, &r);
        assert_eq!((wrong.name.as_str(), wrong.reason.as_str()), ("fault", "wrong answers"));
        r.traffic_groups[1].verification = None;
        assert_eq!(judge(&limits, &r).reason, "error replies");
        r.global.requests.errors = 0;
        let miss = judge(&limits, &r);
        assert_eq!(miss.name, "invalid");
        assert_eq!(miss.reason, "GETs found nothing");
        assert_eq!((miss.observed, miss.limit), (Some(7.0), Some(0.0)));
        r.global.requests.misses = 0;
        assert_eq!(judge(&limits, &r).reason, "CPU wait");
        r.worker_threads[1].window_wait_ns = None;
        let counters = xylem_transport::NtcpCounters::default;
        r.worker_threads[0].ntcp_counters = Some((counters(), counters()).into());
        assert_eq!(judge(&limits, &r).reason, "client idle time");
        r.worker_threads[0].ntcp_counters = None;
        limits.min_idle_ratio = Some(0.1);
        assert_eq!(judge(&limits, &r).reason, "client idle time not measured");
        limits.min_idle_ratio = Some(0.0);
        assert_eq!(judge(&limits, &r).reason, "backlog growth, lower end");
        limits.min_idle_ratio = None;
        // 1 more open request per 500 ms = 2/s, or 1% of 200/s.
        let over = judge(&limits, &r);
        assert_eq!(over.name, "over");
        assert!((over.observed.unwrap() - 0.01).abs() < 1e-9);
        assert!((over.backlog_growth[0].growth - 0.01).abs() < 1e-12);
        assert_eq!(over.limit, Some(0.001));
        limits.max_backlog_growth = 0.03;
        for timed_out in [1, 0] {
            r.global.requests.timed_out = timed_out;
            let cap = judge(&limits, &r);
            assert_eq!((cap.name.as_str(), cap.reason.as_str()), ("over", "cap-blocked sends"));
            assert_eq!((cap.observed, cap.limit), (Some(1.0), Some(0.0)));
        }
        r.global.requests.timed_out = 1;
        r.worker_threads[0].cap_blocked_sends = 0;
        assert_eq!(judge(&limits, &r).reason, "window too short");
        limits.max_request_window_ratio = 0.2;
        assert_eq!(judge(&limits, &r).reason, "timed out requests");
        r.global.requests.timed_out = 0;
        assert_eq!(judge(&limits, &r).reason, "unblocked late sends");
        r.worker_threads[1].write_blocked_sends = 6; // Only the closed loop uses thread 1.
        assert_eq!(judge(&limits, &r).reason, "unblocked late sends");
        r.worker_threads[0].write_blocked_sends = 6;
        r.traffic_groups[0].stats.requests.unblocked_late_sends = 3;
        assert_eq!(judge(&limits, &r).name, "good");
        r.worker_threads[0].write_blocked_sends = 100;
        r.traffic_groups[0].stats.requests.late_sends = 10;
        r.traffic_groups[0].stats.requests.unblocked_late_sends = 10;
        evaluate(&mut r, &c);
        let o = judge(&limits, &r);
        assert_eq!((o.name.as_str(), o.reason.as_str()), ("invalid", "unblocked late sends"));
        assert_eq!(o.observed, Some(10.0 / 950.0));
        r.traffic_groups[0].stats.requests.unblocked_late_sends = 0;
        let o = judge(&limits, &r);
        assert_eq!((o.name.as_str(), o.reason.as_str()), ("failed", "write-blocked sends"));
        r.traffic_groups[0].stats.requests.late_sends = 0;
        r.worker_threads[0].write_blocked_sends = 0;
        r.traffic_groups[0].stats.requests.sent = 998;
        r.traffic_groups[0].stats.requests.unsent = 2;
        evaluate(&mut r, &c);
        r.traffic_groups[0].stats.total_requests = 969;
        assert_eq!(judge(&limits, &r).reason, "throughput");
        r.traffic_groups[0].stats.total_requests = 970;
        let invalid = r.validity.iter().find(|v| !v.ok).unwrap();
        assert_eq!(judge(&limits, &r).reason, *invalid.reason.as_ref().unwrap());
    }

    #[test]
    fn client_nic_drops_invalidate_the_run_and_the_load_before_overload() {
        let window = |rx_missed: Option<u64>| {
            Some(crate::output::NicRxDropsWindow {
                scope: "DPDK port 0".into(),
                rx_missed,
                rx_missed_source: None,
                rx_missed_unmeasured: rx_missed.is_none().then(|| "no q-counter".into()),
                rx_nombuf: 0,
            })
        };
        let growing = std::array::from_fn(|k| k as u64);
        for (backlog, cap, without) in [
            ([0; 10], 0, ("good", "no issues detected")),
            ([0; 10], 1, ("over", "cap-blocked sends")),
            (growing, 0, ("over", "backlog growth, lower end")),
        ] {
            let (c, stats, mut r) =
                measured_backlog([1000; 10], backlog, SamplingPolicy::Unlimited);
            r.worker_threads[0].cap_blocked_sends = cap;
            let judge = |r: &mut DetailedExperimentResults| {
                let verdict = evaluate(r, &c);
                (verdict, c.outcome.as_ref().unwrap().classify(r, &c, &stats, &[0, 0]))
            };
            // Zero, unmeasured and unreported drops leave the load as it was.
            for drops in [window(Some(0)), window(None), None] {
                r.worker_threads[0].nic_rx_drops = drops;
                let (verdict, o) = judge(&mut r);
                assert_eq!(
                    (verdict, (o.name.as_str(), o.reason.as_str())),
                    (Verdict::Pass, without)
                );
                assert!(r.validity.iter().all(|v| v.check != ValidityCheck::NicRxMissed));
            }

            // Any worker's drops count, next to one that could not measure them.
            r.worker_threads[0].nic_rx_drops = window(None);
            r.worker_threads[1].nic_rx_drops = window(Some(3));
            let (verdict, o) = judge(&mut r);
            assert_eq!((verdict, o.name.as_str()), (Verdict::InvalidRun, "invalid"), "{without:?}");
            assert_eq!(o.reason, "the client NIC dropped 3 received frames (rx_missed)");
            assert_eq!((o.observed, o.limit), (Some(3.0), Some(0.0)));
            let failed: Vec<_> = r.validity.iter().filter(|v| !v.ok).collect();
            assert_eq!(failed.len(), 1, "{failed:?}");
            assert_eq!(
                (failed[0].key(), failed[0].observed_text(), failed[0].limit_text()),
                ("nic_rx_missed".into(), "3".into(), "0".into())
            );

            // A fault still says more than the drops.
            r.global.requests.errors = 1;
            let (verdict, o) = judge(&mut r);
            assert_eq!((verdict, o.name.as_str()), (Verdict::InvalidRun, "fault"));
            assert_eq!(o.reason, "error replies");
        }
    }

    #[test]
    fn outcome_does_not_borrow_blocked_writes_from_a_closed_loop() {
        let (mut c, stats, mut r) = measured([1000; 10], SamplingPolicy::Unlimited);
        c.traffic_groups[1].threads = vec![0];
        c.validate().unwrap();
        r.traffic_groups[1].threads = vec![0];
        r.worker_threads.truncate(1);
        r.worker_threads[0].write_blocked_sends = 1;
        r.traffic_groups[0].stats.requests.unsent = 1;
        let batch = &mut r.traffic_groups[1].stats.requests;
        (batch.unsent, batch.write_blocked_unsent) = (1, 1);
        (r.global.requests.unsent, r.global.requests.write_blocked_unsent) = (2, 1);
        assert_eq!(evaluate(&mut r, &c), Verdict::InvalidRun);
        let o = c.outcome.as_ref().unwrap().classify(&r, &c, &stats, &[0, 0]);
        assert_eq!(o.name, "invalid", "{o:?}");
        assert_eq!((o.observed, o.limit), (Some(1.0 / 951.0), Some(0.001)));
    }

    #[test]
    fn outcome_isolates_two_open_groups_on_one_worker_in_either_order() {
        use xylem_core::stats::{LatencyBreakdown, ReceivedAt};
        let (mut c, mut stats, _) = measured([1000; 10], SamplingPolicy::Unlimited);
        c.traffic_groups[1].traffic_policy = c.traffic_groups[0].traffic_policy.clone();
        c.traffic_groups[1].threads = vec![0];
        c.validate().unwrap();
        // The second group also needs a measured backlog now that it is open-loop.
        let latency = Duration::from_millis(1);
        let split = LatencyBreakdown::user_space(latency);
        for k in 1..10 {
            let at = ReceivedAt { ns: k * BUCKET, drained: false };
            stats.record_response_at(1, 0, 1, latency, &split, at);
        }
        for _ in 0..10 {
            stats.record_backlog_sample(1, 0);
        }
        let mut r = results_of(&c, &stats);
        r.worker_threads = workers_with_close_timeouts(&[None]);
        for gap in [0_usize, 1] {
            let cases = [(5, "invalid", 10.0 / 960.0), (11, "failed", 11.0 / 10_000.0)];
            for (blocked, name, observed) in cases {
                r.worker_threads[0].write_blocked_sends = blocked;
                for (id, sent, unsent, writes) in
                    [(gap, 950, 10, 0), (1 - gap, 10_000 - blocked, blocked, blocked)]
                {
                    let group = &mut r.traffic_groups[id].stats;
                    group.total_requests = sent;
                    let q = &mut group.requests;
                    (q.sent, q.completed) = (sent, sent);
                    (q.unsent, q.write_blocked_unsent) = (unsent, writes);
                }
                r.global.requests = r.traffic_groups[0].stats.requests.clone();
                r.global.requests.merge(&r.traffic_groups[1].stats.requests);
                r.global.total_requests = r.global.requests.completed;
                assert_eq!(evaluate(&mut r, &c), Verdict::InvalidRun);
                let o = c.outcome.as_ref().unwrap().classify(&r, &c, &stats, &[0, 0]);
                assert_eq!(o.name, name, "gap group {gap}, {blocked} blocked: {o:?}");
                assert_eq!((o.observed, o.limit), (Some(observed), Some(0.001)));
                if name == "failed" {
                    assert_eq!(o.reason, "write-blocked sends");
                }
            }
        }
    }

    #[test]
    fn stream_unsent_uses_all_offers_and_blocked_late_uses_accepted_writes() {
        let mut c = profile(
            r#"
[stats]
include_records = true
bucket_duration = "100ms"
[outcome]
max_backlog_growth = 0.001
[thresholds]
"requests.one_way_blocked_late" = [">= 0"]
"requests.one_way_sent{group=api}" = [">= 0"]
"requests.write_blocked_unsent{group=api}" = [">= 0"]
"#,
        )
        .unwrap();
        c.traffic_groups.truncate(1);
        c.traffic_groups[0].protocol = "stream".into();
        c.validate().unwrap();
        let run = |sent: u64, unsent, blocked, late, capped| {
            let mut stats =
                TupleStatsCollector::new(SamplingPolicy::Unlimited, c.stats.bucket_duration);
            if sent > 0 {
                stats.record_tx_bytes(0, 0, sent as usize * 65_536);
            }
            let q = stats.request_counts_mut(0);
            (q.one_way_sent, q.one_way_blocked_late) = (sent, late);
            (q.unsent, q.write_blocked_unsent, q.unsent_capped) = (unsent, blocked, capped);
            let mut r = DetailedExperimentResults::from_tuple_stats(
                "stream".into(),
                None,
                None,
                "host".into(),
                "stream".into(),
                "tcp".into(),
                Duration::from_secs(1),
                &stats,
                &c.traffic_groups,
                true,
            );
            evaluate(&mut r, &c);
            assert_eq!(r.traffic_groups[0].stats.requests, r.global.requests);
            let observed: Vec<_> = r.thresholds.iter().map(|t| t.observed).collect();
            assert_eq!(observed, [late, sent, blocked].map(|n| Some(n as f64)));
            let check = |kind| r.validity.iter().find(|v| v.check == kind).unwrap().observed;
            assert_eq!(check(ValidityCheck::Unsent), Some(unsent as f64 / (sent + unsent) as f64));
            assert_eq!(check(ValidityCheck::LateSends), Some(0.0));
            // A stream expects no replies, even if a silent connection is reported.
            let o = c.outcome.as_ref().unwrap().classify(&r, &c, &stats, &[1]);
            (r, o)
        };

        // Zero data still fails validity, but a blocked first write determines the outcome.
        let (r, o) = run(0, 2_000, 2_000, 0, false);
        assert_eq!(r.validity[0].reason.as_deref(), Some("the group transferred no data"));
        assert_eq!((o.name.as_str(), o.reason.as_str()), ("failed", "write-blocked sends"));
        assert_eq!((o.observed, o.limit), (Some(1.0), Some(0.001)));
        assert_eq!(run(0, 2_000, 0, 0, false).1.name, "invalid");

        let (r, o) = run(1_999, 1, 1, 0, false);
        assert_eq!((r.verdict, o.name.as_str()), (Verdict::Pass, "good"));
        // Of 500 unsent arrivals, 499 were overdue before the write blocked.
        let (_, o) = run(1_500, 500, 1, 0, false);
        assert_eq!((o.name.as_str(), o.observed), ("invalid", Some(0.25)));
        let (_, o) = run(1_500, 500, 3, 0, false);
        assert_eq!((o.name.as_str(), o.observed), ("failed", Some(3.0 / 2_000.0)));

        for capped in [false, true] {
            let (_, o) = run(8_000, 8_000, 3, 80, capped);
            assert_eq!((o.name.as_str(), o.observed), ("invalid", Some(0.5)));
            let (_, o) = run(8_000, 8_000, 3, 81, capped);
            assert_eq!((o.name.as_str(), o.reason.as_str()), ("failed", "write-blocked sends"));
            assert_eq!((o.observed, o.limit), (Some(81.0 / 8_000.0), Some(0.01)));
        }
    }

    #[test]
    fn standalone_outcome_uses_blocked_unsent_at_the_reconnect_limit() {
        let (mut c, stats, mut r) = measured([1000; 10], SamplingPolicy::Unlimited);
        let group = &mut c.traffic_groups[0];
        group.connections_per_thread = 1;
        group.max_pending_per_connection = 2;
        group.max_requests_per_connection = Some(1);
        c.validate().unwrap();
        r.worker_threads[0].write_blocked_sends = 1;
        r.traffic_groups[0].connections = 1;
        let api = &mut r.traffic_groups[0].stats;
        api.total_requests = 997;
        (api.requests.sent, api.requests.completed, api.requests.unsent) = (997, 997, 3);
        // The last request on the connection blocked, holding up two more arrivals.
        for (blocked, name) in [(1, "invalid"), (3, "failed")] {
            r.traffic_groups[0].stats.requests.write_blocked_unsent = blocked;
            r.global.requests = r.traffic_groups[0].stats.requests.clone();
            r.global.requests.merge(&r.traffic_groups[1].stats.requests);
            r.global.total_requests = r.global.requests.completed;
            assert_eq!(evaluate(&mut r, &c), Verdict::InvalidRun);
            let o = c.outcome.as_ref().unwrap().classify(&r, &c, &stats, &[0, 0]);
            assert_eq!(o.name, name, "{o:?}");
            assert_eq!((o.observed, o.limit), (Some(0.003), Some(0.001)));
            if blocked == 3 {
                assert_eq!(o.reason, "write-blocked sends");
            }
        }
    }

    #[test]
    fn outcome_excludes_estimated_pdu_waits_only_from_client_late_sends() {
        let (c, stats, mut r) = measured([1000; 10], SamplingPolicy::Unlimited);
        let judge = |r: &mut DetailedExperimentResults| {
            evaluate(r, &c);
            c.outcome.as_ref().unwrap().classify(r, &c, &stats, &[0, 0])
        };
        let group = &mut r.traffic_groups[0].stats;
        group.total_requests = 1000;
        let q = &mut group.requests;
        q.sent = 1000;
        (q.late_sends, q.unblocked_late_sends, q.pdu_wait_upper_estimate) = (10, 10, 5);
        assert_eq!(judge(&mut r).name, "good");

        r.traffic_groups[0].stats.requests.pdu_wait_upper_estimate = 4;
        let o = judge(&mut r);
        assert_eq!(o.reason, "unblocked late sends");
        assert_eq!((o.observed, o.limit), (Some(0.006), Some(0.005)));

        // One blocked send and ten estimated waits still count as eleven late sends for validity.
        let q = &mut r.traffic_groups[0].stats.requests;
        (q.late_sends, q.pdu_wait_upper_estimate) = (11, 10);
        let o = judge(&mut r);
        assert_eq!(o.name, "invalid");
        assert_eq!((o.observed, o.limit), (Some(0.011), Some(0.01)));
    }

    #[test]
    fn outcome_checks_cap_then_blocked_late_then_blocked_unsent_then_throughput() {
        let (mut c, stats, mut r) = measured([1000; 10], SamplingPolicy::Unlimited);
        c.validity.max_late_send_ratio = 0.02;
        c.validity.max_unsent_ratio = 0.005;
        let judge = |r: &mut DetailedExperimentResults| {
            evaluate(r, &c);
            c.outcome.as_ref().unwrap().classify(r, &c, &stats, &[0, 0])
        };
        let q = &mut r.traffic_groups[0].stats.requests;
        (q.unsent, q.write_blocked_unsent) = (50, 10);
        (q.late_sends, q.unblocked_late_sends) = (21, 1);
        r.worker_threads[0].cap_blocked_sends = 1;
        let cap = judge(&mut r);
        assert_eq!((cap.name.as_str(), cap.reason.as_str()), ("over", "cap-blocked sends"));
        r.worker_threads[0].cap_blocked_sends = 0;
        for capped in [true, false] {
            r.traffic_groups[0].stats.requests.unsent_capped = capped;
            let o = judge(&mut r);
            assert_eq!((o.name.as_str(), o.reason.as_str()), ("failed", "write-blocked sends"));
            assert_eq!((o.observed, o.limit), (Some(20.0 / 950.0), Some(0.02)));
        }
        // Exactly 19 of 950 sent and 5 of 1,000 intended meet their respective limits.
        r.traffic_groups[0].stats.requests.late_sends = 20;
        let o = judge(&mut r);
        assert_eq!((o.name.as_str(), o.reason.as_str()), ("failed", "write-blocked sends"));
        assert_eq!((o.observed, o.limit), (Some(0.01), Some(0.005)));
        r.traffic_groups[0].stats.requests.write_blocked_unsent = 5;
        let o = judge(&mut r);
        assert_eq!((o.name.as_str(), o.reason.as_str()), ("failed", "throughput"));
        assert_eq!((o.observed, o.limit), (Some(0.95), Some(0.97)));
    }

    #[test]
    fn outcome_needs_sampled_buckets_and_counts_in_window_completions() {
        let (mut c, stats, mut r) = measured([1000; 10], SamplingPolicy::None);
        let limits = c.outcome.as_ref().unwrap();
        let o = limits.classify(&r, &c, &stats, &[0, 0]);
        assert_eq!(o.name, "invalid");
        assert_eq!(o.reason, "backlog not measured");
        assert_eq!((o.observed, o.limit), (None, None));
        c.protocol_configs[0] = ProtocolConfig::Stream(Default::default());
        r.traffic_groups[0].stats.total_requests = 0;
        assert_eq!(limits.classify(&r, &c, &stats, &[0, 0]).name, "good");
        for (start, name) in [(3, "good"), (7, "failed")] {
            let mut us = [1000; 10];
            us[start..start + 3].fill(0);
            let (c, stats, r) = measured(us, SamplingPolicy::Unlimited);
            let o = c.outcome.as_ref().unwrap().classify(&r, &c, &stats, &[0, 0]);
            assert_eq!(o.name, name);
            if start == 7 {
                assert_eq!(o.reason, "throughput");
            }
        }
    }

    #[test]
    fn silent_connections_need_ten_offers_per_load_connection() {
        let (c, stats, mut r) = measured([1000; 10], SamplingPolicy::Unlimited);
        let limits = c.outcome.as_ref().unwrap();
        r.traffic_groups[0].stats.requests.sent = 19;
        r.traffic_groups[0].stats.total_requests = 19;
        assert_eq!(limits.classify(&r, &c, &stats, &[1, 0]).name, "good");
        r.traffic_groups[0].stats.requests.unsent = 1;
        let fault = limits.classify(&r, &c, &stats, &[1, 0]);
        assert_eq!(fault.reason, "silent load connections");
        assert_eq!(fault.observed, Some(1.));
        r.traffic_groups[0].stats.requests = RequestCounts::default();
        let nothing = limits.classify(&r, &c, &stats, &[0, 0]);
        assert_eq!(nothing.reason, "backlog not measured");
    }

    #[test]
    fn empty_latency_summaries_are_unavailable_but_zero_samples_are_valid() {
        let config = profile(
            r#"
[thresholds]
latency = ["mean < 1us", "p50 < 1us", "p95 < 1us", "p99 < 1us", "p99.9 < 1us", "p99.99 < 1us", "p99.999 < 1us"]
"latency.p99_us" = ["!= 1us"]
"latency.sample_count" = [">= 0"]
"latency{group=api}" = ["mean < 1us", "p99 < 1us"]
error_latency = ["mean < 1us", "p99 < 1us"]
"error_latency{group=api}" = ["mean < 1us", "p99 < 1us"]
"send_lag.late_threshold_us" = ["> 0us"]
"#,
        )
        .unwrap();
        let mut results = results(&config);
        results.global.latency = LatencyStats::default();
        results.global.error_latency = LatencyStats::default();
        results.traffic_groups[0].stats.latency = LatencyStats::default();
        results.traffic_groups[0].stats.error_latency = LatencyStats::default();

        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            if threshold.metric == "latency.sample_count"
                || threshold.metric == "send_lag.late_threshold_us"
            {
                assert!(threshold.ok, "{threshold:?}");
            } else {
                assert_eq!(threshold.observed, None, "{threshold:?}");
                assert!(!threshold.ok, "{threshold:?}");
            }
        }

        // A zero duration with a recorded sample is a real value. Give each
        // scope a different count to verify that it uses its own summary.
        results.global.latency.sample_count = 1;
        results.global.latency.percentile_sample_count = Some(1);
        results.traffic_groups[0].stats.error_latency.sample_count = 1;
        results.traffic_groups[0].stats.error_latency.percentile_sample_count = Some(1);
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            let available = (threshold.metric.starts_with("latency") && threshold.group.is_none())
                || (threshold.metric == "error_latency"
                    && threshold.group.as_deref() == Some("api"))
                || threshold.metric == "send_lag.late_threshold_us";
            if threshold.metric == "latency.sample_count" {
                assert_eq!(threshold.observed, Some(1.0));
                assert!(threshold.ok);
            } else if available {
                assert!(threshold.observed.is_some(), "{threshold:?}");
                if threshold.metric != "send_lag.late_threshold_us" {
                    assert_eq!(threshold.observed, Some(0.0), "{threshold:?}");
                }
                assert!(threshold.ok, "{threshold:?}");
            } else {
                assert_eq!(threshold.observed, None, "{threshold:?}");
                assert!(!threshold.ok, "{threshold:?}");
            }
        }

        results.global.error_latency.sample_count = 1;
        results.global.error_latency.percentile_sample_count = Some(1);
        results.traffic_groups[0].stats.latency.sample_count = 1;
        results.traffic_groups[0].stats.latency.percentile_sample_count = Some(1);
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        assert!(results.thresholds.iter().all(|threshold| threshold.ok));
    }

    #[test]
    fn percentile_thresholds_require_retained_samples() {
        let mut config = profile(
            r#"
[thresholds]
latency = ["p50 < 1ms", "p95 < 1ms", "p99 < 1ms", "p99.9 < 1ms", "p99.99 < 1ms", "p99.999 < 1ms", "mean == 5us", "min == 0us", "max == 10us"]
"latency.p99_us" = ["!= 1ms"]
"latency{group=api}" = ["p99 < 1ms", "mean == 5us"]
error_latency = ["p99 < 1ms", "mean == 5us"]
"error_latency{group=api}" = ["p99 < 1ms", "mean == 5us"]
"latency.percentile_sample_count" = ["== 0"]
"requests.sent" = ["> 0"]
"#,
        )
        .unwrap();
        let policy = SamplingPolicy::Limited { max_samples: 0, rate: 1.0 };
        config.traffic_groups[0].sampling_policy = policy.clone();
        config.validate().unwrap();
        let mut collector = TupleStatsCollector::new(policy.clone(), Duration::from_secs(1));
        collector.register_group_policy(0, policy);
        for latency in [Duration::ZERO, Duration::from_micros(10)] {
            collector.record_latency(0, 0, latency);
            collector.record_error_reply(0, 0, "error", latency);
        }
        collector.record_tx_bytes(1, 0, 1);
        let mut results = results_of(&config, &collector);
        for summary in [
            &results.global.latency,
            &results.global.error_latency,
            &results.traffic_groups[0].stats.latency,
            &results.traffic_groups[0].stats.error_latency,
        ] {
            assert_eq!((summary.sample_count, summary.percentile_sample_count), (2, Some(0)));
            assert_eq!(summary.p99_us, 0.0);
            assert_eq!(summary.mean_us, 5.0);
        }
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            if threshold.field.ends_with("_us")
                && threshold.field.split('.').next_back().unwrap().starts_with('p')
            {
                assert_eq!(threshold.observed, None, "{threshold:?}");
                assert!(!threshold.ok, "{threshold:?}");
            } else {
                assert!(threshold.ok, "{threshold:?}");
            }
        }
    }

    #[test]
    fn percentile_thresholds_treat_unknown_counts_as_unavailable() {
        let config = profile(
            r#"
[thresholds]
latency = ["p99 < 1us", "mean == 0us"]
"latency{group=api}" = ["p99 < 1us", "mean == 0us"]
error_latency = ["p99 < 1us", "mean == 0us"]
"error_latency{group=api}" = ["p99 < 1us", "mean == 0us"]
"#,
        )
        .unwrap();
        let policy = SamplingPolicy::Limited { max_samples: 1, rate: 1.0 };
        let mut collector = TupleStatsCollector::new(policy.clone(), Duration::from_secs(1));
        collector.register_group_policy(0, policy);
        collector.record_latency(0, 0, Duration::ZERO);
        collector.record_error_reply(0, 0, "error", Duration::ZERO);
        collector.record_tx_bytes(1, 0, 1);
        let mut results = results_of(&config, &collector);
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        assert!(results.thresholds.iter().all(|t| t.observed == Some(0.0) && t.ok));

        // Deserialize older summaries without the estimator count, and also
        // exercise explicit null and zero separately in the other scopes.
        let mut legacy = serde_json::to_value(&results.global.latency).unwrap();
        legacy.as_object_mut().unwrap().remove("percentile_sample_count");
        results.global.latency = serde_json::from_value(legacy).unwrap();
        let mut legacy_error = serde_json::to_value(&results.global.error_latency).unwrap();
        legacy_error["percentile_sample_count"] = serde_json::Value::Null;
        results.global.error_latency = serde_json::from_value(legacy_error).unwrap();
        results.traffic_groups[0].stats.latency.percentile_sample_count = Some(0);
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            if threshold.field.ends_with("p99_us") {
                let known_positive =
                    threshold.metric == "error_latency" && threshold.group.is_some();
                assert_eq!(threshold.observed, known_positive.then_some(0.0), "{threshold:?}");
                assert_eq!(threshold.ok, known_positive, "{threshold:?}");
            } else {
                assert_eq!(threshold.observed, Some(0.0), "{threshold:?}");
                assert!(threshold.ok, "{threshold:?}");
            }
        }
    }

    #[test]
    fn legacy_numeric_latency_placeholders_require_samples() {
        let mut config = profile("").unwrap();
        let mut thresholds = BTreeMap::new();
        for summary in ["latency", "error_latency"] {
            for filter in ["", "{group=api}"] {
                thresholds.insert(
                    format!("{summary}{filter}"),
                    ["min", "max", "std_dev", "confidence_interval"]
                        .iter()
                        .map(|aggregation| format!("{aggregation} < 1us"))
                        .collect(),
                );
                for field in ["sample_count", "clamped_samples"] {
                    thresholds.insert(format!("{summary}.{field}{filter}"), vec![">= 0".into()]);
                }
                for field in ["min_us", "max_us", "std_dev_us", "confidence_interval_us"] {
                    thresholds.insert(format!("{summary}.{field}{filter}"), vec!["< 1us".into()]);
                }
            }
        }
        thresholds.insert("latency.max_us".into(), vec!["!= 1us".into()]);
        thresholds.insert("send_lag.late_threshold_us".into(), vec!["> 0us".into()]);
        config.threshold_checks = parse_thresholds(&thresholds, &config.traffic_groups).unwrap();

        // Legacy JSON may contain numeric placeholders even in optional fields.
        let legacy: LatencyStats = serde_json::from_value(serde_json::json!({
            "min_us": 0.0, "max_us": 0.0, "mean_us": 0.0,
            "p50_us": 0.0, "p95_us": 0.0, "p99_us": 0.0,
            "p999_us": 0.0, "p9999_us": 0.0, "p99999_us": 0.0,
            "std_dev_us": 0.0, "confidence_interval_us": 0.0,
            "sample_count": 0, "clamped_samples": 0
        }))
        .unwrap();
        let mut results = results(&config);
        results.global.latency = legacy.clone();
        results.global.error_latency = legacy.clone();
        results.traffic_groups[0].stats.latency = legacy.clone();
        results.traffic_groups[0].stats.error_latency = legacy;

        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            if threshold.field.ends_with("sample_count")
                || threshold.field.ends_with("clamped_samples")
                || threshold.metric == "send_lag.late_threshold_us"
            {
                assert!(threshold.observed.is_some() && threshold.ok, "{threshold:?}");
            } else {
                assert_eq!(threshold.observed, None, "{threshold:?}");
                assert!(!threshold.ok, "{threshold:?}");
            }
        }

        // A zero legacy count is inconclusive even if the stored fields are
        // nonzero; do not infer the presence of observations from their values.
        let group = &mut results.traffic_groups[0].stats;
        for summary in [
            &mut results.global.latency,
            &mut results.global.error_latency,
            &mut group.latency,
            &mut group.error_latency,
        ] {
            summary.min_us = Some(7.0);
            summary.max_us = Some(8.0);
            summary.std_dev_us = Some(9.0);
            summary.confidence_interval_us = Some(10.0);
        }
        let before = serde_json::to_value(&results.global.latency).unwrap();
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        assert_eq!(serde_json::to_value(&results.global.latency).unwrap(), before);
        for threshold in &results.thresholds {
            if threshold.field.ends_with("_us") && threshold.metric != "send_lag.late_threshold_us"
            {
                assert_eq!(threshold.observed, None, "{threshold:?}");
            }
        }
        let group = &mut results.traffic_groups[0].stats;
        for summary in [
            &mut results.global.latency,
            &mut results.global.error_latency,
            &mut group.latency,
            &mut group.error_latency,
        ] {
            summary.min_us = Some(0.0);
            summary.max_us = Some(0.0);
            summary.std_dev_us = Some(0.0);
            summary.confidence_interval_us = Some(0.0);
        }

        // A reported count of one makes min and max available, but not legacy
        // deviation or CI placeholders, for either spelling or scope.
        results.global.latency.sample_count = 1;
        results.traffic_groups[0].stats.error_latency.sample_count = 1;
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            if threshold.field.ends_with("_us") && threshold.metric != "send_lag.late_threshold_us"
            {
                let has_sample = (threshold.group.is_none()
                    && threshold.field.starts_with("latency."))
                    || (threshold.group.as_deref() == Some("api")
                        && threshold.field.starts_with("error_latency."));
                let is_range =
                    threshold.field.ends_with(".min_us") || threshold.field.ends_with(".max_us");
                let available = has_sample && is_range;
                assert_eq!(threshold.observed, available.then_some(0.0), "{threshold:?}");
                assert_eq!(threshold.ok, available, "{threshold:?}");
            }
        }

        results.global.error_latency.sample_count = 1;
        results.traffic_groups[0].stats.latency.sample_count = 1;
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            if threshold.field.ends_with("_us") && threshold.metric != "send_lag.late_threshold_us"
            {
                let is_range =
                    threshold.field.ends_with(".min_us") || threshold.field.ends_with(".max_us");
                assert_eq!(threshold.observed, is_range.then_some(0.0), "{threshold:?}");
                assert_eq!(threshold.ok, is_range, "{threshold:?}");
            }
        }
        // Nonzero legacy placeholders are equally unavailable at count one.
        let group = &mut results.traffic_groups[0].stats;
        for summary in [
            &mut results.global.latency,
            &mut results.global.error_latency,
            &mut group.latency,
            &mut group.error_latency,
        ] {
            summary.std_dev_us = Some(9.0);
            summary.confidence_interval_us = Some(10.0);
        }
        let before = serde_json::to_value(&results.global.error_latency).unwrap();
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        assert_eq!(serde_json::to_value(&results.global.error_latency).unwrap(), before);
        for threshold in &results.thresholds {
            if threshold.field.ends_with(".std_dev_us")
                || threshold.field.ends_with(".confidence_interval_us")
            {
                assert_eq!(threshold.observed, None, "{threshold:?}");
                assert!(!threshold.ok, "{threshold:?}");
            }
        }
        let group = &mut results.traffic_groups[0].stats;
        for summary in [
            &mut results.global.latency,
            &mut results.global.error_latency,
            &mut group.latency,
            &mut group.error_latency,
        ] {
            summary.std_dev_us = Some(0.0);
            summary.confidence_interval_us = Some(0.0);
        }
        results.global.error_latency.sample_count = 0;
        results.traffic_groups[0].stats.latency.sample_count = 0;

        // With a reported count of two, numeric zeros are available for all
        // four metrics; real measured zeros are covered separately below.
        results.global.latency.sample_count = 2;
        results.traffic_groups[0].stats.error_latency.sample_count = 2;
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            if threshold.field.ends_with("_us") && threshold.metric != "send_lag.late_threshold_us"
            {
                let available = (threshold.group.is_none()
                    && threshold.field.starts_with("latency."))
                    || (threshold.group.as_deref() == Some("api")
                        && threshold.field.starts_with("error_latency."));
                assert_eq!(threshold.observed, available.then_some(0.0), "{threshold:?}");
                assert_eq!(threshold.ok, available, "{threshold:?}");
            }
        }
        results.global.error_latency.sample_count = 2;
        results.traffic_groups[0].stats.latency.sample_count = 2;
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        assert!(results.thresholds.iter().all(|threshold| threshold.ok));
    }

    #[test]
    fn deviation_thresholds_require_two_actual_samples_and_preserve_nulls() {
        let mut config = profile("").unwrap();
        let mut checks = BTreeMap::new();
        for summary in ["latency", "error_latency"] {
            for filter in ["", "{group=api}"] {
                checks.insert(
                    format!("{summary}{filter}"),
                    ["min", "max", "std_dev", "confidence_interval"]
                        .iter()
                        .map(|name| format!("{name} == 0us"))
                        .collect(),
                );
                for field in ["std_dev_us", "confidence_interval_us"] {
                    checks.insert(format!("{summary}.{field}{filter}"), vec!["== 0us".into()]);
                }
            }
        }
        config.threshold_checks = parse_thresholds(&checks, &config.traffic_groups).unwrap();
        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
        collector.record_tx_bytes(1, 0, 1);
        for count in 1..=2 {
            collector.record_latency(0, 0, Duration::ZERO);
            collector.record_error_reply(0, 0, "error", Duration::ZERO);
            let mut results = results_of(&config, &collector);
            assert_eq!(
                evaluate(&mut results, &config),
                if count == 1 {
                    Verdict::ThresholdsFailed
                } else {
                    Verdict::Pass
                }
            );
            for threshold in &results.thresholds {
                let needs_two = threshold.field.ends_with(".std_dev_us")
                    || threshold.field.ends_with(".confidence_interval_us");
                let expected = (!(count == 1 && needs_two)).then_some(0.0);
                assert_eq!(threshold.observed, expected, "{threshold:?}");
                assert_eq!(threshold.ok, expected.is_some(), "{threshold:?}");
            }
            if count == 2 {
                let group = &mut results.traffic_groups[0].stats;
                for summary in [
                    &mut results.global.latency,
                    &mut results.global.error_latency,
                    &mut group.latency,
                    &mut group.error_latency,
                ] {
                    summary.std_dev_us = None;
                    summary.confidence_interval_us = None;
                }
                assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
                for threshold in &results.thresholds {
                    let needs_two = threshold.field.ends_with(".std_dev_us")
                        || threshold.field.ends_with(".confidence_interval_us");
                    assert_eq!(threshold.observed, (!needs_two).then_some(0.0), "{threshold:?}");
                    assert_eq!(threshold.ok, !needs_two, "{threshold:?}");
                }
            }
        }

        let mut collector =
            TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
        for duration in [Duration::ZERO, Duration::from_micros(10)] {
            collector.record_latency(0, 0, duration);
            collector.record_error_reply(0, 0, "error", duration);
        }
        collector.record_tx_bytes(1, 0, 1);
        let mut results = results_of(&config, &collector);
        let std_dev = results.global.latency.std_dev_us.unwrap();
        let ci = results.global.latency.confidence_interval_us.unwrap();
        assert!(std_dev > 7.0 && ci > 9.0);
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        for threshold in &results.thresholds {
            let expected = if threshold.field.ends_with(".min_us") {
                0.0
            } else if threshold.field.ends_with(".max_us") {
                10.0
            } else if threshold.field.ends_with(".std_dev_us") {
                std_dev
            } else {
                ci
            };
            assert_eq!(threshold.observed, Some(expected), "{threshold:?}");
            assert_eq!(threshold.ok, expected == 0.0, "{threshold:?}");
        }
    }

    /// Parse the thresholds of one metric key against the test profile
    fn parse(key: &str, expressions: &[&str]) -> Result<Vec<Threshold>> {
        let config = profile("")?;
        let thresholds = BTreeMap::from([(
            key.to_string(),
            expressions.iter().map(|e| e.to_string()).collect(),
        )]);
        parse_thresholds(&thresholds, &config.traffic_groups)
    }

    /// The single threshold of one expression
    fn parse_one(key: &str, expression: &str) -> Threshold {
        let mut parsed = parse(key, &[expression]).unwrap_or_else(|e| panic!("{key} {e:#}"));
        assert_eq!(parsed.len(), 1);
        parsed.remove(0)
    }

    /// The error of parsing one expression
    fn parse_error(key: &str, expression: &str) -> String {
        match parse(key, &[expression]) {
            Ok(parsed) => panic!("{key} = {expression:?} parsed: {parsed:?}"),
            Err(error) => format!("{error:#}"),
        }
    }

    #[test]
    fn durations_take_a_unit_and_compare_in_microseconds() {
        for (expression, limit) in [
            ("p99 < 250us", 250.0),
            ("p99 < 250µs", 250.0),
            ("p99 < 250μs", 250.0),
            ("p99 < 800ns", 0.8),
            ("p99 < 1.5ms", 1_500.0),
            ("p99 < 2s", 2_000_000.0),
            ("p99<1e3us", 1_000.0),
            ("p99 < 5 ms", 5_000.0),
        ] {
            assert_eq!(parse_one("latency", expression).limit, limit, "{expression}");
        }
        assert!(parse_error("latency", "p99 < 250").contains("give a unit"));
        assert!(parse_error("latency", "p99 < 250m").contains("unknown unit 'm'"));
        assert!(parse_error("latency.p99_us", "< 250").contains("give a unit"));
        assert_eq!(parse_one("latency.p99_us", "< 250us").limit, 250.0);
    }

    #[test]
    fn counts_and_rates_take_plain_numbers() {
        assert_eq!(parse_one("requests.unsent", "== 0").limit, 0.0);
        assert_eq!(parse_one("throughput", "> 90000").limit, 90_000.0);
        assert_eq!(parse_one("requests.timed_out", "rate < 0.001").limit, 0.001);
        assert!(parse_error("requests.unsent", "== 0us").contains("plain number; remove 'us'"));
        assert!(parse_error("requests.timed_out", "rate < 1%").contains("remove '%'"));
        assert!(parse_error("throughput", "> 90000 rps").contains("remove 'rps'"));
    }

    #[test]
    fn aggregations_name_summary_fields() {
        for (aggregation, field) in [
            ("p50", "p50_us"),
            ("p95", "p95_us"),
            ("p99", "p99_us"),
            ("p99.9", "p999_us"),
            ("p999", "p999_us"),
            ("p99.99", "p9999_us"),
            ("p99.999", "p99999_us"),
            ("mean", "mean_us"),
            ("min", "min_us"),
            ("max", "max_us"),
            ("std_dev", "std_dev_us"),
        ] {
            let threshold = parse_one("latency", &format!("{aggregation} < 1ms"));
            assert_eq!(threshold.path, ["latency", field], "{aggregation}");
            assert!(!threshold.rate);
        }
        assert_eq!(parse_one("send_lag", "p99 < 20us").path, ["send_lag", "p99_us"]);
        let rate = parse_one("requests.timed_out", "rate < 0.001");
        assert_eq!((rate.path, rate.rate), (vec!["requests".into(), "timed_out".into()], true));
        assert_eq!(parse_one("throughput", "> 1").path, ["throughput_rps"]);
    }

    #[test]
    fn unknown_or_misplaced_aggregations_are_rejected() {
        let error = parse_error("latency", "p90 < 1ms");
        assert!(error.contains("unknown aggregation 'p90' for 'latency'"), "{error}");
        assert!(error.contains("p50, ") && error.contains("p99.9") && error.contains("mean"));
        assert!(parse_error("latency", "p99.x < 1ms").contains("unknown aggregation 'p99.x'"));
        assert!(parse_error("latency", "median < 1ms").contains("unknown aggregation"));
        assert!(parse_error("latency", "< 1ms").contains("'latency' is a summary"));
        assert!(parse_error("latency", "rate < 0.1").contains("unknown aggregation 'rate'"));
        assert!(parse_error("requests.unsent", "p99 == 0").contains("is a single value"));
        assert!(parse_error("throughput", "rate < 1").contains("'throughput' is not a count"));
        assert!(parse_error("latency.p99_us", "rate < 1").contains("is not a count"));
    }

    #[test]
    fn every_operator_compares() {
        for (op, holds) in [
            ("<", [true, false, false]),
            ("<=", [true, true, false]),
            (">", [false, false, true]),
            (">=", [false, true, true]),
            ("==", [false, true, false]),
            ("!=", [true, false, true]),
        ] {
            let threshold = parse_one("requests.sent", &format!("{op} 5"));
            for (observed, expected) in [4.0, 5.0, 6.0].into_iter().zip(holds) {
                assert_eq!(
                    threshold.op.holds(observed, threshold.limit),
                    expected,
                    "{observed} {op}"
                );
            }
        }
    }

    #[test]
    fn malformed_expressions_and_keys_are_rejected() {
        for (key, expression, expected) in [
            ("latency", "p99 250us", "no comparison"),
            ("latency", "p99 = 250us", "unknown operator"),
            ("latency", "p99 =< 250us", "unknown operator"),
            ("latency", "p99 ! 250us", "unknown operator"),
            ("latency", "p99 <", "is not a number"),
            ("latency", "p99 < < 250us", "is not a number"),
            ("latency", "p99 < fast", "is not a number"),
            ("requests.sent", "> inf", "is not a number"),
            ("requests.sent", "> 1e999", "out of range"),
            ("latency{group=api", "p99 < 1ms", "a filter ends with '}'"),
            ("latency{api}", "p99 < 1ms", "a filter is group=name"),
            ("latency{thread=0}", "p99 < 1ms", "unknown filter 'thread'"),
            ("latency{group=}", "p99 < 1ms", "names no group"),
            ("latency..p99_us", "< 1ms", "unknown metric"),
        ] {
            let error = parse_error(key, expression);
            assert!(error.contains(expected), "{key} = {expression:?}: {error}");
        }
        let error = parse("latency", &[]).unwrap_err();
        assert!(format!("{error:#}").contains("no expressions"));
    }

    #[test]
    fn unknown_metrics_and_groups_fail_at_load() {
        let error =
            format!("{:#}", profile("[thresholds]\n\"latncy\" = [\"p99 < 1ms\"]").unwrap_err());
        assert!(error.contains("unknown metric 'latncy'"), "{error}");
        // The error lists the metrics, including fields this module never names
        for metric in ["latency", "send_lag", "requests.late_responses", "throughput_mbps"] {
            assert!(error.contains(metric), "{metric}: {error}");
        }
        assert!(!error.contains("latency.p99_us"), "aggregations are not listed: {error}");

        let error = format!(
            "{:#}",
            profile("[thresholds]\n\"latency{group=api2}\" = [\"p99 < 1ms\"]").unwrap_err()
        );
        assert!(error.contains("unknown traffic group 'api2'; groups: api, batch"), "{error}");

        let error = format!("{:#}", profile("[thresholds]\nrequests = [\"> 0\"]").unwrap_err());
        assert!(error.contains("'requests' is a group of metrics"), "{error}");
        assert!(error.contains("requests.unsent"), "{error}");
        let error = format!(
            "{:#}",
            profile("[thresholds]\n\"requests.unsent_capped\" = [\"== 0\"]").unwrap_err()
        );
        assert!(error.contains("is not a number"), "{error}");

        // Every invalid threshold is reported at once
        let thresholds = r#"
[thresholds]
latency = ["p99 < 1", "p99 < 1ms", "p0 < 1ms"]
nope = ["> 1"]
"#;
        let error = format!("{:#}", profile(thresholds).unwrap_err());
        assert_eq!(error.lines().count(), 4, "{error}");
        assert!(error.starts_with("Invalid thresholds:"), "{error}");
    }

    #[test]
    fn a_group_filter_needs_a_unique_name() {
        let mut config = profile("").unwrap();
        config.traffic_groups[1].name = "api".into();
        let thresholds = BTreeMap::from([("latency{group=api}".into(), vec!["p99 < 1ms".into()])]);
        let error = parse_thresholds(&thresholds, &config.traffic_groups).unwrap_err();
        assert!(error.to_string().contains("used by 2 groups"), "{error:#}");
        // Quotes around a name are optional
        let threshold = parse_one("latency{ group = \"batch\" }", "p99 < 1ms");
        assert_eq!((threshold.metric, threshold.group), ("latency".into(), Some("batch".into())));
    }

    /// Every numeric path in `value`
    fn numeric_paths(value: &Value, prefix: &[String], paths: &mut Vec<Vec<String>>) {
        match value {
            Value::Object(fields) => {
                for (name, field) in fields {
                    let mut path = prefix.to_vec();
                    path.push(name.clone());
                    numeric_paths(field, &path, paths);
                }
            }
            Value::Number(_) => paths.push(prefix.to_vec()),
            _ => {}
        }
    }

    #[test]
    fn the_probe_has_every_stats_field_as_a_number() {
        // A null hides the fields of an Option; a probe field must be Some.
        fn assert_no_null(value: &Value, path: &str) {
            match value {
                Value::Null => panic!("probe field {path} is null; set it in probe_stats"),
                Value::Object(fields) => {
                    fields.iter().for_each(|(name, v)| assert_no_null(v, &format!("{path}.{name}")))
                }
                Value::Array(items) => items.iter().for_each(|v| assert_no_null(v, path)),
                _ => {}
            }
        }
        let (global, group) = probe_stats();
        assert_no_null(&global, "global");
        assert_no_null(&group, "group");
        // Results write every field the probe has, so its metrics exist in results
        let config = profile("").unwrap();
        let results = results(&config);
        for (probe, stats) in [
            (&global, serde_json::to_value(&results.global).unwrap()),
            (&group, serde_json::to_value(&results.traffic_groups[0].stats).unwrap()),
        ] {
            let mut paths = Vec::new();
            numeric_paths(probe, &[], &mut paths);
            for path in paths {
                // clamped_samples is written only for a bounded HDR histogram,
                // kernel_split_missing only with kernel or hardware timestamps,
                // connect_us and connect_request_us only when connections reconnect
                if path.last().unwrap() != "clamped_samples"
                    && !path.contains(&"kernel_split_missing".to_string())
                    && !path.contains(&"connect_us".to_string())
                    && !path.contains(&"connect_request_us".to_string())
                {
                    assert!(lookup(&stats, &path).is_some(), "{path:?}");
                }
            }
        }
    }

    #[test]
    fn error_and_breakdown_fields_are_metrics() {
        let path =
            |names: &[&str]| -> Vec<String> { names.iter().map(|n| n.to_string()).collect() };
        for (key, expression, expected, rate) in [
            ("requests.errors", "== 0", path(&["requests", "errors"]), false),
            ("requests.errors", "rate < 0.01", path(&["requests", "errors"]), true),
            ("requests.errors{group=api}", "rate < 0.01", path(&["requests", "errors"]), true),
            ("error_latency", "p99 < 1ms", path(&["error_latency", "p99_us"]), false),
            ("error_latency", "mean < 1ms", path(&["error_latency", "mean_us"]), false),
            (
                "error_latency{group=api}",
                "max < 1ms",
                path(&["error_latency", "max_us"]),
                false,
            ),
            (
                "error_latency.sample_count",
                "> 0",
                path(&["error_latency", "sample_count"]),
                false,
            ),
            (
                "latency_breakdown.service_us",
                "p99.9 < 1ms",
                path(&["latency_breakdown", "service_us", "p999_us"]),
                false,
            ),
            (
                "latency_breakdown.host_stack_us",
                "mean < 20us",
                path(&["latency_breakdown", "host_stack_us", "mean_us"]),
                false,
            ),
            (
                "latency_breakdown.network_server_us{group=api}",
                "p99 < 1ms",
                path(&["latency_breakdown", "network_server_us", "p99_us"]),
                false,
            ),
            (
                "latency_breakdown.network_server_us",
                "max < 1ms",
                path(&["latency_breakdown", "network_server_us", "max_us"]),
                false,
            ),
            (
                "latency_breakdown.user_round_trip_us{group=api}",
                "p50 < 1ms",
                path(&["latency_breakdown", "user_round_trip_us", "p50_us"]),
                false,
            ),
            (
                "latency_breakdown.kernel_split_count",
                "> 0",
                path(&["latency_breakdown", "kernel_split_count"]),
                false,
            ),
            (
                "latency_breakdown.kernel_split_count",
                "rate > 0.5",
                path(&["latency_breakdown", "kernel_split_count"]),
                true,
            ),
        ] {
            let threshold = parse_one(key, expression);
            assert_eq!((&threshold.path, threshold.rate), (&expected, rate), "{key}");
        }
        // A breakdown part is a summary of durations
        let error = parse_error("latency_breakdown.service_us", "p99 < 1");
        assert!(error.contains("give a unit"), "{error}");
        let error = parse_error("latency_breakdown.host_stack_us", "p90 < 1ms");
        for aggregation in ["mean", "p50", "p99", "p99.9", "max"] {
            assert!(error.contains(aggregation), "{aggregation}: {error}");
        }
        assert!(parse_error("latency_breakdown", "> 0").contains("is a group of metrics"));
        assert!(parse_error("latency_breakdown.clock", "> 0").contains("is not a number"));
        // Errors by kind are keyed by the kinds a run meets
        for key in ["requests.errors_by_kind", "requests.errors_by_kind.WRONGTYPE"] {
            let error = parse_error(key, "> 0");
            assert!(error.contains("cannot be checked at load; use 'requests.errors'"), "{error}");
        }
        assert!(parse_error("requests.errors_by_kinds", "> 0").contains("unknown metric"));
        // The metrics list names them
        let error = parse_error("nope", "> 0");
        for metric in [
            "requests.errors,",
            "error_latency,",
            "latency_breakdown.kernel_split_count",
            "latency_breakdown.kernel_split_missing.reversed",
            "latency_breakdown.host_stack_clamped",
            "latency_breakdown.service_us,",
            "latency_breakdown.host_stack_us,",
            "latency_breakdown.network_server_us,",
            "latency_breakdown.user_round_trip_us",
        ] {
            assert!(error.contains(metric), "{metric}: {error}");
        }
        assert!(!error.contains("errors_by_kind"), "{error}");
    }

    #[test]
    fn error_and_breakdown_thresholds_evaluate_against_the_results() {
        let mut stats = stats();
        for _ in 0..2 {
            stats.record_error_reply(0, 0, "WRONGTYPE", Duration::from_millis(5));
        }
        let thresholds = r#"
[thresholds]
"requests.errors" = ["== 2", "rate < 0.02", "rate < 0.01"]
"requests.errors{group=api}" = ["rate == 0.02"]
"requests.errors{group=batch}" = ["== 0", "rate == 0"]
error_latency = ["p99 > 4ms", "max < 1ms"]
"latency_breakdown.network_server_us{group=api}" = ["max == 100us", "p99 < 99us"]
"latency_breakdown.host_stack_us" = ["max == 1us"]
"latency_breakdown.host_stack_us{group=batch}" = ["max < 1s"]
"latency_breakdown.kernel_split_count" = ["== 100"]
"latency_breakdown.service_us{group=batch}" = ["max == 10ms"]
"#;
        let config = profile(thresholds).unwrap();
        let mut results = results_of(&config, &stats);
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        // Percentiles come from HDR histograms, within 0.1%; means and
        // maxima are exact
        let close = |observed: Option<f64>, expected: f64| {
            observed.is_some_and(|observed| (observed - expected).abs() <= expected * 0.001)
        };
        let expected: [(&str, &str, Option<f64>, bool); 14] = [
            ("error_latency", "p99 > 4ms", Some(5_000.0), true),
            ("error_latency", "max < 1ms", Some(5_000.0), false),
            ("latency_breakdown.host_stack_us", "max == 1us", Some(1.0), true),
            // A group without a kernel split has no host stack value
            ("latency_breakdown.host_stack_us{group=batch}", "max < 1s", None, false),
            ("latency_breakdown.kernel_split_count", "== 100", Some(100.0), true),
            (
                "latency_breakdown.network_server_us{group=api}",
                "max == 100us",
                Some(100.0),
                true,
            ),
            (
                "latency_breakdown.network_server_us{group=api}",
                "p99 < 99us",
                Some(99.0),
                false,
            ),
            ("latency_breakdown.service_us{group=batch}", "max == 10ms", Some(10_000.0), true),
            ("requests.errors", "== 2", Some(2.0), true),
            // 2 errors of the 110 sent
            ("requests.errors", "rate < 0.02", Some(2.0 / 110.0), true),
            ("requests.errors", "rate < 0.01", Some(2.0 / 110.0), false),
            ("requests.errors{group=api}", "rate == 0.02", Some(0.02), true),
            ("requests.errors{group=batch}", "== 0", Some(0.0), true),
            ("requests.errors{group=batch}", "rate == 0", Some(0.0), true),
        ];
        assert_eq!(results.thresholds.len(), expected.len());
        for (threshold, (key, expression, observed, ok)) in results.thresholds.iter().zip(expected)
        {
            assert_eq!(
                (threshold.key().as_str(), threshold.expression.as_str()),
                (key, expression)
            );
            match observed {
                Some(observed) => assert!(close(threshold.observed, observed), "{threshold:?}"),
                None => assert_eq!(threshold.observed, None, "{threshold:?}"),
            }
            assert_eq!(threshold.ok, ok, "{threshold:?}");
        }
        // Error replies are counted, by kind, apart from the latency
        let api = &results.traffic_groups[0].stats;
        assert_eq!(api.requests.errors_by_kind.get("WRONGTYPE"), 2);
        assert_eq!(api.latency.sample_count, 100);
        assert_eq!(api.latency_breakdown.service_us.sample_count, 100);
    }

    #[test]
    fn write_blocked_unsent_thresholds_use_the_count_and_rate_per_sent_request() {
        use xylem_core::stats::StatsRecorder;

        let c = profile(
            r#"
[thresholds]
"requests.write_blocked_unsent" = ["== 12", "rate < 0.11"]
"requests.write_blocked_unsent{group=api}" = ["== 10", "rate == 0.1"]
"#,
        )
        .unwrap();
        let mut stats = stats();
        stats.request_counts_mut(0).one_way_sent = 1_000;
        stats.record_unsent_with_write_blocked(0, 0, 50, false, 10);
        stats.record_unsent_with_write_blocked(1, 0, 2, false, 2);
        let mut r = results_of(&c, &stats);
        evaluate(&mut r, &c);
        let observed: Vec<_> = r.thresholds.iter().map(|t| (t.observed, t.ok)).collect();
        assert_eq!(
            observed,
            [
                (Some(12.0), true),
                (Some(12.0 / 110.0), true),
                (Some(10.0), true),
                (Some(0.1), true),
            ]
        );

        r.traffic_groups[0].stats.requests.sent = 0;
        r.global.requests.sent = 10;
        evaluate(&mut r, &c);
        assert_eq!((r.thresholds[2].observed, r.thresholds[2].ok), (Some(10.0), true));
        assert_eq!((r.thresholds[3].observed, r.thresholds[3].ok), (None, false));
    }

    #[test]
    fn every_numeric_stats_field_is_a_metric_without_naming_it() {
        let config = profile("").unwrap();
        let mut results = results(&config);
        // Exercise numeric error-latency fields with a sample present.
        results.traffic_groups[0].stats.error_latency.sample_count = 1;
        results.traffic_groups[0].stats.error_latency.percentile_sample_count = Some(1);
        let stats = serde_json::to_value(&results.traffic_groups[0].stats).unwrap();
        let mut paths = Vec::new();
        numeric_paths(&stats, &[], &mut paths);
        assert!(paths.len() > 20, "{paths:?}");

        // Compare each field with itself: ">= observed" holds exactly
        let mut thresholds = BTreeMap::new();
        for path in &paths {
            let value = lookup(&stats, path).unwrap().as_f64().unwrap();
            let unit = if path.last().unwrap().ends_with("_us") {
                "us"
            } else {
                ""
            };
            let key = format!("{}{{group=api}}", path.join("."));
            thresholds.insert(key, vec![format!(">= {value}{unit}"), format!("< {value}{unit}")]);
        }
        let mut config = config;
        config.threshold_checks = parse_thresholds(&thresholds, &config.traffic_groups).unwrap();
        evaluate(&mut results, &config);
        assert_eq!(results.thresholds.len(), 2 * paths.len());
        for pair in results.thresholds.chunks(2) {
            let expected =
                lookup(&stats, &pair[0].field.split('.').map(String::from).collect::<Vec<_>>())
                    .and_then(Value::as_f64);
            assert_eq!(pair[0].observed, expected, "{}", pair[0].field);
            assert!(pair[0].ok && !pair[1].ok, "{pair:?}");
        }
    }

    #[test]
    fn metrics_resolve_in_their_scope() {
        let config = profile(
            r#"
[thresholds]
"latency" = ["max < 1ms", "p99.9 >= 1ms"]
"latency{group=api}" = ["max <= 100us", "mean < 51us", "std_dev > 0us"]
"latency{group=batch}" = ["min >= 1ms"]
"requests.late_responses{group=api}" = ["rate == 0.05"]
"requests.timed_out" = ["rate < 0.001"]
"send_lag.sample_count" = ["== 0"]
"#,
        )
        .unwrap();
        let mut results = results(&config);
        results.traffic_groups[0].stats.requests.late_responses = 5;
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        let outcome: Vec<(String, &str, Option<f64>, bool)> = results
            .thresholds
            .iter()
            .map(|t| (t.key(), t.expression.as_str(), t.observed.map(|v| v.round()), t.ok))
            .collect();
        assert_eq!(
            outcome,
            [
                ("latency".into(), "max < 1ms", Some(10_000.0), false),
                // The HDR histogram keeps three significant digits
                ("latency".into(), "p99.9 >= 1ms", Some(10_002.0), true),
                ("latency{group=api}".into(), "max <= 100us", Some(100.0), true),
                ("latency{group=api}".into(), "mean < 51us", Some(51.0), true),
                ("latency{group=api}".into(), "std_dev > 0us", Some(29.0), true),
                ("latency{group=batch}".into(), "min >= 1ms", Some(1_000.0), true),
                ("requests.late_responses{group=api}".into(), "rate == 0.05", Some(0.0), true),
                ("requests.timed_out".into(), "rate < 0.001", Some(0.0), true),
                ("send_lag.sample_count".into(), "== 0", Some(0.0), true),
            ]
        );
        assert_eq!(results.thresholds[0].field, "latency.max_us");
        assert_eq!(results.thresholds[6].field, "requests.late_responses / requests.sent");
        assert_eq!(results.thresholds[6].observed, Some(0.05));
    }

    #[test]
    fn a_metric_without_a_value_fails() {
        let config = profile(
            r#"
[validity]
enabled = false

[thresholds]
"send_lag" = ["p99 < 20us"]
"requests.timed_out{group=batch}" = ["rate < 0.001"]
"#,
        )
        .unwrap();
        let mut results = results(&config);
        // Nothing was sent on a schedule, so the send lag is null; group
        // "batch" sent nothing, so its rate has no denominator
        results.traffic_groups[1].stats.requests.sent = 0;
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        assert!(results.thresholds.iter().all(|t| t.observed.is_none() && !t.ok));
        assert_eq!(results.thresholds[0].observed_text(), "n/a");

        // A group without results has no values either
        results.traffic_groups.remove(1);
        evaluate(&mut results, &config);
        assert!(!results.thresholds[0].ok);
    }

    fn workers_with_close_timeouts(counts: &[Option<u64>]) -> Vec<crate::output::WorkerThread> {
        counts
            .iter()
            .enumerate()
            .map(|(id, &count)| {
                let mut worker = crate::output::WorkerThread::new(
                    id,
                    xylem_core::threading::MemoryPolicy::none(),
                );
                worker.close_linger_timeouts = count;
                worker
            })
            .collect()
    }

    #[test]
    fn request_timeouts_fail_the_captured_run_and_validity_takes_precedence() {
        let config = profile("").unwrap();
        let mut results = results(&config);
        let requests = &mut results.global.requests;
        (requests.sent, requests.completed, requests.timed_out) = (95, 81, 14);
        let api = &mut results.traffic_groups[0].stats.requests;
        (api.sent, api.completed, api.timed_out) = (85, 71, 14);
        results.traffic_groups[1].stats.requests.completed = 10;
        let verdict = evaluate(&mut results, &config);
        assert_eq!((verdict, verdict.exit_code()), (Verdict::ThresholdsFailed, 2));
        assert!(results.validity.iter().all(|check| check.ok));
        let expected = serde_json::json!([{
            "metric": "requests.timed_out", "field": "requests.timed_out", "group": null,
            "expression": "<= 0", "observed": 14.0, "ok": false
        }]);
        assert_eq!(serde_json::to_value(&results.thresholds).unwrap(), expected);

        results.traffic_groups[0].stats.requests.unsent = 50;
        let verdict = evaluate(&mut results, &config);
        assert_eq!((verdict, verdict.exit_code()), (Verdict::InvalidRun, 3));
        assert_eq!(serde_json::to_value(&results.thresholds).unwrap(), expected);
    }

    #[test]
    fn close_timeout_count_sums_reported_workers_and_defaults_to_zero() {
        let default = profile("").unwrap();
        let explicit = profile("[thresholds]\nclose_linger_timeouts = [\"== 0\"]").unwrap();
        let mut results = results(&default);
        for counts in [&[][..], &[None, None], &[None, Some(0)], &[Some(2), None, Some(0), Some(3)]]
        {
            results.worker_threads = workers_with_close_timeouts(counts);
            let count = counts.iter().flatten().sum::<u64>();
            let expected = if count == 0 {
                Verdict::Pass
            } else {
                Verdict::ThresholdsFailed
            };
            for config in [&default, &explicit] {
                assert_eq!(evaluate(&mut results, config), expected);
                if count == 0 && config.threshold_checks.is_empty() {
                    assert!(results.thresholds.is_empty());
                } else {
                    assert_eq!(results.thresholds.len(), 1);
                    let row = &results.thresholds[0];
                    assert_eq!(row.key(), "close_linger_timeouts");
                    assert_eq!(row.field, "close_linger_timeouts");
                    assert_eq!(row.observed, Some(count as f64));
                    assert_eq!(row.ok, count == 0);
                }
            }
        }
        assert!(
            parse_error("close_linger_timeouts{group=api}", "<= 1").contains("global worker count")
        );
        assert!(parse_error("close_linger_timeouts", "rate <= 1").contains("compare it directly"));
    }

    #[test]
    fn explicit_timeout_policies_only_replace_the_matching_default() {
        let mut results = results(&profile("").unwrap());
        results.global.requests.timed_out = 11;
        results.traffic_groups[0].stats.requests.timed_out = 11;
        results.worker_threads = workers_with_close_timeouts(&[None, Some(2)]);
        for (policies, failures) in [
            (r#""requests.failed" = ["== 0"]"#, vec![REQUEST_TIMEOUTS, CLOSE_TIMEOUTS]),
            (r#""requests.timed_out" = ["<= 11"]"#, vec![CLOSE_TIMEOUTS]),
            (r#"close_linger_timeouts = ["<= 2"]"#, vec![REQUEST_TIMEOUTS]),
            (
                "\"requests.timed_out\" = [\"rate <= 0.1\"]\nclose_linger_timeouts = [\"<= 2\"]",
                vec![],
            ),
            (
                "\"requests.timed_out\" = [\"<= 10\"]\nclose_linger_timeouts = [\"<= 1\"]",
                vec![CLOSE_TIMEOUTS, REQUEST_TIMEOUTS],
            ),
        ] {
            let config = profile(&format!("[thresholds]\n{policies}")).unwrap();
            let expected = if failures.is_empty() {
                Verdict::Pass
            } else {
                Verdict::ThresholdsFailed
            };
            assert_eq!(evaluate(&mut results, &config), expected, "{policies}");
            let failed_metrics: Vec<_> = results
                .thresholds
                .iter()
                .filter(|row| !row.ok)
                .map(|row| row.metric.as_str())
                .collect();
            assert_eq!(failed_metrics, failures, "{policies}");
        }
    }

    #[test]
    fn scoped_timeout_policies_cover_only_their_groups_reported_timeouts() {
        let scoped = r#"
[validity]
enabled = false
[thresholds]
"requests.timed_out{group=api}" = ["<= 10", "rate <= 0.1"]
"#;
        let config = profile(scoped).unwrap();
        let mut results = results(&config);
        results.global.requests.timed_out = 7;
        results.traffic_groups[0].stats.requests.timed_out = 7;
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        assert_eq!(results.thresholds.len(), 2);

        results.global.requests.timed_out = 8;
        results.traffic_groups[1].stats.requests.timed_out = 1;
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        assert_eq!(results.thresholds.len(), 3);
        let default = &results.thresholds[2];
        assert_eq!(default.key(), "requests.timed_out");
        assert_eq!(default.expression, "<= 7");
        assert_eq!(default.observed, Some(8.0));
        assert!(!default.ok);

        // The global count still includes the timeout if its group has no stats row.
        results.traffic_groups.pop().unwrap();
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        let config = profile(&format!("{scoped}\n\"requests.timed_out\" = [\"<= 15\"]")).unwrap();
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        results.global.requests.timed_out = 12;
        results.traffic_groups[0].stats.requests.timed_out = 11;
        assert_eq!(evaluate(&mut results, &config), Verdict::ThresholdsFailed);
        assert!(results
            .thresholds
            .iter()
            .filter(|row| !row.ok)
            .all(|row| row.group.as_deref() == Some("api")));
    }

    #[test]
    fn verdict_is_invalid_before_thresholds_failed_before_pass() {
        let passing = "[thresholds]\n\"latency{group=api}\" = [\"p50 < 1ms\"]";
        let failing = "[thresholds]\n\"latency{group=api}\" = [\"p50 < 1us\"]";
        for (thresholds, unsent, expected) in [
            ("", 0, Verdict::Pass),
            (passing, 0, Verdict::Pass),
            (failing, 0, Verdict::ThresholdsFailed),
            (passing, 50, Verdict::InvalidRun),
            (failing, 50, Verdict::InvalidRun),
        ] {
            let config = profile(thresholds).unwrap();
            let mut results = results(&config);
            results.traffic_groups[0].stats.requests.unsent = unsent;
            assert_eq!(evaluate(&mut results, &config), expected, "{thresholds} {unsent}");
            assert_eq!(results.verdict, expected);
            // Thresholds are recorded even when the run is invalid
            assert_eq!(results.thresholds.len(), usize::from(!thresholds.is_empty()));
        }
        assert_eq!(
            [Verdict::Pass, Verdict::ThresholdsFailed, Verdict::InvalidRun].map(Verdict::exit_code),
            [0, 2, 3]
        );
        assert_eq!(
            serde_json::to_value([Verdict::Pass, Verdict::ThresholdsFailed, Verdict::InvalidRun])
                .unwrap(),
            serde_json::json!(["pass", "thresholds_failed", "invalid_run"])
        );
    }

    #[test]
    fn validity_checks_rate_driven_groups() {
        let config = profile("").unwrap();
        let mut results = results(&config);
        // Within the default limits: 0.1% unsent, 1% late
        let api = &mut results.traffic_groups[0].stats.requests;
        (api.sent, api.unsent, api.late_sends) = (9_990, 10, 99);
        // The closed-loop group is exempt, whatever its counts
        results.traffic_groups[1].stats.requests.unsent = 1_000;
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        let checks: Vec<(String, Option<f64>, f64, bool)> =
            results.validity.iter().map(|c| (c.key(), c.observed, c.limit, c.ok)).collect();
        assert_eq!(
            checks,
            [
                ("unsent{group=api}".into(), Some(0.001), 0.001, true),
                ("late_sends{group=api}".into(), Some(99.0 / 9990.0), 0.01, true),
            ]
        );
        assert!(results.validity.iter().all(|c| c.reason.is_none()));

        let api = &mut results.traffic_groups[0].stats.requests;
        (api.unsent, api.late_sends, api.unsent_capped) = (11, 100, true);
        assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
        let unsent_check =
            results.validity.iter().find(|c| c.check == ValidityCheck::Unsent).unwrap();
        let late_check =
            results.validity.iter().find(|c| c.check == ValidityCheck::LateSends).unwrap();
        assert!(
            !unsent_check.ok && unsent_check.reason.as_deref().unwrap().contains("lower bound")
        );
        assert!(!late_check.ok && late_check.reason.is_some());
        let json = serde_json::to_value(unsent_check).unwrap();
        assert_eq!(json["check"], "unsent");
        assert_eq!(json["group"], "api");
        assert_eq!(json["ok"], false);
    }

    /// Results of the test profile with `timestamps` on both groups, where
    /// "api" completed one request per entry in `splits` and "batch" none
    fn kernel_results(
        timestamps: TimestampSourceConfig,
        extra: &str,
        splits: &[Option<xylem_core::stats::SplitMiss>],
    ) -> (ProfileConfig, DetailedExperimentResults) {
        use xylem_core::stats::{KernelSplit, LatencyBreakdown};
        use xylem_transport::KernelClock;
        let mut config = profile(extra).unwrap();
        for group in &mut config.traffic_groups {
            group.timestamps = timestamps.clone();
        }
        let mut stats = TupleStatsCollector::new(SamplingPolicy::default(), Duration::from_secs(1));
        stats.register_group_policy(0, SamplingPolicy::default());
        stats.register_group_policy(1, SamplingPolicy::default());
        let latency = Duration::from_micros(10);
        let clock = match timestamps {
            TimestampSourceConfig::Nic => KernelClock::NicCalibrated,
            TimestampSourceConfig::Hardware(_) => KernelClock::NicHardware,
            _ => KernelClock::Realtime,
        };
        for &miss in splits {
            stats.record_latency(0, 0, latency);
            let kernel = miss.is_none().then_some(KernelSplit {
                clock,
                network_server: latency,
                host_stack: Duration::ZERO,
                user_round_trip: latency,
            });
            stats.record_breakdown(
                0,
                &LatencyBreakdown {
                    service: latency,
                    kernel,
                    miss,
                    connect: None,
                    connect_request: None,
                },
            );
        }
        stats.record_tx_bytes(1, 0, 1);
        let results = results_of(&config, &stats);
        (config, results)
    }

    #[test]
    fn a_kernel_timestamp_group_that_splits_nothing_makes_the_run_invalid() {
        use xylem_core::stats::SplitMiss::{ClockMismatch, Rx, Tx, TxAndRx};
        let splits =
            [Some(Tx); 7].into_iter().chain([Some(TxAndRx), Some(Rx), Some(ClockMismatch)]);
        let (config, mut results) =
            kernel_results(TimestampSourceConfig::Kernel, "", &splits.collect::<Vec<_>>());
        let verdict = evaluate(&mut results, &config);
        assert_eq!((verdict, verdict.exit_code()), (Verdict::InvalidRun, 3));
        let check = results.validity.iter().find(|c| c.check == ValidityCheck::KernelSplit);
        let check = check.unwrap();
        assert_eq!(
            (check.key().as_str(), check.observed, check.ok),
            ("kernel_split{group=api}", Some(0.0), false)
        );
        assert_eq!(check.limit_text(), "> 0.00%");
        let reason = check.reason.as_deref().unwrap();
        assert!(reason.contains("0/10") && reason.contains("8 missing TX"), "{reason}");
        assert!(
            reason.contains("2 missing RX") && reason.contains("1 clock mismatch"),
            "{reason}"
        );
        // "batch" completed nothing: it has no kernel_split check
        assert_eq!(
            results
                .validity
                .iter()
                .filter(|c| c.check == ValidityCheck::KernelSplit)
                .count(),
            1
        );
        // The counts are in the results
        let json = serde_json::to_value(&results).unwrap();
        let api = &json["traffic_groups"][0]["stats"]["latency_breakdown"];
        assert_eq!(api["kernel_split_count"], 0);
        let missing = serde_json::json!({ "tx": 8, "rx": 2, "clock_mismatch": 1, "reversed": 0 });
        assert_eq!(api["kernel_split_missing"], missing);
        assert_eq!(json["global"]["latency_breakdown"]["kernel_split_missing"], missing);
        assert!(json["validity"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["check"] == "kernel_split" && c["ok"] == false));
    }

    #[test]
    fn reversed_timestamps_alone_fail_the_split_check_for_each_clock() {
        use xylem_core::stats::SplitMiss::Reversed;
        for timestamps in [
            TimestampSourceConfig::Kernel,
            TimestampSourceConfig::Hardware("data0".into()),
            TimestampSourceConfig::Nic,
        ] {
            let (config, mut results) = kernel_results(timestamps, "", &[Some(Reversed); 2]);
            assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
            let check =
                results.validity.iter().find(|c| c.check == ValidityCheck::KernelSplit).unwrap();
            assert_eq!((check.observed, check.ok), (Some(0.0), false));
            assert_eq!(
                results.traffic_groups[0]
                    .stats
                    .latency_breakdown
                    .kernel_split_missing
                    .unwrap()
                    .reversed,
                2
            );
            assert!(check.reason.as_deref().unwrap().contains("reversed"));
        }
    }

    #[test]
    fn a_reversed_timestamp_warns_but_equal_and_clamped_splits_still_pass() {
        use xylem_core::stats::LatencyBreakdown;
        use xylem_transport::{KernelClock, KernelTimestamp, Timestamp};

        let mut config = profile(
            r#"
[thresholds]
"latency_breakdown.kernel_split_count" = ["== 2"]
"latency_breakdown.host_stack_clamped" = ["== 1"]
"latency_breakdown.host_stack_clamped{group=api}" = ["== 1", "rate > 0"]
"latency_breakdown.kernel_split_missing.reversed" = ["== 1", "rate > 0"]
"latency_breakdown.kernel_split_missing.reversed{group=api}" = ["== 1"]
"#,
        )
        .unwrap();
        config.traffic_groups[0].timestamps = TimestampSourceConfig::Nic;
        let mut stats = TupleStatsCollector::new(SamplingPolicy::default(), Duration::from_secs(1));
        stats.register_group_policy(0, SamplingPolicy::default());
        stats.register_group_policy(1, SamplingPolicy::default());
        // Reuse one cycle count so only the positive interval clamps the host stack.
        let base = Timestamp::now();
        let clock = KernelClock::NicCalibrated;
        let at = |nanos| base.with_kernel(KernelTimestamp { nanos, clock });
        for rx in [9, 10, 11] {
            let breakdown = LatencyBreakdown::between(&at(10), &at(rx));
            stats.record_latency(0, 0, breakdown.service);
            stats.record_breakdown(0, &breakdown);
        }
        stats.record_tx_bytes(1, 0, 1);
        let mut results = results_of(&config, &stats);
        let breakdown = &results.traffic_groups[0].stats.latency_breakdown;
        let split = kernel_split(&config.traffic_groups[0], breakdown).unwrap();
        assert_eq!(breakdown.kernel_split_count, 2);
        assert_eq!(breakdown.host_stack_clamped, Some(1));
        assert_eq!(breakdown.kernel_split_missing.unwrap().reversed, 1);
        assert!(split.reason.as_deref().unwrap().contains("reversed"));
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        let check = results.validity.iter().find(|c| c.check == ValidityCheck::KernelSplit);
        let check = check.unwrap();
        assert_eq!((check.observed, check.ok, &check.reason), (Some(2.0 / 3.0), true, &None));
    }

    #[test]
    fn split_counter_thresholds_distinguish_missing_from_zero() {
        use xylem_core::stats::SplitMiss::{Reversed, TxAndRx};
        use xylem_core::traffic_group::TimestampSourceConfig::{Kernel, Nic, User};

        let thresholds = r#"
[validity]
skip = ["kernel_split"]
[thresholds]
"latency_breakdown.host_stack_clamped" = [">= 0"]
"latency_breakdown.host_stack_clamped{group=api}" = [">= 0"]
"latency_breakdown.kernel_split_missing.reversed" = [">= 0"]
"latency_breakdown.kernel_split_missing.reversed{group=api}" = [">= 0"]
"#;
        for (source, miss, clamped, reversed) in [
            (Kernel, Some(Reversed), None, Some(1.0)),
            (Kernel, None, Some(0.0), Some(0.0)),
            (Nic, None, Some(0.0), None),
            (User, Some(TxAndRx), None, None),
        ] {
            let (config, mut results) = kernel_results(source, thresholds, &[miss]);
            let verdict = evaluate(&mut results, &config);
            let expected = if clamped.is_some() && reversed.is_some() {
                Verdict::Pass
            } else {
                Verdict::ThresholdsFailed
            };
            assert_eq!(verdict, expected);
            assert_eq!(results.thresholds.len(), 4);
            let counts = [clamped, clamped, reversed, reversed];
            for (threshold, count) in results.thresholds.iter().zip(counts) {
                assert_eq!((threshold.observed, threshold.ok), (count, count.is_some()));
            }
        }
    }

    #[test]
    fn a_partial_kernel_split_passes_and_a_full_one_is_checked_too() {
        use xylem_core::stats::SplitMiss::Tx;
        for (splits, observed) in
            [(vec![None, Some(Tx), Some(Tx), Some(Tx)], 0.25), (vec![None; 4], 1.0)]
        {
            let (config, mut results) = kernel_results(TimestampSourceConfig::Kernel, "", &splits);
            assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
            let check = results.validity.iter().find(|c| c.check == ValidityCheck::KernelSplit);
            let check = check.unwrap();
            assert_eq!((check.observed, check.ok, &check.reason), (Some(observed), true, &None));
        }
    }

    #[test]
    fn hardware_timestamps_that_split_nothing_name_the_interface_in_the_reason() {
        use xylem_core::stats::SplitMiss::Rx;
        let hardware = TimestampSourceConfig::Hardware("data0".into());
        let (config, mut results) = kernel_results(hardware, "", &[Some(Rx); 3]);
        assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
        let check =
            results.validity.iter().find(|c| c.check == ValidityCheck::KernelSplit).unwrap();
        assert_eq!((check.observed, check.ok), (Some(0.0), false));
        let reason = check.reason.as_deref().unwrap();
        assert!(reason.contains("data0") && reason.contains("3 missing RX"), "{reason}");
        assert!(!reason.contains("missing TX"), "{reason}");
    }

    #[test]
    fn the_kernel_split_check_can_be_skipped_and_skips_other_timestamps() {
        use xylem_core::stats::SplitMiss::Tx;
        for validity in ["[validity]\nskip = [\"kernel_split\"]", "[validity]\nenabled = false"] {
            let (config, mut results) =
                kernel_results(TimestampSourceConfig::Kernel, validity, &[Some(Tx)]);
            evaluate(&mut results, &config);
            assert!(results.validity.iter().all(|c| c.check != ValidityCheck::KernelSplit));
        }
        // User-space timestamps never split, and report no missing splits
        let (config, mut results) = kernel_results(
            TimestampSourceConfig::User,
            "",
            &[Some(xylem_core::stats::SplitMiss::TxAndRx)],
        );
        evaluate(&mut results, &config);
        assert!(results.validity.iter().all(|c| c.check != ValidityCheck::KernelSplit));
        let json = serde_json::to_value(&results).unwrap();
        assert!(json["global"]["latency_breakdown"].get("kernel_split_missing").is_none());
        let api = &json["traffic_groups"][0]["stats"]["latency_breakdown"];
        assert!(api.get("kernel_split_missing").is_none(), "{api}");
    }

    #[test]
    fn validity_checks_can_be_tuned_skipped_or_disabled() {
        let invalid = |validity: &str| {
            let config = profile(validity).unwrap();
            let mut results = results(&config);
            let api = &mut results.traffic_groups[0].stats.requests;
            (api.sent, api.unsent, api.late_sends) = (900, 100, 90);
            evaluate(&mut results, &config);
            results.validity.iter().map(|c| (c.check, c.ok)).collect::<Vec<_>>()
        };
        use ValidityCheck::{LateSends, Unsent};
        assert_eq!(invalid(""), [(Unsent, false), (LateSends, false)]);
        assert_eq!(
            invalid("[validity]\nmax_unsent_ratio = 0.1\nmax_late_send_ratio = 0.1"),
            [(Unsent, true), (LateSends, true)]
        );
        assert_eq!(invalid("[validity]\nskip = [\"late_sends\"]"), [(Unsent, false)]);
        assert_eq!(invalid("[validity]\nenabled = false"), []);

        // A rate-driven group without results recorded nothing it was asked to
        let config = profile("").unwrap();
        let mut results = results(&config);
        results.traffic_groups.remove(0);
        assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
        let req_sent = results
            .validity
            .iter()
            .find(|c| c.check == ValidityCheck::RequestsSent && c.group.as_deref() == Some("api"))
            .unwrap();
        assert!(!req_sent.ok);
        assert_eq!(req_sent.reason.as_deref(), Some("the group recorded no requests"));
        let unsent = results.validity.iter().find(|c| c.check == ValidityCheck::Unsent).unwrap();
        assert_eq!(unsent.reason.as_deref(), Some("the group recorded no requests"));

        for (validity, expected) in [
            ("max_unsent_ratio = 1.5", "validity.max_unsent_ratio must be a fraction"),
            ("max_late_send_ratio = -0.1", "validity.max_late_send_ratio must be a fraction"),
            ("max_late_send_ratio = nan", "validity.max_late_send_ratio must be a fraction"),
            ("skip = [\"slow\"]", "unknown variant `slow`"),
            (
                "skip = [\"lost_connections\"]",
                "validity.skip cannot skip \"lost_connections\"",
            ),
            ("skip = [\"nic_rx_missed\"]", "validity.skip cannot skip \"nic_rx_missed\""),
            ("max_unsent = 0.1", "unknown field `max_unsent`"),
        ] {
            let error = format!("{:#}", profile(&format!("[validity]\n{validity}")).unwrap_err());
            assert!(error.contains(expected), "{validity}: {error}");
        }
    }

    #[test]
    fn a_group_that_lost_connections_makes_the_run_invalid_naming_their_errors() {
        let config = profile("").unwrap();
        let mut results = results(&config);
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        assert!(results.validity.iter().all(|c| c.check != ValidityCheck::LostConnections));
        // The closed-loop group, which no other check covers
        let mut lost = LostConnections::default();
        for error in ["recv: Connection reset by peer (os error 104)"; 2] {
            lost.record(error);
        }
        lost.record("Connection closed by peer");
        let batch = results.traffic_groups.iter_mut().find(|g| g.name == "batch").unwrap();
        batch.lost_connections = Some(lost);
        assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
        let failed: Vec<_> = results.validity.iter().filter(|c| !c.ok).collect();
        assert_eq!(failed.len(), 1, "{failed:?}");
        let check = failed[0];
        assert_eq!(
            (check.key(), check.observed_text(), check.limit_text()),
            ("lost_connections{group=batch}".into(), "3".into(), "0".into())
        );
        assert_eq!(
            check.reason.as_deref(),
            Some(
                "the peer ended 3 connection(s) after setup, which were not reconnected: recv: \
                 Connection reset by peer (os error 104) (2); Connection closed by peer"
            )
        );
        assert_eq!(serde_json::to_value(check).unwrap()["check"], "lost_connections");

        // No setting turns the check off: with every other check disabled,
        // the lost connection alone makes the run invalid
        let disabled = profile("[validity]\nenabled = false").unwrap();
        results.traffic_groups[0].stats.requests.unsent = 1_000;
        assert_eq!(evaluate(&mut results, &disabled), Verdict::InvalidRun);
        let keys: Vec<String> = results.validity.iter().map(ValidityResult::key).collect();
        assert_eq!(keys, ["lost_connections{group=batch}"]);
        results.traffic_groups.iter_mut().for_each(|g| g.lost_connections = None);
        assert_eq!(evaluate(&mut results, &disabled), Verdict::Pass);
        assert!(results.validity.is_empty());
    }

    #[test]
    fn a_stalled_connection_makes_the_run_invalid_unless_the_check_is_skipped() {
        let config = profile("").unwrap();
        let mut results = results(&config);
        // The closed-loop group, which "unsent" does not cover
        let batch = results.traffic_groups.iter_mut().find(|g| g.name == "batch").unwrap();
        batch.connection_addrs = [false, true, true]
            .into_iter()
            .enumerate()
            .map(|(connection_id, stalled)| ConnectionAddr {
                thread_id: 1,
                connection_id,
                local_addr: None,
                window_bytes_sent: 0,
                window_bytes_received: 0,
                window_requests_completed: Some(0),
                bytes_sent: 8,
                bytes_received: 0,
                requests_sent: 1,
                stalled,
            })
            .collect();
        assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
        let failed: Vec<_> = results.validity.iter().filter(|c| !c.ok).collect();
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert_eq!(
            (failed[0].key(), failed[0].observed_text(), failed[0].limit_text()),
            ("stalled_connections{group=batch}".into(), "2".into(), "0".into())
        );
        assert!(failed[0].reason.as_deref().unwrap().contains("2 stalled"));
        let json = serde_json::to_value(failed[0]).unwrap();
        assert_eq!(json["check"], "stalled_connections");

        for validity in ["skip = [\"stalled_connections\"]", "enabled = false"] {
            let config = profile(&format!("[validity]\n{validity}")).unwrap();
            assert_eq!(evaluate(&mut results, &config), Verdict::Pass, "{validity}");
        }
        // Without one, the results do not mention the check
        results.traffic_groups.iter_mut().for_each(|g| g.connection_addrs.clear());
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        assert!(results.validity.iter().all(|c| c.check != ValidityCheck::StalledConnections));
    }

    /// NIC timestamps are judged like kernel ones, but a run in which no
    /// request lacks a split has the same results as before the check
    #[test]
    fn nic_timestamps_are_checked_when_a_request_has_no_split() {
        use xylem_core::stats::SplitMiss::{Rx, Tx};
        let run = |splits: &[_]| {
            let (config, mut results) = kernel_results(TimestampSourceConfig::Nic, "", splits);
            let verdict = evaluate(&mut results, &config);
            let check =
                results.validity.iter().find(|c| c.check == ValidityCheck::KernelSplit).cloned();
            let json = serde_json::to_value(&results).unwrap();
            let missing =
                |stats: &Value| stats["latency_breakdown"].get("kernel_split_missing").cloned();
            let group = missing(&json["traffic_groups"][0]["stats"]);
            assert_eq!(group, missing(&json["global"]));
            (verdict, check, group)
        };
        let missing = |rx: u64| {
            Some(serde_json::json!({ "tx": 0, "rx": rx, "clock_mismatch": 0, "reversed": 0 }))
        };

        let (verdict, check, group) = run(&[Some(Rx); 3]);
        let check = check.unwrap();
        assert_eq!((verdict, group), (Verdict::InvalidRun, missing(3)));
        assert_eq!((check.observed, check.ok), (Some(0.0), false));
        assert!(check.reason.as_deref().unwrap().contains("3 missing RX"));

        let (verdict, check, _) = run(&[Some(Tx)]);
        assert_eq!(verdict, Verdict::InvalidRun);
        assert!(check.unwrap().reason.as_deref().unwrap().contains("1 missing TX"));

        let (verdict, check, group) = run(&[None, None, None, Some(Rx)]);
        let check = check.unwrap();
        assert_eq!((verdict, group), (Verdict::Pass, missing(1)));
        assert_eq!((check.observed, check.ok, check.reason), (Some(0.75), true, None));

        assert_eq!(run(&[None; 4]), (Verdict::Pass, None, None));
    }

    #[test]
    fn warmup_verification_cannot_cover_unchecked_measured_answers() {
        let mut config = profile("").unwrap();
        config.experiment.warmup = Duration::from_secs(1);
        config.traffic_groups[1].protocol = "http".into();
        config.traffic_groups[1].protocol_config =
            Some(serde_json::json!({"verify": true, "verify_body_size": 64}));
        config.validate().unwrap();
        let mut results = results(&config);
        assert_eq!(results.traffic_groups[1].stats.requests.completed, 10);
        // Synthetic omission. The verifier counted 100 warmup answers, then
        // missed all ten successful measured replies. The lifetime total
        // alone cannot distinguish this from a fully covered run.
        results.traffic_groups[1].verification = Some(VerificationStats {
            verified: 100,
            failures: 0,
            first_mismatch: None,
        });
        let coverage = |n| VerificationCoverage::from([((1, 1), (n, 10))]);
        for n in [Some(0), Some(9), Some(11), None] {
            assert_eq!(
                evaluate_with_coverage(&mut results, &config, &coverage(n)),
                Verdict::InvalidRun
            );
            let check = results
                .validity
                .iter()
                .find(|v| v.check == ValidityCheck::Verification)
                .unwrap();
            assert!(!check.ok);
            assert_eq!(check.observed, None);
            assert!(check.reason.as_deref().unwrap().contains("worker 1"));
        }
        assert_eq!(
            evaluate_with_coverage(&mut results, &config, &coverage(Some(10))),
            Verdict::Pass
        );
        // Neither the summary alone nor an absent report supplies evidence.
        assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
        results.traffic_groups[1].verification = None;
        assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
        assert_eq!(
            evaluate_with_coverage(&mut results, &config, &coverage(Some(10))),
            Verdict::InvalidRun
        );
        config.validity.skip.push(ValidityCheck::Verification);
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
    }

    #[test]
    fn verification_validity_check_fails_run_on_mismatch_and_is_absent_when_disabled() {
        use crate::output::VerificationMismatchStats;

        // Without verification enabled, no Verification validity check is emitted
        let config = profile("").unwrap();
        let mut results = results(&config);
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        assert!(results.validity.iter().all(|c| c.check != ValidityCheck::Verification));

        // With verification enabled and zero failures, Verification passes
        results.traffic_groups[1].verification = Some(VerificationStats {
            verified: 100,
            failures: 0,
            first_mismatch: None,
        });
        assert_eq!(evaluate(&mut results, &config), Verdict::Pass);
        let check = results
            .validity
            .iter()
            .find(|c| c.check == ValidityCheck::Verification)
            .expect("verification check");
        assert!(check.ok);
        assert_eq!(check.group.as_deref(), Some("batch"));
        assert_eq!(check.observed, Some(0.0));
        assert_eq!(check.limit, 0.0);
        assert_eq!(check.reason, None);

        // With a mismatch, verdict becomes InvalidRun with failure details
        results.traffic_groups[1].verification = Some(VerificationStats {
            verified: 99,
            failures: 1,
            first_mismatch: Some(VerificationMismatchStats {
                kind: "ValueMismatch".into(),
                key: Some("key:42".into()),
                offset: 17,
                expected: Some(0xaa),
                actual: Some(0xbb),
                expected_len: Some(64),
                actual_len: Some(64),
                detail: "GET value mismatch".into(),
            }),
        });
        assert_eq!(evaluate(&mut results, &config), Verdict::InvalidRun);
        let check = results
            .validity
            .iter()
            .find(|c| c.check == ValidityCheck::Verification)
            .expect("verification check");
        assert!(!check.ok);
        assert_eq!(check.observed, Some(0.01));
        let reason = check.reason.as_deref().unwrap();
        assert!(reason.contains("1 verification failure(s)"), "{reason}");
        assert!(reason.contains("ValueMismatch"), "{reason}");
        assert!(reason.contains("key=key:42"), "{reason}");
        assert!(reason.contains("offset=17"), "{reason}");

        // Can be skipped explicitly via [validity] skip = ["verification"]
        let skip_cfg = profile("[validity]\nskip = [\"verification\"]").unwrap();
        assert_eq!(evaluate(&mut results, &skip_cfg), Verdict::Pass);
        assert!(results.validity.iter().all(|c| c.check != ValidityCheck::Verification));
    }

    #[test]
    fn zero_sent_closed_loop_group_is_invalid_run() {
        let config = profile("").unwrap();
        let mut results = results(&config);
        // Closed-loop group "batch" sent nothing
        results.traffic_groups[1].stats.requests.sent = 0;

        let verdict = evaluate(&mut results, &config);
        assert_eq!((verdict, verdict.exit_code()), (Verdict::InvalidRun, 3));
        let check = results
            .validity
            .iter()
            .find(|c| c.check == ValidityCheck::RequestsSent && c.group.as_deref() == Some("batch"))
            .expect("requests_sent check for batch");
        assert!(!check.ok);
        assert_eq!(check.observed, Some(0.0));
        assert_eq!(check.observed_text(), "0");
        assert_eq!(check.limit_text(), "> 0");
        assert_eq!(check.reason.as_deref(), Some("the group sent no requests"));
    }

    #[test]
    fn zero_sent_open_loop_group_with_zero_unsent_is_invalid_run() {
        let config = profile("").unwrap();
        let mut results = results(&config);
        // Open-loop group "api" sent 0 and had 0 unsent
        let api = &mut results.traffic_groups[0].stats.requests;
        (api.sent, api.unsent, api.late_sends) = (0, 0, 0);

        let verdict = evaluate(&mut results, &config);
        assert_eq!((verdict, verdict.exit_code()), (Verdict::InvalidRun, 3));
        let check = results
            .validity
            .iter()
            .find(|c| c.check == ValidityCheck::RequestsSent && c.group.as_deref() == Some("api"))
            .expect("requests_sent check for api");
        assert!(!check.ok);
        assert_eq!(check.observed, Some(0.0));
        assert_eq!(check.reason.as_deref(), Some("the group sent no requests"));
    }

    #[test]
    fn verification_with_zero_verified_and_zero_failures_is_invalid_run() {
        let config = profile("").unwrap();
        let mut results = results(&config);
        results.traffic_groups[1].verification = Some(VerificationStats {
            verified: 0,
            failures: 0,
            first_mismatch: None,
        });

        let verdict = evaluate(&mut results, &config);
        assert_eq!((verdict, verdict.exit_code()), (Verdict::InvalidRun, 3));
        let check = results
            .validity
            .iter()
            .find(|c| c.check == ValidityCheck::Verification)
            .expect("verification check");
        assert!(!check.ok);
        assert_eq!(check.observed, None);
        assert_eq!(check.observed_text(), "n/a");
        assert_eq!(
            check.reason.as_deref(),
            Some("verification enabled but no responses were verified")
        );
    }

    #[test]
    fn stream_group_validity_allows_byte_transfers_and_rejects_zero_data() {
        let stream_toml = r#"
[experiment]
name = "stream-validity"
duration = "1s"

[[traffic_groups]]
name = "sink"
target = "127.0.0.1:9"
protocol = "stream"
threads = [0]
connections_per_thread = 1
traffic_policy = { type = "closed-loop" }
protocol_config = { direction = "send", chunk_size = 65536 }

[output]
file = "unused"
"#;
        let mut config: ProfileConfig = toml::from_str(stream_toml).unwrap();
        config.validate().unwrap();
        let build_results = |collector: &TupleStatsCollector| {
            DetailedExperimentResults::from_tuple_stats(
                "stream-validity".into(),
                None,
                None,
                "127.0.0.1:9".into(),
                "stream".into(),
                "tcp".into(),
                Duration::from_secs(1),
                collector,
                &config.traffic_groups,
                false,
            )
        };

        // 1. Stream with sent == 0, tx_bytes > 0 -> Pass (no failing validity entry)
        let mut tx_collector =
            TupleStatsCollector::new(SamplingPolicy::default(), Duration::from_secs(1));
        tx_collector.record_tx_bytes(0, 0, 65536);
        let mut tx_results = build_results(&tx_collector);
        assert_eq!(evaluate(&mut tx_results, &config), Verdict::Pass);
        assert!(tx_results.validity.is_empty());

        // 2. Stream with sent == 0, rx_bytes > 0 -> Pass
        let mut rx_collector =
            TupleStatsCollector::new(SamplingPolicy::default(), Duration::from_secs(1));
        rx_collector.record_rx_bytes(0, 0, 131072);
        let mut rx_results = build_results(&rx_collector);
        assert_eq!(evaluate(&mut rx_results, &config), Verdict::Pass);

        // 3. Stream with sent == 0, tx_bytes == 0, rx_bytes == 0 (missing group stats) -> InvalidRun (exit 3)
        let empty_collector =
            TupleStatsCollector::new(SamplingPolicy::default(), Duration::from_secs(1));
        let mut empty_results = build_results(&empty_collector);
        let verdict = evaluate(&mut empty_results, &config);
        assert_eq!((verdict, verdict.exit_code()), (Verdict::InvalidRun, 3));
        let check = empty_results
            .validity
            .iter()
            .find(|c| c.check == ValidityCheck::RequestsSent)
            .unwrap();
        assert!(!check.ok);
        assert_eq!(check.observed, None);
        assert_eq!(check.reason.as_deref(), Some("the group transferred no data"));

        // 4. Stream with group stats present, sent == 0, tx_bytes == 0, rx_bytes == 0 -> InvalidRun (exit 3)
        let mut zero_results = build_results(&tx_collector);
        zero_results.traffic_groups[0].stats.tx_bytes = 0;
        zero_results.traffic_groups[0].stats.rx_bytes = 0;
        let verdict = evaluate(&mut zero_results, &config);
        assert_eq!((verdict, verdict.exit_code()), (Verdict::InvalidRun, 3));
        let check = zero_results
            .validity
            .iter()
            .find(|c| c.check == ValidityCheck::RequestsSent)
            .unwrap();
        assert!(!check.ok);
        assert_eq!(check.observed, Some(0.0));
        assert_eq!(check.reason.as_deref(), Some("the group transferred no data"));
    }
}
