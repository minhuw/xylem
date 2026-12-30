//! Reports must preserve chart values and treat profile-controlled strings as data.
use std::io::Write;
use std::process::{Command, Stdio};
use std::time::Duration;
use xylem_cli::output::{
    html::generate_html_report, BacklogGrowth, DetailedExperimentResults, GroupStats, LatencyStats,
    OperationResults, Outcome, TrafficGroupResults, VerificationMismatchStats, VerificationStats,
};
use xylem_cli::thresholds::{ThresholdResult, ValidityCheck, ValidityResult, Verdict};
use xylem_core::stats::{SamplingPolicy, TupleStatsCollector};
use xylem_core::threading::LostConnections;

fn results_with_group(text: &str) -> DetailedExperimentResults {
    let stats = TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
    let mut results = DetailedExperimentResults::from_tuple_stats(
        text.into(),
        Some(text.into()),
        None,
        text.into(),
        text.into(),
        text.into(),
        Duration::from_secs(1),
        &stats,
        &[],
        false,
    );
    results.global.latency.p50_us = 1.25;
    results.global.latency.p95_us = 2.5;
    results.global.latency.p99_us = 3.75;
    results.global.latency.p999_us = 4.125;
    results.global.latency.p9999_us = 5.0625;
    results.global.latency.sample_count = 1;
    results.global.latency.percentile_sample_count = Some(1);
    results.traffic_groups.push(TrafficGroupResults {
        id: 0,
        name: text.into(),
        target: text.into(),
        protocol: text.into(),
        threads: vec![0],
        connections: 1,
        policy: text.into(),
        dispatch: Default::default(),
        warmup_ramp: None,
        stats: GroupStats {
            total_requests: 1,
            throughput_rps: 12.3456,
            throughput_mbps: 1.0,
            tx_bytes: 0,
            rx_bytes: 0,
            tx_mbps: 0.0,
            rx_mbps: 0.0,
            latency: results.global.latency.clone(),
            latency_histogram: None,
            latency_histogram_by_bucket: None,
            error_latency: Default::default(),
            requests: Default::default(),
            send_lag: Default::default(),
            latency_breakdown: Default::default(),
        },
        operations: Vec::new(),
        protocol_metadata: None,
        connection_addrs: Vec::new(),
        verification: None,
        lost_connections: None,
    });
    results
}

fn render(results: &DetailedExperimentResults) -> String {
    let file = tempfile::NamedTempFile::new().unwrap();
    generate_html_report(results, file.path().to_str().unwrap()).unwrap();
    std::fs::read_to_string(file.path()).unwrap()
}

#[test]
fn html_report_preserves_data_and_escapes_profile_text() {
    let text = "O'Reilly \\\" <b>& </script><script>throw 'injected'</script>\u{2028}\u{2029}";
    let mut results = results_with_group(text);
    // Error reply kinds come from the server
    results.global.requests.errors = 2;
    results.global.requests.errors_by_kind.add(text, 2);
    let html = render(&results);
    let (body, script) = html.split_once("    <script>\n").unwrap();
    let script = script.split_once("    </script>").unwrap().0;
    assert!(body.contains("<div class=\"group-section\">"));
    for id in ["globalLatencyChart", "throughputComparisonChart", "groupLatencyChart0"] {
        assert!(body.contains(&format!("<canvas id=\"{id}\"></canvas>")));
    }
    assert!(!body.contains(text));
    let escaped = "O&#39;Reilly \\&quot; &lt;b&gt;&amp; &lt;/script&gt;&lt;script&gt;throw &#39;injected&#39;&lt;/script&gt;\u{2028}\u{2029}";
    assert_eq!(body.matches(escaped).count(), 10);
    assert!(!script.contains('<') && !script.contains('\u{2028}') && !script.contains('\u{2029}'));
    assert!(script.contains("data: [1.25,2.5,3.75,4.125,5.0625]"));
    assert!(script.contains("data: [1.25,2.5,3.75,4.125]"));
    assert!(script.contains("data: [12.3456]"));
    // Verify JSON labels round-trip even when a JavaScript runtime is unavailable.
    let label_json = script.split("labels: ").nth(2).unwrap().lines().next().unwrap();
    let labels: Vec<String> = serde_json::from_str(label_json.trim_end_matches(',')).unwrap();
    assert_eq!(labels, [text]);

    // Execute the full script with a Chart stub to catch syntax errors and
    // positional regressions, in the Node of the flake's devShell
    let mut child = Command::new("node")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| {
            panic!("Cannot start Node ({e}); run the tests in the flake's devShell")
        });
    let expected = serde_json::to_string(text).unwrap();
    let harness = format!(
        r#"
const assert = require('node:assert/strict');
const charts = [];
const document = {{ getElementById: id => id }};
function Chart(id, options) {{ charts.push({{id, options}}); }}
{script}
assert.equal(charts.length, 3);
assert.equal(charts[2].id, 'groupLatencyChart0');
assert.deepEqual(charts[0].options.data.datasets[0].data, [1.25,2.5,3.75,4.125,5.0625]);
assert.deepEqual(charts[1].options.data.labels, [{expected}]);
assert.deepEqual(charts[1].options.data.datasets[0].data, [12.3456]);
assert.equal(charts[2].options.data.datasets[0].label, {expected} + '  Latency (μs)');
assert.deepEqual(charts[2].options.data.datasets[0].data, [1.25,2.5,3.75,4.125]);
"#
    );
    child.stdin.take().unwrap().write_all(harness.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

#[test]
fn unavailable_latency_values_serialize_as_null() {
    let stats = TupleStatsCollector::new(SamplingPolicy::None, Duration::from_secs(1));
    let results = DetailedExperimentResults::from_tuple_stats(
        "none".into(),
        None,
        None,
        "127.0.0.1:1".into(),
        "redis".into(),
        "tcp".into(),
        Duration::from_secs(1),
        &stats,
        &[],
        false,
    );
    let json = serde_json::to_value(&results).unwrap();
    let latency = &json["global"]["latency"];
    for key in ["min_us", "max_us", "std_dev_us", "confidence_interval_us"] {
        assert!(latency[key].is_null(), "{key}: {}", latency[key]);
    }
    assert_eq!(latency["sample_count"], 0);
    assert!(latency.get("clamped_samples").is_none());
}

#[test]
fn run_outcome_is_separate_from_passing_checks() {
    let mut results = results_with_group("api");
    for name in ["good", "over", "failed", "undecided", "fault", "invalid"] {
        results.outcome = Some(Outcome {
            name: name.into(),
            reason: "reason <&>".into(),
            observed: None,
            limit: None,
            backlog_growth: vec![],
        });
        let html = render(&results);
        let (run, checks) = html.split_once("<h2>Checks Verdict</h2>").unwrap();
        assert!(run.contains(&format!("<div class=\"verdict\">{name}</div>")));
        assert!(run.contains("reason &lt;&amp;&gt; (observed n/a, limit n/a)"));
        assert!(checks.contains(">PASS</div>"));
        assert_eq!(html.contains("class=\"verdict verdict-pass\""), name == "good", "{name}");
        assert!(!html.contains("class=\"verdict verdict-fail\""));
    }
}

#[test]
fn outcome_details_preserve_failed_thresholds_and_invalid_runs() {
    let mut results = results_with_group("api");
    results.outcome = Some(Outcome {
        name: "over".into(),
        reason: "backlog growth, lower end".into(),
        observed: Some(0.00125),
        limit: Some(0.001),
        backlog_growth: vec![BacklogGrowth {
            group: 7,
            growth: 0.002,
            low: 0.00125,
            high: 0.00275,
        }],
    });
    results.thresholds.push(ThresholdResult {
        metric: "latency".into(),
        group: None,
        expression: "p99 < 5".into(),
        field: "latency.p99_us".into(),
        observed: Some(6.25),
        ok: false,
    });
    results.verdict = Verdict::ThresholdsFailed;
    let html = render(&results);
    assert!(html.contains("backlog growth, lower end") && html.contains("0.00125"));
    assert!(html.contains("Group 7") && html.contains("0.200%"));
    assert!(html.contains("verdict-fail") && html.contains("THRESHOLDS FAILED"));
    assert!(html.contains("p99 &lt; 5"));

    let outcome = results.outcome.as_mut().unwrap();
    outcome.name = "<unknown>".into();
    outcome.observed = None;
    results.validity.push(ValidityResult {
        check: ValidityCheck::LostConnections,
        group: Some("api".into()),
        observed: Some(1.0),
        limit: 0.0,
        ok: false,
        reason: Some("peer <closed>".into()),
    });
    results.verdict = Verdict::InvalidRun;
    let html = render(&results);
    assert!(html.contains("&lt;unknown&gt;") && html.contains("peer &lt;closed&gt;"));
    assert!(html.contains("verdict-fail") && html.contains("INVALID RUN"));
}

#[test]
fn measured_duration_and_missing_legacy_data_are_distinct() {
    let mut results = results_with_group("api");
    results.experiment.duration_secs = 30.0;
    results.experiment.measured_duration_secs = 0.000123456;
    let html = render(&results);
    assert!(html.contains("0.000123456s") && html.contains("30s"));

    let mut legacy = serde_json::to_value(results).unwrap();
    legacy["experiment"].as_object_mut().unwrap().remove("measured_duration_secs");
    legacy["global"].as_object_mut().unwrap().remove("operations");
    legacy["traffic_groups"][0].as_object_mut().unwrap().remove("operations");
    let html = render(&serde_json::from_value(legacy).unwrap());
    assert!(html.contains("Measured duration:</strong> n/a") && html.contains("30s"));
    assert!(html.contains("verdict-pass"));
    for absent in ["Verification", "Lost Connections", "Operations"] {
        assert!(!html.contains(absent), "{absent}");
    }

    let mut stream = results_with_group("stream");
    for (seconds, expected) in [(0.42, "0.42s"), (0.0, "n/a"), (f64::NAN, "n/a")] {
        stream.experiment.duration_secs = seconds;
        stream.experiment.measured_duration_secs = seconds;
        let html = render(&stream);
        assert!(html.contains(&format!("Measured duration:</strong> {expected}")));
        assert!(html.contains(&format!("Reported duration:</strong> {expected}")));
    }
}

#[test]
fn group_diagnostics_and_operations_use_their_own_data() {
    let mut results = results_with_group("api");
    let group = &mut results.traffic_groups[0];
    group.verification = Some(VerificationStats {
        verified: 27,
        failures: 2,
        first_mismatch: Some(VerificationMismatchStats {
            kind: "<byte>".into(),
            key: Some("a&b".into()),
            offset: 3,
            expected: Some(0),
            actual: Some(255),
            expected_len: Some(12),
            actual_len: None,
            detail: "</script>".into(),
        }),
    });
    let mut lost = LostConnections::default();
    lost.record("<reset>");
    lost.record("closed");
    group.lost_connections = Some(lost);
    let mut op = OperationResults {
        name: "read<&>".into(),
        completed: 9,
        total_requests: 7,
        throughput_rps: 3.5,
        latency: LatencyStats {
            mean_us: 2.0,
            p50_us: 1.0,
            p99_us: 3.0,
            p999_us: 4.0,
            max_us: Some(5.0),
            sample_count: 8,
            percentile_sample_count: Some(4),
            ..Default::default()
        },
    };
    group.operations.push(op.clone());
    op.name = "global&read".into();
    op.latency.percentile_sample_count = None;
    results.global.operations.push(op);

    let html = render(&results);
    let (global, group) = html.split_once("<div class=\"group-section\">").unwrap();
    assert!(group.contains("27 verified, 2 failures"));
    assert!(
        group.contains("&lt;byte&gt;")
            && group.contains("a&amp;b")
            && group.contains("&lt;/script&gt;")
    );
    assert!(group.contains("&lt;reset&gt;") && group.contains("read&lt;&amp;&gt;"));
    assert!(!global.contains("Verification") && !global.contains("Lost Connections"));
    assert!(global.contains("global&amp;read"));
}
