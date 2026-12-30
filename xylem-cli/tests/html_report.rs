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

fn assert_cell(section: &str, label: &str, expected: &str) {
    let label = format!("<td>{label}</td>");
    let value = section
        .split_once(&label)
        .unwrap_or_else(|| panic!("missing {label}"))
        .1
        .trim_start()
        .strip_prefix("<td>")
        .expect("missing value cell")
        .split_once("</td>")
        .expect("unterminated value cell")
        .0;
    assert_eq!(value, expected, "{label}");
}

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
    // Name (title/header), description, address, protocol, transport, group
    // name, group protocol, policy and error kind must all be escaped in HTML.
    assert_eq!(body.matches(escaped).count(), 10);
    assert!(body.contains(&format!("<td>2 ({escaped}: 2)</td>")));
    assert!(!script.contains('<'));
    assert!(!script.contains('\u{2028}'));
    assert!(!script.contains('\u{2029}'));
    assert!(script.contains("data: [1.25,2.5,3.75,4.125,5.0625]"));
    assert!(script.contains("data: [1.25,2.5,3.75,4.125]"));
    assert!(script.contains("data: [12.3456]"));
    let (global, group) = body.split_once("<div class=\"group-section\">").unwrap();
    for section in [global, group] {
        for label in [
            "Mean Error Reply Latency",
            "p99 Error Reply Latency",
            "Mean Send Lag",
            "p99 Send Lag",
            "Max Send Lag",
        ] {
            assert_cell(section, label, "n/a");
        }
        assert!(section.contains(
            "<td>Service</td>\n<td>n/a</td><td>n/a</td><td>n/a</td><td>n/a</td><td>n/a</td>"
        ));
    }
    for label in ["Min Latency", "Max Latency", "Latency Std Dev", "Mean 95% CI"] {
        assert_cell(group, label, "n/a");
    }
    assert_cell(group, "p50 Latency", "1.25 μs");
    assert_cell(group, "p99 Latency", "3.75 μs");
    assert_eq!(body.matches("<h4>Latency Breakdown</h4>").count(), 2);
    assert_eq!(body.matches("<td colspan=\"5\">n/a (no kernel split)</td>").count(), 6);
    assert_eq!(body.matches("they do not add up to the total").count(), 2);
    assert_eq!(body.matches("<td>Requests Timed Out (no latency)</td>").count(), 2);
    assert!(body.contains("<td>Latency Samples</td>\n                    <td>1</td>"));
    // Verify JSON labels round-trip even when a JavaScript runtime is unavailable.
    let label_json = script.split("labels: ").nth(2).unwrap().lines().next().unwrap();
    let labels: Vec<String> = serde_json::from_str(label_json.trim_end_matches(',')).unwrap();
    assert_eq!(labels, [text]);

    let sampled_latency = |policy, latency| {
        let mut stats = TupleStatsCollector::new(policy, Duration::from_secs(1));
        stats.record_latency(0, 0, latency);
        DetailedExperimentResults::from_tuple_stats(
            "sample".into(),
            None,
            None,
            "unused".into(),
            "xylem-echo".into(),
            "tcp".into(),
            Duration::from_secs(1),
            &stats,
            &[],
            false,
        )
        .global
        .latency
    };
    let mut availability = results.clone();
    availability.global.latency = sampled_latency(
        SamplingPolicy::Limited { max_samples: 0, rate: 1.0 },
        Duration::from_micros(7),
    );
    availability.traffic_groups[0].stats.latency =
        sampled_latency(SamplingPolicy::Unlimited, Duration::ZERO);
    assert_eq!(
        (
            availability.global.latency.sample_count,
            availability.global.latency.percentile_sample_count
        ),
        (1, Some(0))
    );
    let observed_zero = &availability.traffic_groups[0].stats.latency;
    assert_eq!(
        (observed_zero.sample_count, observed_zero.percentile_sample_count),
        (1, Some(1))
    );
    let availability_html = render(&availability);
    let (availability_body, availability_script) =
        availability_html.split_once("    <script>\n").unwrap();
    let availability_script = availability_script.split_once("    </script>").unwrap().0;
    assert!(!availability_script.contains('<'));
    assert!(!availability_script.contains('\u{2028}'));
    assert!(!availability_script.contains('\u{2029}'));
    assert!(availability_script.contains("data: [null,null,null,null,null]"));
    assert!(availability_script.contains("data: [0.0,0.0,0.0,0.0]"));
    let (availability_global, availability_group) =
        availability_body.split_once("<div class=\"group-section\">").unwrap();
    assert!(availability_global.contains(
        "<div class=\"stat-label\">Median Latency</div>\n                <div class=\"stat-value\">n/a</div>"
    ));
    for label in ["Mean Latency", "p50 Latency", "p99 Latency"] {
        assert_cell(availability_group, label, "0.00 μs");
    }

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
charts.length = 0;
{availability_script}
assert.equal(charts.length, 3);
assert.deepEqual(charts[0].options.data.datasets[0].data, [null,null,null,null,null]);
assert.deepEqual(charts[2].options.data.datasets[0].data, [0,0,0,0]);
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
    assert!(html.contains("backlog growth, lower end (observed 0.00125, limit 0.001)"));
    assert!(html.contains(
        "Group 7 backlog growth: 0.200% of the offered rate (95% interval 0.125% to 0.275%)"
    ));
    assert!(html.contains("class=\"verdict verdict-fail\">THRESHOLDS FAILED</div>"));
    assert!(html.contains(
        "<td class=\"fail\">FAIL</td>\n<td>latency</td>\n<td>p99 &lt; 5</td>\n<td>6.25 μs</td>"
    ));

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
    assert!(html.contains("&lt;unknown&gt;</div>"));
    assert!(html.contains("observed n/a, limit 0.001"));
    assert!(html.contains("class=\"verdict verdict-fail\">INVALID RUN</div>"));
    assert!(html.contains("peer &lt;closed&gt;"));
    assert_eq!(html.matches("<td class=\"fail\">FAIL</td>").count(), 2);
}

#[test]
fn measured_duration_and_missing_legacy_data_are_distinct() {
    let mut results = results_with_group("api");
    results.experiment.duration_secs = 30.0;
    results.experiment.measured_duration_secs = 0.000123456;
    results.global.throughput_rps = 123.45;
    let html = render(&results);
    assert!(html.contains("Measured duration:</strong> 0.000123456s"));
    assert!(html.contains("Reported duration:</strong> 30s"));
    assert!(html.contains("123.45 req/s"));

    let mut legacy = serde_json::to_value(results).unwrap();
    legacy["experiment"].as_object_mut().unwrap().remove("measured_duration_secs");
    legacy["global"].as_object_mut().unwrap().remove("operations");
    legacy["traffic_groups"][0].as_object_mut().unwrap().remove("operations");
    let html = render(&serde_json::from_value(legacy).unwrap());
    assert!(html.contains("Measured duration:</strong> n/a"));
    assert!(html.contains("Reported duration:</strong> 30s"));
    assert!(html.contains("No outcome recorded."));
    assert!(html.contains("class=\"verdict verdict-pass\">PASS</div>"));
    for absent in [">good<", "Verification", "Lost Connections", "Operations"] {
        assert!(!html.contains(absent), "{absent}");
    }

    // A byte-limited stream without a time limit reports its measurement in both fields.
    let mut stream = results_with_group("stream");
    for (seconds, expected) in [
        (0.42, "0.42s"),
        (0.0, "n/a"),
        (-1.0, "n/a"),
        (f64::NAN, "n/a"),
        (f64::INFINITY, "n/a"),
        (f64::NEG_INFINITY, "n/a"),
    ] {
        stream.experiment.duration_secs = seconds;
        stream.experiment.measured_duration_secs = seconds;
        let html = render(&stream);
        for label in ["Reported duration", "Measured duration"] {
            let line = format!("<p><strong>{label}:</strong> {expected}</p>");
            assert_eq!(html.matches(&line).count(), 1, "{label} for {seconds}");
        }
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
    op.completed = 13;
    op.total_requests = 11;
    op.throughput_rps = 5.5;
    op.latency.percentile_sample_count = None;
    results.global.operations.push(op.clone());
    op.name = "unsampled".into();
    op.latency.sample_count = 0;
    op.latency.percentile_sample_count = Some(1);
    results.global.operations.push(op);

    let html = render(&results);
    let (global, group) = html.split_once("<div class=\"group-section\">").unwrap();
    assert_cell(group, "Verification", "27 verified, 2 failures");
    assert_cell(
        group,
        "First Mismatch",
        "&lt;byte&gt;, key=a&amp;b, offset=3, expected=0x00, actual=0xff, \
         expected length=12: &lt;/script&gt;",
    );
    assert_cell(group, "Lost Connections", "3 (&lt;reset&gt; (2); closed)");
    assert!(!global.contains("<td>Verification</td>"));
    assert!(!global.contains("<td>Lost Connections</td>"));
    assert_eq!(html.matches("<h4>Operations</h4>").count(), 2);
    assert!(group.contains(
        "<td>read&lt;&amp;&gt;</td><td>9</td><td>7</td><td>3.50</td><td>2.00 μs</td>\
         <td>1.00 μs</td><td>3.00 μs</td><td>4.00 μs</td><td>5.00 μs</td><td>8</td><td>4</td>"
    ));
    assert!(global.contains(
        "<td>global&amp;read</td><td>13</td><td>11</td><td>5.50</td><td>2.00 μs</td>\
         <td>n/a</td><td>n/a</td><td>n/a</td><td>5.00 μs</td><td>8</td><td>n/a</td>"
    ));
    assert!(global.contains(
        "<td>unsampled</td><td>13</td><td>11</td><td>5.50</td>\
         <td>n/a</td><td>n/a</td><td>n/a</td><td>n/a</td><td>n/a</td>"
    ));
}
