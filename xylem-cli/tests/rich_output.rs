//! Integration tests for rich output system

use std::time::Duration;
use xylem_cli::output::{html, DetailedExperimentResults};
use xylem_core::stats::{SamplingPolicy, TupleStatsCollector};
use xylem_core::traffic_group::{Dispatch, OnError, PolicyConfig, TrafficGroupConfig};

#[test]
fn test_detailed_json_output_generation() {
    // Create mock tuple stats collector with data
    let policy = SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 };
    let mut stats = TupleStatsCollector::new(policy.clone(), Duration::from_secs(1));

    stats.register_group_policy(0, policy.clone());
    stats.register_group_policy(1, policy.clone());

    // Add latency samples for group 0
    for i in 0..500 {
        stats.record_latency(0, i % 10, Duration::from_micros(100));
    }

    // Add latency samples for group 1
    for i in 0..300 {
        stats.record_latency(1, i % 5, Duration::from_micros(250));
    }

    // Create traffic group configs with required protocol_config
    let protocol_config = Some(serde_json::json!({
        "keys": {"strategy": "sequential", "start": 0, "value_size": 64}
    }));

    let traffic_groups = vec![
        TrafficGroupConfig {
            name: "fast-group".to_string(),
            threads: vec![0, 1],
            connections_per_thread: 10,
            max_pending_per_connection: 100,
            max_requests_per_connection: None,
            request_timeout: None,
            on_error: OnError::Count,
            timestamps: Default::default(),
            protocol: "redis".to_string(),
            target: "127.0.0.1:6379".to_string(),
            transport: "tcp".to_string(),
            traffic_policy: PolicyConfig::ClosedLoop,
            sampling_policy: policy.clone(),
            protocol_config: protocol_config.clone(),
        },
        TrafficGroupConfig {
            name: "slow-group".to_string(),
            threads: vec![2],
            connections_per_thread: 5,
            max_pending_per_connection: 50,
            max_requests_per_connection: None,
            request_timeout: None,
            on_error: OnError::Count,
            timestamps: Default::default(),
            protocol: "memcached-binary".to_string(),
            target: "127.0.0.1:6380".to_string(),
            transport: "tcp".to_string(),
            traffic_policy: PolicyConfig::FixedRate {
                rate: 1000.0,
                dispatch: Dispatch::Connection,
            },
            sampling_policy: policy.clone(),
            protocol_config: protocol_config.clone(),
        },
    ];

    // Generate detailed results with records included
    let results = DetailedExperimentResults::from_tuple_stats(
        "Integration Test".to_string(),
        Some("Testing detailed JSON output".to_string()),
        Some(42),
        "127.0.0.1:6379".to_string(),
        "redis".to_string(),
        "tcp".to_string(),
        Duration::from_secs(10),
        &stats,
        &traffic_groups,
        true, // include_records
    );

    // Verify experiment metadata
    assert_eq!(results.experiment.name, "Integration Test");
    assert_eq!(results.experiment.description, Some("Testing detailed JSON output".to_string()));
    assert_eq!(results.experiment.seed, Some(42));
    assert_eq!(results.experiment.duration_secs, 10.0);

    // Verify target metadata
    assert_eq!(results.target.address, "127.0.0.1:6379");
    assert_eq!(results.target.protocol, "redis");
    assert_eq!(results.target.transport, "tcp");

    // Verify global stats
    assert_eq!(results.global.total_requests, 800); // 500 + 300
    assert!(results.global.throughput_rps > 0.0);
    assert!(results.global.latency.mean_us > 0.0);

    // Verify traffic groups
    assert_eq!(results.traffic_groups.len(), 2);

    let group0 = &results.traffic_groups[0];
    assert_eq!(group0.id, 0);
    assert_eq!(group0.name, "fast-group");
    assert_eq!(group0.protocol, "redis");
    assert_eq!(group0.threads, vec![0, 1]);
    assert_eq!(group0.connections, 20); // 2 threads * 10 conns
    assert_eq!(group0.policy, "closed-loop");
    assert_eq!(group0.stats.total_requests, 500);

    let group1 = &results.traffic_groups[1];
    assert_eq!(group1.id, 1);
    assert_eq!(group1.name, "slow-group");
    assert_eq!(group1.protocol, "memcached-binary");
    assert_eq!(group1.stats.total_requests, 300);

    // Verify records contain per-connection entries
    assert!(!results.records.is_empty());
    // Should have entries for both groups
    let group_ids: std::collections::HashSet<_> =
        results.records.iter().map(|r| r.group_id).collect();
    assert!(group_ids.contains(&0));
    assert!(group_ids.contains(&1));
}

#[test]
fn test_json_serialization_deserialization() {
    let policy = SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 };
    let mut stats = TupleStatsCollector::new(policy.clone(), Duration::from_secs(1));

    stats.register_group_policy(0, policy.clone());

    for i in 0..100 {
        stats.record_latency(0, i % 5, Duration::from_micros(100));
    }

    let protocol_config = Some(serde_json::json!({
        "keys": {"strategy": "sequential", "start": 0, "value_size": 64}
    }));

    let traffic_groups = vec![TrafficGroupConfig {
        name: "test".to_string(),
        threads: vec![0],
        connections_per_thread: 1,
        max_pending_per_connection: 1,
        max_requests_per_connection: None,
        request_timeout: None,
        on_error: OnError::Count,
        timestamps: Default::default(),
        protocol: "redis".to_string(),
        target: "127.0.0.1:6379".to_string(),
        transport: "tcp".to_string(),
        traffic_policy: PolicyConfig::ClosedLoop,
        sampling_policy: policy,
        protocol_config,
    }];

    let results = DetailedExperimentResults::from_tuple_stats(
        "Test".to_string(),
        None,
        None,
        "127.0.0.1:6379".to_string(),
        "redis".to_string(),
        "tcp".to_string(),
        Duration::from_secs(1),
        &stats,
        &traffic_groups,
        true, // include_records
    );

    // Serialize to JSON
    let json = serde_json::to_string(&results).expect("Failed to serialize");

    // Deserialize back
    let deserialized: DetailedExperimentResults =
        serde_json::from_str(&json).expect("Failed to deserialize");

    // Verify key fields
    assert_eq!(deserialized.experiment.name, "Test");
    assert_eq!(deserialized.traffic_groups.len(), 1);
    assert_eq!(deserialized.traffic_groups[0].name, "test");
}

#[test]
fn test_html_report_generation() {
    let policy = SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 };
    let mut stats = TupleStatsCollector::new(policy.clone(), Duration::from_secs(1));

    stats.register_group_policy(0, policy.clone());

    for i in 0..100 {
        stats.record_latency(0, i % 5, Duration::from_micros(150));
    }

    let protocol_config = Some(serde_json::json!({
        "keys": {"strategy": "sequential", "start": 0, "value_size": 64}
    }));

    let traffic_groups = vec![TrafficGroupConfig {
        name: "test-group".to_string(),
        threads: vec![0],
        connections_per_thread: 10,
        max_pending_per_connection: 100,
        max_requests_per_connection: None,
        request_timeout: None,
        on_error: OnError::Count,
        timestamps: Default::default(),
        protocol: "redis".to_string(),
        target: "127.0.0.1:6379".to_string(),
        transport: "tcp".to_string(),
        traffic_policy: PolicyConfig::ClosedLoop,
        sampling_policy: policy,
        protocol_config,
    }];

    let results = DetailedExperimentResults::from_tuple_stats(
        "HTML Test".to_string(),
        Some("Testing HTML generation".to_string()),
        Some(123),
        "127.0.0.1:6379".to_string(),
        "redis".to_string(),
        "tcp".to_string(),
        Duration::from_secs(5),
        &stats,
        &traffic_groups,
        false, // include_records - not needed for HTML
    );

    // Generate HTML to temp file
    let temp_dir = tempfile::tempdir().expect("Failed to create temporary directory");
    let temp_path = temp_dir.path().join("report.html");
    let result = html::generate_html_report(&results, temp_path.to_str().unwrap());

    assert!(result.is_ok(), "HTML generation failed: {:?}", result.err());

    // Verify file was created
    assert!(temp_path.exists(), "HTML file was not created");

    // Read and verify HTML content
    let html_content = std::fs::read_to_string(&temp_path).expect("Failed to read generated HTML");

    // Verify essential HTML elements
    assert!(html_content.contains("<!DOCTYPE html>"));
    assert!(html_content.contains("<title>Xylem Report: HTML Test</title>"));
    assert!(html_content.contains("HTML Test"));
    assert!(html_content.contains("Testing HTML generation"));
    assert!(html_content.contains("127.0.0.1:6379"));
    assert!(html_content.contains("test-group"));
    assert!(html_content.contains("chart.js")); // Chart library included
    assert!(html_content.contains("canvas")); // Chart canvases present
}

#[test]
fn test_per_group_statistics_isolation() {
    let policy = SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 };
    let mut stats = TupleStatsCollector::new(policy.clone(), Duration::from_secs(1));

    stats.register_group_policy(0, policy.clone());
    stats.register_group_policy(1, policy.clone());

    // Group 0: Fast responses
    for i in 0..1000 {
        stats.record_latency(0, i % 10, Duration::from_micros(50));
    }

    // Group 1: Slow responses
    for i in 0..500 {
        stats.record_latency(1, i % 5, Duration::from_micros(500));
    }

    let protocol_config = Some(serde_json::json!({
        "keys": {"strategy": "sequential", "start": 0, "value_size": 64}
    }));

    let traffic_groups = vec![
        TrafficGroupConfig {
            name: "fast".to_string(),
            threads: vec![0],
            connections_per_thread: 10,
            max_pending_per_connection: 100,
            max_requests_per_connection: None,
            request_timeout: None,
            on_error: OnError::Count,
            timestamps: Default::default(),
            protocol: "redis".to_string(),
            target: "127.0.0.1:6379".to_string(),
            transport: "tcp".to_string(),
            traffic_policy: PolicyConfig::ClosedLoop,
            sampling_policy: policy.clone(),
            protocol_config: protocol_config.clone(),
        },
        TrafficGroupConfig {
            name: "slow".to_string(),
            threads: vec![1],
            connections_per_thread: 5,
            max_pending_per_connection: 50,
            max_requests_per_connection: None,
            request_timeout: None,
            on_error: OnError::Count,
            timestamps: Default::default(),
            protocol: "redis".to_string(),
            target: "127.0.0.1:6379".to_string(),
            transport: "tcp".to_string(),
            traffic_policy: PolicyConfig::ClosedLoop,
            sampling_policy: policy.clone(),
            protocol_config,
        },
    ];

    let results = DetailedExperimentResults::from_tuple_stats(
        "Isolation Test".to_string(),
        None,
        None,
        "127.0.0.1:6379".to_string(),
        "redis".to_string(),
        "tcp".to_string(),
        Duration::from_secs(10),
        &stats,
        &traffic_groups,
        true, // include_records
    );

    // Verify groups have independent statistics
    let fast_group = &results.traffic_groups[0];
    let slow_group = &results.traffic_groups[1];

    // Fast group should have ~50μs latency
    assert!(fast_group.stats.latency.mean_us < 100.0);

    // Slow group should have ~500μs latency
    assert!(slow_group.stats.latency.mean_us > 400.0);

    // Fast group should have more requests
    assert_eq!(fast_group.stats.total_requests, 1000);
    assert_eq!(slow_group.stats.total_requests, 500);

    // Global stats should aggregate both
    assert_eq!(results.global.total_requests, 1500);
}

#[test]
fn test_tuple_stats_merging_across_threads() {
    let policy = SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 };

    // Simulate two threads working on same group
    let mut c1 = TupleStatsCollector::new(policy.clone(), Duration::from_secs(1));
    let mut c2 = TupleStatsCollector::new(policy.clone(), Duration::from_secs(1));

    // Thread 1: records latencies for connections 0-4
    for i in 0..100 {
        c1.record_latency(0, i % 5, Duration::from_micros(50));
    }

    // Thread 2: records latencies for connections 5-9
    for i in 0..150 {
        c2.record_latency(0, 5 + (i % 5), Duration::from_micros(60));
    }

    // Merge collectors
    let merged = TupleStatsCollector::merge(vec![c1, c2]);

    // Verify stats were merged correctly
    let aggregated = merged.aggregate_global(Duration::from_secs(1));
    assert_eq!(aggregated.total_requests, 250); // 100 + 150
}

#[test]
fn latency_breakdown_is_reported_per_group_and_globally() {
    use xylem_core::stats::{BreakdownClock, KernelSplit, LatencyBreakdown};
    use xylem_core::traffic_group::TimestampSourceConfig;
    use xylem_transport::KernelClock;
    let mut stats = TupleStatsCollector::default();
    for us in 1..=100u64 {
        // Group 0 splits every round trip in NIC timestamps; group 1 cannot
        stats.record_latency(0, 0, Duration::from_micros(10 * us));
        stats.record_breakdown(
            0,
            &LatencyBreakdown {
                service: Duration::from_micros(10 * us),
                kernel: Some(KernelSplit {
                    clock: KernelClock::NicHardware,
                    network_server: Duration::from_micros(10 * us),
                    host_stack: Duration::from_micros(us),
                    user_round_trip: Duration::from_micros(11 * us),
                }),
                miss: None,
                connect: None,
                connect_request: None,
            },
        );
        stats.record_latency(1, 0, Duration::from_micros(us));
        stats.record_breakdown(1, &LatencyBreakdown::user_space(Duration::from_micros(us)));
    }
    let group = |name: &str, timestamps| TrafficGroupConfig {
        name: name.to_string(),
        threads: vec![0],
        connections_per_thread: 1,
        max_pending_per_connection: 1,
        max_requests_per_connection: None,
        request_timeout: None,
        on_error: OnError::Count,
        timestamps,
        protocol: "xylem-echo".to_string(),
        target: "127.0.0.1:9999".to_string(),
        transport: "tcp".to_string(),
        traffic_policy: PolicyConfig::ClosedLoop,
        sampling_policy: SamplingPolicy::default(),
        protocol_config: None,
    };
    let results = DetailedExperimentResults::from_tuple_stats(
        "breakdown".to_string(),
        None,
        None,
        "127.0.0.1:9999".to_string(),
        "xylem-echo".to_string(),
        "tcp".to_string(),
        Duration::from_secs(1),
        &stats,
        &[
            group("nic", TimestampSourceConfig::Hardware("eth0".into())),
            group("user", TimestampSourceConfig::User),
        ],
        false,
    );
    let json = serde_json::to_value(&results).unwrap();

    let nic = &json["traffic_groups"][0]["stats"]["latency_breakdown"];
    assert_eq!(nic["clock"], "nic_hardware");
    assert_eq!(nic["kernel_split_count"], 100);
    assert_eq!(nic["host_stack_clamped"], 0);
    assert_eq!(
        nic["kernel_split_missing"],
        serde_json::json!({ "tx": 0, "rx": 0, "clock_mismatch": 0, "reversed": 0 })
    );
    assert_eq!(nic["service_us"]["sample_count"], 100);
    assert_eq!(nic["service_us"]["max_us"], 1000.0);
    assert_eq!(nic["host_stack_us"]["mean_us"], 50.5);
    assert_eq!(nic["host_stack_us"]["sample_count"], 100);
    assert_eq!(nic["network_server_us"]["mean_us"], 505.0);
    assert_eq!(nic["user_round_trip_us"]["mean_us"], 555.5);
    assert_eq!(nic["user_round_trip_us"]["max_us"], 1100.0);
    for key in ["p50_us", "p99_us", "p999_us"] {
        let p = nic["network_server_us"][key].as_f64().unwrap();
        assert!(p > 0.0 && p <= 1000.0 * 1.001, "{key}: {p}");
    }

    let user = &json["traffic_groups"][1]["stats"]["latency_breakdown"];
    assert_eq!(user["clock"], "user_space");
    assert_eq!(user["kernel_split_count"], 0);
    assert!(user.get("kernel_split_missing").is_none());
    assert!(user.get("host_stack_clamped").is_none());
    assert_eq!(user["service_us"]["mean_us"], 50.5);
    assert!(user["host_stack_us"].is_null() && user["network_server_us"].is_null());
    assert!(user["user_round_trip_us"].is_null());

    // Globally the clocks differ, and only group 0's requests are split
    let global = &json["global"]["latency_breakdown"];
    assert_eq!(global["clock"], "mixed");
    assert_eq!(global["kernel_split_count"], 100);
    assert_eq!(global["host_stack_clamped"], 0);
    assert_eq!(global["kernel_split_missing"]["reversed"], 0);
    assert_eq!(global["service_us"]["sample_count"], 200);
    assert_eq!(global["host_stack_us"]["sample_count"], 100);
    assert_eq!(global["user_round_trip_us"]["sample_count"], 100);
    // The send lag stays where it was, outside the breakdown
    assert!(json["global"]["send_lag"].is_object());
    assert!(global.get("send_lag").is_none());

    let parsed: DetailedExperimentResults = serde_json::from_value(json).unwrap();
    assert_eq!(parsed.global.latency_breakdown.clock, Some(BreakdownClock::Mixed));
    assert_eq!(parsed.traffic_groups[0].stats.latency_breakdown.kernel_split_count, 100);
}

/// One fixed cycle reading makes every user RTT exactly zero. Relative to
/// TX at 10,000 ns, the RX timestamps exercise reversal, equality and clamping.
fn calibrated_results() -> DetailedExperimentResults {
    use xylem_core::stats::LatencyBreakdown;
    use xylem_transport::{KernelClock, KernelTimestamp, Timestamp};

    let instant = Timestamp::now();
    let clock = KernelClock::NicCalibrated;
    let stamp = |nanos| instant.with_kernel(KernelTimestamp { nanos, clock });
    let mut stats = TupleStatsCollector::default();
    for (group, rx) in [(0, 9_000), (1, 10_000), (2, 9_999), (2, 12_000)] {
        let breakdown = LatencyBreakdown::between(&stamp(10_000), &stamp(rx));
        stats.record_response(group, 0, 1, breakdown.service, &breakdown);
    }
    let groups = ["reversed", "equal", "mixed"].map(|name| {
        serde_json::from_value::<TrafficGroupConfig>(serde_json::json!({
            "name": name, "threads": [0], "connections_per_thread": 1,
            "protocol": "xylem-echo", "target": "unused", "transport": "ntcp",
            "timestamps": "nic", "traffic_policy": { "type": "closed-loop" }
        }))
        .unwrap()
    });
    DetailedExperimentResults::from_tuple_stats(
        "calibrated".into(),
        None,
        None,
        "unused".into(),
        "xylem-echo".into(),
        "ntcp".into(),
        Duration::from_secs(1),
        &stats,
        &groups,
        false,
    )
}

#[test]
fn reversed_and_clamped_counts_follow_split_coverage_per_scope() {
    let json = serde_json::to_value(calibrated_results()).unwrap();
    let group = |id: usize| &json["traffic_groups"][id]["stats"]["latency_breakdown"];
    let missing = |reversed: u64| serde_json::json!({ "tx": 0, "rx": 0, "clock_mismatch": 0, "reversed": reversed });
    let reversed = group(0);
    assert_eq!(reversed["clock"], "user_space");
    assert_eq!(reversed["service_us"]["sample_count"], 1);
    assert_eq!(reversed["kernel_split_count"], 0);
    assert_eq!(reversed["kernel_split_missing"], missing(1));
    assert!(reversed.get("host_stack_clamped").is_none());
    for part in ["host_stack_us", "network_server_us", "user_round_trip_us"] {
        assert_eq!(reversed.get(part), Some(&serde_json::Value::Null));
    }

    let equal = group(1);
    assert_eq!(equal["clock"], "nic_calibrated");
    assert_eq!(equal["kernel_split_count"], 1);
    assert!(equal.get("kernel_split_missing").is_none());
    assert_eq!(equal["network_server_us"]["mean_us"], 0.0);
    assert_eq!(equal["host_stack_clamped"], 0);

    for (scope, count) in [(group(2), 1), (&json["global"]["latency_breakdown"], 2)] {
        assert_eq!(scope["clock"], "mixed");
        assert_eq!(scope["service_us"]["sample_count"], 2 * count);
        assert_eq!(scope["kernel_split_count"], count);
        assert_eq!(scope["kernel_split_missing"], missing(count));
        assert_eq!(scope["host_stack_clamped"], 1);
        assert_eq!(scope["host_stack_us"]["sample_count"], count);
        assert_eq!(scope["host_stack_us"]["max_us"], 0.0);
        assert_eq!(scope["user_round_trip_us"]["max_us"], 0.0);
        assert_eq!(scope["network_server_us"]["max_us"], 2.0);
    }
    let parsed: DetailedExperimentResults = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), json);
}

#[test]
fn split_diagnostics_in_html_and_legacy_results() {
    let report = |results: &DetailedExperimentResults| {
        let file = tempfile::NamedTempFile::new().unwrap();
        html::generate_html_report(results, file.path().to_str().unwrap()).unwrap();
        std::fs::read_to_string(file.path()).unwrap()
    };
    let results = calibrated_results();
    let html = report(&results);
    let sections: Vec<_> = html.split("<div class=\"group-section\">").collect();
    assert_eq!(sections.len(), 4);
    assert!(sections[0].contains("Reversed timestamps (RX before TX): 2"));
    assert!(sections[0].contains("Host stack clamped to zero: 1"));
    assert!(sections[1].contains("Reversed timestamps (RX before TX): 1"));
    assert!(!sections[1].contains("Host stack clamped to zero:"));
    assert!(sections[1].contains("User RTT is available only for split requests."));
    assert!(sections[2].contains("Clock: nic_calibrated"));
    assert!(sections[2].contains("host scheduling timestamp before DMA"));
    assert!(sections[2].contains("Host stack clamped to zero: 0"));
    assert!(!sections[2].contains("Reversed timestamps"));
    assert!(sections[3].contains("Reversed timestamps (RX before TX): 1"));
    assert!(sections[3].contains("Host stack clamped to zero: 1"));
    assert!(!sections[3].contains("User RTT has those of Host stack + Net+server"));

    let mut legacy = serde_json::to_value(results).unwrap();
    for path in [
        "/global",
        "/traffic_groups/0/stats",
        "/traffic_groups/1/stats",
        "/traffic_groups/2/stats",
    ] {
        let scope = &mut legacy.pointer_mut(path).unwrap()["latency_breakdown"];
        scope.as_object_mut().unwrap().remove("host_stack_clamped");
        if let Some(missing) = scope.get_mut("kernel_split_missing") {
            missing.as_object_mut().unwrap().remove("reversed");
        }
    }
    let old: DetailedExperimentResults = serde_json::from_value(legacy).unwrap();
    for scope in [&old.global.latency_breakdown, &old.traffic_groups[2].stats.latency_breakdown] {
        assert_eq!(scope.kernel_split_missing.unwrap().reversed, 0);
        assert_eq!(scope.host_stack_clamped, None);
        assert!(serde_json::to_value(scope).unwrap().get("host_stack_clamped").is_none());
    }
    let html = report(&old);
    assert!(!html.contains("Reversed timestamps"));
    assert!(!html.contains("Host stack clamped to zero:"));
}

#[test]
fn actual_load_loop_json_is_optional_and_round_trips() {
    let mut stats = TupleStatsCollector::default();
    let make_results = |stats: &TupleStatsCollector| {
        DetailedExperimentResults::from_tuple_stats(
            "test".into(),
            None,
            None,
            "target".into(),
            "protocol".into(),
            "tcp".into(),
            Duration::from_secs(1),
            stats,
            &[],
            false,
        )
    };
    let absent = serde_json::to_value(make_results(&stats)).unwrap();
    assert!(absent["experiment"].get("actual_load_loop_start_unix_us").is_none());
    assert!(absent["experiment"].get("actual_load_loop_end_unix_us").is_none());
    let old: DetailedExperimentResults = serde_json::from_value(absent).unwrap();
    assert_eq!(old.experiment.actual_load_loop_start_unix_us, None);

    stats.record_actual_load_loop(1_700_000_000_000_000, 1_700_000_001_000_000);
    let json = serde_json::to_value(make_results(&stats)).unwrap();
    assert_eq!(json["experiment"]["actual_load_loop_start_unix_us"], 1_700_000_000_000_000u64);
    assert_eq!(json["experiment"]["actual_load_loop_end_unix_us"], 1_700_000_001_000_000u64);
    let parsed: DetailedExperimentResults = serde_json::from_value(json).unwrap();
    assert_eq!(parsed.experiment.actual_load_loop_end_unix_us, Some(1_700_000_001_000_000));
    let mut invalid = TupleStatsCollector::default();
    invalid.record_actual_load_loop_samples(None, Some(1_700_000_001_000_000));
    let merged = TupleStatsCollector::merge(vec![stats, invalid]);
    let json = serde_json::to_value(make_results(&merged)).unwrap();
    assert!(json["experiment"].get("actual_load_loop_start_unix_us").is_none());
    assert!(json["experiment"].get("actual_load_loop_end_unix_us").is_none());
}

#[test]
fn actual_load_loop_json_preserves_other_fields_when_merged() {
    let make_results = |stats: &TupleStatsCollector| {
        DetailedExperimentResults::from_tuple_stats(
            "test".into(),
            None,
            None,
            "target".into(),
            "protocol".into(),
            "tcp".into(),
            Duration::from_secs(1),
            stats,
            &[],
            true,
        )
    };
    let mut first = TupleStatsCollector::default();
    first.record_latency(0, 0, Duration::from_micros(100));
    let old_json = serde_json::to_value(make_results(&first)).unwrap();
    assert!(old_json["experiment"].get("actual_load_loop_start_unix_us").is_none());
    assert!(old_json["experiment"].get("actual_load_loop_end_unix_us").is_none());
    assert_eq!(old_json["global"]["latency"]["percentile_sample_count"], 1);
    assert_eq!(old_json["global"]["error_latency"]["percentile_sample_count"], 0);
    assert_eq!(old_json["records"][0]["latency_sample_count"], 1);
    assert_eq!(old_json["records"][0]["percentile_sample_count"], 1);
    let old: DetailedExperimentResults = serde_json::from_value(old_json.clone()).unwrap();
    assert_eq!(old.experiment.actual_load_loop_start_unix_us, None);
    assert_eq!(old.experiment.actual_load_loop_end_unix_us, None);
    assert_eq!(serde_json::to_value(old).unwrap(), old_json);

    // Older output also lacks the newer per-summary and per-record counts.
    let mut legacy_json = old_json.clone();
    for key in ["latency", "error_latency"] {
        assert!(legacy_json["global"][key]
            .as_object_mut()
            .unwrap()
            .remove("percentile_sample_count")
            .is_some());
    }
    let record = legacy_json["records"][0].as_object_mut().unwrap();
    assert!(record.remove("latency_sample_count").is_some());
    assert!(record.remove("percentile_sample_count").is_some());
    let legacy: DetailedExperimentResults = serde_json::from_value(legacy_json.clone()).unwrap();
    assert_eq!(legacy.experiment.actual_load_loop_start_unix_us, None);
    assert_eq!(legacy.experiment.actual_load_loop_end_unix_us, None);
    assert_eq!(serde_json::to_value(legacy).unwrap(), legacy_json);

    first.record_actual_load_loop(1_700_000_000_200_000, 1_700_000_000_300_000);
    let mut second = TupleStatsCollector::default();
    second.record_actual_load_loop(1_700_000_000_000_000, 1_700_000_000_100_000);
    let merged = TupleStatsCollector::merge(vec![first, TupleStatsCollector::default(), second]);
    let results = make_results(&merged);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("results.json");
    results.write_json(path.to_str().unwrap()).unwrap();
    let json: serde_json::Value =
        serde_json::from_reader(std::fs::File::open(path).unwrap()).unwrap();
    assert_eq!(json, serde_json::to_value(results).unwrap());
    assert_eq!(json["experiment"]["actual_load_loop_start_unix_us"], 1_700_000_000_000_000u64);
    assert_eq!(json["experiment"]["actual_load_loop_end_unix_us"], 1_700_000_000_300_000u64);
    let parsed: DetailedExperimentResults = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(parsed.experiment.actual_load_loop_start_unix_us, Some(1_700_000_000_000_000));
    assert_eq!(parsed.experiment.actual_load_loop_end_unix_us, Some(1_700_000_000_300_000));
    assert_eq!(serde_json::to_value(parsed).unwrap(), json);

    let mut without_timing = json;
    let experiment = without_timing["experiment"].as_object_mut().unwrap();
    assert!(experiment.remove("actual_load_loop_start_unix_us").is_some());
    assert!(experiment.remove("actual_load_loop_end_unix_us").is_some());
    assert_eq!(without_timing, old_json, "all other JSON fields are unchanged");

    for (start, end) in [
        (None, Some(1)),
        (Some(1), None),
        (None, None),
        (Some(2), Some(1)),
        (Some(1), Some(1 << 53)),
        (Some(1 << 53), Some(1 << 53)),
    ] {
        let mut invalid = TupleStatsCollector::default();
        invalid.record_actual_load_loop_samples(start, end);
        let mut valid = TupleStatsCollector::default();
        valid.record_actual_load_loop(100, 200);
        let stats = TupleStatsCollector::merge(vec![valid, invalid]);
        let json = serde_json::to_value(make_results(&stats)).unwrap();
        assert!(
            json["experiment"].get("actual_load_loop_start_unix_us").is_none(),
            "{start:?} {end:?}"
        );
        assert!(
            json["experiment"].get("actual_load_loop_end_unix_us").is_none(),
            "{start:?} {end:?}"
        );
    }
}
