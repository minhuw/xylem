//! The real executable must keep its console summary, result file names and
//! result file contents for every output format.
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

mod common;

const DESCRIPTION: &str = "Output format characterization";

/// Run a one-second closed-loop echo profile that writes `format` output to
/// `file`. Returns the process output and the echo server address.
fn run_cli(format: &str, file: &Path) -> (Output, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap();
    let server = serve_echo_connections(listener, 1, Duration::ZERO);
    let profile_dir = tempfile::tempdir().unwrap();
    let profile = profile_dir.path().join("profile.toml");
    let config = serde_json::json!({
        "experiment": {
            "name": "output-formats", "description": DESCRIPTION, "duration": "1s", "seed": 7
        },
        "traffic_groups": [{
            "name": "echo", "threads": [common::cpu()], "connections_per_thread": 1,
            "max_pending_per_connection": 1, "target": target, "protocol": "xylem-echo",
            "traffic_policy": { "type": "closed-loop" }
        }],
        "output": { "format": format, "file": file }
    });
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    // Logging is off so stdout holds only the summary and the written-file lines.
    let output = common::cli_output(
        Command::new(env!("CARGO_BIN_EXE_xylem"))
            .arg("-P")
            .arg(&profile)
            .env("RUST_LOG", "off"),
    );
    if common::join_server(server, target, 1).is_err() {
        panic!("echo server failed; CLI stderr: {}", String::from_utf8_lossy(&output.stderr));
    }
    (output, target.to_string())
}

fn assert_success(output: &Output) {
    assert_eq!(
        output.status.code(),
        Some(0),
        "CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stderr), "");
}

/// Names of the files in `dir`, sorted.
fn file_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// Summary lines that end in a measured value, by their label.
const MEASURED_LABELS: [&str; 47] = [
    "Measured: ",
    "Total Requests:  ",
    "Throughput:      ",
    "Bandwidth:       ",
    "  Mean:          ",
    "  Min:           ",
    "  Max:           ",
    "  p50:           ",
    "  p95:           ",
    "  p99:           ",
    "  p999:          ",
    "  Std Dev:       ",
    "  95% CI:        ",
    "  Samples:       ",
    "  Percentile samples: ",
    "  Requests:      ",
    "  Throughput:    ",
    "  Bandwidth:     ",
    "    Mean:        ",
    "    Min:         ",
    "    Max:         ",
    "    p50:         ",
    "    p95:         ",
    "    p99:         ",
    "    p999:        ",
    "    Std Dev:     ",
    "    95% CI:      ",
    "    Samples:     ",
    "    Percentile samples: ",
    "  Sent:          ",
    "  Completed:     ",
    "  Errors:        ",
    "  Timed out:     ",
    "  Late resp.:    ",
    "  Failed:        ",
    "  Late sends:    ",
    "  Unsent:        ",
    "    Sent:        ",
    "    Completed:   ",
    "    Errors:      ",
    "    Timed out:   ",
    "    Late resp.:  ",
    "    Failed:      ",
    "    Late sends:  ",
    "    Unsent:      ",
    "  Split reqs:    ",
    "    Split reqs:  ",
];

/// Summary lines with `<bytes> bytes (<mbps> Mbps)`, by their label.
const MEASURED_BYTE_LINES: [&str; 4] = [
    "TX:              ",
    "RX:              ",
    "  TX:            ",
    "  RX:            ",
];

/// Summary rows of measured values in columns, by their label.
const MEASURED_ROWS: [&str; 2] = ["  Service:       ", "    Service:     "];

/// Mask an integer as `#` and a number with two decimals as `#.##`, keeping a
/// leading `±`. Any other text is returned unchanged so the comparison shows it.
fn mask_number(value: &str) -> String {
    if let Some(magnitude) = value.strip_prefix('±') {
        return format!("±{}", mask_number(magnitude));
    }
    if let Some(seconds) = value.strip_suffix('s') {
        return format!("{}s", mask_number(seconds));
    }
    let is_digits = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    match value.split_once('.') {
        None if is_digits(value) => "#".into(),
        Some((whole, fraction))
            if is_digits(whole) && is_digits(fraction) && fraction.len() == 2 =>
        {
            "#.##".into()
        }
        _ => value.into(),
    }
}

/// Mask the measured values in console output. Returns the masked text and
/// the measured values in output order.
fn mask_summary(stdout: &str) -> (String, Vec<String>) {
    let mut values = Vec::new();
    let mut lines = Vec::new();
    for line in stdout.split('\n') {
        if let Some(label) = MEASURED_ROWS.iter().find(|label| line.starts_with(**label)) {
            let row: Vec<String> = line[label.len()..]
                .split_whitespace()
                .map(|value| {
                    values.push(value.to_string());
                    format!("{:<10}", mask_number(value))
                })
                .collect();
            lines.push(format!("{label}{}", row.concat().trim_end()));
            continue;
        }
        if let Some(label) = MEASURED_BYTE_LINES.iter().find(|label| line.starts_with(**label)) {
            let rest = &line[label.len()..];
            if let Some((bytes, tail)) = rest.split_once(" bytes (") {
                if let Some(mbps) = tail.strip_suffix(" Mbps)") {
                    values.push(bytes.to_string());
                    values.push(mbps.to_string());
                    lines.push(format!(
                        "{label}{} bytes ({} Mbps)",
                        mask_number(bytes),
                        mask_number(mbps)
                    ));
                    continue;
                }
            }
        }
        let Some(label) = MEASURED_LABELS.iter().find(|label| line.starts_with(**label)) else {
            lines.push(line.to_string());
            continue;
        };
        let rest = &line[label.len()..];
        let (value, unit) = match rest.split_once(' ') {
            Some((value, unit)) => (value, format!(" {unit}")),
            None => (rest, String::new()),
        };
        values.push(value.to_string());
        lines.push(format!("{label}{}{unit}", mask_number(value)));
    }
    (lines.join("\n"), values)
}

/// The note the console prints with every latency breakdown
const BREAKDOWN_NOTE: &str =
    "Each part's percentiles are of that part alone; they do not add up to the total's. \
     User RTT has those of Host stack + Net+server per request.";

/// The console summary of the echo profile with measured values masked.
fn masked_summary(target: &str) -> String {
    format!(
        "
{double}
Xylem Detailed Experiment Results
{double}

Experiment: output-formats
Description: Output format characterization
Duration: 1.00s
Measured: #.##s
Seed: 7

Transport: tcp
Traffic Groups: 1

{single}
GLOBAL STATISTICS
{single}
Total Requests:  #
Throughput:      #.## req/s
Bandwidth:       #.## Mbps
TX:              # bytes (#.## Mbps)
RX:              # bytes (#.## Mbps)

Latency (μs):
  Mean:          #.##
  Min:           #.##
  Max:           #.##
  p50:           #.##
  p95:           #.##
  p99:           #.##
  p999:          #.##
  Std Dev:       #.##
  95% CI:        ±#.##
  Samples:       #
  Percentile samples: #

Requests:
  Sent:          #
  Completed:     #
  Errors:        #
  Timed out:     #
  Late resp.:    #
  Failed:        #
  Late sends:    # (client late sends: 0, PDU wait upper estimate: 0)
  Unsent:        #

Send lag (μs, late above 100):
  Mean:          n/a
  p99:           n/a
  Max:           n/a

Latency breakdown (μs):
  Clock:         user_space
  Split reqs:    #
                 Mean      p50       p99       p99.9     Max
  Service:       #.##      #.##      #.##      #.##      #.##
  Host stack:    n/a (no kernel split)
  Net+server:    n/a (no kernel split)
  User RTT:      n/a (no kernel split)
  {note}

{single}
TRAFFIC GROUP 0: echo
{single}
Target:          {target} (xylem-echo)
Policy:          closed-loop
Threads:         [{cpu}]
Connections:     1

Statistics:
  Requests:      #
  Throughput:    #.## req/s
  Bandwidth:     #.## Mbps
  TX:            # bytes (#.## Mbps)
  RX:            # bytes (#.## Mbps)

  Latency (μs):
    Mean:        #.##
    Min:         #.##
    Max:         #.##
    p50:         #.##
    p95:         #.##
    p99:         #.##
    p999:        #.##
    Std Dev:     #.##
    95% CI:      ±#.##
    Samples:     #
    Percentile samples: #

  Requests:
    Sent:        #
    Completed:   #
    Errors:      #
    Timed out:   #
    Late resp.:  #
    Failed:      #
    Late sends:  # (client late sends: 0, PDU wait upper estimate: 0)
    Unsent:      #

  Send lag (μs, late above 100):
    Mean:        n/a
    p99:         n/a
    Max:         n/a

  Latency breakdown (μs):
    Clock:       user_space
    Split reqs:  #
                 Mean      p50       p99       p99.9     Max
    Service:     #.##      #.##      #.##      #.##      #.##
    Host stack:  n/a (no kernel split)
    Net+server:  n/a (no kernel split)
    User RTT:    n/a (no kernel split)
    {note}

{single}
VERDICT: PASS
{single}
Validity:        none applied
Thresholds:      none configured

{double}
",
        double = "=".repeat(70),
        single = "-".repeat(70),
        note = BREAKDOWN_NOTE,
        cpu = common::cpu(),
    )
}

/// The number that a section of pretty-printed JSON writes for `key`, as
/// written. The key must appear once in the section.
fn raw_number<'a>(section: &'a str, key: &str) -> &'a str {
    let label = format!("\"{key}\": ");
    let numbers: Vec<&str> = section
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix(label.as_str()))
        .map(|value| value.trim_end_matches(','))
        .collect();
    assert_eq!(numbers.len(), 1, "{key}");
    numbers[0]
}

/// Split JSON results text into the global section and the group section.
fn json_sections(json_text: &str) -> (&str, &str) {
    json_text.split_once("\"traffic_groups\"").unwrap()
}

/// The summary values the console prints for the JSON results, in output
/// order. Numbers are read from the text with Rust's exact parser, because
/// serde_json's default parser may differ in the last bit.
fn summary_values(json_text: &str) -> Vec<String> {
    let (global, group) = json_sections(json_text);
    let measured: f64 = raw_number(global, "measured_duration_secs").parse().unwrap();
    let mut values = vec![format!("{measured:.2}s")];
    for section in [global, group] {
        // Latency keys, then error latency keys, before the request counts;
        // send lag keys after them, then the latency breakdown. Without
        // errors, the console prints no error latency.
        let (section, accounting) = section.split_once("\"requests\"").unwrap();
        let (section, _) = section.split_once("\"error_latency\"").unwrap();
        let (accounting, breakdown) = accounting.split_once("\"latency_breakdown\"").unwrap();
        let requests: u64 = raw_number(section, "total_requests").parse().unwrap();
        values.push(requests.to_string());
        for key in ["throughput_rps", "throughput_mbps"] {
            let value: f64 = raw_number(section, key).parse().unwrap();
            values.push(format!("{value:.2}"));
        }
        for (bytes_key, mbps_key) in [("tx_bytes", "tx_mbps"), ("rx_bytes", "rx_mbps")] {
            values.push(raw_number(section, bytes_key).to_string());
            let mbps: f64 = raw_number(section, mbps_key).parse().unwrap();
            values.push(format!("{mbps:.2}"));
        }
        for key in [
            "mean_us",
            "min_us",
            "max_us",
            "p50_us",
            "p95_us",
            "p99_us",
            "p999_us",
            "std_dev_us",
        ] {
            let value: f64 = raw_number(section, key).parse().unwrap();
            values.push(format!("{value:.2}"));
        }
        let ci: f64 = raw_number(section, "confidence_interval_us").parse().unwrap();
        values.push(format!("±{ci:.2}"));
        values.push(raw_number(section, "sample_count").to_string());
        values.push(raw_number(section, "percentile_sample_count").to_string());
        for key in [
            "sent",
            "completed",
            "errors",
            "timed_out",
            "late_responses",
            "failed",
            "late_sends",
            "unsent",
        ] {
            values.push(raw_number(accounting, key).to_string());
        }
        // A closed-loop run has no send lags
        for key in ["mean_us", "p99_us", "max_us"] {
            assert_eq!(raw_number(accounting, key), "null");
            values.push("n/a".to_string());
        }
        values.push(raw_number(breakdown, "kernel_split_count").to_string());
        for key in ["mean_us", "p50_us", "p99_us", "p999_us", "max_us"] {
            let value: f64 = raw_number(breakdown, key).parse().unwrap();
            values.push(format!("{value:.2}"));
        }
    }
    values
}

/// JSON fields whose values are measured.
const MEASURED_KEYS: [&str; 39] = [
    "measured_duration_secs",
    "actual_load_loop_start_unix_us",
    "actual_load_loop_end_unix_us",
    "measurement_epoch_unix_us",
    "percentile_sample_count",
    "total_requests",
    "min_us",
    "max_us",
    "sample_count",
    "throughput_rps",
    "throughput_mbps",
    "tx_bytes",
    "rx_bytes",
    "tx_mbps",
    "rx_mbps",
    "mean_us",
    "p50_us",
    "p95_us",
    "p99_us",
    "p999_us",
    "p9999_us",
    "p99999_us",
    "std_dev_us",
    "confidence_interval_us",
    "sent",
    "completed",
    "timed_out",
    "failed",
    "late_sends",
    "unsent",
    "max_pending_depth",
    "window_run_ns",
    "window_wait_ns",
    "window_bytes_sent",
    "window_bytes_received",
    "window_requests_completed",
    "bytes_sent",
    "bytes_received",
    "requests_sent",
];

/// Mask the numbers of measured fields in pretty-printed JSON as `#`.
fn mask_json(text: &str) -> String {
    let (before, bins) = text.split_once("\"latency_histogram\": [").unwrap();
    let (_, after) = bins.split_once("\n        ],").unwrap();
    let text = format!("{before}\"latency_histogram\": #,{after}");
    let mut lines = Vec::new();
    for line in text.split('\n') {
        let field = line.trim_start();
        let indent = &line[..line.len() - field.len()];
        let mut masked = line.to_string();
        for key in MEASURED_KEYS {
            let label = format!("\"{key}\": ");
            let Some(value) = field.strip_prefix(&label) else {
                continue;
            };
            let (number, comma) = match value.strip_suffix(',') {
                Some(number) => (number, ","),
                None => (value, ""),
            };
            if number.parse::<f64>().is_ok() {
                masked = format!("{indent}{label}#{comma}");
            }
        }
        lines.push(masked);
    }
    lines.join("\n")
}

/// The JSON results file of the echo profile with measured values masked.
const MASKED_JSON: &str = r#"{
  "experiment": {
    "name": "output-formats",
    "description": "Output format characterization",
    "duration_secs": 1.0,
    "warmup_secs": 0.0,
    "measured_duration_secs": #,
    "seed": 7,
    "busy_poll_us": null
  },
  "target": {
    "address": "TARGET",
    "protocol": "xylem-echo",
    "transport": "tcp"
  },
  "verdict": "pass",
  "thresholds": [],
  "validity": [],
  "global": {
    "total_requests": #,
    "throughput_rps": #,
    "throughput_mbps": #,
    "tx_bytes": #,
    "rx_bytes": #,
    "tx_mbps": #,
    "rx_mbps": #,
    "latency": {
      "min_us": #,
      "max_us": #,
      "mean_us": #,
      "p50_us": #,
      "p95_us": #,
      "p99_us": #,
      "p999_us": #,
      "p9999_us": #,
      "p99999_us": #,
      "std_dev_us": #,
      "confidence_interval_us": #,
      "sample_count": #,
      "percentile_sample_count": #
    },
    "error_latency": {
      "min_us": null,
      "max_us": null,
      "mean_us": #,
      "p50_us": #,
      "p95_us": #,
      "p99_us": #,
      "p999_us": #,
      "p9999_us": #,
      "p99999_us": #,
      "std_dev_us": null,
      "confidence_interval_us": null,
      "sample_count": #,
      "percentile_sample_count": #
    },
    "requests": {
      "sent": #,
      "completed": #,
      "misses": 0,
      "errors": 0,
      "errors_by_kind": {},
      "timed_out": #,
      "late_responses": 0,
      "failed": #,
      "late_sends": #,
      "unblocked_late_sends": 0,
      "pdu_wait_upper_estimate": 0,
      "one_way_sent": 0,
      "one_way_blocked_late": 0,
      "unsent": #,
      "write_blocked_unsent": 0,
      "unsent_capped": false
    },
    "send_lag": {
      "sample_count": #,
      "mean_us": null,
      "p99_us": null,
      "max_us": null,
      "late_threshold_us": 100.0
    },
    "latency_breakdown": {
      "clock": "user_space",
      "kernel_split_count": 0,
      "service_us": {
        "sample_count": #,
        "mean_us": #,
        "p50_us": #,
        "p99_us": #,
        "p999_us": #,
        "max_us": #
      },
      "host_stack_us": null,
      "network_server_us": null,
      "user_round_trip_us": null
    },
    "operations": []
  },
  "traffic_groups": [
    {
      "id": 0,
      "name": "echo",
      "target": "TARGET",
      "protocol": "xylem-echo",
      "threads": [
        CPU
      ],
      "connections": 1,
      "policy": "closed-loop",
      "dispatch": "connection",
      "stats": {
        "total_requests": #,
        "throughput_rps": #,
        "throughput_mbps": #,
        "tx_bytes": #,
        "rx_bytes": #,
        "tx_mbps": #,
        "rx_mbps": #,
        "latency": {
          "min_us": #,
          "max_us": #,
          "mean_us": #,
          "p50_us": #,
          "p95_us": #,
          "p99_us": #,
          "p999_us": #,
          "p9999_us": #,
          "p99999_us": #,
          "std_dev_us": #,
          "confidence_interval_us": #,
          "sample_count": #,
          "percentile_sample_count": #
        },
        "latency_histogram": #,
        "error_latency": {
          "min_us": null,
          "max_us": null,
          "mean_us": #,
          "p50_us": #,
          "p95_us": #,
          "p99_us": #,
          "p999_us": #,
          "p9999_us": #,
          "p99999_us": #,
          "std_dev_us": null,
          "confidence_interval_us": null,
          "sample_count": #,
          "percentile_sample_count": #
        },
        "requests": {
          "sent": #,
          "completed": #,
          "misses": 0,
          "errors": 0,
          "errors_by_kind": {},
          "timed_out": #,
          "late_responses": 0,
          "failed": #,
          "late_sends": #,
          "unblocked_late_sends": 0,
          "pdu_wait_upper_estimate": 0,
          "one_way_sent": 0,
          "one_way_blocked_late": 0,
          "unsent": #,
          "write_blocked_unsent": 0,
          "unsent_capped": false
        },
        "send_lag": {
          "sample_count": #,
          "mean_us": null,
          "p99_us": null,
          "max_us": null,
          "late_threshold_us": 100.0
        },
        "latency_breakdown": {
          "clock": "user_space",
          "kernel_split_count": 0,
          "service_us": {
            "sample_count": #,
            "mean_us": #,
            "p50_us": #,
            "p99_us": #,
            "p999_us": #,
            "max_us": #
          },
          "host_stack_us": null,
          "network_server_us": null,
          "user_round_trip_us": null
        }
      },
      "operations": [],
      "connection_addrs": [
        {
          "thread_id": CPU,
          "connection_id": 0,
          "local_addr": "LOCAL_ADDR",
          "window_bytes_sent": #,
          "window_bytes_received": #,
          "window_requests_completed": #,
          "bytes_sent": #,
          "bytes_received": #,
          "requests_sent": #
        }
      ]
    }
  ],
  "worker_threads": [
    {
      "thread_id": CPU,
      "memory_policy": MEMORY_POLICY,
      "memory_nodes": MEMORY_NODES,
      "completed": #,
      "cap_blocked_sends": 0,
      "write_blocked_sends": 0,
      "max_pending_depth": #,
      "window_run_ns": #,
      "window_wait_ns": #
    }
  ]
}"#;

fn sorted_keys(value: &serde_json::Value) -> Vec<&str> {
    let mut keys: Vec<&str> = value.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort();
    keys
}

/// Check the JSON results file and return its text.
fn unix_time_us() -> Option<u64> {
    SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_micros().try_into().ok()
}

fn assert_measurement_epoch(experiment: &serde_json::Value, start: u64) {
    let epoch = experiment["measurement_epoch_unix_us"]
        .as_u64()
        .expect("measurement epoch must be Unix microseconds");
    assert!(
        epoch > 0 && epoch <= start,
        "measurement epoch: {epoch}, load-loop start: {start}"
    );
}

fn assert_json_results(
    path: &Path,
    target: &str,
    before: Option<u64>,
    after: Option<u64>,
) -> String {
    let text = std::fs::read_to_string(path).unwrap();
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
    let experiment = &json["experiment"];
    let start = experiment.get("actual_load_loop_start_unix_us");
    let end = experiment.get("actual_load_loop_end_unix_us");
    // The connection's local address: the echo server's IP and some port
    let local_addr = json["traffic_groups"][0]["connection_addrs"][0]["local_addr"]
        .as_str()
        .expect("the connection's local address");
    let local: std::net::SocketAddr = local_addr.parse().unwrap();
    let target_addr: std::net::SocketAddr = target.parse().unwrap();
    assert!(local.ip() == target_addr.ip() && local.port() != 0, "{local}");
    // The thread, pinned to its CPU, is bound to that CPU's node on a host
    // with several, and unbound on one node
    let threads = &json["worker_threads"];
    let policy = &threads[0]["memory_policy"];
    let nodes = threads[0]["memory_nodes"].as_array().unwrap();
    assert!(
        (policy == "none" && nodes.is_empty()) || (policy == "bind" && nodes.len() == 1),
        "{threads}"
    );
    assert_eq!(
        (threads.as_array().unwrap().len(), &threads[0]["thread_id"]),
        (1, &common::cpu().into())
    );
    // The only thread completed every request of the window
    assert_eq!(threads[0]["completed"], json["global"]["total_requests"]);
    let nodes = serde_json::to_string_pretty(nodes).unwrap().replace('\n', "\n      ");
    let mut expected = MASKED_JSON
        .replace("TARGET", target)
        .replace("CPU", &common::cpu().to_string())
        .replace("LOCAL_ADDR", local_addr)
        .replace("MEMORY_POLICY", &policy.to_string())
        .replace("MEMORY_NODES", &nodes);
    // The thread's schedstat window is read on Linux only
    if cfg!(not(target_os = "linux")) {
        expected = expected.replace(
            "      \"max_pending_depth\": #,\n      \"window_run_ns\": #,\n      \"window_wait_ns\": #\n",
            "      \"max_pending_depth\": #\n",
        );
    }
    match (start, end) {
        (Some(start), Some(end)) => {
            let start = start.as_u64().expect("load-loop start must be Unix microseconds");
            let end = end.as_u64().expect("load-loop end must be Unix microseconds");
            assert_measurement_epoch(experiment, start);
            assert!(
                start > 0 && start <= end && end < (1_u64 << 53),
                "load-loop interval: {start}..{end}"
            );
            if let (Some(before), Some(after)) = (before, after) {
                assert!(
                    before <= start && end <= after,
                    "run: {before}..{after}, load loop: {start}..{end}"
                );
            }
            expected = expected.replace(
                "    \"measured_duration_secs\": #,\n",
                "    \"measured_duration_secs\": #,\n    \"actual_load_loop_start_unix_us\": #,\n    \"actual_load_loop_end_unix_us\": #,\n    \"measurement_epoch_unix_us\": #,\n",
            );
        }
        (None, None) => {} // Wall-clock samples may be unavailable.
        _ => panic!("load-loop timestamps must be present or absent together"),
    }
    assert_eq!(mask_json(&text), expected);
    assert_eq!(
        sorted_keys(&json),
        [
            "experiment",
            "global",
            "target",
            "thresholds",
            "traffic_groups",
            "validity",
            "verdict",
            "worker_threads"
        ]
    );
    let groups = json["traffic_groups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        sorted_keys(&groups[0]),
        [
            "connection_addrs",
            "connections",
            "dispatch",
            "id",
            "name",
            "operations",
            "policy",
            "protocol",
            "stats",
            "target",
            "threads"
        ]
    );
    // The connection's window holds the group's measured bytes, all of
    // which went out and came back in it, and its totals hold its window
    let connection = &groups[0]["connection_addrs"][0];
    let count = |value: &serde_json::Value, key: &str| value[key].as_u64().unwrap();
    let stats = &groups[0]["stats"];
    // The sole echo connection accounts for every reply in the measured window.
    assert_eq!(count(connection, "window_requests_completed"), count(stats, "total_requests"));
    let bins = stats["latency_histogram"].as_array().unwrap();
    let total: u64 = bins.iter().map(|bin| bin[1].as_u64().unwrap()).sum();
    assert_eq!(total, count(&stats["latency"], "sample_count"));
    for (window, measured) in
        [("window_bytes_sent", "tx_bytes"), ("window_bytes_received", "rx_bytes")]
    {
        let total = &window["window_".len()..];
        assert!(count(&groups[0]["stats"], measured) > 0, "{measured}");
        assert!(
            count(connection, window) >= count(&groups[0]["stats"], measured),
            "{connection}"
        );
        assert!(count(connection, total) >= count(connection, window), "{connection}");
    }
    assert_eq!(count(connection, "requests_sent") * 16, count(connection, "bytes_sent"));
    assert!(
        count(connection, "requests_sent") >= count(&groups[0]["stats"]["requests"], "sent"),
        "{connection}"
    );
    for latency in [&json["global"]["latency"], &groups[0]["stats"]["latency"]] {
        // The default HDR histogram records every latency, so min and max
        // bracket the percentiles and the sample count is the request count.
        let value = |key: &str| latency[key].as_f64().unwrap();
        assert!(0.0 < value("min_us") && value("min_us") <= value("p50_us"));
        assert!(value("p999_us") <= value("max_us") * 1.001);
        assert!(value("std_dev_us") >= 0.0 && value("confidence_interval_us") >= 0.0);
        assert!(latency.get("clamped_samples").is_none());
    }
    // Rates cover the measured window, which ends with the 1 s run and
    // starts at the first request, after connection setup.
    let measured = json["experiment"]["measured_duration_secs"].as_f64().unwrap();
    assert!(0.9 < measured && measured <= 1.0, "{measured}");
    let rps = json["global"]["throughput_rps"].as_f64().unwrap();
    let requests = json["global"]["total_requests"].as_f64().unwrap();
    assert!((rps * measured - requests).abs() <= 1e-6 * requests, "{rps} * {measured}");
    for stats in [&json["global"], &groups[0]["stats"]] {
        // Every successfully completed request has a latency, including one
        // completed during the drain, which throughput does not count. Every
        // sent request is accounted for; a closed loop has no schedule to lag.
        // An echo is never an error reply.
        let count = |key: &str| stats["requests"][key].as_u64().unwrap();
        let successful = count("completed") - count("errors");
        assert_eq!(stats["latency"]["sample_count"].as_u64().unwrap(), successful);
        // The default HDR estimator retains every recorded latency.
        assert_eq!(stats["latency"]["percentile_sample_count"].as_u64().unwrap(), successful);
        assert_eq!(count("errors"), 0);
        assert_eq!(stats["requests"]["errors_by_kind"], serde_json::json!({}));
        assert_eq!(stats["error_latency"]["sample_count"], 0);
        assert_eq!(stats["error_latency"]["percentile_sample_count"].as_u64().unwrap(), 0);
        assert!(stats["error_latency"].get("clamped_samples").is_none());
        let in_window = stats["total_requests"].as_u64().unwrap();
        assert!(in_window <= count("completed") && count("completed") <= in_window + 1);
        assert_eq!(count("sent"), count("completed") + count("timed_out") + count("failed"));
        assert_eq!((count("timed_out"), count("failed")), (0, 0));
        assert_eq!((count("late_sends"), count("unsent")), (0, 0));
        assert_eq!(stats["send_lag"]["sample_count"], 0);
        // Without kernel timestamps the breakdown has only the service part,
        // which is the latency itself when nothing lags
        let breakdown = &stats["latency_breakdown"];
        assert_eq!(breakdown["clock"], "user_space");
        assert_eq!(breakdown["kernel_split_count"], 0);
        assert!(breakdown["host_stack_us"].is_null() && breakdown["network_server_us"].is_null());
        assert!(breakdown["user_round_trip_us"].is_null());
        let service = &breakdown["service_us"];
        assert_eq!(service["sample_count"], stats["latency"]["sample_count"]);
        for key in ["mean_us", "max_us"] {
            let (part, total) = (service[key].as_f64().unwrap(), stats["latency"][key].as_f64());
            assert!((part - total.unwrap()).abs() < 0.002, "{key}: {part} vs {total:?}");
        }
    }
    assert_eq!(json["global"]["requests"], groups[0]["stats"]["requests"]);
    text
}

/// Check the echo profile's HTML and return its text and measured duration in seconds.
fn assert_html_report(path: &Path, target: &str) -> (String, f64) {
    let html = std::fs::read_to_string(path).unwrap();
    assert!(html.starts_with("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n"));
    assert!(html.ends_with("    </script>\n</body>\n</html>"));
    let target_line = format!("            <p><strong>Target:</strong> {target} (xylem-echo)</p>");
    let threads_cell = format!("                    <td>[{}]</td>", common::cpu());
    for line in [
        "    <title>Xylem Report: output-formats</title>",
        "        <h1>Xylem Experiment Report: output-formats</h1>",
        "            <p><strong>Reported duration:</strong> 1s</p>",
        target_line.as_str(),
        "            <p><strong>Transport:</strong> tcp</p>",
        "            <p><strong>Seed:</strong> 7</p>",
        "            <p><strong>Description:</strong> Output format characterization</p>",
        "                <h3 style=\"margin:0\">Traffic Group 0: echo</h3>",
        "                    <td>xylem-echo</td>",
        "                    <td>closed-loop</td>",
        threads_cell.as_str(),
        "                <canvas id=\"groupLatencyChart0\"></canvas>",
        "                labels: [\"echo\"],",
        "<div class=\"verdict verdict-pass\">PASS</div>",
        "<p>No validity checks applied.</p>",
        "<p>No thresholds configured.</p>",
    ] {
        assert_eq!(html.lines().filter(|actual| *actual == line).count(), 1, "{line}");
    }
    let prefix = "<p><strong>Measured duration:</strong> ";
    let measured: Vec<_> =
        html.lines().filter_map(|line| line.trim_start().strip_prefix(prefix)).collect();
    assert_eq!(measured.len(), 1, "Measured duration");
    let measured: f64 = measured[0].strip_suffix("s</p>").unwrap().parse().unwrap();
    assert!(0.0 < measured && measured <= 1.0, "{measured}");
    (html, measured)
}

/// The output file paths of each case: no extension, one extension, and a
/// stem that contains a dot.
const FILES: [&str; 3] = ["results", "results.txt", "results.v1.txt"];

#[test]
fn human_format_prints_the_summary_and_writes_no_file() {
    let dir = tempfile::tempdir().unwrap();
    // Human output never opens the file, so a missing directory is not an error.
    let missing = Path::new("missing").join("results.json");
    for file in FILES.iter().map(Path::new).chain([missing.as_path()]) {
        let (output, target) = run_cli("human", &dir.path().join(file));
        assert_success(&output);
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(mask_summary(&stdout).0, masked_summary(&target));
        assert_eq!(file_names(dir.path()), Vec::<String>::new());
    }
}

#[test]
fn json_format_replaces_the_extension_with_json() {
    let expected = ["results.json", "results.json", "results.v1.json"];
    for (file, expected) in FILES.into_iter().zip(expected) {
        let dir = tempfile::tempdir().unwrap();
        let before = unix_time_us();
        let (output, target) = run_cli("json", &dir.path().join(file));
        let after = unix_time_us();
        assert_success(&output);
        assert_eq!(file_names(dir.path()), [expected]);
        let json_path = dir.path().join(expected);
        let json_text = assert_json_results(&json_path, &target, before, after);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (masked, values) = mask_summary(&stdout);
        assert_eq!(
            masked,
            format!(
                "{}Detailed results written to: {}\n",
                masked_summary(&target),
                json_path.display()
            )
        );
        assert_eq!(values, summary_values(&json_text));
    }
}

#[test]
fn html_format_replaces_the_extension_with_html() {
    let expected = ["results.html", "results.html", "results.v1.html"];
    for (file, expected) in FILES.into_iter().zip(expected) {
        let dir = tempfile::tempdir().unwrap();
        let (output, target) = run_cli("html", &dir.path().join(file));
        assert_success(&output);
        assert_eq!(file_names(dir.path()), [expected]);
        let html_path = dir.path().join(expected);
        assert_html_report(&html_path, &target);
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(
            mask_summary(&stdout).0,
            format!("{}HTML report written to: {}\n", masked_summary(&target), html_path.display())
        );
    }
}

#[test]
fn both_format_strips_one_extension_then_replaces_the_next() {
    // `both` removes the extension and then sets one, so a dotted stem loses
    // its last part: results.v1.txt -> results.v1 -> results.json.
    let expected = [
        ["results.html", "results.json"],
        ["results.html", "results.json"],
        ["results.html", "results.json"],
    ];
    for (file, expected) in FILES.into_iter().zip(expected) {
        let dir = tempfile::tempdir().unwrap();
        let before = unix_time_us();
        let (output, target) = run_cli("both", &dir.path().join(file));
        let after = unix_time_us();
        assert_success(&output);
        assert_eq!(file_names(dir.path()), expected);
        let json_path = dir.path().join("results.json");
        let html_path = dir.path().join("results.html");
        let json_text = assert_json_results(&json_path, &target, before, after);
        let (html, html_measured) = assert_html_report(&html_path, &target);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (masked, values) = mask_summary(&stdout);
        assert_eq!(
            masked,
            format!(
                "{}Detailed results written to: {}\nHTML report written to: {}\n",
                masked_summary(&target),
                json_path.display(),
                html_path.display()
            )
        );
        assert_eq!(values, summary_values(&json_text));

        // Parse both durations with Rust's exact parser, as in summary_values.
        let (global, group) = json_sections(&json_text);
        let json_measured: f64 = raw_number(global, "measured_duration_secs").parse().unwrap();
        assert_eq!(html_measured, json_measured);

        // The chart data and JSON file both use serde_json, so their numbers match as text.
        // The error latency and send lag have percentiles too; read the
        // latencies before them
        let latencies =
            |section| -> &str { str::split_once(section, "\"error_latency\"").unwrap().0 };
        let (global, group) = (latencies(global), latencies(group));
        let global_latencies: Vec<&str> = ["p50_us", "p95_us", "p99_us", "p999_us", "p9999_us"]
            .iter()
            .map(|key| raw_number(global, key))
            .collect();
        let group_latencies: Vec<&str> = ["p50_us", "p95_us", "p99_us", "p999_us"]
            .iter()
            .map(|key| raw_number(group, key))
            .collect();
        for (label, value) in [
            ("Total Requests", raw_number(global, "total_requests")),
            ("Latency Samples", raw_number(global, "sample_count")),
            ("Latency Percentile Samples", raw_number(global, "percentile_sample_count")),
        ] {
            let card = format!(
                "<div class=\"stat-label\">{label}</div>\n                <div class=\"stat-value\">{value}</div>"
            );
            assert_eq!(html.matches(&card).count(), 1, "{card}");
        }
        for line in [
            format!("                    data: [{}],", global_latencies.join(",")),
            format!("                    data: [{}],", raw_number(group, "throughput_rps")),
            format!("                    data: [{}],", group_latencies.join(",")),
        ] {
            assert_eq!(html.lines().filter(|actual| *actual == line).count(), 1, "{line}");
        }
    }
}

#[test]
fn file_formats_fail_after_the_summary_when_the_directory_is_missing() {
    for format in ["json", "html", "both"] {
        let dir = tempfile::tempdir().unwrap();
        let (output, target) = run_cli(format, &dir.path().join("missing").join("results"));
        assert_eq!(output.status.code(), Some(1), "{format}");
        assert_eq!(
            String::from_utf8(output.stderr).unwrap(),
            "Error: No such file or directory (os error 2)\n",
            "{format}"
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(mask_summary(&stdout).0, masked_summary(&target), "{format}");
        assert_eq!(file_names(dir.path()), Vec::<String>::new(), "{format}");
    }
}

fn echo_socket(mut socket: std::net::TcpStream, first_delay: Duration) {
    let mut buf = [0; 4096];
    let mut delayed = first_delay.is_zero();
    loop {
        let n = match socket.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => break,
            Err(error) => panic!("read: {error}"),
        };
        if !delayed {
            std::thread::sleep(first_delay);
            delayed = true;
        }
        if socket.write_all(&buf[..n]).is_err() {
            break;
        }
    }
}

/// Echo every byte of `connections` accepted connections back: the xylem-echo
/// protocol accepts its own 16-byte request as the response. Sleeps
/// `first_delay` before answering each connection's first read. Join it with
/// [`common::join_server`].
fn serve_echo_connections(
    listener: TcpListener,
    connections: usize,
    first_delay: Duration,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut handles = Vec::with_capacity(connections);
        for _ in 0..connections {
            let (socket, _) = listener.accept().unwrap();
            handles.push(std::thread::spawn(move || echo_socket(socket, first_delay)));
        }
        for handle in handles {
            handle.join().unwrap();
        }
    })
}

#[test]
fn a_warmup_ramp_runs_in_both_dispatch_modes_and_is_recorded() {
    for dispatch in ["connection", "group"] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = listener.local_addr().unwrap();
        let server = serve_echo_connections(listener, 2, Duration::ZERO);
        let dir = tempfile::tempdir().unwrap();
        let profile = dir.path().join("profile.toml");
        let config = serde_json::json!({
            "experiment": {
                "name": "warmup-ramp", "duration": "500ms", "warmup": "400ms", "seed": 7
            },
            "traffic_groups": [{
                "name": "echo", "threads": [common::cpu()], "connections_per_thread": 2,
                "target": target, "protocol": "xylem-echo",
                "traffic_policy": {
                    "type": "poisson", "rate": 2000.0, "dispatch": dispatch,
                    "warmup_ramp": { "start_rate": 100.0, "duration": "250ms" }
                }
            }],
            // How punctual this machine is does not matter here
            "validity": { "skip": ["late_sends", "unsent"] },
            "output": { "format": "json", "file": dir.path().join("results") }
        });
        std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
        let output = common::cli_output(
            Command::new(env!("CARGO_BIN_EXE_xylem"))
                .arg("-P")
                .arg(&profile)
                .env("RUST_LOG", "off"),
        );
        if common::join_server(server, target, 2).is_err() {
            panic!("echo server failed; CLI stderr: {}", String::from_utf8_lossy(&output.stderr));
        }
        assert_success(&output);

        let text = std::fs::read_to_string(dir.path().join("results.json")).unwrap();
        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(json["experiment"]["warmup_secs"], 0.4);
        let group = &json["traffic_groups"][0];
        assert_eq!(group["policy"], "poisson(2000)");
        assert_eq!(group["dispatch"], dispatch);
        assert_eq!(
            group["warmup_ramp"],
            serde_json::json!({ "start_rate": 100.0, "duration_secs": 0.25 })
        );
        assert!(group["stats"]["requests"]["sent"].as_u64().unwrap() > 0, "{text}");
    }
}

#[test]
fn open_loop_json_exports_per_worker_send_lag() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap();
    let server = serve_echo_connections(listener, 2, Duration::from_millis(5));

    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("profile.toml");
    let output_file = dir.path().join("results");
    let cpus = common::cpus(2);
    let config = serde_json::json!({
        "experiment": {
            "name": "open-loop-send-lag",
            "duration": "1s",
            "seed": 7
        },
        "traffic_groups": [{
            "name": "echo",
            "threads": cpus,
            "connections_per_thread": 1,
            "max_pending_per_connection": 1,
            "target": target,
            "protocol": "xylem-echo",
            "traffic_policy": { "type": "fixed-rate", "rate": 2000.0 }
        }],
        "validity": { "skip": ["late_sends", "unsent"] },
        "output": { "format": "json", "file": output_file }
    });
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();

    let output = common::cli_output(
        Command::new(env!("CARGO_BIN_EXE_xylem"))
            .arg("-P")
            .arg(&profile)
            .env("RUST_LOG", "off"),
    );
    if common::join_server(server, target, 2).is_err() {
        panic!("echo server failed; CLI stderr: {}", String::from_utf8_lossy(&output.stderr));
    }
    assert_success(&output);

    let json_path = dir.path().join("results.json");
    let text = std::fs::read_to_string(&json_path).unwrap();
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();

    let global_max_us = json["global"]["send_lag"]["max_us"]
        .as_f64()
        .expect("open-loop global.send_lag.max_us");
    let global_late_sends = json["global"]["requests"]["late_sends"]
        .as_u64()
        .expect("global.requests.late_sends");
    assert!(global_late_sends > 0, "expected induced late sends: {text}");

    let load_loop_start = json["experiment"]
        .get("actual_load_loop_start_unix_us")
        .and_then(|v| v.as_u64());
    let load_loop_end =
        json["experiment"].get("actual_load_loop_end_unix_us").and_then(|v| v.as_u64());
    if let Some(start) = load_loop_start {
        assert_measurement_epoch(&json["experiment"], start);
    }

    let threads = json["worker_threads"].as_array().expect("worker_threads array");
    assert_eq!(threads.len(), 2, "{threads:?}");

    let mut max_worker_lag_us = 0.0_f64;
    let mut total_worker_late_sends = 0_u64;
    for (idx, thread) in threads.iter().enumerate() {
        assert_eq!(thread["thread_id"].as_u64(), Some(cpus[idx] as u64));
        let send_lag = thread.get("send_lag").expect("worker_threads[].send_lag must be present");
        let max_us = send_lag["max_us"].as_f64().expect("send_lag.max_us");
        assert!(max_us >= 0.0, "negative max_us: {send_lag}");
        max_worker_lag_us = max_worker_lag_us.max(max_us);

        if let (Some(start), Some(end)) = (load_loop_start, load_loop_end) {
            let max_at = send_lag["max_at_unix_us"]
                .as_u64()
                .expect("send_lag.max_at_unix_us when wall clock is valid");
            assert!(
                start <= max_at && max_at <= end,
                "max_at_unix_us={max_at} outside [{start}, {end}]"
            );
        }

        let per_sec = send_lag["late_sends_per_sec"]
            .as_array()
            .expect("send_lag.late_sends_per_sec array");
        assert!(!per_sec.is_empty(), "expected non-empty late_sends_per_sec: {send_lag}");
        let worker_late: u64 = per_sec.iter().map(|v| v.as_u64().expect("u64 bucket count")).sum();
        total_worker_late_sends += worker_late;

        let cap_blocked_sends = thread
            .get("cap_blocked_sends")
            .and_then(|v| v.as_u64())
            .expect("worker_threads[].cap_blocked_sends must be a u64");
        assert!(cap_blocked_sends > 0, "expected cap-blocked sends on thread {idx}: {thread}");
        let _write_blocked_sends = thread
            .get("write_blocked_sends")
            .and_then(|v| v.as_u64())
            .expect("worker_threads[].write_blocked_sends must be a u64");
        let max_pending_depth = thread
            .get("max_pending_depth")
            .and_then(|v| v.as_u64())
            .expect("worker_threads[].max_pending_depth must be a u64");
        assert!(
            (1..=1).contains(&max_pending_depth),
            "expected 1 <= max_pending_depth <= 1 on thread {idx}, got {max_pending_depth}: {thread}"
        );
        // The thread ran during its window, and no longer than the window
        // plus scheduling slack; its run-queue wait depends on host load
        #[cfg(target_os = "linux")]
        {
            let window_run_ns = thread
                .get("window_run_ns")
                .and_then(|v| v.as_u64())
                .expect("worker_threads[].window_run_ns must be a u64");
            assert!(
                window_run_ns > 0 && window_run_ns <= 2_000_000_000,
                "expected 0 < window_run_ns <= duration + 1 s on thread {idx}: {thread}"
            );
            thread
                .get("window_wait_ns")
                .and_then(|v| v.as_u64())
                .expect("worker_threads[].window_wait_ns must be a u64");
        }
    }

    assert!(
        (max_worker_lag_us - global_max_us).abs() < 1e-6,
        "worker max {max_worker_lag_us} != global max {global_max_us}"
    );
    assert_eq!(
        total_worker_late_sends, global_late_sends,
        "sum of per-worker late_sends_per_sec != global.requests.late_sends"
    );
}

/// Answer the memcached commands on `socket`, a GET after 25 ms, until the
/// client closes it; returns how many SETs and GETs came.
fn count_memcached_commands(mut socket: std::net::TcpStream) -> [u64; 2] {
    use std::io::{BufRead, BufReader};
    let mut lines = BufReader::new(socket.try_clone().unwrap()).lines();
    let [mut sets, mut gets] = [0; 2];
    while let Some(Ok(line)) = lines.next() {
        let reply = if let Some(key) = line.strip_prefix("get ") {
            gets += 1;
            std::thread::sleep(Duration::from_millis(25));
            format!("VALUE {key} 0 8\r\n12345678\r\nEND\r\n")
        } else {
            assert!(line.starts_with("set "), "{line}");
            lines.next().unwrap().unwrap();
            sets += 1;
            "STORED\r\n".to_owned()
        };
        socket.write_all(reply.as_bytes()).unwrap();
    }
    [sets, gets]
}

#[test]
fn requests_sent_counts_what_the_server_got_from_the_fill_to_the_drain() {
    for (policy, max_pending) in [
        (serde_json::json!({ "type": "closed-loop" }), 1),
        (serde_json::json!({ "type": "fixed-rate", "rate": 100.0 }), 64),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let sockets = [0, 1].map(|_| listener.accept().unwrap().0);
            drop(listener);
            let counts = sockets.map(|s| std::thread::spawn(|| count_memcached_commands(s)));
            counts.map(|c| c.join().unwrap())
        });
        let json = common::run_profile(serde_json::json!({
            "experiment": {
                "name": "requests-sent", "duration": "150ms", "warmup": "150ms",
                "drain_timeout": "5s"
            },
            "traffic_groups": [{
                "name": "cache", "threads": [common::cpu()], "connections_per_thread": 2,
                "max_pending_per_connection": max_pending, "target": target,
                "protocol": "memcached-ascii", "traffic_policy": policy,
                "protocol_config": {
                    "keys": { "strategy": "round-robin", "max": 10, "value_size": 8 },
                    "insert_phase": { "key_count": 10 }
                }
            }],
            "validity": { "skip": ["late_sends", "unsent"] }
        }));
        let [[sets_0, gets_0], [sets_1, gets_1]] = common::join_server(server, target, 2).unwrap();
        let (sets, gets) = (sets_0 + sets_1, gets_0 + gets_1);
        let group = &json["traffic_groups"][0];
        let requests = &group["stats"]["requests"];
        let count = |value: &serde_json::Value, key: &str| value[key].as_u64().unwrap();
        // Each phase sent something: the fill, the warm-up and the window,
        // whose last requests were answered in the drain
        assert_eq!(sets, 10);
        assert!(gets > count(requests, "sent") && count(requests, "sent") > 0, "{requests}");
        assert!(count(requests, "completed") > count(&group["stats"], "total_requests"));
        let connections = group["connection_addrs"].as_array().unwrap();
        let reported: u64 = connections.iter().map(|c| count(c, "requests_sent")).sum();
        assert_eq!(reported, sets + gets, "{policy}");
    }
}

/// The first 20 keys of a run of random GETs on one connection, and what it
/// wrote: its results or, if the server's next answer is `broken`, its
/// failure report
fn random_gets(seed: Option<u64>, broken: bool) -> (Vec<String>, serde_json::Value) {
    use std::io::{BufRead, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut keys = Vec::new();
        for line in BufReader::new(socket.try_clone().unwrap()).lines().map_while(Result::ok) {
            let answer: &[u8] = if broken && keys.len() == 20 {
                b"BROKEN\r\n"
            } else {
                b"END\r\n"
            };
            if keys.len() < 20 {
                keys.push(line);
            }
            if socket.write_all(answer).is_err() {
                break;
            }
        }
        keys
    });
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("profile.toml");
    let mut config = serde_json::json!({
        "experiment": { "name": "seed", "duration": "300ms" },
        "traffic_groups": [{
            "name": "cache", "threads": [common::cpu()], "connections_per_thread": 1,
            "max_pending_per_connection": 1, "target": target, "protocol": "memcached-ascii",
            "traffic_policy": { "type": "closed-loop" },
            "protocol_config": {
                "keys": { "strategy": "random", "max": 1_000_000, "value_size": 8 }
            }
        }],
        "output": { "format": "json", "file": dir.path().join("results") }
    });
    if let Some(seed) = seed {
        config["experiment"]["seed"] = seed.into();
    }
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    common::cli_output(Command::new(env!("CARGO_BIN_EXE_xylem")).arg("-P").arg(&profile));
    let keys = common::join_server(server, target, 1).unwrap();
    let file = if broken {
        "results.json.failed"
    } else {
        "results.json"
    };
    let written = std::fs::read(dir.path().join(file)).unwrap();
    (keys, serde_json::from_slice(&written).unwrap())
}

#[test]
fn a_run_without_a_seed_reports_the_one_that_repeats_it() {
    let (keys, report) = random_gets(None, true);
    let seed = report["seed"].as_u64().expect("the failure report has the drawn seed");
    let (repeated, results) = random_gets(Some(seed), false);
    assert_eq!((repeated.len(), &repeated), (20, &keys));
    assert_eq!(results["experiment"]["seed"], seed);
    let (other, results) = random_gets(None, false);
    assert_ne!(other, keys);
    let drawn = results["experiment"]["seed"].as_u64().expect("the results have the drawn seed");
    assert_ne!(drawn, seed);
}
