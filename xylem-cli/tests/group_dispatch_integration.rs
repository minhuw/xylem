//! Group dispatch keeps an HTTP/1.1 run open-loop with one request in flight
//! per connection.
//!
//! Nginx answers `/delay` after about 20 ms. At 100 req/s Poisson over 32
//! connections, per-connection dispatch gives each connection its own
//! 3 req/s process: whenever its next arrival comes within the service time
//! of its previous one, the arrival waits for it. Group dispatch sends every
//! arrival on an idle connection; about 2 of the 32 are busy at a time, so none
//! waits unless the host takes the CPU from either side for about 0.2 s.
//!
//! Requires Docker:
//! ```bash
//! cargo nextest run --profile integration -E 'binary(group_dispatch_integration)'
//! ```

use std::process::Command;

mod common;

const RATE: f64 = 100.0;
const DURATION_SECS: f64 = 4.0;

/// The worker thread's CPU: the last one it may run on, since CPU 0 tends to
/// be the busiest with interrupts and other work, which would make sends late
/// regardless
fn worker_cpu() -> usize {
    let cpus = xylem_core::threading::get_available_core_ids().unwrap();
    *cpus.last().unwrap()
}

/// Run the `xylem` executable with one HTTP group of 32 connections, one
/// request in flight each, against `/delay`; returns its JSON results. A busy
/// host makes sends late, which the validity checks reject (exit status 3);
/// the arrivals that waited for a connection are counted by themselves.
fn run(target: &str, policy: serde_json::Value) -> serde_json::Value {
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("profile.toml");
    let results = dir.path().join("results.json");
    let config = serde_json::json!({
        "experiment": { "name": "group-dispatch", "duration": "4s", "seed": 7 },
        "traffic_groups": [{
            "name": "web", "threads": [worker_cpu()], "connections_per_thread": 32,
            "max_pending_per_connection": 1, "target": target, "protocol": "http",
            "protocol_config": { "method": "GET", "path": "/delay" },
            "traffic_policy": policy
        }],
        "output": { "format": "json", "file": results }
    });
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile)
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    let code = output.status.code().unwrap();
    assert!(
        matches!(code, 0 | 3),
        "exit {code}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_str(&std::fs::read_to_string(results).unwrap()).unwrap()
}

/// The arrivals that waited because their connection, or with group dispatch
/// every connection, had a request in flight. Every request has to succeed, at
/// about the offered rate (400 arrivals, with Poisson give or take 20 or so). A
/// busy host makes some sends late, a dispatcher that wakes up late most of them.
fn waited(json: &serde_json::Value) -> u64 {
    let requests = &json["global"]["requests"];
    println!("{requests}");
    let count = |name: &str| requests[name].as_u64().unwrap();
    assert_eq!(count("completed"), count("sent"), "{requests}");
    assert_eq!(count("failed") + count("errors"), 0, "{requests}");
    assert!(count("sent") as f64 > 0.75 * RATE * DURATION_SECS, "{requests}");
    assert!(2 * count("late_sends") < count("sent"), "{requests}");
    let workers = json["worker_threads"].as_array().unwrap();
    workers.iter().map(|w| w["cap_blocked_sends"].as_u64().unwrap()).sum()
}

/// Run group dispatch at [`RATE`] with arrivals of type `policy` and check
/// that none waited for a connection
fn run_group_dispatch(target: &str, policy: &str) -> serde_json::Value {
    let group =
        run(target, serde_json::json!({ "type": policy, "rate": RATE, "dispatch": "group" }));
    assert_eq!(group["traffic_groups"][0]["dispatch"], "group");
    assert_eq!(waited(&group), 0);
    group
}

#[test]
fn group_dispatch_integration_poisson_http_never_waits_where_per_connection_does() {
    let nginx = common::nginx::NginxGuard::off_cpu(worker_cpu()).expect("Failed to start nginx");
    let target = nginx.addr().to_string();

    let per_connection = run(&target, serde_json::json!({ "type": "poisson", "rate": RATE }));
    assert_eq!(per_connection["traffic_groups"][0]["dispatch"], "connection");
    // About 1 - e^(-3.1/s · 20 ms) ≈ 6% of 400 arrivals come within 20 ms of
    // the previous one on their connection
    let connection_waited = waited(&per_connection);
    assert!(connection_waited >= 5, "{connection_waited} waited");

    run_group_dispatch(&target, "poisson");
}

/// Evenly spaced arrivals rarely meet a busy connection, whichever one they
/// go to: that each goes to an idle one is for the Poisson test to show
#[test]
fn group_dispatch_integration_fixed_rate_http_keeps_its_rate() {
    let nginx = common::nginx::NginxGuard::off_cpu(worker_cpu()).expect("Failed to start nginx");
    let group = run_group_dispatch(&nginx.addr().to_string(), "fixed-rate");
    // What a stall at the window's end leaves unsent is still counted
    let requests = &group["global"]["requests"];
    let sent = requests["sent"].as_f64().unwrap();
    let offered = sent + requests["unsent"].as_f64().unwrap();
    assert!((offered - RATE * DURATION_SECS).abs() <= 1.0, "{offered} offered");
    assert!(sent > offered * 0.9, "{sent} sent of {offered}");
}
