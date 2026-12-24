//! Common test utilities for integration tests
//!
//! This module provides guards for Docker-based test services and shared test helpers.

#![allow(dead_code)]

// Docker compose fixture shared by the service guards
mod compose;

// Docker-based service guards
pub mod clickhouse;
pub mod h2c;
pub mod knot;
pub mod masstree;
pub mod memcached;
pub mod multi_protocol;
pub mod nginx;
pub mod redis;
pub mod redis_acl;
pub mod redis_auth;
pub mod tfs;

use std::io::Read;
use std::net::{SocketAddr, TcpStream};
use std::process::{Command, Output, Stdio};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use xylem_core::stats::{SamplingPolicy, TupleStatsCollector};

/// Longest wait for xylem to exit. The runs take a few seconds, so it only
/// ends a hang. It must be far above what a busy disk can hold a run up:
/// creating a file has blocked for 14 s.
const CLI_LIMIT: Duration = Duration::from_secs(60);

/// Create a TupleStatsCollector for testing with a single group (group_id=0)
///
/// The global view uses the default sampling policy; group 0 keeps up to
/// 1,000,000 latency samples per entry at full rate.
pub fn create_test_stats() -> TupleStatsCollector {
    let mut stats = TupleStatsCollector::new(SamplingPolicy::default(), Duration::from_secs(1));
    stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1_000_000, rate: 1.0 });
    stats
}

/// The first `count` CPUs this test process may run on, ascending: thread
/// IDs for a profile's `threads`, since xylem pins each worker thread to the
/// CPU its ID names and fails the run if it cannot
pub fn cpus(count: usize) -> Vec<usize> {
    let cpus =
        xylem_core::threading::get_available_core_ids().expect("the CPUs this process may run on");
    assert!(cpus.len() >= count, "needs {count} CPUs, may run on {cpus:?}");
    cpus[..count].to_vec()
}

/// The first CPU this test process may run on; see [`cpus`]
pub fn cpu() -> usize {
    cpus(1)[0]
}

/// Run `command`, the xylem executable, and collect its output. Kills it and
/// fails the test if it runs longer than [`CLI_LIMIT`]. Its connections end
/// with it, so a fake server needs no time limit of its own.
pub fn cli_output(command: &mut Command) -> Output {
    cli_output_with_pid(command, |_| {})
}

/// [`cli_output`] that calls `started` with xylem's process ID at its start
pub fn cli_output_with_pid(command: &mut Command, started: impl FnOnce(u32)) -> Output {
    fn collect(mut pipe: impl Read + Send + 'static) -> JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            pipe.read_to_end(&mut bytes).unwrap();
            bytes
        })
    }
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    started(child.id());
    let stdout = collect(child.stdout.take().unwrap());
    let stderr = collect(child.stderr.take().unwrap());
    let deadline = Instant::now() + CLI_LIMIT;
    let mut expired = false;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            expired = true;
            child.kill().unwrap();
            break child.wait().unwrap();
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let (stdout, stderr) = (stdout.join().unwrap(), stderr.join().unwrap());
    assert!(
        !expired,
        "xylem did not exit within {CLI_LIMIT:?}: {}{}",
        String::from_utf8_lossy(&stderr),
        String::from_utf8_lossy(&stdout)
    );
    Output { status, stdout, stderr }
}

/// Join the thread of a fake server at `target` once the xylem it served has
/// exited. The server waits for its `connections` without a time limit; if
/// xylem made fewer, those made here, which send nothing, end the wait.
pub fn join_server<T>(
    server: JoinHandle<T>,
    target: SocketAddr,
    connections: usize,
) -> std::thread::Result<T> {
    for _ in 0..connections {
        // Refused if the server has all its connections and stopped listening
        let _ = TcpStream::connect(target);
    }
    server.join()
}

/// Run the xylem executable on the profile `config` (with its `output`
/// replaced by JSON to a temporary file) and return the JSON results.
/// Fails the test if the run fails.
pub fn run_profile(mut config: serde_json::Value) -> serde_json::Value {
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("profile.toml");
    let results = dir.path().join("results.json");
    config["output"] = serde_json::json!({ "format": "json", "file": results });
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile)
        .env("RUST_LOG", "warn")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "xylem failed ({}): {}{}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
        String::from_utf8_lossy(&output.stdout)
    );
    serde_json::from_str(&std::fs::read_to_string(&results).unwrap()).unwrap()
}
