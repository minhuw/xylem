//! A worker thread the executable cannot pin to its CPU fails the run
//! before it starts: exit status 1, an error naming the thread, the CPU and
//! why, and no results, only a failure report.
use std::net::TcpListener;
use std::process::Command;
use xylem_core::threading::{get_available_core_ids, pin_thread, CpuPinning};

#[cfg(target_os = "linux")]
#[test]
fn a_worker_outside_the_inherited_cpu_mask_fails_the_run_without_results() {
    let cpus = get_available_core_ids().unwrap();
    // Another CPU, or on a one-CPU host one that no host has
    let (inside, outside) = (cpus[0], cpus.get(1).copied().unwrap_or(1 << 20));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("profile.toml");
    let results = dir.path().join("results.json");
    let config = serde_json::json!({
        "experiment": { "name": "pin-failure", "duration": "1s", "seed": 7 },
        "traffic_groups": [{
            "name": "web", "threads": [outside], "connections_per_thread": 1,
            "max_pending_per_connection": 1,
            "target": listener.local_addr().unwrap().to_string(), "protocol": "http",
            "traffic_policy": { "type": "closed-loop" }
        }],
        "output": { "format": "json", "file": results }
    });
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    // The executable inherits the mask of the thread that starts it, and its
    // worker threads that of its main thread
    let output = std::thread::spawn(move || {
        pin_thread(inside, &CpuPinning::Auto).unwrap();
        Command::new(env!("CARGO_BIN_EXE_xylem"))
            .arg("-P")
            .arg(&profile)
            .env("RUST_LOG", "warn")
            .output()
            .unwrap()
    })
    .join()
    .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    let error = format!(
        "Error: Configuration error: Thread {outside}: cannot pin it to CPU {outside}: Cannot pin \
         to CPU core {outside}: available CPU IDs are [{inside}]\n"
    );
    assert!(stderr.ends_with(&error), "{stderr}");
    // No worker connected, and the run left no results, only its failure
    // report where no `*.json` glob finds it
    assert_eq!(listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    let mut files: Vec<_> =
        std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().path()).collect();
    files.sort();
    let report = dir.path().join("results.json.failed");
    assert_eq!(files, [dir.path().join("profile.toml"), report.clone()]);
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(report).unwrap()).unwrap();
    assert_eq!(
        report,
        serde_json::json!({
            "status": "failed",
            "error": error.trim_start_matches("Error: ").trim_end(),
            "seed": 7,
            "source": "local",
            "thread_id": null,
            "connection": null,
            "parse_failure": null,
            "ntcp_drops": [],
            "lost_connections": []
        })
    );
}
