//! A run that is stopped and continued (Ctrl-Z and `fg`, or a debugger) goes
//! on to its end, and its results show the time it stood still.
#![cfg(target_os = "linux")]
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::{Command, Output};
use std::sync::mpsc::{channel, Receiver};
use std::time::Duration;

mod common;

const STOPS: u32 = 3;
const STOP: Duration = Duration::from_millis(200);

/// Send `signal`, SIGSTOP or SIGCONT, to the process `pid`
fn signal(pid: u32, signal: i32) {
    extern "C" {
        fn kill(pid: i32, signal: i32) -> i32;
    }
    // SAFETY: no pointers
    assert_eq!(unsafe { kill(pid as i32, signal) }, 0, "xylem is gone");
}

/// Echo the 16-byte requests of one connection back until it closes. Stops
/// the xylem that `pid` names for [`STOP`], [`STOPS`] times, while it waits
/// for a reply, which then comes while it stands still. Join it with
/// [`common::join_server`].
fn serve_and_stop(listener: TcpListener, pid: Receiver<u32>) -> std::thread::JoinHandle<()> {
    const SIGCONT: i32 = 18;
    const SIGSTOP: i32 = 19;
    std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let pid = pid.recv().unwrap();
        let mut request = [0; 16];
        for _ in 0..STOPS {
            if socket.read_exact(&mut request).is_err() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
            signal(pid, SIGSTOP);
            socket.write_all(&request).unwrap();
            std::thread::sleep(STOP);
            signal(pid, SIGCONT);
        }
        while socket.read_exact(&mut request).is_ok() {
            if socket.write_all(&request).is_err() {
                break;
            }
        }
    })
}

/// Run a two-second xylem-echo profile with `traffic_policy` that is stopped
/// [`STOPS`] times. Returns the process output and the JSON results.
fn run_stopped(traffic_policy: serde_json::Value) -> (Output, serde_json::Value) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap();
    let (pid, pid_of_xylem) = channel();
    let server = serve_and_stop(listener, pid_of_xylem);
    let dir = tempfile::tempdir().unwrap();
    let (profile, results) = (dir.path().join("profile.toml"), dir.path().join("results.json"));
    let config = serde_json::json!({
        "experiment": { "name": "stopped", "duration": "2s", "seed": 7 },
        "traffic_groups": [{
            "name": "echo", "threads": [common::cpu()], "connections_per_thread": 1,
            "max_pending_per_connection": 100, "target": target, "protocol": "xylem-echo",
            "traffic_policy": traffic_policy
        }],
        "output": { "format": "json", "file": results }
    });
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    let output = common::cli_output_with_pid(
        Command::new(env!("CARGO_BIN_EXE_xylem"))
            .arg("-P")
            .arg(&profile)
            .env("RUST_LOG", "off"),
        |id| pid.send(id).unwrap(),
    );
    common::join_server(server, target, 1).expect("echo server failed");
    let json = std::fs::read_to_string(&results)
        .unwrap_or_else(|e| panic!("{e}; stderr: {}", String::from_utf8_lossy(&output.stderr)));
    (output, serde_json::from_str(&json).unwrap())
}

fn stop_us() -> f64 {
    STOP.as_micros() as f64
}

#[test]
fn a_stopped_and_continued_run_ends_normally() {
    let (output, json) = run_stopped(serde_json::json!({ "type": "closed-loop" }));
    assert_eq!(output.status.code(), Some(0), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(json["verdict"], "pass");
    let global = &json["global"];
    assert_eq!(global["requests"]["errors"], 0, "{global}");
    assert_eq!(global["requests"]["timed_out"], 0, "{global}");
    // The replies that came while it stood still are read after it
    assert!(global["latency"]["max_us"].as_f64().unwrap() >= stop_us(), "{global}");
}

/// The sends that were due while the run stood still go out late, and count
/// as late: enough of them make it invalid, as in a run that lost its CPU
#[test]
fn the_time_a_run_stood_still_shows_as_late_sends() {
    let (output, json) = run_stopped(serde_json::json!({ "type": "fixed-rate", "rate": 50.0 }));
    assert_eq!(output.status.code(), Some(3), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(json["verdict"], "invalid_run");
    let checks = json["validity"].as_array().unwrap();
    assert!(
        checks.iter().any(|c| c["check"] == "late_sends" && c["ok"] == false),
        "{checks:?}"
    );
    let global = &json["global"];
    // 50 per second: ten are due in each stop, the first at its very start
    let late = global["requests"]["late_sends"].as_u64().unwrap();
    assert!(late >= u64::from(STOPS) * 5, "{global}");
    assert!(global["send_lag"]["max_us"].as_f64().unwrap() >= stop_us() / 2.0, "{global}");
}
