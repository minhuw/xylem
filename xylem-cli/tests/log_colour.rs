//! The log is coloured only on a terminal: piped or redirected to a file, it
//! holds no ANSI escape sequences.
use std::net::TcpListener;
use std::process::Command;

mod common;

/// A one-second echo run with its output piped, as a test always runs it,
/// logs at info level without a single escape sequence
#[test]
fn a_piped_log_has_no_ansi_escape_sequences() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap().to_string();
    // Echo every byte back: the xylem-echo protocol accepts its own request
    // as the response. How the connection ends is the run's concern, and its
    // exit status is checked below.
    std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let _ = std::io::copy(&mut &socket, &mut &socket);
    });
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("profile.toml");
    let config = serde_json::json!({
        "experiment": { "name": "log-colour", "duration": "1s", "seed": 7 },
        "traffic_groups": [{
            "name": "echo", "threads": [common::cpu()], "connections_per_thread": 1,
            "max_pending_per_connection": 1, "target": target, "protocol": "xylem-echo",
            "traffic_policy": { "type": "closed-loop" }
        }],
        "output": { "format": "human", "file": dir.path().join("results") }
    });
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile)
        .env("RUST_LOG", "info")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "xylem failed ({}): {stdout}\n{stderr}", output.status);
    assert!(stdout.contains("Loading profile"), "no log line in {stdout}");
    assert!(!stdout.contains("\x1b["), "{stdout:?}");
    assert!(!stderr.contains("\x1b["), "{stderr:?}");
}
