//! A worker's fatal error fails the run at once: the other workers stop,
//! the executable exits with status 1, and no results file is written, only
//! a failure report next to where it would have been.
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::Command;
use std::time::{Duration, Instant};

mod common;

const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

/// Read one HTTP request from `socket`
fn read_request(socket: &mut TcpStream) {
    let mut request = Vec::new();
    let mut buf = [0; 4096];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = socket.read(&mut buf).unwrap();
        assert!(n > 0, "CLI closed before a whole request");
        request.extend_from_slice(&buf[..n]);
    }
}

/// Serve two connections: the first gets no reply at all, so its worker
/// waits in a poll; the second gets a reply, then 200 ms later bytes that
/// are no HTTP response. Returns the second's client address, and how long
/// after those bytes the CLI had closed both.
fn serve(listener: TcpListener) -> std::thread::JoinHandle<(SocketAddr, Duration)> {
    std::thread::spawn(move || {
        let (mut silent, _) = listener.accept().unwrap();
        let (mut corrupt, client) = listener.accept().unwrap();
        read_request(&mut corrupt);
        corrupt.write_all(OK).unwrap();
        read_request(&mut corrupt);
        std::thread::sleep(Duration::from_millis(200));
        corrupt.write_all(b"xxxxxxxx\r\n\r\n").unwrap();
        let corrupted = Instant::now();
        // Hold both until the CLI closes them
        let mut buf = [0; 4096];
        for socket in [&mut silent, &mut corrupt] {
            while matches!(socket.read(&mut buf), Ok(n) if n > 0) {}
        }
        (client, corrupted.elapsed())
    })
}

/// A worker that receives a corrupt response stops the run long before its
/// 10 s window ends, even with the other worker waiting for a reply: the
/// executable logs where the stream failed, exits with status 1 and writes
/// no results
#[test]
fn a_workers_parse_error_fails_the_run_at_once_without_results() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap();
    let server = serve(listener);
    let dir = tempfile::tempdir().unwrap();
    let results = dir.path().join("results.json");
    let profile = dir.path().join("profile.toml");
    let config = serde_json::json!({
        "experiment": { "name": "worker-failure", "duration": "10s", "seed": 7 },
        "traffic_groups": [{
            "name": "web", "threads": common::cpus(2), "connections_per_thread": 1,
            "max_pending_per_connection": 1, "target": target, "protocol": "http",
            "traffic_policy": { "type": "closed-loop" }
        }],
        "output": { "format": "json", "file": results }
    });
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    let output = common::cli_output(
        Command::new(env!("CARGO_BIN_EXE_xylem"))
            .arg("-P")
            .arg(&profile)
            .env("RUST_LOG", "error"),
    );
    let (client, stopped) = common::join_server(server, target, 2).expect("HTTP stub failed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stdout}\n{stderr}");
    // Not the time of the whole run: a busy disk can hold up its report
    assert!(stopped < Duration::from_secs(5), "the run went on for {stopped:?}");
    assert!(!results.exists(), "a failed run wrote {}", results.display());
    assert!(stderr.contains("HTTP parse error"), "{stderr}");
    // One error line, from the failed worker, at the end of the first
    // reply: a read of its own, so nothing of it is left before the cursor.
    // The worker's one connection matched the first request.
    let errors: Vec<&str> = stdout.lines().filter(|line| line.contains("ERROR")).collect();
    assert_eq!(errors.len(), 1, "{stdout}");
    for field in [
        format!("Response stream failed at stream offset {}: ", OK.len()),
        format!("local={client} peer={target} "),
        "before_bytes=0 after_bytes=12 ".to_string(),
        "last_matched=\"(0, 0)\" ".to_string(),
        "outstanding=1 ".to_string(),
        format!("pool_last_matched=[0@{}=(0, 0)] ", client.port()),
    ] {
        assert!(errors[0].contains(&field), "{field} not in {}", errors[0]);
    }
    let window = format!(" window=|{}", hex(b"xxxxxxxx\r\n\r\n"));
    assert!(errors[0].ends_with(&window), "{window} does not end {}", errors[0]);

    // The failure report, which no `*.json` glob finds, has the same facts
    let mut files: Vec<_> =
        std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().file_name()).collect();
    files.sort();
    assert_eq!(files, ["profile.toml", "results.json.failed"]);
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("results.json.failed")).unwrap())
            .unwrap();
    assert_eq!(report["status"], "failed");
    assert!(report.get("verdict").is_none(), "{report}");
    assert_eq!(report["source"], "parse");
    assert!(report["error"].as_str().unwrap().contains("HTTP parse error"), "{report}");
    let thread = report["thread_id"].as_u64().unwrap() as usize;
    assert!(common::cpus(2).contains(&thread), "{report}");
    let connection = &report["connection"];
    assert_eq!(connection["group_id"], 0);
    assert_eq!(connection["local_addr"], client.to_string());
    assert_eq!(connection["peer_addr"], target.to_string());
    let parse = &report["parse_failure"];
    assert_eq!(parse["stream_offset"], OK.len());
    assert_eq!((parse["unparsed"].as_u64(), parse["outstanding"].as_u64()), (Some(12), Some(1)));
    assert_eq!(parse["before_hex"], "");
    assert_eq!(parse["after_hex"], hex(b"xxxxxxxx\r\n\r\n"));
    assert_eq!(parse["last_matched"], "(0, 0)");
    // Kernel TCP has no ntcp counters, and no connection was lost
    assert_eq!(report["ntcp_drops"], serde_json::json!([]));
    assert_eq!(report["lost_connections"], serde_json::json!([]));
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
