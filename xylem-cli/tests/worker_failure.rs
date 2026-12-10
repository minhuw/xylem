//! A worker's fatal error fails the run at once: the other workers stop,
//! the executable exits with status 1, and no results file is written.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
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
/// are no HTTP response
fn serve(listener: TcpListener) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let (mut silent, _) = listener.accept().unwrap();
        let (mut corrupt, _) = listener.accept().unwrap();
        read_request(&mut corrupt);
        corrupt.write_all(OK).unwrap();
        read_request(&mut corrupt);
        std::thread::sleep(Duration::from_millis(200));
        corrupt.write_all(b"xxxxxxxx\r\n\r\n").unwrap();
        // Hold both until the CLI closes them
        let mut buf = [0; 4096];
        for socket in [&mut silent, &mut corrupt] {
            socket.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
            while matches!(socket.read(&mut buf), Ok(n) if n > 0) {}
        }
    })
}

/// A worker that receives a corrupt response stops the run long before its
/// 10 s window ends, even with the other worker waiting for a reply: the
/// executable logs where the stream failed, exits with status 1 and writes
/// no results
#[test]
fn a_workers_parse_error_fails_the_run_at_once_without_results() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap().to_string();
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
    let started = Instant::now();
    let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile)
        .env("RUST_LOG", "error")
        .output()
        .unwrap();
    let elapsed = started.elapsed();
    server.join().expect("HTTP stub failed");
    let stdout = strip_ansi(&String::from_utf8_lossy(&output.stdout));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stdout}\n{stderr}");
    assert!(elapsed < Duration::from_secs(5), "the run took {elapsed:?}");
    assert!(!results.exists(), "a failed run wrote {}", results.display());
    assert!(stderr.contains("HTTP parse error"), "{stderr}");
    // One error line, from the failed worker, at the end of the first
    // reply: a read of its own, so nothing of it is left before the cursor
    let errors: Vec<&str> = stdout.lines().filter(|line| line.contains("ERROR")).collect();
    assert_eq!(errors.len(), 1, "{stdout}");
    for field in [
        format!("Response stream failed at stream offset {}: ", OK.len()),
        format!("peer={target} "),
        "before_bytes=0 after_bytes=12 ".to_string(),
        format!("window=|{} ", hex(b"xxxxxxxx\r\n\r\n")),
        "outstanding=1 ".to_string(),
    ] {
        assert!(errors[0].contains(&field), "{field} not in {}", errors[0]);
    }
}

/// `text` without its ANSI escape sequences: the log colours its fields
fn strip_ansi(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            chars.by_ref().find(|&c| c == 'm');
        } else {
            plain.push(c);
        }
    }
    plain
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
