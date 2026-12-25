//! A connection its peer ends after setup is lost: the worker closes it
//! without reconnecting, so the run measured fewer connections than
//! configured, and it is invalid (exit status 3) with its results written.
//! A close the protocol asks for loses nothing. A connection that the server
//! keeps open but stops serving makes the run invalid too.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

mod common;

const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

/// Read one HTTP request from `socket`; false once the client closed it
fn read_request(socket: &mut TcpStream) -> bool {
    let mut request = Vec::new();
    let mut buf = [0; 4096];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        match socket.read(&mut buf) {
            Ok(0) | Err(_) => return false,
            Ok(n) => request.extend_from_slice(&buf[..n]),
        }
    }
    true
}

/// Answer every request on `socket` until the client closes it
fn serve(mut socket: TcpStream) {
    while read_request(&mut socket) {
        if socket.write_all(OK).is_err() {
            return;
        }
    }
}

/// Run the CLI on one HTTP group against `target`, with `group` merged into
/// the group's settings and `extra` into the profile's, writing its files in
/// `dir`
fn run_cli(
    target: &str,
    group: serde_json::Value,
    extra: serde_json::Value,
    dir: &std::path::Path,
) -> Output {
    let mut traffic_group = serde_json::json!({
        "name": "web", "threads": [common::cpu()], "connections_per_thread": 2,
        "max_pending_per_connection": 1, "target": target, "protocol": "http",
        "traffic_policy": { "type": "closed-loop" }
    });
    for (key, value) in group.as_object().unwrap() {
        traffic_group[key] = value.clone();
    }
    let mut config = serde_json::json!({
        "experiment": { "name": "lost-connection", "duration": "1s", "seed": 7 },
        "traffic_groups": [traffic_group],
        "output": { "format": "both", "file": dir.join("results.json") }
    });
    for (key, value) in extra.as_object().unwrap() {
        config[key] = value.clone();
    }
    let profile = dir.join("profile.toml");
    std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
    Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile)
        .env("RUST_LOG", "warn")
        .output()
        .unwrap()
}

/// Serve two connections of `listener`: the first to the end, the second
/// three requests, then a reset
fn reset_one_of_two(listener: TcpListener) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let (healthy, _) = listener.accept().unwrap();
        let (mut reset, _) = listener.accept().unwrap();
        let healthy = std::thread::spawn(move || serve(healthy));
        for _ in 0..3 {
            assert!(read_request(&mut reset));
            reset.write_all(OK).unwrap();
        }
        // Wait for the fourth request, then close the socket with it unread:
        // Linux resets a connection closed with data it did not read
        let mut buf = [0; 1];
        assert_eq!(reset.peek(&mut buf).unwrap(), 1);
        drop(reset);
        healthy.join().unwrap();
    })
}

/// The error of the connection [`reset_one_of_two`] resets
const RESET: &str = "recv: Connection reset by peer (os error 104)";

/// A closed-loop run in which the server resets one of two connections a
/// few requests into the window: the other runs to the end, and the run is
/// invalid, naming the lost connection's error
#[test]
fn a_connection_the_server_resets_mid_run_makes_it_invalid() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap().to_string();
    let server = reset_one_of_two(listener);
    let dir = tempfile::tempdir().unwrap();
    let output = run_cli(&target, serde_json::json!({}), serde_json::json!({}), dir.path());
    server.join().expect("HTTP stub failed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(3), "{stdout}\n{stderr}");
    assert!(!dir.path().join("results.json.failed").exists());

    let error = RESET;
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("results.json")).unwrap()).unwrap();
    assert_eq!(json["verdict"], "invalid_run");
    let group = &json["traffic_groups"][0];
    assert_eq!(
        group["lost_connections"],
        serde_json::json!({ "count": 1, "errors": [{ "error": error, "count": 1 }] })
    );
    // Its fourth request failed; the other connection kept completing
    assert_eq!(group["stats"]["requests"]["failed"], 1);
    assert!(group["stats"]["requests"]["completed"].as_u64().unwrap() > 3, "{group}");
    let failed: Vec<_> = json["validity"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["ok"] == false)
        .collect();
    assert_eq!(failed.len(), 1, "{}", json["validity"]);
    assert_eq!(failed[0]["check"], "lost_connections");
    assert_eq!(failed[0]["group"], "web");
    assert_eq!(failed[0]["observed"], 1.0);
    let reason =
        format!("the peer ended 1 connection(s) after setup, which were not reconnected: {error}");
    assert_eq!(failed[0]["reason"], reason);

    // The console and the HTML report show the check, and the log the
    // disconnect
    let html = std::fs::read_to_string(dir.path().join("results.html")).unwrap();
    let row = format!(
        "<td class=\"fail\">FAIL</td>\n<td>lost_connections{{group=web}}</td>\n<td>1</td>\n\
         <td>0</td>\n<td>{reason}</td>"
    );
    assert!(html.contains(&row), "{row} not in the HTML report");
    assert!(stdout.contains("VERDICT: INVALID RUN"), "{stdout}");
    assert!(stdout.contains("FAIL  lost_connections{group=web}: 1 (limit 0)"), "{stdout}");
    assert!(stdout.contains(&reason), "{stdout}");
    assert!(stdout.contains(&format!("Connection disconnected: Connection error: {error}")));
}

/// HTTP without keep-alive closes each connection after its one request,
/// and the server closes it too: the worker reconnects for every request,
/// loses no connection, and the run passes
#[test]
fn connections_closed_after_each_request_by_design_pass() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let target = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = stop.clone();
    let server = std::thread::spawn(move || {
        while !stop_flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut socket, _)) => {
                    socket.set_nonblocking(false).unwrap();
                    // One response, then the server's FIN
                    if read_request(&mut socket) {
                        let _ = socket.write_all(OK);
                    }
                }
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let group = serde_json::json!({
        "max_requests_per_connection": 1, "protocol_config": { "keep_alive": false }
    });
    let output = run_cli(&target, group, serde_json::json!({}), dir.path());
    stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stdout}\n{stderr}");
    assert!(!stdout.contains("Connection disconnected"), "{stdout}");
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("results.json")).unwrap()).unwrap();
    assert_eq!(json["verdict"], "pass");
    let group = &json["traffic_groups"][0];
    assert!(group.get("lost_connections").is_none(), "{group}");
    let requests = &group["stats"]["requests"];
    assert_eq!(requests["failed"], 0);
    // Many requests, each on a connection of its own
    assert!(requests["completed"].as_u64().unwrap() > 10, "{requests}");
}

/// No setting turns the check off: with every other validity check
/// disabled, a connection the server resets still makes the run invalid
#[test]
fn a_lost_connection_invalidates_a_run_with_validity_disabled() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap().to_string();
    let server = reset_one_of_two(listener);
    let dir = tempfile::tempdir().unwrap();
    let validity = serde_json::json!({ "validity": { "enabled": false } });
    let output = run_cli(&target, serde_json::json!({}), validity, dir.path());
    server.join().expect("HTTP stub failed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(3), "{stdout}\n{stderr}");
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("results.json")).unwrap()).unwrap();
    assert_eq!(json["verdict"], "invalid_run");
    assert_eq!(
        json["traffic_groups"][0]["lost_connections"],
        serde_json::json!({ "count": 1, "errors": [{ "error": RESET, "count": 1 }] })
    );
    // The one check that ran
    let validity = json["validity"].as_array().unwrap();
    assert_eq!(validity.len(), 1, "{}", json["validity"]);
    assert_eq!(
        (&validity[0]["check"], &validity[0]["ok"]),
        (&"lost_connections".into(), &false.into())
    );
}

/// A server that resets every connection during the warm-up leaves the
/// window empty: the group recorded no request, but its losses are in the
/// results and make the run invalid, with every other check disabled too
#[test]
fn a_run_that_loses_every_connection_in_the_warmup_is_invalid() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        for _ in 0..2 {
            let (socket, _) = listener.accept().unwrap();
            // Closed with a request unread, the socket is reset
            assert_eq!(socket.peek(&mut [0; 1]).unwrap(), 1);
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let extra = serde_json::json!({
        "experiment": {
            "name": "lost-connection", "duration": "500ms", "warmup": "500ms", "seed": 7
        },
        "validity": { "enabled": false }
    });
    let output = run_cli(&target, serde_json::json!({}), extra, dir.path());
    server.join().expect("HTTP stub failed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(3), "{stdout}\n{stderr}");
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("results.json")).unwrap()).unwrap();
    assert_eq!(json["verdict"], "invalid_run");
    let group = &json["traffic_groups"][0];
    assert_eq!(
        group["lost_connections"],
        serde_json::json!({ "count": 2, "errors": [{ "error": RESET, "count": 2 }] })
    );
    assert_eq!(group["connection_addrs"].as_array().unwrap().len(), 2);
    assert_eq!(group["stats"]["requests"]["sent"], 0);
    assert_eq!(group["stats"]["throughput_rps"], 0.0);
}

/// A server that never answers one of two connections, from the warm-up on:
/// the closed loop runs on the other alone, no request count shows it, and
/// the run is invalid, marking the connection
#[test]
fn a_connection_the_server_never_serves_makes_the_run_invalid() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (served, _) = listener.accept().unwrap();
        let (silent, _) = listener.accept().unwrap();
        serve(served);
        drop(silent);
    });
    let dir = tempfile::tempdir().unwrap();
    let extra = serde_json::json!({
        "experiment": {
            "name": "stalled-connection", "duration": "500ms", "warmup": "200ms", "seed": 7
        }
    });
    let output = run_cli(&target, serde_json::json!({}), extra, dir.path());
    server.join().expect("HTTP stub failed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(3), "{stdout}\n{stderr}");
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("results.json")).unwrap()).unwrap();
    let group = &json["traffic_groups"][0];
    let requests = &group["stats"]["requests"];
    assert!(requests["completed"].as_u64().unwrap() > 10, "{requests}");
    assert_eq!(requests["sent"], requests["completed"]);
    let marks: Vec<_> = group["connection_addrs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|connection| connection.get("stalled").cloned())
        .collect();
    assert_eq!(marks, [None, Some(true.into())]);
    let failed: Vec<_> = json["validity"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["ok"] == false)
        .collect();
    assert_eq!(failed.len(), 1, "{}", json["validity"]);
    assert_eq!(failed[0]["check"], "stalled_connections");
    assert_eq!((&failed[0]["group"], &failed[0]["observed"]), (&"web".into(), &1.0.into()));
    assert!(stdout.contains("FAIL  stalled_connections{group=web}: 1 (limit 0)"), "{stdout}");
}
