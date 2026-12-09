//! The CLI must send the same bytes as the shared constructors.
use xylem_protocols::configs::*;
use xylem_protocols::{HttpProtocol, Protocol, RedisProtocol};

mod common;

/// Capture complete requests from the real executable and reply without an
/// external service. Both protocols are ordered, so one response releases the
/// next request in the closed-loop profile.
fn cli_requests(protocol: &str, config: serde_json::Value) -> (String, Vec<Vec<u8>>) {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::process::Command;
    use std::time::Duration;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = listener.local_addr().unwrap().to_string();
    let is_redis = protocol == "redis";
    listener.set_nonblocking(true).unwrap();
    let server = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(std::time::Instant::now() < deadline, "CLI did not connect");
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("accept: {error}"),
            }
        };
        socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut parser = RedisProtocol::from_config(&RedisConfig::default(), None).unwrap();
        let mut pending = Vec::new();
        let mut requests = Vec::new();
        let mut buf = [0; 4096];
        loop {
            let n = match socket.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => break,
                Err(e) => panic!("read request: {e}"),
            };
            pending.extend_from_slice(&buf[..n]);
            let len = if is_redis {
                parser.parse_response(0, &pending).unwrap().consumed()
            } else if let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                let headers = std::str::from_utf8(&pending[..end]).unwrap();
                let body_size = headers
                    .lines()
                    .find_map(|line| {
                        line.strip_prefix("Content-Length: ")
                            .map(|size| size.parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                let total = end + 4 + body_size;
                if pending.len() >= total {
                    total
                } else {
                    0
                }
            } else {
                0
            };
            if len == 0 {
                continue;
            }
            requests.push(pending.drain(..len).collect());
            let reply: &[u8] = if is_redis {
                b"+OK\r\n"
            } else {
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
            };
            if socket.write_all(reply).is_err() {
                break;
            }
        }
        requests
    });
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("profile.toml");
    let mut profile_value = serde_json::json!({
        "experiment": { "name": "wire-parity", "duration": "1s", "seed": 42 },
        "traffic_groups": [{
            "name": "test", "threads": [common::cpu()], "connections_per_thread": 1,
            "max_pending_per_connection": 1, "target": target, "protocol": protocol,
            "traffic_policy": { "type": "closed-loop" }, "protocol_config": config
        }],
        "output": { "format": "json", "file": dir.path().join("result.json") }
    });
    fn omit_nulls(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                map.retain(|_, value| !value.is_null());
                for value in map.values_mut() {
                    omit_nulls(value);
                }
            }
            serde_json::Value::Array(values) => {
                for value in values {
                    omit_nulls(value);
                }
            }
            _ => {}
        }
    }
    omit_nulls(&mut profile_value);
    std::fs::write(&profile, toml::to_string(&profile_value).unwrap()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let requests = server.join().unwrap();
    assert!(requests.len() > 2, "expected multiple completed CLI requests");
    (target, requests)
}

#[test]
fn real_cli_redis_requests_match_constructor_variable_sizes() {
    let config: RedisConfig = serde_json::from_value(serde_json::json!({
        "keys": { "strategy": "round-robin", "max": 5, "value_size": 13, "prefix": "custom:" },
        "operations": { "strategy": "fixed", "operation": "SET" },
        "value_size": { "strategy": "uniform", "min": 3, "max": 7 },
        "random_data": true,
        "insert_phase": { "key_count": 1 }
    }))
    .unwrap();
    let (_, requests) = cli_requests("redis", serde_json::to_value(&config).unwrap());
    // The CLI seeds group 0's protocol on its thread from the profile's seed
    let seed = xylem_core::seed::protocol_seed(42, 0, common::cpu());
    let mut protocol = RedisProtocol::from_config(&config, Some(seed)).unwrap();
    let mut lengths = std::collections::HashSet::new();
    for request in requests {
        assert_eq!(request, protocol.next_request(0).data);
        lengths.insert(request.len());
    }
    assert!(lengths.len() > 2);
}

#[test]
fn real_cli_http_honors_body_size_and_host_fallback() {
    for host in [None, Some("example.test".to_string())] {
        let mut config = HttpConfig {
            method: "POST".into(),
            path: "/payload".into(),
            host,
            body_size: 17,
            ..Default::default()
        };
        let (target, requests) = cli_requests("http", serde_json::to_value(&config).unwrap());
        config.host.get_or_insert(target);
        let mut protocol = HttpProtocol::from_config(&config, None).unwrap();
        for request in requests {
            assert_eq!(request, protocol.next_request(0).data);
        }
    }
}

fn serve_http_requests(listener: std::net::TcpListener) -> std::thread::JoinHandle<usize> {
    use std::io::{Read, Write};
    use std::time::{Duration, Instant};
    std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "CLI did not connect");
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("accept: {error}"),
            }
        };
        socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut pending = Vec::new();
        let mut buf = [0; 4096];
        let mut replies = 0;
        loop {
            match socket.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => pending.extend_from_slice(&buf[..n]),
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => break,
                Err(error) => panic!("read: {error}"),
            }
            while let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                pending.drain(..end + 4);
                if socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").is_err() {
                    return replies;
                }
                replies += 1;
            }
        }
        replies
    })
}

#[test]
fn real_cli_heterogeneous_worker_sampling_uses_experiment_wide_fallback() {
    use std::net::TcpListener;
    use std::process::Command;

    // Swapping the policies checks both disabled and enabled global fallback,
    // while each group must retain its own policy on its separate worker.
    let cpus = common::cpus(2);
    for policies in [["none", "unlimited"], ["unlimited", "none"]] {
        let mut servers = Vec::new();
        let mut groups = Vec::new();
        for (index, policy) in policies.iter().enumerate() {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let target = listener.local_addr().unwrap().to_string();
            listener.set_nonblocking(true).unwrap();
            servers.push(serve_http_requests(listener));
            groups.push(serde_json::json!({
                "name": format!("group-{index}"), "threads": [cpus[index]],
                "connections_per_thread": 1, "max_pending_per_connection": 1,
                "target": target, "protocol": "http",
                "traffic_policy": { "type": "closed-loop" },
                "sampling_policy": { "type": policy }
            }));
        }
        let dir = tempfile::tempdir().unwrap();
        let profile = dir.path().join("profile.toml");
        let results = dir.path().join("results.json");
        let config = serde_json::json!({
            "experiment": { "name": "heterogeneous-sampling", "duration": "1s" },
            "traffic_groups": groups,
            "output": { "format": "json", "file": results }
        });
        std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
            .arg("-P")
            .arg(profile)
            .output()
            .unwrap();
        for server in servers {
            assert!(server.join().unwrap() > 0, "each worker must complete requests");
        }
        assert!(
            output.status.success(),
            "CLI failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: serde_json::Value =
            serde_json::from_slice(&std::fs::read(results).unwrap()).unwrap();
        let groups = result["traffic_groups"].as_array().unwrap();
        assert_eq!(groups.len(), 2);
        let mut total = 0;
        for (index, policy) in policies.iter().enumerate() {
            let group = groups.iter().find(|group| group["id"] == index).unwrap();
            assert_eq!(group["threads"], serde_json::json!([cpus[index]]));
            let stats = &group["stats"];
            let requests = stats["total_requests"].as_u64().unwrap();
            assert!(requests > 0);
            total += requests;
            assert_eq!(stats["latency"]["mean_us"].as_f64().unwrap() > 0.0, *policy != "none");
        }
        assert_eq!(result["global"]["total_requests"].as_u64().unwrap(), total);
        assert_eq!(
            result["global"]["latency"]["mean_us"].as_f64().unwrap() > 0.0,
            policies[0] != "none"
        );
    }
}
