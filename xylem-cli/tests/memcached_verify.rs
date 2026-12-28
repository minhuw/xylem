//! End to end: memcached's `verify` passes against a server that returns what
//! was stored, and finds a whole, well-formed answer to another GET.
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;

mod common;

const VALUE_SIZE: usize = 64;

/// Store and return values on one connection; with `misroute`, answer the
/// tenth GET with the key and value of another key
fn serve(listener: TcpListener, misroute: bool) -> std::thread::JoinHandle<u64> {
    std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut input = BufReader::new(socket.try_clone().unwrap());
        let mut store: HashMap<String, Vec<u8>> = HashMap::new();
        let mut gets = 0;
        let mut line = String::new();
        while input.read_line(&mut line).is_ok_and(|n| n > 0) {
            let key = line.split_whitespace().nth(1).unwrap().to_string();
            let reply = if line.starts_with("set ") {
                let mut value = vec![0; VALUE_SIZE + 2];
                input.read_exact(&mut value).unwrap();
                store.insert(key, value);
                b"STORED\r\n".to_vec()
            } else {
                gets += 1;
                let other = store.keys().find(|&other| misroute && gets == 10 && *other != key);
                let key = other.unwrap_or(&key);
                let head = format!("VALUE {key} 0 {VALUE_SIZE}\r\n");
                [head.as_bytes(), &store[key], b"END\r\n"].concat()
            };
            if socket.write_all(&reply).is_err() {
                break;
            }
            line.clear();
        }
        gets
    })
}

#[test]
fn verify_finds_an_answer_to_another_get() {
    for misroute in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = listener.local_addr().unwrap();
        let server = serve(listener, misroute);
        let dir = tempfile::tempdir().unwrap();
        let profile = dir.path().join("profile.toml");
        let config = serde_json::json!({
            "experiment": { "name": "memcached-verify", "duration": "500ms", "seed": 7 },
            "traffic_groups": [{
                "name": "cache", "threads": [common::cpu()], "connections_per_thread": 1,
                "max_pending_per_connection": 4, "target": target, "protocol": "memcached-ascii",
                "traffic_policy": { "type": "closed-loop" },
                "protocol_config": {
                    "keys": { "strategy": "random", "max": 16, "value_size": VALUE_SIZE },
                    "insert_phase": {}, "verify": true, "verify_seed": 42,
                    "operations": { "strategy": "weighted", "commands": [
                        { "name": "get", "weight": 0.8 }, { "name": "set", "weight": 0.2 }
                    ] }
                }
            }],
            "stats": { "include_records": true, "bucket_duration": "50ms" },
            "outcome": { "max_backlog_growth": 0.01 },
            "output": { "format": "json", "file": dir.path().join("results") }
        });
        std::fs::write(&profile, toml::to_string(&config).unwrap()).unwrap();
        let output =
            common::cli_output(Command::new(env!("CARGO_BIN_EXE_xylem")).arg("-P").arg(&profile));
        let gets = common::join_server(server, target, 1).unwrap();
        let results = std::fs::read(dir.path().join("results.json")).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&results).unwrap();
        let (status, verdict) = if misroute {
            (3, "invalid_run")
        } else {
            (0, "pass")
        };
        assert_eq!(output.status.code(), Some(status), "{json:#}");
        assert_eq!(json["verdict"], verdict);
        let group = &json["traffic_groups"][0];
        let check = &group["verification"];
        assert!(check["verified"].as_u64().unwrap() > 10, "{check}");
        // Only GETs count as verified. The mix includes successful measured
        // SETs and the insert phase also receives STORED acknowledgements.
        assert!(gets < group["stats"]["requests"]["completed"].as_u64().unwrap());
        assert_eq!(check["verified"], gets - u64::from(misroute));
        assert_eq!(check["failures"], u64::from(misroute));
        assert_eq!(group["stats"]["requests"]["errors"], u64::from(misroute));
        if misroute {
            let outcome = &json["outcome"];
            assert_eq!(
                (&outcome["name"], &outcome["reason"]),
                (&"fault".into(), &"wrong answers".into())
            );
            assert_eq!(check["first_mismatch"]["kind"], "ValueMismatch");
            assert_eq!(check["first_mismatch"]["detail"], "GET reply is for another key");
        }
    }
}
