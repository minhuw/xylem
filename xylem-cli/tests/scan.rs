//! A real pair of workers, each keeping one socket through the whole scan.
mod common;

use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};
use xylem_cli::config::ProfileConfig;

fn profile() -> Value {
    json!({
        "experiment": {"name":"scan", "duration":"400ms", "warmup":"100ms", "seed":7,
                       "drain_timeout":"200ms", "numa_membind":false},
        "traffic_groups": [{"name":"echo", "protocol":"xylem-echo", "target":"127.0.0.1:1",
            "threads":common::cpus(2), "connections_per_thread":1, "max_pending_per_connection":32,
            "traffic_policy":{"type":"fixed-rate", "rate":10.0}}],
        "output":{"format":"json", "file":"results.json"},
        "stats":{"include_records":true, "bucket_duration":"40ms"},
        "outcome":{"max_backlog_growth":0.01, "max_request_window_ratio":0.0},
        "scan":{"rates":[1000,4000,1000]}
    })
}

// Admit one 15s probe plus warmup and drain. Even the earliest live stop
// leaves too little time for another probe.
fn first_probe(v: &mut Value, rate: u64, accuracy: f64) {
    v["experiment"]["duration"] = json!("60s");
    v["stats"]["bucket_duration"] = json!("1s");
    v["scan"] = json!({"search_from":rate, "accuracy":accuracy, "max_duration":"17s"});
}

#[test]
fn scan_profile_restrictions() {
    let parse = |v| serde_json::from_value::<ProfileConfig>(v).unwrap();
    let mut config = parse(profile());
    config.validate().unwrap();
    let group = profile()["traffic_groups"][0].clone();
    for (key, value) in [
        ("/traffic_groups", json!([group, group])),
        ("/traffic_groups/0/traffic_policy", json!({"type":"closed-loop"})),
        (
            "/traffic_groups/0/traffic_policy",
            json!({"type":"sinusoidal", "base_rate":1.0,
            "amplitude":1.0, "period":"1s"}),
        ),
        ("/traffic_groups/0/transport", json!("udp")),
        ("/traffic_groups/0/transport", json!("rdma")),
        ("/output/format", json!("html")),
        ("/outcome", Value::Null),
        ("/thresholds", json!({"latency":["p99 < 1ms"]})),
        ("/scan/rates", json!([])),
        ("/scan/rates", json!([1, 0])),
    ] {
        let mut v = profile();
        v["thresholds"] = json!({});
        v["traffic_groups"][0]["transport"] = json!("tcp");
        *v.pointer_mut(key).unwrap() = value;
        assert!(parse(v).validate().unwrap_err().to_string().contains("[scan]"), "{key}");
    }
}

fn read_result(dir: &Path, name: &str) -> std::io::Result<Value> {
    Ok(serde_json::from_slice(&std::fs::read(dir.join(name))?)?)
}

fn scan_diagnostics(dir: &Path) -> String {
    let index = match read_result(dir, "echo.run.json") {
        Ok(index) => index,
        Err(e) => return format!("Could not read scan index: {e}"),
    };
    let scan = &index["scan"];
    let summary = format!(
        "scan ended={}, limit={}, limit_confirmed={}",
        scan["ended"], scan["limit"], scan["limit_confirmed"]
    );
    let Some(last) = scan["loads"].as_array().and_then(|loads| loads.last()) else {
        return summary;
    };
    let summary = format!("{summary}\nlast load: {last}");
    let Some(file) = last["file"].as_str() else {
        return summary;
    };
    match read_result(dir, file) {
        Ok(r) => format!(
            "{summary}\noutcome={} requests={} validity={}",
            r["outcome"], r["global"]["requests"], r["validity"]
        ),
        Err(e) => format!("{summary}\nCould not read {file}: {e}"),
    }
}

fn assert_first_probe(index: &Value, results: &[Value], rate: u64) {
    assert_eq!(results.len(), 1, "{index}");
    assert_eq!(index["curve_complete"], false, "{index}");
    assert_eq!(index.get("limit"), Some(&Value::Null));
    assert_eq!(index.get("limit_bracket"), Some(&Value::Null));
    assert_eq!(index["limit_confirmed"], false);
    let entry = &index["loads"][0];
    assert_eq!(entry["role"], "search");
    assert_eq!(entry.get("share"), Some(&Value::Null));
    assert_eq!(entry["rate"], rate as f64);
    assert_eq!(entry["accuracy_reached"], false);
    assert_eq!(entry["next"], index["ended"]);
    let look = entry["decisions"].as_array().unwrap().last().unwrap();
    let at = look["at_secs"].as_f64().unwrap();
    let result = &results[0];
    let duration = result["experiment"]["duration_secs"].as_f64().unwrap();
    let text = look["text"].as_str().unwrap();
    let earliest = if text.starts_with("Cap-blocked") {
        1.0
    } else if text.starts_with("Backlog growth above limit.") {
        3.0
    } else {
        5.0
    };
    assert!((earliest..=15.0).contains(&at), "{entry}");
    assert!(((at + 1.0).min(15.0)..=15.0).contains(&duration), "{entry}");

    let group = &result["traffic_groups"][0];
    assert_eq!(group["policy"], format!("fixed-rate({rate})"));
    let q = &result["global"]["requests"];
    assert_eq!(*q, group["stats"]["requests"]);
    let sent = q["sent"].as_u64().unwrap();
    assert!(sent > 0, "{q}");
    assert_eq!(q["completed"], sent);
    assert_eq!(q["errors"], 0);
    assert_eq!(q["failed"], 0);
    assert_eq!(q["timed_out"], 0);
    assert_eq!(q["unsent_capped"], false);
    let offered = sent + q["unsent"].as_u64().unwrap();
    assert_eq!(offered as f64, duration * rate as f64, "{q}");
}

fn scan(mut config: Value, mode: &'static str, status: i32) -> (Value, Vec<Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let results_dir = dir.path().to_path_buf();
    let serve = move |mut socket: std::net::TcpStream, results_dir: std::path::PathBuf| {
        if mode == "dns" {
            // Each h0..h9 gets its own address in the first load and the next
            // name's address in the second, starting with its warmup.
            let first = results_dir.join("echo.run.load-01.json");
            let mut len = [0; 2];
            while socket.read_exact(&mut len).is_ok() {
                let mut reply = vec![0; u16::from_be_bytes(len) as usize];
                socket.read_exact(&mut reply).unwrap();
                let key = reply[14] - b'0';
                let host = (key + u8::from(first.exists())) % 10;
                reply[2] = 0x84;
                reply[7] = 1;
                reply.extend_from_slice(&[0xc0, 12, 0, 1, 0, 1, 0, 0, 1, 44, 0, 4, 10, 0, 0, host]);
                let mut frame = (reply.len() as u16).to_be_bytes().to_vec();
                frame.extend_from_slice(&reply);
                socket.write_all(&frame).unwrap();
            }
            return 0;
        }
        if mode == "miss" {
            use std::io::{BufRead, BufReader};
            for request in BufReader::new(socket.try_clone().unwrap()).lines() {
                assert!(request.unwrap().starts_with("get "));
                socket.write_all(b"END\r\n").unwrap();
            }
            return 0;
        }
        if mode == "paced" {
            let cpus = xylem_core::threading::get_available_core_ids().unwrap();
            if cpus.len() > 1 {
                let _ = xylem_core::threading::pin_thread(
                    cpus[0],
                    &xylem_core::threading::CpuPinning::Auto,
                );
            }
        }
        let mut frame = [0; 16];
        let mut count = 0;
        socket.set_nodelay(mode == "paced").unwrap();
        let mut load_start = None;
        while socket.read_exact(&mut frame).is_ok() {
            assert_eq!(u32::from_le_bytes(frame[..4].try_into().unwrap()), count);
            count += 1;
            if mode == "close" {
                break;
            }
            if mode == "paced" {
                // Anchor the probe's 2000 req/s service curve to its first
                // arrival so scheduling stalls do not drop capacity.
                let start = *load_start.get_or_insert_with(Instant::now);
                let due = start + Duration::from_micros(500 * u64::from(count));
                thread::sleep(due.saturating_duration_since(Instant::now()));
            }
            if mode != "stall" {
                socket.write_all(&frame).unwrap();
            }
        }
        count
    };
    let server = thread::spawn(move || {
        let handles = [0, 1].map(|_| {
            let (socket, _) = listener.accept().unwrap();
            let results_dir = results_dir.clone();
            thread::spawn(move || serve(socket, results_dir))
        });
        drop(listener);
        handles.map(|h| h.join().unwrap())
    });
    let path = dir.path().join("profile.toml");
    config["traffic_groups"][0]["target"] = json!(addr.to_string());
    config["output"]["file"] = json!(dir.path().join("echo.run.json"));
    let listed = config["scan"]["rates"].is_array();
    std::fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
    let output = common::cli_output(Command::new(env!("CARGO_BIN_EXE_xylem")).arg("-P").arg(path));
    let counts = common::join_server(server, addr, 2).unwrap();
    let check_status = |expected| {
        assert_eq!(
            output.status.code(),
            Some(expected),
            "{}\n{}",
            String::from_utf8_lossy(&output.stderr),
            scan_diagnostics(dir.path())
        );
    };
    if mode != "paced" {
        check_status(status);
    }
    let read = |name: &str| read_result(dir.path(), name).unwrap();
    let index = read("echo.run.json")["scan"].take();
    let mut results = Vec::new();
    let (mut bytes, mut requests) = (0, 0);
    for (i, entry) in index["loads"].as_array().unwrap().iter().enumerate() {
        let file = format!("echo.run.load-{:02}.json", i + 1);
        assert_eq!(entry["file"], file);
        let r = read(&file);
        assert_eq!(entry["start_unix_us"], r["experiment"]["actual_load_loop_start_unix_us"]);
        assert_eq!(entry["end_unix_us"], r["experiment"]["actual_load_loop_end_unix_us"]);
        let phases = [
            "warmup_start_unix_us",
            "start_unix_us",
            "end_unix_us",
            "drain_end_unix_us",
            "sorted_unix_us",
            "written_unix_us",
        ]
        .map(|key| entry[key].as_u64().unwrap());
        assert!(phases.is_sorted(), "{phases:?}");
        if i > 0 {
            let written = index["loads"][i - 1]["written_unix_us"].as_u64().unwrap();
            assert!(phases[0] >= written);
        }
        assert_eq!(entry["outcome"], r["outcome"]["name"]);
        assert_eq!(entry.get("duration_secs").is_some(), !listed);
        assert_eq!(entry.get("cap_blocked_sends").is_some(), !listed);
        assert!(r["verdict"].is_string());
        for conn in r["traffic_groups"][0]["connection_addrs"].as_array().unwrap() {
            bytes += conn["bytes_sent"].as_u64().unwrap();
            requests += conn["requests_sent"].as_u64().unwrap();
        }
        results.push(r);
    }
    if mode == "paced" {
        let late = results.last().unwrap()["outcome"]["reason"] == "unblocked late sends";
        check_status(if late { 3 } else { status });
        // The paced probe has no warmup, so every frame is measured.
        assert_eq!(results[0]["global"]["requests"]["sent"], requests);
    }
    if listed {
        assert!(index.get("limit_bracket").is_none(), "{index}");
        assert!(index.get("curve_complete").is_none(), "{index}");
        assert!(index.get("rate_counts").is_none(), "{index}");
    } else {
        let next = dir.path().join(format!("echo.run.load-{:02}.json", results.len() + 1));
        assert!(!next.try_exists().unwrap(), "{index}");
    }
    if mode == "echo" || mode == "paced" {
        assert_eq!(requests, u64::from(counts.iter().sum::<u32>()));
        assert_eq!(bytes, requests * 16);
    }
    (index, results)
}

#[test]
fn each_window_accounts_for_its_own_requests() {
    let (index, results) = scan(profile(), "echo", 0);
    assert_eq!(results.len(), 3);
    assert_eq!(index["ended"], index["loads"][2]["next"]);
    for (i, r) in results.iter().enumerate() {
        let global = &r["global"];
        let req = &global["requests"];
        let rate = [1000, 4000, 1000][i];
        let group = &r["traffic_groups"][0];
        assert_eq!(group["policy"], format!("fixed-rate({rate})"));
        assert_eq!(index["loads"][i]["rate"], rate as f64);
        assert_eq!(r["outcome"]["name"], "invalid");
        if i > 0 {
            let prev = index["loads"][i - 1]["end_unix_us"].as_u64().unwrap();
            let start = index["loads"][i]["start_unix_us"].as_u64().unwrap();
            assert!(start >= prev + 100_000); // warm-up
        }
        let sent = req["sent"].as_u64().unwrap();
        // The striped schedule starts at warmup. Only slots in [100, 500) ms
        // count, even if some earlier slots were never picked.
        let duration_ms = 400;
        assert_eq!(r["experiment"]["duration_secs"], duration_ms as f64 / 1000.0);
        let unsent = req["unsent"].as_u64().unwrap();
        assert!(sent > 0);
        assert_eq!(sent + unsent, rate * duration_ms / 1000, "load {}: {req}", i + 1);
        let conns = group["connection_addrs"].as_array().unwrap();
        let workers = r["worker_threads"].as_array().unwrap();
        assert_eq!(conns.len(), 2);
        assert_eq!(conns.len(), workers.len());
        let mut window_bytes = 0;
        for c in conns {
            let window = c["window_bytes_sent"].as_u64().unwrap();
            let bytes = c["bytes_sent"].as_u64().unwrap();
            let conn_requests = c["requests_sent"].as_u64().unwrap();
            // Each socket owns half the slots in the full 500 ms schedule.
            assert!(conn_requests <= rate / 4);
            assert_eq!(c["bytes_received"], bytes);
            assert_eq!(bytes, conn_requests * 16);
            assert!(window <= bytes);
            window_bytes += window;
        }
        let tx_bytes = sent * 16;
        assert_eq!(global["tx_bytes"], tx_bytes);
        assert_eq!(global["latency"]["sample_count"], sent);
        assert_eq!(global["latency_breakdown"]["service_us"]["sample_count"], sent);
        assert_eq!(req, &group["stats"]["requests"]);
        let mut late = 0;
        // Each worker has one socket. The window can also include queued warmup
        // bytes and the prefix of one unsent frame that finishes in the drain.
        let mut max_extra = 15 * unsent.min(workers.len() as u64);
        for w in workers {
            assert!(w.get("close_linger_timeouts").is_none());
            late += w["send_lag"]["late_sends_per_sec"][0].as_u64().unwrap();
            max_extra += w["max_pending_depth"].as_u64().unwrap() * 16;
        }
        assert!((tx_bytes..=tx_bytes + max_extra).contains(&window_bytes));
        assert_eq!(req["late_sends"], late);
        let records = r["records"].as_array().unwrap();
        assert_eq!(records[0]["time_secs"], 0.0);
        let total: u64 = records.iter().map(|b| b["request_count"].as_u64().unwrap()).sum();
        assert_eq!(global["total_requests"], total);
    }
}

#[test]
fn dns_verification_includes_warmup_and_starts_anew_for_each_load() {
    let mut config = profile();
    let group = &mut config["traffic_groups"][0];
    group["protocol"] = json!("dns");
    group["protocol_config"] = json!({
        "recursion_desired": false, "verify": true,
        "verify_address_base": "10.0.0.0", "verify_ttl": 300,
        "names": [{"pattern":"h{key}.example.test.", "keys":{"strategy":"round-robin","max":10}}]
    });
    config["validity"] = json!({"max_late_send_ratio":1.0, "max_unsent_ratio":1.0});
    let (_, results) = scan(config, "dns", 3);
    assert_eq!(results.len(), 2, "wrong answers stop the scan");
    for (load, result) in results.iter().enumerate() {
        let group = &result["traffic_groups"][0];
        let sent: u64 = group["connection_addrs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["requests_sent"].as_u64().unwrap())
            .sum();
        let requests = &group["stats"]["requests"];
        assert!(sent > requests["completed"].as_u64().unwrap(), "warmup included");
        let report = &group["verification"];
        if load == 0 {
            assert_eq!(report["verified"], sent);
            assert_eq!(report["failures"], 0);
            assert_eq!(result["verdict"], "pass");
        } else {
            assert_eq!(report["verified"], 0);
            assert_eq!(report["failures"], sent);
            assert_eq!(report["first_mismatch"]["kind"], "AnswerMismatch");
            assert_eq!(requests["errors_by_kind"]["AnswerMismatch"], requests["completed"]);
            assert_eq!(result["verdict"], "invalid_run");
            assert_eq!(result["outcome"]["reason"], "wrong answers");
        }
    }
}

#[test]
fn get_misses_count_only_this_loads_measured_replies() {
    let mut v = profile();
    let group = &mut v["traffic_groups"][0];
    group["protocol"] = json!("memcached-ascii");
    group["protocol_config"] =
        json!({"keys":{"strategy":"round-robin", "max":10, "value_size":64}});
    v["scan"]["rates"] = json!([1000, 2000]);
    v["validity"] = json!({"max_late_send_ratio":1.0, "max_unsent_ratio":1.0});
    let (_, results) = scan(v, "miss", 0);
    assert_eq!(results.len(), 2);
    for r in results {
        let q = &r["traffic_groups"][0]["stats"]["requests"];
        let n = q["completed"].as_u64().unwrap();
        assert!(n > 0);
        assert_eq!(q["misses"], n);
        assert_eq!(q["errors"], 0);
        assert_eq!(r["global"]["requests"], *q);
        assert_eq!(r["global"]["latency"]["sample_count"], n);
        assert_eq!(r["outcome"]["name"], "invalid");
        assert_eq!(r["outcome"]["reason"], "GETs found nothing");
        assert_eq!(r["outcome"]["observed"], n as f64);
        assert_eq!(r["outcome"]["limit"], 0.0);
        assert_eq!(r["verdict"], "pass");
    }
}

#[test]
fn poisson_group_uses_a_new_seed_even_for_the_same_rate() {
    let mut v = profile();
    v["traffic_groups"][0]["traffic_policy"] =
        json!({"type":"poisson","rate":10,"dispatch":"group"});
    v["scan"]["rates"] = json!([2000, 2000]);
    let (_, results) = scan(v, "echo", 0);
    let offered = |r: &Value| {
        let q = &r["global"]["requests"];
        q["sent"].as_u64().unwrap() + q["unsent"].as_u64().unwrap()
    };
    assert_ne!(offered(&results[0]), offered(&results[1]));
}

#[test]
fn a_fault_or_exhausted_drain_stops_before_the_next_load() {
    for (mode, reason) in
        [("stall", "The drain timed out."), ("close", "The load reported a fault.")]
    {
        let mut v = profile();
        v["experiment"]["warmup"] = json!("0s");
        let (index, results) = scan(v, mode, 3);
        assert_eq!(index["ended"], reason);
        assert_eq!(results.len(), 1);
    }
}

#[test]
fn missing_idle_time_stops_only_a_search() {
    let mut v = profile();
    v["outcome"]["min_idle_ratio"] = json!(0.05);
    assert_eq!(scan(v.clone(), "echo", 0).1.len(), 3);
    first_probe(&mut v, 1000, 0.05);
    let (index, results) = scan(v, "echo", 3);
    assert_first_probe(&index, &results, 1000);
    assert_eq!(index["ended"], "Client idle time not measured.");
    assert_eq!(results[0]["outcome"]["name"], "invalid");
    assert_eq!(results[0]["outcome"]["reason"], "client idle time not measured");
}

#[test]
fn empty_buckets_from_an_idle_worker_reach_every_look() {
    let mut v = profile();
    v["scan"] = json!({"rates":[1], "accuracy":0.05});
    v["experiment"]["duration"] = json!("480ms");
    v["experiment"]["warmup"] = json!("0s");
    v["stats"]["bucket_duration"] = json!("10ms");
    let (index, results) = scan(v, "echo", 0);
    let load = &index["loads"][0];
    assert_eq!(load["accuracy_reached"], false);
    for key in ["p99_high_us", "p50_us", "p50_low_us", "p50_high_us"] {
        assert_eq!(load.get(key), Some(&Value::Null), "{key}");
    }
    assert_eq!(load["decisions"].as_array().unwrap().len(), 4);
    assert_eq!(results[0]["experiment"]["duration_secs"], 0.48);
}

fn assert_paced_outcome(index: &Value, result: &Value) {
    let q = &result["global"]["requests"];
    let sent = q["sent"].as_u64().unwrap();
    let late = q["unblocked_late_sends"].as_u64().unwrap();
    assert!(late <= sent, "{q}");
    let ratio = late as f64 / sent as f64;
    let outcome = &result["outcome"];
    if ratio <= 0.005 {
        assert!(matches!(outcome["name"].as_str().unwrap(), "good" | "undecided"), "{outcome}");
        assert_eq!(index["ended"], "The next load would exceed max_duration.");
        return;
    }

    // A delayed client invalidates even a below-capacity probe.
    assert_eq!(index["ended"], "The load was invalid.");
    assert_eq!(q["late_sends"], late);
    assert_eq!(q["unsent"], 0);
    assert_eq!(outcome["name"], "invalid");
    assert_eq!(outcome["reason"], "unblocked late sends");
    assert_eq!(outcome["limit"], 0.005);
    assert!((outcome["observed"].as_f64().unwrap() - ratio).abs() <= f64::EPSILON);
    let checks = result["validity"].as_array().unwrap();
    let pacing = checks.iter().find(|v| v["check"] == "late_sends").unwrap();
    assert_eq!(pacing["limit"], 0.01);
    assert_eq!(pacing["observed"], outcome["observed"]);
    assert_eq!(pacing["ok"], ratio <= 0.01);
    assert!(checks.iter().all(|v| v["ok"] == true || v == pacing));
}

#[test]
fn search_measures_a_paced_echo_server() {
    let mut v = profile();
    let cpus = xylem_core::threading::get_available_core_ids().unwrap();
    v["traffic_groups"][0]["threads"] = json!([cpus.last().unwrap()]);
    v["traffic_groups"][0]["max_pending_per_connection"] = json!(64);
    v["experiment"]["warmup"] = json!("0s");
    v["experiment"]["drain_timeout"] = json!("1s");
    v["outcome"] =
        json!({"max_backlog_growth":0.01,"max_request_window_ratio":1.0,"max_cpu_wait_ratio":1.0});
    first_probe(&mut v, 1300, 0.5);
    v["scan"]["peak_hint"] = json!(1500.0);
    let (index, results) = scan(v, "paced", 0);
    assert_first_probe(&index, &results, 1350); // 90% of the hint
    let last = index["loads"][0]["decisions"].as_array().unwrap().last().unwrap();
    assert!(!last["text"].as_str().unwrap().starts_with("Backlog growth above limit."));
    assert_eq!(results[0]["worker_threads"][0]["cap_blocked_sends"], 0);
    assert_paced_outcome(&index, &results[0]);
}

#[test]
fn accuracy_requires_whole_blocks_and_immediate_timestamps() {
    for scan in [
        json!({"search_from":10}),
        json!({"rates":[10],"search_from":10,"accuracy":0.05}),
        json!({"rates":[10],"accuracy":0.05}),
    ] {
        let mut v = profile();
        v["scan"] = scan;
        let mut config: ProfileConfig = serde_json::from_value(v).unwrap();
        assert!(config.validate().unwrap_err().to_string().contains("[scan]"));
    }
    let mut v = profile();
    v["scan"]["accuracy"] = json!(0.05);
    v["experiment"]["duration"] = json!("1920ms");
    v["traffic_groups"][0]["timestamps"] = json!("kernel");
    let mut config: ProfileConfig = serde_json::from_value(v).unwrap();
    assert!(config.validate().unwrap_err().to_string().contains("timestamps"));
}

#[test]
fn max_duration_reserves_warmup_and_drain_before_starting() {
    let mut v = profile();
    v["scan"]["max_duration"] = json!("699ms");
    let (index, results) = scan(v, "echo", 0);
    assert!(results.is_empty());
    assert!(index["ended"].as_str().unwrap().contains("max_duration"));
}

#[test]
fn accurate_p99_counts_at_the_cap_but_confirmation_waits_for_growth() {
    use xylem_cli::scan::{Block, Look, Search};
    let mut v = profile();
    v["scan"]["accuracy"] = json!(0.05);
    v["experiment"]["duration"] = json!("1920ms");
    let mut config: ProfileConfig = serde_json::from_value(v).unwrap();
    config.validate().unwrap();
    let mut bins: Vec<_> = (1..=60).map(|i| (i as f64, 1.0)).collect();
    let blocks = vec![Block::from([(0, 100)]); 60];
    let listed = Search::new(false);
    for k in 1..=48 {
        let mut look = Look::default();
        let due = matches!(k, 6 | 12 | 24 | 48);
        let stop = look.decide(&bins[..k], &blocks[..k], &config, &listed, k == 48, false);
        assert_eq!(stop, due);
        assert_eq!(look.reached, due);
    }

    let mut v = profile();
    v["experiment"]["duration"] = json!("60s");
    v["stats"]["bucket_duration"] = json!("1s");
    v["scan"] = json!({"search_from":1000, "accuracy":0.05});
    let mut config: ProfileConfig = serde_json::from_value(v).unwrap();
    config.validate().unwrap();
    let mut confirm = Search::new(true);
    confirm.role = "confirm";
    confirm.share = Some(1.0);
    // A large first backlog makes the growth interval straddle the limit
    // despite the exact p99. Both confirmations wait for the full window.
    for (initial, expected) in [(1.0, "Held"), (15.0, "Undecided")] {
        bins[0].1 = initial;
        let mut look = Look::default();
        for k in 1..=60 {
            let stop = look.decide(&bins[..k], &blocks[..k], &config, &confirm, k == 60, false);
            assert_eq!(stop, k == 60);
            assert_eq!(look.reached, k == 60);
        }
        assert!(!look.over);
        assert_eq!(look.next_reason("confirm"), expected);
        assert_eq!(look.next_reason("search"), "Held");
    }
}
