#![cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]

mod memif;

use memif::{idle_cpus, serial, TestChild};
use ntcp_io::PacketIo;
use ntcp_io_dpdk::{Eal, Port, PortConfig};
use ntcp_native::{
    EthernetNextHop, Event, Link, Network, NetworkConfig, ReadOutcome, WorkBudget, WriteOptions,
};
use std::collections::{HashMap, HashSet};
use std::env;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use xylem_transport::{
    time_ns, ConnectionGroup, NtcpDpdkConfig, NtcpDpdkMember, NtcpDpdkPort, RecvOutcome,
    TransportFactory,
};

const HELPER_ENV: &str = "XYLEM_MEMIF_HELPER";
const SOCKET_ENV: &str = "XYLEM_MEMIF_SOCKET";
const PREFIX_ENV: &str = "XYLEM_MEMIF_PREFIX";
const PORT_ENV: &str = "XYLEM_MEMIF_PORT";
const CPU_ENV: &str = "XYLEM_MEMIF_CPU";
/// What the test tells the server helper once the client exited with 0
const CLIENT_DONE: &str = "CLIENT_DONE";

const SERVER_IP: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 1);
const CLIENT_IP: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 2);
const SERVER_PORT: u16 = 19000;
const UNITS_PER_SECOND: u64 = 1_000_000_000;
const WORK_BUDGET: WorkBudget = WorkBudget::new(64, 64, 64, 64);

/// Minimal stderr tracing subscriber so test output includes `NtcpDpdkPort`
/// and `NtcpConnectionGroup` logs without adding a `tracing-subscriber`
/// dev-dependency.
struct StderrSubscriber {
    next_id: AtomicU64,
}

impl StderrSubscriber {
    fn install() {
        let _ = tracing::subscriber::set_global_default(Self { next_id: AtomicU64::new(1) });
    }
}

struct MessageVisitor(String);

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        if field.name() == "message" {
            self.0.push_str(&format!("{value:?}"));
        } else {
            self.0.push_str(&format!("{}={value:?}", field.name()));
        }
    }
}

impl tracing::Subscriber for StderrSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = MessageVisitor(String::new());
        event.record(&mut visitor);
        eprintln!("[{}] {}: {}", event.metadata().level(), event.metadata().target(), visitor.0);
    }

    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

struct SocketCleanup(PathBuf);

impl Drop for SocketCleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// EAL's argument for the CPU the test chose for a helper
fn lcores_arg() -> String {
    format!("--lcores=0@{}", env::var(CPU_ENV).expect("cpu env"))
}

/// Create a short temporary directory under `/tmp` for `XDG_RUNTIME_DIR` so
/// DPDK's `<runtime>/dpdk/<prefix>/dpdk_telemetry.v2` socket path stays well
/// within `UNIX_PATH_MAX` (108 bytes) even when `TMPDIR` is deeply nested,
/// and all DPDK runtime files are removed automatically when dropped.
fn dpdk_runtime_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("xm-")
        .tempdir_in("/tmp")
        .expect("create temporary DPDK runtime dir in /tmp")
}

fn drain_server_reads<P: PacketIo>(
    net: &mut Network<P>,
    conn: ntcp_native::ConnId,
    read_buf: &mut [u8],
    pending_out: &mut HashMap<ntcp_native::ConnId, Vec<u8>>,
    closing: &mut HashSet<ntcp_native::ConnId>,
) {
    loop {
        match net.try_read(conn, read_buf) {
            Ok(ReadOutcome::Data { len, .. }) => {
                if let Some(buf) = pending_out.get_mut(&conn) {
                    buf.extend_from_slice(&read_buf[..len]);
                }
            }
            Ok(ReadOutcome::Eof) => {
                let _ = net.close(conn);
                closing.insert(conn);
                break;
            }
            Ok(ReadOutcome::EmptyBuffer) | Err(ntcp_native::Error::WouldBlock(_)) => break,
            Err(e) => panic!("server try_read failed: {e}"),
        }
    }
}

fn flush_server_writes<P: PacketIo>(
    net: &mut Network<P>,
    pending_out: &mut HashMap<ntcp_native::ConnId, Vec<u8>>,
) {
    let conns: Vec<_> = pending_out.keys().copied().collect();
    for conn in conns {
        let Some(buf) = pending_out.get_mut(&conn) else {
            continue;
        };
        while !buf.is_empty() {
            match net.try_write(conn, buf, WriteOptions::default()) {
                Ok(receipt) if receipt.accepted > 0 => {
                    buf.drain(..receipt.accepted);
                    let _ = net.push(conn, time_ns());
                }
                Ok(_) | Err(ntcp_native::Error::WouldBlock(_)) => break,
                Err(e) => panic!("server try_write failed: {e}"),
            }
        }
    }
}

#[test]
fn memif_server_helper() {
    if env::var(HELPER_ENV).ok().as_deref() != Some("server") {
        return;
    }
    StderrSubscriber::install();

    let sock = env::var(SOCKET_ENV).expect("socket env");
    let prefix = env::var(PREFIX_ENV).expect("prefix env");
    let tcp_port: u16 = env::var(PORT_ENV).expect("port env").parse().expect("port");

    // Before EAL pins this thread, so that the reader does not share its CPU
    let client_done = Arc::new(AtomicBool::new(false));
    std::thread::spawn({
        let client_done = Arc::clone(&client_done);
        move || {
            let told = std::io::stdin().lines().any(|line| line.is_ok_and(|l| l == CLIENT_DONE));
            client_done.store(told, Ordering::Release);
        }
    });

    let device = format!("net_memif,role=server,socket={sock}");
    let eal_args = vec![
        "--vdev".to_string(),
        device.clone(),
        "--no-pci".to_string(),
        lcores_arg(),
        "--no-huge".to_string(),
        "-m".to_string(),
        "512".to_string(),
        "--file-prefix".to_string(),
        prefix,
    ];
    let eal = Eal::init(eal_args).expect("server Eal::init");

    let mut port_config = PortConfig::new(device.clone());
    port_config.queues = 1;
    port_config.mtu = 1500;
    port_config.isolate = false;
    let port = Port::start(eal, port_config).expect("server Port::start");
    let mac = port.mac_address().expect("server mac_address");

    let queue = port.take_queue(0).expect("server take_queue").attach().expect("server attach");
    assert!(
        queue.rx_frame_budget().unwrap_or(0) > 0,
        "server queue should have positive rx_frame_budget"
    );

    let mut config = NetworkConfig::new(IpAddr::V4(SERVER_IP), 1500, 0);
    config.tcp.max_connections = 8;
    config.tcp.connection.timebase.units_per_second = UNITS_PER_SECOND;
    config.link = Link::Ethernet {
        local_mac: mac,
        next_hop: EthernetNextHop::Arp { prefix_len: 24, gateway: None },
    };
    xylem_transport::ntcp::set_memory_limit(&mut config, &queue).unwrap();
    let secret = [0x5Au8; 32];
    let mut net = Network::new(config, queue, secret, time_ns()).expect("server Network::new");
    let listener = net.listen(tcp_port, 8).expect("server listen");

    println!("SERVER_READY");

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut events = vec![Event::NetworkStopped; 64];
    let mut pending_out: HashMap<ntcp_native::ConnId, Vec<u8>> = HashMap::new();
    // Connections whose peer's FIN was read and that are closed here
    let mut closing = HashSet::new();
    let mut read_buf = vec![0u8; 65536];
    let mut accepted_any = false;
    let mut closed_all = false;

    while Instant::now() < deadline {
        // This loop never sleeps, so it drives again whatever the report says
        let _ = net.drive(time_ns(), WORK_BUDGET).expect("server drive");

        let report = net.drain_events(&mut events);
        for &event in &events[..report.written] {
            match event {
                Event::Acceptable(l) if l == listener => {
                    while let Ok(conn) = net.accept(listener) {
                        accepted_any = true;
                        pending_out.insert(conn, Vec::new());
                    }
                }
                Event::Readable(conn) => {
                    drain_server_reads(
                        &mut net,
                        conn,
                        &mut read_buf,
                        &mut pending_out,
                        &mut closing,
                    );
                }
                Event::Closed { connection, .. } => {
                    pending_out.remove(&connection);
                    if accepted_any && pending_out.is_empty() {
                        closed_all = true;
                    }
                }
                _ => {}
            }
        }

        flush_server_writes(&mut net, &mut pending_out);

        // The client's last ACK may be lost: it stops its port once it sent
        // it, which frees the memif ring, read or not. Once the client is
        // done, no more comes, and a connection closed here is closed.
        if accepted_any
            && client_done.load(Ordering::Acquire)
            && pending_out.iter().all(|(conn, out)| closing.contains(conn) && out.is_empty())
        {
            closed_all = true;
        }

        if closed_all {
            let linger = Instant::now() + Duration::from_millis(50);
            while Instant::now() < linger {
                let _ = net.drive(time_ns(), WORK_BUDGET);
                std::thread::yield_now();
            }
            break;
        }
        std::thread::yield_now();
    }

    assert!(accepted_any, "server never accepted a client connection");
    assert!(closed_all, "server connection did not cleanly close before deadline");
    drop(net);
    drop(port);
}

#[test]
fn memif_client_helper() {
    if env::var(HELPER_ENV).ok().as_deref() != Some("client") {
        return;
    }
    StderrSubscriber::install();

    let sock = env::var(SOCKET_ENV).expect("socket env");
    let prefix = env::var(PREFIX_ENV).expect("prefix env");
    let tcp_port: u16 = env::var(PORT_ENV).expect("port env").parse().expect("port");

    let port = NtcpDpdkPort::start(NtcpDpdkConfig {
        device: format!("net_memif,role=client,socket={sock}"),
        eal_args: vec![
            "--no-huge".to_string(),
            "-m".to_string(),
            "512".to_string(),
            lcores_arg(),
            "--file-prefix".to_string(),
            prefix,
        ],
        mtu: 1500,
        prefix_len: 24,
        gateway: None,
        mbufs_per_queue: None,
        rx_desc: None,
        tcp_segmentation: false,
        rto_min: Some(Duration::from_millis(20)),
        retained_receive_packets: Some(256),
        members: vec![NtcpDpdkMember {
            local_ip: CLIENT_IP,
            max_connections: 4,
            max_pending: 4,
            nic_timestamps: false,
        }],
    })
    .expect("client NtcpDpdkPort::start");

    let mut group = port.factory(0).create_group().expect("client create_group");
    assert_eq!(
        group.network().backend().rx_frame_budget(),
        Some(12_895),
        "unexpected rx_frame_budget for default mbufs_per_queue=16383 on single queue"
    );
    assert_eq!(group.network().config().tcp.connection.rto_min_us, 20_000);
    let counters = group.ntcp_counters().expect("an ntcp group's counters");
    assert_eq!(counters.retained_receive_packets, 256);
    // memif ignores the number asked for and its driver does not tell its own
    assert_eq!(counters.rx_desc, None);

    let target = SocketAddr::new(IpAddr::V4(SERVER_IP), tcp_port);
    let conn_id = group.add_connection(&target).expect("client add_connection");

    // 1. Small single-segment echo
    let small = b"hello xylem net_memif copy mode!\n";
    group.send(conn_id, small).expect("client send small");
    let got_small = recv_exact(&mut group, conn_id, small.len(), Duration::from_secs(5));
    assert_eq!(got_small.as_slice(), small, "small echo mismatch");

    // 2. Multi-segment payload (64 KiB)
    let large: Vec<u8> = (0..65536u32).map(|i| (i.wrapping_mul(31) & 0xff) as u8).collect();
    let mut sent = 0;
    let mut received = Vec::with_capacity(large.len());
    let mut ready = Vec::new();
    let mut buf = vec![0u8; 16384];
    let deadline = Instant::now() + Duration::from_secs(10);

    while received.len() < large.len() {
        assert!(
            Instant::now() < deadline,
            "large echo timed out: sent={sent}, received={}",
            received.len()
        );
        if sent < large.len() {
            let chunk_end = (sent + 4096).min(large.len());
            let progress = group.try_send(conn_id, &large[sent..chunk_end]).expect("try_send");
            sent += progress.accepted;
        }
        ready.clear();
        group.poll(Duration::from_millis(10), &mut ready).expect("client poll");
        for &id in &ready {
            loop {
                match group.recv(id, &mut buf).expect("client recv") {
                    RecvOutcome::Data { len, .. } => received.extend_from_slice(&buf[..len]),
                    RecvOutcome::WouldBlock => break,
                    RecvOutcome::Eof => panic!("unexpected EOF during large echo"),
                }
            }
        }
    }
    assert_eq!(received, large, "large echo payload mismatch");

    group.close_all().expect("client close_all");
    drop(group);
    drop(port);
}

#[test]
fn memif_multi_queue_helper() {
    if env::var(HELPER_ENV).ok().as_deref() != Some("multi_queue") {
        return;
    }
    StderrSubscriber::install();

    let sock = env::var(SOCKET_ENV).expect("socket env");
    let prefix = env::var(PREFIX_ENV).expect("prefix env");

    let err = NtcpDpdkPort::start(NtcpDpdkConfig {
        device: format!("net_memif,role=server,socket={sock}"),
        eal_args: vec![
            "--no-huge".to_string(),
            "-m".to_string(),
            "512".to_string(),
            lcores_arg(),
            "--file-prefix".to_string(),
            prefix,
        ],
        mtu: 1500,
        prefix_len: 24,
        gateway: None,
        mbufs_per_queue: None,
        rx_desc: None,
        tcp_segmentation: false,
        rto_min: None,
        retained_receive_packets: None,
        members: vec![
            NtcpDpdkMember {
                local_ip: Ipv4Addr::new(10, 77, 0, 2),
                max_connections: 4,
                max_pending: 4,
                nic_timestamps: false,
            },
            NtcpDpdkMember {
                local_ip: Ipv4Addr::new(10, 77, 0, 3),
                max_connections: 4,
                max_pending: 4,
                nic_timestamps: false,
            },
        ],
    })
    .err()
    .expect("net_memif with 2 members must fail without rte_flow steering");

    let msg = err.to_string();
    assert!(msg.contains("steer 10.77.0.2 to queue 0"), "unexpected error: {msg}");
}

#[test]
fn memif_segmentation_helper() {
    if env::var(HELPER_ENV).ok().as_deref() != Some("segmentation") {
        return;
    }
    StderrSubscriber::install();

    let sock = env::var(SOCKET_ENV).expect("socket env");
    let prefix = env::var(PREFIX_ENV).expect("prefix env");
    let device = format!("net_memif,role=server,socket={sock}");

    let err = NtcpDpdkPort::start(NtcpDpdkConfig {
        device: device.clone(),
        eal_args: vec![
            "--no-huge".to_string(),
            "-m".to_string(),
            "512".to_string(),
            lcores_arg(),
            "--file-prefix".to_string(),
            prefix,
        ],
        mtu: 1500,
        prefix_len: 24,
        gateway: None,
        mbufs_per_queue: None,
        rx_desc: None,
        tcp_segmentation: true,
        rto_min: None,
        retained_receive_packets: None,
        members: vec![NtcpDpdkMember {
            local_ip: CLIENT_IP,
            max_connections: 4,
            max_pending: 4,
            nic_timestamps: false,
        }],
    })
    .err()
    .expect("net_memif splits no TCP segments, so the port must be refused");

    let msg = err.to_string();
    let expected = format!("ntcp.dpdk.tcp_segmentation is true, but DPDK port {device} offers");
    assert!(msg.contains(&expected), "unexpected error: {msg}");
}

fn recv_exact<G: ConnectionGroup>(
    group: &mut G,
    conn_id: usize,
    want: usize,
    timeout: Duration,
) -> Vec<u8> {
    let deadline = Instant::now() + timeout;
    let mut out = Vec::with_capacity(want);
    let mut ready = Vec::new();
    let mut buf = vec![0u8; 4096];
    while out.len() < want {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {want} bytes, got {}",
            out.len()
        );
        ready.clear();
        group.poll(Duration::from_millis(10), &mut ready).expect("poll");
        for &id in &ready {
            if id != conn_id {
                continue;
            }
            loop {
                match group.recv(id, &mut buf).expect("recv") {
                    RecvOutcome::Data { len, .. } => out.extend_from_slice(&buf[..len]),
                    RecvOutcome::WouldBlock => break,
                    RecvOutcome::Eof => {
                        panic!("unexpected EOF after {} of {want} bytes", out.len())
                    }
                }
            }
        }
    }
    out
}

#[test]
fn memif_copy_mode_echo() {
    if env::var(HELPER_ENV).is_ok() {
        return;
    }

    let _guard = serial();
    // One CPU for both only if this process may run on no other
    let cpus = idle_cpus(2);
    let (server_cpu, client_cpu) = (cpus[0], cpus[cpus.len() - 1]);
    let pid = std::process::id();
    let sock_path = PathBuf::from(format!("/tmp/xylem-memif-test-{pid}.sock"));
    let _sock_guard = SocketCleanup(sock_path.clone());
    let _ = std::fs::remove_file(&sock_path);

    let runtime_dir = dpdk_runtime_dir();
    let exe = env::current_exe().expect("current_exe");

    let mut server = TestChild::spawn(
        "the server helper",
        Command::new(&exe)
            .args(["--exact", "memif_server_helper", "--nocapture"])
            .env(HELPER_ENV, "server")
            .env(SOCKET_ENV, &sock_path)
            .env(PREFIX_ENV, format!("xm-srv-{pid}"))
            .env(PORT_ENV, SERVER_PORT.to_string())
            .env(CPU_ENV, server_cpu.to_string())
            .env("XDG_RUNTIME_DIR", runtime_dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit()),
    );
    server.wait_for_line("SERVER_READY");

    let mut client = TestChild::spawn(
        "the client helper",
        Command::new(&exe)
            .args(["--exact", "memif_client_helper", "--nocapture"])
            .env(HELPER_ENV, "client")
            .env(SOCKET_ENV, &sock_path)
            .env(PREFIX_ENV, format!("xm-cli-{pid}"))
            .env(PORT_ENV, SERVER_PORT.to_string())
            .env(CPU_ENV, client_cpu.to_string())
            .env("XDG_RUNTIME_DIR", runtime_dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    );
    let status = client.wait(&[&server]);
    assert!(
        status.success(),
        "client helper failed: {status}\nstdout:\n{}\nstderr:\n{}",
        client.stdout(),
        client.stderr()
    );
    server.tell(CLIENT_DONE);
    let status = server.wait(&[]);
    assert!(status.success(), "server helper failed: {status}");
}

#[test]
fn memif_multi_queue_requires_rte_flow() {
    if env::var(HELPER_ENV).is_ok() {
        return;
    }

    let _guard = serial();
    let cpu = idle_cpus(1)[0];
    let pid = std::process::id();
    let sock_path = PathBuf::from(format!("/tmp/xylem-memif-mq-{pid}.sock"));
    let _sock_guard = SocketCleanup(sock_path.clone());
    let _ = std::fs::remove_file(&sock_path);

    let runtime_dir = dpdk_runtime_dir();
    let exe = env::current_exe().expect("current_exe");

    let mut helper = TestChild::spawn(
        "the multi_queue helper",
        Command::new(&exe)
            .args(["--exact", "memif_multi_queue_helper", "--nocapture"])
            .env(HELPER_ENV, "multi_queue")
            .env(SOCKET_ENV, &sock_path)
            .env(PREFIX_ENV, format!("xm-mq-{pid}"))
            .env(CPU_ENV, cpu.to_string())
            .env("XDG_RUNTIME_DIR", runtime_dir.path()),
    );
    let status = helper.wait(&[]);
    assert!(status.success(), "multi_queue helper failed: {status}");
}

#[test]
fn memif_segmentation_is_refused_when_the_port_starts() {
    if env::var(HELPER_ENV).is_ok() {
        return;
    }

    let _guard = serial();
    let cpu = idle_cpus(1)[0];
    let pid = std::process::id();
    let sock_path = PathBuf::from(format!("/tmp/xylem-memif-tso-{pid}.sock"));
    let _sock_guard = SocketCleanup(sock_path.clone());
    let _ = std::fs::remove_file(&sock_path);

    let runtime_dir = dpdk_runtime_dir();
    let exe = env::current_exe().expect("current_exe");

    let mut helper = TestChild::spawn(
        "the segmentation helper",
        Command::new(&exe)
            .args(["--exact", "memif_segmentation_helper", "--nocapture"])
            .env(HELPER_ENV, "segmentation")
            .env(SOCKET_ENV, &sock_path)
            .env(PREFIX_ENV, format!("xm-tso-{pid}"))
            .env(CPU_ENV, cpu.to_string())
            .env("XDG_RUNTIME_DIR", runtime_dir.path()),
    );
    let status = helper.wait(&[]);
    assert!(status.success(), "segmentation helper failed: {status}");
}
