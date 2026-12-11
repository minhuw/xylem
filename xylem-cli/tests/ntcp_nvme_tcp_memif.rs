#![cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]

use ntcp_io::{PacketIo, PacketLayer, TxOutcome};
use ntcp_io_dpdk::{Eal, Port, PortConfig};
use ntcp_native::{
    ConnId, EthernetNextHop, Event, Link, Network, NetworkConfig, ReadOutcome, WorkBudget,
    WriteOptions,
};
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::env;
use std::io::{BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use xylem_transport::time_ns;

const HELPER_ENV: &str = "XYLEM_NVME_MEMIF_HELPER";
const SOCKET_ENV: &str = "XYLEM_NVME_MEMIF_SOCKET";
const PREFIX_ENV: &str = "XYLEM_NVME_MEMIF_PREFIX";
const PORT_ENV: &str = "XYLEM_NVME_MEMIF_PORT";
const CPU_ENV: &str = "XYLEM_NVME_MEMIF_CPU";

const SERVER_IP: Ipv4Addr = Ipv4Addr::new(10, 77, 1, 1);
const CLIENT_IP: Ipv4Addr = Ipv4Addr::new(10, 77, 1, 2);
const SERVER_PORT: u16 = 4420;
const SUBNQN: &str = "nqn.2016-06.io.spdk:xylem-memif";

const UNITS_PER_SECOND: u64 = 1_000_000_000;
const WORK_BUDGET: WorkBudget = WorkBudget::new(64, 64, 64, 64);

// NVMe/TCP PDU constants (NVMe/TCP Transport Specification 1.0)
const PDU_IC_REQ: u8 = 0x00;
const PDU_IC_RESP: u8 = 0x01;
const PDU_CAPSULE_CMD: u8 = 0x04;
const PDU_CAPSULE_RESP: u8 = 0x05;
const PDU_H2C_DATA: u8 = 0x06;
const PDU_C2H_DATA: u8 = 0x07;
const PDU_R2T: u8 = 0x09;

const FLAG_LAST_PDU: u8 = 0x04;
const FLAG_SUCCESS: u8 = 0x08;

const OPC_WRITE: u8 = 0x01;
const OPC_READ: u8 = 0x02;
const OPC_IDENTIFY: u8 = 0x06;
const OPC_KEEP_ALIVE: u8 = 0x18;
const OPC_FABRICS: u8 = 0x7f;

const FCTYPE_PROPERTY_SET: u8 = 0x00;
const FCTYPE_CONNECT: u8 = 0x01;
const FCTYPE_PROPERTY_GET: u8 = 0x04;

const PROP_CAP: u32 = 0x00;
const PROP_CC: u32 = 0x14;
const PROP_CSTS: u32 = 0x1c;

const LBA_SIZE: usize = 512;
const NSZE: u64 = 32768; // 16 MiB
const IN_CAPSULE_SIZE: u32 = 4096;
const MAXH2CDATA: u32 = 16384;
const C2H_SPLIT: usize = 16384;
const MQES: u16 = 127;

/// Serialize DPDK memif tests so concurrent tests do not allocate multiple
/// 512 MiB `--no-huge` pools or contend for the same pinned CPUs.
static SERIAL: Mutex<()> = Mutex::new(());
static RUN_SEQ: AtomicU64 = AtomicU64::new(0);

/// Ensures a spawned helper child is terminated and reaped if the parent test
/// unwinds early.
struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn take_stdout(&mut self) -> Option<std::process::ChildStdout> {
        self.0.as_mut().and_then(|c| c.stdout.take())
    }

    fn wait(mut self) -> std::io::Result<std::process::ExitStatus> {
        self.0.take().expect("child already waited").wait()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Short temporary directory under `/tmp` so both the memif socket path and
/// DPDK's `<XDG_RUNTIME_DIR>/dpdk/<prefix>/dpdk_telemetry.v2` stay well within
/// `UNIX_PATH_MAX` (108 bytes), with automatic RAII cleanup on drop.
fn short_tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("xnm-")
        .tempdir_in("/tmp")
        .expect("create temporary dir in /tmp")
}

fn allowed_cpus() -> Vec<usize> {
    let cpus = xylem_core::threading::get_available_core_ids()
        .expect("read allowed CPUs via sched_getaffinity");
    assert!(!cpus.is_empty(), "calling thread has no allowed CPUs");
    cpus
}

fn u16_at(buf: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(buf[offset..offset + 2].try_into().unwrap())
}

fn u32_at(buf: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(buf[offset..offset + 4].try_into().unwrap())
}

fn pdu_header(pdu_type: u8, flags: u8, hlen: u8, pdo: u8, plen: usize, out: &mut Vec<u8>) {
    out.extend_from_slice(&[pdu_type, flags, hlen, pdo]);
    out.extend_from_slice(&(plen as u32).to_le_bytes());
}

fn push_capsule_resp(cid: u16, dw0: u32, dw1: u32, status: (u8, u8), out: &mut Vec<u8>) {
    pdu_header(PDU_CAPSULE_RESP, 0, 24, 0, 24, out);
    out.extend_from_slice(&dw0.to_le_bytes());
    out.extend_from_slice(&dw1.to_le_bytes());
    out.extend_from_slice(&[0; 4]);
    out.extend_from_slice(&cid.to_le_bytes());
    let status_field = ((u16::from(status.0) << 8) | u16::from(status.1)) << 1 | 1;
    out.extend_from_slice(&status_field.to_le_bytes());
}

#[derive(PartialEq, Eq)]
enum CloseState {
    Open,
    PeerEof,
    Closing,
}

struct ConnState {
    close: CloseState,
    rx: Vec<u8>,
    tx: Vec<u8>,
    tx_offset: usize,
    cntlid: Option<u16>,
    /// Active R2T writes keyed by `cccid`: `(expected_len, received_bytes)`
    r2t_writes: HashMap<u16, (usize, usize)>,
}

impl ConnState {
    fn new() -> Self {
        Self {
            close: CloseState::Open,
            rx: Vec::with_capacity(65536),
            tx: Vec::with_capacity(65536),
            tx_offset: 0,
            cntlid: None,
            r2t_writes: HashMap::new(),
        }
    }

    fn pending_tx(&self) -> &[u8] {
        &self.tx[self.tx_offset..]
    }

    fn advance_tx(&mut self, n: usize) {
        self.tx_offset += n;
        if self.tx_offset == self.tx.len() {
            self.tx.clear();
            self.tx_offset = 0;
        } else if self.tx_offset >= 65536 {
            self.tx.drain(..self.tx_offset);
            self.tx_offset = 0;
        }
    }
}

/// Minimal in-process NVMe/TCP target matching Xylem's `NvmeTcpProtocol`.
struct FakeNvmeTarget {
    next_cntlid: u16,
    /// Controller ID -> enabled (CC.EN)
    controllers: HashMap<u16, bool>,
    conns: HashMap<ConnId, ConnState>,
    /// Reusable payload buffer for read responses (up to 256 KiB)
    read_payload: Vec<u8>,
}

impl FakeNvmeTarget {
    fn new() -> Self {
        Self {
            next_cntlid: 0x21,
            controllers: HashMap::new(),
            conns: HashMap::new(),
            read_payload: vec![0xA5u8; 256 * 1024],
        }
    }

    fn add_conn(&mut self, conn: ConnId) {
        self.conns.insert(conn, ConnState::new());
    }

    fn remove_conn(&mut self, conn: ConnId) {
        self.conns.remove(&conn);
    }

    fn is_empty(&self) -> bool {
        self.conns.is_empty()
    }

    fn receive(&mut self, conn: ConnId, data: &[u8]) {
        let mut pdus = Vec::new();
        {
            let Some(state) = self.conns.get_mut(&conn) else {
                return;
            };
            state.rx.extend_from_slice(data);

            let mut consumed = 0;
            while state.rx.len() - consumed >= 8 {
                let plen = u32_at(&state.rx, consumed + 4) as usize;
                assert!(plen >= 8, "invalid NVMe/TCP PDU length {plen}");
                if state.rx.len() - consumed < plen {
                    break;
                }
                pdus.push(state.rx[consumed..consumed + plen].to_vec());
                consumed += plen;
            }

            if consumed == state.rx.len() {
                state.rx.clear();
            } else if consumed > 0 {
                state.rx.drain(..consumed);
            }
        }

        for pdu in pdus {
            self.handle_pdu(conn, &pdu);
        }
    }

    fn handle_pdu(&mut self, conn: ConnId, pdu: &[u8]) {
        match pdu[0] {
            PDU_IC_REQ => {
                assert_eq!(pdu.len(), 128, "ICReq length");
                assert_eq!(pdu[11], 0, "host requests no digests");
                let state = self.conns.get_mut(&conn).unwrap();
                let start = state.tx.len();
                pdu_header(PDU_IC_RESP, 0, 128, 0, 128, &mut state.tx);
                state.tx.resize(start + 128, 0);
                state.tx[start + 12..start + 16].copy_from_slice(&MAXH2CDATA.to_le_bytes());
            }
            PDU_CAPSULE_CMD => {
                let pdo = pdu[3] as usize;
                let data = if pdo == 0 { &[][..] } else { &pdu[pdo..] };
                self.handle_command(conn, &pdu[8..72], data);
            }
            PDU_H2C_DATA => {
                let cccid = u16_at(pdu, 8);
                let ttag = u16_at(pdu, 10);
                let datao = u32_at(pdu, 12) as usize;
                let datal = u32_at(pdu, 16) as usize;
                let pdo = pdu[3] as usize;
                let last = (pdu[1] & FLAG_LAST_PDU) != 0;

                assert_eq!(ttag, cccid.wrapping_add(100), "H2CData ttag mismatch");
                assert!(datal <= MAXH2CDATA as usize, "H2CData exceeds MAXH2CDATA");
                assert_eq!(pdu.len(), pdo + datal, "H2CData length mismatch");

                let state = self.conns.get_mut(&conn).unwrap();
                let (expected_len, received) =
                    state.r2t_writes.get_mut(&cccid).expect("H2CData for active R2T write");
                assert_eq!(datao, *received, "H2CData out of order");
                *received += datal;
                assert_eq!(last, *received == *expected_len, "LAST_PDU flag mismatch");
                if last {
                    state.r2t_writes.remove(&cccid);
                    push_capsule_resp(cccid, 0, 0, (0, 0), &mut state.tx);
                }
            }
            other => panic!("unexpected NVMe/TCP host PDU type {other:#x}"),
        }
    }

    fn push_c2h(out: &mut Vec<u8>, cid: u16, data: &[u8], success_flag: bool) {
        let chunks: Vec<&[u8]> = data.chunks(C2H_SPLIT).collect();
        let mut offset = 0usize;
        for (idx, chunk) in chunks.iter().enumerate() {
            let last = idx + 1 == chunks.len();
            let mut flags = if last { FLAG_LAST_PDU } else { 0 };
            if last && success_flag {
                flags |= FLAG_SUCCESS;
            }
            pdu_header(PDU_C2H_DATA, flags, 24, 24, 24 + chunk.len(), out);
            out.extend_from_slice(&cid.to_le_bytes());
            out.extend_from_slice(&[0; 2]);
            out.extend_from_slice(&(offset as u32).to_le_bytes());
            out.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
            out.extend_from_slice(&[0; 4]);
            out.extend_from_slice(chunk);
            offset += chunk.len();
        }
        if !success_flag {
            push_capsule_resp(cid, 0, 0, (0, 0), out);
        }
    }

    fn handle_command(&mut self, conn: ConnId, sqe: &[u8], data: &[u8]) {
        let opc = sqe[0];
        let cid = u16_at(sqe, 2);
        let ok = (0, 0);

        match (opc, sqe[4]) {
            (OPC_FABRICS, FCTYPE_CONNECT) => {
                let qid = u16_at(sqe, 42);
                let cntlid = u16_at(data, 16);
                assert_eq!(&data[256..256 + SUBNQN.len()], SUBNQN.as_bytes(), "subnqn mismatch");

                if qid == 0 {
                    assert_eq!(cntlid, 0xffff, "dynamic controller connect");
                    let assigned = self.next_cntlid;
                    self.next_cntlid = self.next_cntlid.wrapping_add(1);
                    self.controllers.insert(assigned, false);
                    let state = self.conns.get_mut(&conn).unwrap();
                    state.cntlid = Some(assigned);
                    push_capsule_resp(cid, u32::from(assigned), 0, ok, &mut state.tx);
                } else {
                    let enabled = self.controllers.get(&cntlid).copied().unwrap_or(false);
                    let state = self.conns.get_mut(&conn).unwrap();
                    if enabled {
                        state.cntlid = Some(cntlid);
                        push_capsule_resp(cid, 0, 0, ok, &mut state.tx);
                    } else {
                        push_capsule_resp(cid, 0, 0, (1, 0x82), &mut state.tx);
                    }
                }
            }
            (OPC_FABRICS, FCTYPE_PROPERTY_GET) => {
                let offset = u32_at(sqe, 44);
                let cntlid = self.conns[&conn].cntlid;
                let enabled =
                    cntlid.and_then(|c| self.controllers.get(&c).copied()).unwrap_or(false);
                let value = match offset {
                    // MQES, CSS NVM (bit 37), MPSMIN 0
                    PROP_CAP => u64::from(MQES) | (1u64 << 37),
                    PROP_CSTS => u64::from(enabled),
                    other => panic!("unexpected property get {other:#x}"),
                };
                let state = self.conns.get_mut(&conn).unwrap();
                push_capsule_resp(cid, value as u32, (value >> 32) as u32, ok, &mut state.tx);
            }
            (OPC_FABRICS, FCTYPE_PROPERTY_SET) => {
                assert_eq!(u32_at(sqe, 44), PROP_CC);
                let value = u32_at(sqe, 48);
                let cntlid = self.conns[&conn].cntlid.expect("admin queue has cntlid");
                self.controllers.insert(cntlid, (value & 1) == 1);
                let state = self.conns.get_mut(&conn).unwrap();
                push_capsule_resp(cid, 0, 0, ok, &mut state.tx);
            }
            (OPC_IDENTIFY, _) => {
                let mut identify = [0u8; 4096];
                let state = self.conns.get_mut(&conn).unwrap();
                if sqe[40] == 1 {
                    // Identify Controller: MDTS = 6 (256 KiB), IOCCSZ = (IN_CAPSULE + 64) / 16
                    identify[77] = 6;
                    let ioccsz = (IN_CAPSULE_SIZE + 64) / 16;
                    identify[1792..1796].copy_from_slice(&ioccsz.to_le_bytes());
                    Self::push_c2h(&mut state.tx, cid, &identify, false);
                } else {
                    // Identify Namespace
                    identify[..8].copy_from_slice(&NSZE.to_le_bytes());
                    identify[128 + 2] = LBA_SIZE.trailing_zeros() as u8;
                    Self::push_c2h(&mut state.tx, cid, &identify, true);
                }
            }
            (OPC_KEEP_ALIVE, _) => {
                let state = self.conns.get_mut(&conn).unwrap();
                push_capsule_resp(cid, 0, 0, ok, &mut state.tx);
            }
            (OPC_READ, _) => {
                let nlb = u16_at(sqe, 48) as usize + 1;
                let len = nlb * LBA_SIZE;
                assert!(len <= self.read_payload.len(), "read length {len} exceeds payload buffer");
                let payload = &self.read_payload[..len];
                let state = self.conns.get_mut(&conn).unwrap();
                Self::push_c2h(&mut state.tx, cid, payload, true);
            }
            (OPC_WRITE, _) => {
                let nlb = u16_at(sqe, 48) as usize + 1;
                let len = nlb * LBA_SIZE;
                let state = self.conns.get_mut(&conn).unwrap();
                if sqe[39] == 0x01 {
                    assert_eq!(data.len(), len, "in-capsule write length");
                    push_capsule_resp(cid, 0, 0, ok, &mut state.tx);
                } else {
                    assert!(data.is_empty(), "R2T write carries no in-capsule data");
                    state.r2t_writes.insert(cid, (len, 0));
                    pdu_header(PDU_R2T, 0, 24, 0, 24, &mut state.tx);
                    state.tx.extend_from_slice(&cid.to_le_bytes());
                    state.tx.extend_from_slice(&cid.wrapping_add(100).to_le_bytes());
                    state.tx.extend_from_slice(&0u32.to_le_bytes());
                    state.tx.extend_from_slice(&(len as u32).to_le_bytes());
                    state.tx.extend_from_slice(&[0; 4]);
                }
            }
            other => panic!("unexpected NVMe/TCP command {other:?}"),
        }
    }
}

fn drain_server_reads<P: PacketIo>(
    net: &mut Network<P>,
    conn: ConnId,
    read_buf: &mut [u8],
    target: &mut FakeNvmeTarget,
) {
    if target.conns.get(&conn).is_none_or(|state| state.close != CloseState::Open) {
        return;
    }
    loop {
        match net.try_read(conn, read_buf) {
            Ok(ReadOutcome::Data { len, .. }) => {
                target.receive(conn, &read_buf[..len]);
            }
            Ok(ReadOutcome::Eof) => {
                target.conns.get_mut(&conn).unwrap().close = CloseState::PeerEof;
                break;
            }
            Ok(ReadOutcome::EmptyBuffer)
            | Err(ntcp_native::Error::WouldBlock(_))
            | Err(ntcp_native::Error::ConnectionClosed(_)) => break,
            Err(e) => panic!("server try_read failed: {e}"),
        }
    }
}

fn flush_server_writes<P: PacketIo>(net: &mut Network<P>, target: &mut FakeNvmeTarget) {
    for (&conn, state) in &mut target.conns {
        while !state.pending_tx().is_empty() {
            match net.try_write(conn, state.pending_tx(), WriteOptions::default()) {
                Ok(receipt) if receipt.accepted > 0 => {
                    state.advance_tx(receipt.accepted);
                    let _ = net.push(conn, net.now());
                }
                Ok(_)
                | Err(ntcp_native::Error::WouldBlock(_))
                | Err(ntcp_native::Error::ConnectionClosed(_)) => break,
                Err(e) => panic!("server try_write failed: {e}"),
            }
        }
        if state.close == CloseState::PeerEof && state.pending_tx().is_empty() {
            net.close(conn).expect("close after sending all responses");
            state.close = CloseState::Closing;
        }
    }
}

struct MemoryLink<'a> {
    rx: &'a RefCell<VecDeque<Vec<u8>>>,
    tx: &'a RefCell<VecDeque<Vec<u8>>>,
}

impl PacketIo for MemoryLink<'_> {
    fn layer(&self) -> PacketLayer {
        PacketLayer::Ip
    }

    fn receive(&mut self, out: &mut [u8]) -> std::io::Result<Option<usize>> {
        Ok(self.rx.borrow_mut().pop_front().map(|packet| {
            out[..packet.len()].copy_from_slice(&packet);
            packet.len()
        }))
    }

    fn transmit(&mut self, packet: &[u8]) -> std::io::Result<TxOutcome> {
        self.tx.borrow_mut().push_back(packet.to_vec());
        Ok(TxOutcome::Submitted)
    }
}

#[test]
fn nvme_tcp_half_close_drains_pending_responses() {
    let (to_server, to_client) = (RefCell::default(), RefCell::default());
    let network = |ip: Ipv4Addr, rx, tx| {
        let mut config = NetworkConfig::new(ip.into(), 1500);
        config.tcp.max_connections = 1;
        Network::new(config, MemoryLink { rx, tx }, [0x5A; 32], 0).unwrap()
    };
    let mut server = network(SERVER_IP, &to_server, &to_client);
    let mut client = network(CLIENT_IP, &to_client, &to_server);
    let listener = server.listen(SERVER_PORT, 1).unwrap();
    // Only the first response and part of the second fit before the next ACK.
    server.set_listener_send_buffer(listener, 32).unwrap();
    let host = client.connect((SERVER_IP, SERVER_PORT).into()).unwrap();
    for _ in 0..8 {
        client.drive(0, WORK_BUDGET).unwrap();
        server.drive(0, WORK_BUDGET).unwrap();
        if server.acceptable(listener).unwrap() {
            break;
        }
    }
    let conn = server.accept(listener).expect("TCP handshake completed");
    let mut target = FakeNvmeTarget::new();
    target.add_conn(conn);

    let mut commands = Vec::new();
    let mut expected = Vec::new();
    for cid in [11u16, 12] {
        pdu_header(PDU_CAPSULE_CMD, 0, 72, 0, 72, &mut commands);
        let mut sqe = [0; 64];
        sqe[0] = OPC_KEEP_ALIVE;
        sqe[2..4].copy_from_slice(&cid.to_le_bytes());
        commands.extend_from_slice(&sqe);
        push_capsule_resp(cid, 0, 0, (0, 0), &mut expected);
    }
    let written = client.try_write(host, &commands, WriteOptions::default()).unwrap();
    assert_eq!(written.accepted, commands.len());
    client.push(host, 0).unwrap();
    server.drive(0, WORK_BUDGET).unwrap();
    let mut buf = [0; 256];
    drain_server_reads(&mut server, conn, &mut buf, &mut target);
    assert_eq!(target.conns[&conn].pending_tx(), expected);

    client.shutdown_write(host).unwrap();
    client.push(host, 0).unwrap();
    server.drive(0, WORK_BUDGET).unwrap();
    drain_server_reads(&mut server, conn, &mut buf, &mut target);
    assert!(target.conns[&conn].close == CloseState::PeerEof);
    flush_server_writes(&mut server, &mut target);
    assert_eq!(target.conns[&conn].pending_tx(), &expected[32..]);

    let mut received = Vec::new();
    let mut eof = false;
    let mut events = [Event::NetworkStopped; 8];
    for now in (1_000..=1_000_000).step_by(1_000) {
        client.drive(now, WORK_BUDGET).unwrap();
        loop {
            match client.try_read(host, &mut buf) {
                Ok(ReadOutcome::Data { len, .. }) => received.extend_from_slice(&buf[..len]),
                Ok(ReadOutcome::Eof) => {
                    eof = true;
                    break;
                }
                Err(ntcp_native::Error::WouldBlock(_)) => break,
                other => panic!("unexpected client read: {other:?}"),
            }
        }
        server.drive(now, WORK_BUDGET).unwrap();
        let report = server.drain_events(&mut events);
        for &event in &events[..report.written] {
            if let Event::Closed { connection, reason } = event {
                assert_eq!(connection, conn);
                assert_eq!(reason, Some(ntcp_native::CloseReason::Normal));
                assert!(eof, "client must receive FIN before the server's normal close");
                assert_eq!(received, expected);
                return;
            }
        }
        flush_server_writes(&mut server, &mut target);
    }
    panic!("server did not receive the final ACK");
}

#[test]
fn nvme_tcp_memif_server_helper() {
    if env::var(HELPER_ENV).ok().as_deref() != Some("server") {
        return;
    }

    let sock = env::var(SOCKET_ENV).expect("socket env");
    let prefix = env::var(PREFIX_ENV).expect("prefix env");
    let tcp_port: u16 = env::var(PORT_ENV).expect("port env").parse().expect("port");
    let cpu: usize = env::var(CPU_ENV).expect("cpu env").parse().expect("cpu");

    let device = format!("net_memif,role=server,socket={sock}");
    let eal_args = vec![
        "--vdev".to_string(),
        device.clone(),
        "--no-pci".to_string(),
        format!("--lcores=0@{cpu}"),
        "--no-huge".to_string(),
        "-m".to_string(),
        "512".to_string(),
        "--file-prefix".to_string(),
        prefix,
    ];
    let eal = Eal::init(eal_args).expect("server Eal::init");

    let mut port_config = PortConfig::new(device);
    port_config.queues = 1;
    port_config.mtu = 1500;
    port_config.isolate = false;
    let port = Port::start(eal, port_config).expect("server Port::start");
    let mac = port.mac_address().expect("server mac_address");

    let queue = port.take_queue(0).expect("server take_queue").attach().expect("server attach");

    let mut config = NetworkConfig::new(IpAddr::V4(SERVER_IP), 1500);
    config.tcp.max_connections = 16;
    config.tcp.connection.timebase.units_per_second = UNITS_PER_SECOND;
    let (low, pressure, max) = NetworkConfig::memory_cap_for(512 << 20);
    config.tcp.buffer_low_bytes = Some(low);
    config.tcp.buffer_pressure_bytes = Some(pressure);
    config.tcp.max_buffer_bytes = max;
    config.link = Link::Ethernet {
        local_mac: mac,
        next_hop: EthernetNextHop::Arp { prefix_len: 24, gateway: None },
    };

    let secret = [0x5Au8; 32];
    let mut net = Network::new(config, queue, secret, time_ns()).expect("server Network::new");
    let listener = net.listen(tcp_port, 16).expect("server listen");

    println!("SERVER_READY");
    let _ = std::io::stdout().flush();

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut events = vec![Event::NetworkStopped; 64];
    let mut read_buf = vec![0u8; 65536];
    let mut target = FakeNvmeTarget::new();
    let mut accepted_any = false;
    let mut closed_all = false;

    while Instant::now() < deadline {
        net.drive(time_ns(), WORK_BUDGET).expect("server drive");

        let report = net.drain_events(&mut events);
        for &event in &events[..report.written] {
            match event {
                Event::Acceptable(l) if l == listener => {
                    while let Ok(conn) = net.accept(listener) {
                        accepted_any = true;
                        target.add_conn(conn);
                    }
                }
                Event::Readable(conn) => {
                    drain_server_reads(&mut net, conn, &mut read_buf, &mut target);
                }
                Event::Closed { connection, .. } => {
                    target.remove_conn(connection);
                    if accepted_any && target.is_empty() {
                        closed_all = true;
                    }
                }
                _ => {}
            }
        }

        flush_server_writes(&mut net, &mut target);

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

    assert!(accepted_any, "server never accepted an NVMe/TCP client connection");
    assert!(closed_all, "server connections did not cleanly close before deadline");
    drop(net);
    drop(port);
}

/// The xylem profile of an NVMe/TCP client on the memif port at `sock`
#[allow(clippy::too_many_arguments)]
fn client_profile(
    name: &str,
    mtu: u16,
    sock: &std::path::Path,
    client_cpu: usize,
    cli_prefix: &str,
    connections_per_thread: usize,
    max_pending_per_connection: usize,
    block_size: u32,
    read_percent: u8,
    rx_desc: Option<u16>,
    results: &std::path::Path,
) -> String {
    format!(
        r#"[experiment]
name = "{name}"
duration = "400ms"

[ntcp]
backend = "dpdk"
mtu = {mtu}

[ntcp.dpdk]
device = "net_memif,role=client,socket={sock}"
eal_args = ["--no-huge", "-m", "512", "--no-pci", "--lcores=0@{client_cpu}", "--file-prefix", "{cli_prefix}"]
local_ips = ["{client_ip}"]
prefix_len = 24
{rx_desc}
[[traffic_groups]]
name = "nvme"
protocol = "nvme-tcp"
transport = "ntcp"
target = "{server_ip}:{server_port}"
threads = [{client_cpu}]
connections_per_thread = {connections_per_thread}
max_pending_per_connection = {max_pending_per_connection}
traffic_policy = {{ type = "closed-loop" }}
protocol_config = {{ subnqn = "{subnqn}", block_size = {block_size}, read_percent = {read_percent} }}

[output]
format = "json"
file = "{results}"
"#,
        sock = sock.display(),
        client_ip = CLIENT_IP,
        server_ip = SERVER_IP,
        server_port = SERVER_PORT,
        subnqn = SUBNQN,
        rx_desc = rx_desc.map_or_else(String::new, |n| format!("rx_desc = {n}\n")),
        results = results.display(),
    )
}

fn run_nvme_memif_case(
    name: &str,
    connections_per_thread: usize,
    max_pending_per_connection: usize,
    block_size: u32,
    read_percent: u8,
    rx_desc: Option<u16>,
) {
    if env::var(HELPER_ENV).is_ok() {
        return;
    }

    let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();

    // The last CPUs: the workers of the other CLI tests run on the first
    let cpus = allowed_cpus();
    let server_cpu = cpus[cpus.len() - 1];
    let client_cpu = cpus[cpus.len().saturating_sub(2)];

    let tmp_dir = short_tempdir();
    let sock_path = tmp_dir.path().join("m.sock");
    let srv_prefix = format!("xnm-s-{pid}-{seq}");
    let cli_prefix = format!("xnm-c-{pid}-{seq}");
    let exe = env::current_exe().expect("current_exe");

    let mut server = ChildGuard::new(
        Command::new(&exe)
            .args(["--exact", "nvme_tcp_memif_server_helper", "--nocapture"])
            .env(HELPER_ENV, "server")
            .env(SOCKET_ENV, &sock_path)
            .env(PREFIX_ENV, &srv_prefix)
            .env(PORT_ENV, SERVER_PORT.to_string())
            .env(CPU_ENV, server_cpu.to_string())
            .env("XDG_RUNTIME_DIR", tmp_dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn NVMe/TCP memif server helper"),
    );

    let server_stdout = server.take_stdout().expect("server stdout");
    let mut reader = BufReader::new(server_stdout);
    let mut ready = false;
    let mut line = String::new();
    while reader.read_line(&mut line).expect("read server stdout") > 0 {
        if line.trim() == "SERVER_READY" {
            ready = true;
            break;
        }
        line.clear();
    }
    assert!(ready, "{name}: server failed before printing SERVER_READY");

    let results_path = tmp_dir.path().join("results.json");
    let profile_path = tmp_dir.path().join("profile.toml");
    let profile_toml = client_profile(
        name,
        1500,
        &sock_path,
        client_cpu,
        &cli_prefix,
        connections_per_thread,
        max_pending_per_connection,
        block_size,
        read_percent,
        rx_desc,
        &results_path,
    );
    std::fs::write(&profile_path, &profile_toml).expect("write profile.toml");

    let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile_path)
        .env_remove("XYLEM_NTCP_COUNTERS")
        .env("RUST_LOG", "info")
        .env("XDG_RUNTIME_DIR", tmp_dir.path())
        .output()
        .expect("run xylem binary");

    let server_status = server.wait().expect("wait server helper");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{name}: xylem exited with {}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    assert!(
        server_status.success(),
        "{name}: server helper exited with {server_status}\nxylem stderr:\n{stderr}"
    );

    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&results_path).expect("read results.json"))
            .expect("parse results.json");

    assert_eq!(json["verdict"], "pass", "{name}: unexpected verdict in {json}");
    assert!(
        !stderr.contains("ntcp_counters epoch_ms=") && !stdout.contains("ntcp_counters epoch_ms=")
    );
    let worker = &json["worker_threads"][0];
    let counters = &worker["ntcp_counters"];
    for flag in [
        "fast_path_supported_start",
        "fast_path_active_start",
        "fast_path_supported_end",
        "fast_path_active_end",
    ] {
        assert!(counters[flag].is_boolean(), "{counters}");
    }
    let accepted = counters["tx_accepted_writes"].as_u64().unwrap();
    let fast = counters["tx_fast_writes"].as_u64().unwrap();
    assert!(accepted > 0 && fast <= accepted, "{counters}");
    assert!(counters["tx_fast_wire_packets"].is_u64());
    let fraction = counters["tx_fast_write_fraction"].as_f64().unwrap();
    assert!((fraction - fast as f64 / accepted as f64).abs() <= f64::EPSILON);
    for reason in ntcp_native::FastPathRxFallbackReason::ALL {
        assert!(counters["rx_fallbacks"][reason.name()].is_u64());
    }
    for reason in ntcp_native::FastPathTxFallbackReason::ALL {
        assert!(counters["tx_fallbacks"][reason.name()].is_u64());
    }
    assert!(counters["native_fallbacks"]["rx_native_non_fast"].is_u64());
    assert!(counters["tcp"]["out_segments"].as_u64().unwrap() > 0, "{counters}");
    assert!(counters["tcp"]["retransmitted_segments"].is_u64(), "{counters}");
    let requests = &json["global"]["requests"];
    let completed = requests["completed"].as_u64().expect("completed count");
    let errors = requests["errors"].as_u64().expect("errors count");
    let failed = requests["failed"].as_u64().expect("failed count");
    let timed_out = requests["timed_out"].as_u64().expect("timed_out count");
    assert!(completed > 0, "{name}: expected completed > 0, got {requests}");
    assert_eq!(errors, 0, "{name}: expected errors == 0, got {requests}");
    assert_eq!(failed, 0, "{name}: expected failed == 0, got {requests}");
    assert_eq!(timed_out, 0, "{name}: expected timed_out == 0, got {requests}");
    assert_connection_bytes(name, &json, connections_per_thread, block_size, read_percent);
    assert_operations(name, &json, read_percent);
    assert_rx_desc(name, worker, &stdout, rx_desc);
    eprintln!(
        "{name}: verdict=pass completed={completed} errors={errors} (conns={connections_per_thread}, in_flight={max_pending_per_connection}, block={block_size}, read={read_percent}%)"
    );
}

/// Check the worker's RX ring report: the configured count, null for
/// ntcp's default, and no effective one, since DPDK 26.03's memif has no
/// rx_queue_info_get. memif ignores the count it is given
/// (memif_rx_queue_setup's nb_rx_desc is unused): its ring holds
/// 2^rsize descriptors, 1024 by default, whatever rx_desc asks for. The
/// port's start line logs both, and a configured count warns that the
/// ring it got is unknown.
fn assert_rx_desc(name: &str, worker: &serde_json::Value, log: &str, rx_desc: Option<u16>) {
    assert_eq!(
        worker["dpdk_rx_desc"],
        serde_json::json!({ "configured": rx_desc, "effective": null }),
        "{name}: {worker}"
    );
    let configured = rx_desc.map_or_else(|| "default(1024)".to_string(), |n| n.to_string());
    let start = format!("rx_desc={configured} effective_rx_desc=unreported");
    assert!(log.contains(&start), "{name}: no {start:?} in the log:\n{log}");
    let warning = "but its PMD reports no RX queue's descriptors";
    match rx_desc {
        Some(n) => {
            let warning = format!("has ntcp.dpdk.rx_desc = {n}, {warning}");
            assert!(log.contains(&warning), "{name}: no {warning:?} in the log:\n{log}");
        }
        None => assert!(!log.contains(warning), "{name}: {log}"),
    }
    eprintln!("{name}: dpdk_rx_desc {}", worker["dpdk_rx_desc"]);
}

/// Check the byte counts of the run's connections, the I/O queues and their
/// controller's admin queue: each one's totals hold its window, and every
/// request moved its block, a read's data in and a write's out, in the
/// connections' totals, and inside their windows if it completed in the
/// window (`total_requests`; `requests.completed` adds the drain's)
fn assert_connection_bytes(
    name: &str,
    json: &serde_json::Value,
    connections_per_thread: usize,
    block_size: u32,
    read_percent: u8,
) {
    let group = &json["traffic_groups"][0];
    let connections = group["connection_addrs"].as_array().expect("connection_addrs");
    assert_eq!(connections.len(), connections_per_thread + 1, "{name}: {connections:?}");
    let count = |connection: &serde_json::Value, key: &str| {
        connection[key]
            .as_u64()
            .unwrap_or_else(|| panic!("{name}: no {key} in {connection}"))
    };
    for connection in connections {
        for direction in ["sent", "received"] {
            let total = count(connection, &format!("bytes_{direction}"));
            let window = count(connection, &format!("window_bytes_{direction}"));
            assert!(total >= window, "{name}: {connection}");
        }
    }
    let sum = |key: &str| connections.iter().map(|connection| count(connection, key)).sum::<u64>();
    // A run of reads only moves its blocks in; a mixed one both ways
    let moved = |prefix: &str| match read_percent {
        100 => sum(&format!("{prefix}received")),
        _ => sum(&format!("{prefix}sent")) + sum(&format!("{prefix}received")),
    };
    let block = u64::from(block_size);
    let in_window = group["stats"]["total_requests"].as_u64().expect("total_requests");
    let completed = group["stats"]["requests"]["completed"].as_u64().expect("completed");
    assert!(in_window > 0 && completed >= in_window, "{name}: {group}");
    let window = moved("window_bytes_");
    assert!(window >= in_window * block, "{name}: {window} B for {in_window} blocks");
    let total = moved("bytes_");
    assert!(total >= completed * block, "{name}: {total} B for {completed} blocks");
    eprintln!(
        "{name}: window {window} B >= {in_window} x {block} B, total {total} B >= {completed} x {block} B"
    );
}

/// Check the group's reads and writes: they partition its requests, each
/// that ran has latency percentiles, and a mixed run ran both
fn assert_operations(name: &str, json: &serde_json::Value, read_percent: u8) {
    let group = &json["traffic_groups"][0];
    let operations = group["operations"].as_array().expect("operations");
    let names: Vec<_> = operations.iter().map(|operation| &operation["name"]).collect();
    assert_eq!(names, ["read", "write"], "{name}: {operations:?}");
    // One group: every group's operations are its operations
    assert_eq!(json["global"]["operations"], group["operations"], "{name}");
    let count = |value: &serde_json::Value, key: &str| {
        value[key].as_u64().unwrap_or_else(|| panic!("{name}: no {key} in {value}"))
    };
    let sum = |key: &str| operations.iter().map(|operation| count(operation, key)).sum::<u64>();
    assert_eq!(sum("completed"), count(&group["stats"]["requests"], "completed"), "{name}");
    assert_eq!(sum("total_requests"), count(&group["stats"], "total_requests"), "{name}");
    let samples = operations.iter().map(|operation| count(&operation["latency"], "sample_count"));
    assert_eq!(
        samples.sum::<u64>(),
        count(&group["stats"]["latency"], "sample_count"),
        "{name}"
    );
    let (reads, writes) = (count(&operations[0], "completed"), count(&operations[1], "completed"));
    match read_percent {
        100 => assert_eq!(writes, 0, "{name}: {operations:?}"),
        _ => assert!(reads > 0 && writes > 0, "{name}: {operations:?}"),
    }
    for operation in operations.iter().filter(|operation| count(operation, "completed") > 0) {
        let latency = &operation["latency"];
        assert!(count(latency, "sample_count") > 0, "{name}: {operation}");
        assert!(count(latency, "percentile_sample_count") > 0, "{name}: {operation}");
        let us = |key: &str| latency[key].as_f64().unwrap_or_else(|| panic!("{name}: {key}"));
        assert!(0.0 < us("p50_us") && us("p50_us") <= us("p99_us"), "{name}: {operation}");
        // An HDR percentile is its bin's highest value, which may pass the max
        assert!(us("p99_us") <= us("p999_us"), "{name}: {operation}");
        assert!(us("p999_us") <= us("max_us") * 1.001, "{name}: {operation}");
        assert!(operation["throughput_rps"].as_f64().unwrap() > 0.0, "{name}: {operation}");
        eprintln!(
            "{name}: {} completed={} p50={:.1}us p99={:.1}us",
            operation["name"],
            count(operation, "completed"),
            us("p50_us"),
            us("p99_us")
        );
    }
    eprintln!("{name}: operations {}", group["operations"]);
}

/// memif takes frames of at most 1518 bytes (DPDK 26.03's memif reports
/// max_rx_pktlen RTE_ETHER_MAX_LEN), so it cannot carry MTU 9000: xylem
/// refuses to start the port, naming both sizes, before it configures it or
/// allocates a pool, where ethdev would refuse the MTU with EINVAL
#[test]
fn memif_refuses_mtu_9000_before_starting_the_port() {
    if env::var(HELPER_ENV).is_ok() {
        return;
    }

    let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    let cpus = allowed_cpus();
    let client_cpu = cpus[cpus.len().saturating_sub(2)];
    let tmp_dir = short_tempdir();
    let sock_path = tmp_dir.path().join("m.sock");
    let results_path = tmp_dir.path().join("results.json");
    let profile_path = tmp_dir.path().join("profile.toml");
    let profile_toml = client_profile(
        "nvme-mtu-9000",
        9000,
        &sock_path,
        client_cpu,
        &format!("xnm-c-{}-{seq}", std::process::id()),
        1,
        8,
        65536,
        0,
        None,
        &results_path,
    );
    std::fs::write(&profile_path, &profile_toml).expect("write profile.toml");

    let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile_path)
        .env("XDG_RUNTIME_DIR", tmp_dir.path())
        .output()
        .expect("run xylem binary");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "stderr:\n{stderr}");
    let refusal = format!(
        "ntcp.mtu 9000 makes 9018-byte frames, but DPDK port net_memif,role=client,socket={} \
         receives frames of at most 1518 bytes (max_rx_pktlen)",
        sock_path.display()
    );
    assert!(stderr.contains(&refusal), "no {refusal:?} in stderr:\n{stderr}");
    assert!(!stderr.contains("rte_eth_dev_configure"), "stderr:\n{stderr}");
    assert!(!results_path.exists());
}

/// A port that refuses its rx_desc fails the run naming it: memif takes any
/// count (its ring is 2^rsize), but ntcp's `Port::start` refuses 65535
/// descriptors, which leave the default pool of 16383 mbufs none, after
/// configuring the port and before it sets up a queue
#[test]
fn memif_names_rx_desc_when_the_port_refuses_it() {
    if env::var(HELPER_ENV).is_ok() {
        return;
    }

    let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    let cpus = allowed_cpus();
    let client_cpu = cpus[cpus.len().saturating_sub(2)];
    let tmp_dir = short_tempdir();
    let sock_path = tmp_dir.path().join("m.sock");
    let results_path = tmp_dir.path().join("results.json");
    let profile_path = tmp_dir.path().join("profile.toml");
    let profile_toml = client_profile(
        "nvme-rx-desc-refused",
        1500,
        &sock_path,
        client_cpu,
        &format!("xnm-c-{}-{seq}", std::process::id()),
        1,
        8,
        4096,
        100,
        Some(u16::MAX),
        &results_path,
    );
    std::fs::write(&profile_path, &profile_toml).expect("write profile.toml");

    let output = Command::new(env!("CARGO_BIN_EXE_xylem"))
        .arg("-P")
        .arg(&profile_path)
        .env("XDG_RUNTIME_DIR", tmp_dir.path())
        .output()
        .expect("run xylem binary");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "stderr:\n{stderr}");
    let refusal = format!(
        "start DPDK port net_memif,role=client,socket={} with ntcp.dpdk.rx_desc = 65535: \
         mbufs_per_queue 16383 must exceed rx_desc 65535 + tx_desc 1024",
        sock_path.display()
    );
    assert!(stderr.contains(&refusal), "no {refusal:?} in stderr:\n{stderr}");
    assert!(!results_path.exists());
}

#[test]
fn memif_nvme_tcp_1conn_8inflight_4k_read() {
    run_nvme_memif_case("nvme-1c-8q-4k-r100", 1, 8, 4096, 100, None);
}

#[test]
fn memif_nvme_tcp_1conn_8inflight_128k_read() {
    run_nvme_memif_case("nvme-1c-8q-128k-r100", 1, 8, 131072, 100, None);
}

#[test]
fn memif_nvme_tcp_2conn_16inflight_4k_read() {
    run_nvme_memif_case("nvme-2c-16q-4k-r100", 2, 16, 4096, 100, None);
}

#[test]
fn memif_nvme_tcp_2conn_16inflight_128k_read() {
    run_nvme_memif_case("nvme-2c-16q-128k-r100", 2, 16, 131072, 100, None);
}

#[test]
fn memif_nvme_tcp_2conn_16inflight_4k_rw50() {
    run_nvme_memif_case("nvme-2c-16q-4k-r50", 2, 16, 4096, 50, None);
}

/// With ntcp.dpdk.rx_desc = 256, which memif ignores (see
/// [`assert_rx_desc`])
#[test]
fn memif_nvme_tcp_1conn_8inflight_128k_rw50() {
    run_nvme_memif_case("nvme-1c-8q-128k-r50", 1, 8, 131072, 50, Some(256));
}
