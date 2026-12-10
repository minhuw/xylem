//! A correct Masstree reply stream reaches the worker in reads of every size
//! and is matched whole and in order, and the worker's request stream reaches
//! the server exactly as the protocol generated it however its writes are cut
//!
//! The fake transport plays `mtd`: it answers every request of a connection
//! in order with the bytes `mtd` sends, and hands them out in reads of random
//! lengths, from 1 byte up to the 64 KiB the receive buffer offers, many
//! ending exactly at a reply boundary. Its writes take a random leading part
//! of what the worker offers: nothing, 1 byte, a cut inside a request, up to
//! a request's end, or all of it, and a connection whose send buffer filled
//! takes nothing for the next few polls. Like ntcp's autocork, it holds what
//! it took until a flush or poll, but sends full segments at once.
//!
//! Every request byte a write takes must be the next byte the protocol
//! generated for the connection, so a request sent twice, skipped or out of
//! order fails at its stream offset. After every pass of the worker, each
//! connection must have matched exactly the replies it read whole, the last
//! one last, and await every other request it generated.

use super::*;
use crate::scheduler::UniformPolicyScheduler;
use crate::stats::SamplingPolicy;
use rand::rngs::SmallRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use std::sync::Mutex;
use xylem_common::{Request, VerificationReport};
use xylem_protocols::workload::{KeyGeneration, WeightedCommandSelector};
use xylem_protocols::{MasstreeOp, MasstreeProtocol};
use xylem_transport::{RecvOutcome, SendProgress, SendReceipt, Timestamp};

/// TCP's maximum segment size with timestamps on a 1500-byte MTU
const MSS: usize = 1448;
/// Reads of every length up to this many bytes are made
const SWEPT: usize = 2 * MSS;
const MAX_PENDING: usize = 1024;
/// The receive buffer's spare space the worker offers each read
const RECV_SPARE: usize = 64 * 1024;

/// One connection as the server sees it; reply offsets count bytes of its
/// reply stream, request offsets bytes of its request stream
#[derive(Default)]
struct Conn {
    /// Request bytes the protocol generated that no write took yet
    expected: VecDeque<u8>,
    /// The request stream offset just past each generated request no write
    /// took whole yet, with its sequence number
    request_ends: VecDeque<(u64, u16)>,
    /// Requests generated, and request bytes writes took
    generated: u64,
    taken: u64,
    /// Bytes writes took that wait for a flush
    corked: Vec<u8>,
    /// Polls left during which writes take nothing
    full_polls: u32,
    /// Whether the last write left bytes behind, and whether the worker asked
    /// polls to report the connection once it takes more
    unsent: bool,
    write_interest: bool,
    /// Request bytes not parsed yet
    inbound: Vec<u8>,
    /// Reply bytes not read yet: the stream from `read` on
    out: VecDeque<u8>,
    /// The stream offset just past each reply not read whole, with its
    /// sequence number
    ends: VecDeque<(u64, u16)>,
    /// Bytes the transport lets reads take, and bytes read
    released: u64,
    read: u64,
    /// Requests answered, and replies read whole
    answered: u64,
    replies_read: u64,
    /// Sequence number of the last reply read whole
    last_read: Option<u16>,
}

impl Conn {
    fn written(&self) -> u64 {
        self.read + self.out.len() as u64
    }

    fn generated_bytes(&self) -> u64 {
        self.taken + self.expected.len() as u64
    }
}

/// What the fake transport saw, for the test's coverage checks
#[derive(Default)]
struct Coverage {
    reads: u64,
    /// Reads that ended exactly at the end of a reply
    boundary_reads: u64,
    one_byte_reads: u64,
    longest_read: usize,
    /// Whether a read of each length up to `SWEPT` was made
    lengths: Vec<bool>,
    writes: u64,
    /// Writes that took nothing though the buffer had room, and while it
    /// was full
    would_block: u64,
    refused_full: u64,
    /// Writes that took a part of what was offered: 1 byte, a part ending
    /// inside a request, and one ending at a request's end
    one_byte_writes: u64,
    cuts_inside: u64,
    cuts_at_end: u64,
    /// Full segments sent without a flush, and flushes and polls that sent
    /// held bytes
    segments: u64,
    flushes: u64,
    /// Connections seen at their pending limit with bytes waiting to be
    /// written
    capped_blocked: u64,
}

struct Server {
    seed: u64,
    rng: SmallRng,
    conns: Vec<Conn>,
    /// The next length of the sweep over `1..=SWEPT`
    sweep: usize,
    coverage: Coverage,
}

impl Server {
    fn new(seed: u64, sweep: usize) -> Self {
        Self {
            seed,
            rng: SmallRng::seed_from_u64(seed),
            conns: Vec::new(),
            sweep,
            coverage: Coverage {
                lengths: vec![false; SWEPT + 1],
                ..Default::default()
            },
        }
    }

    /// Expect `data`, a request the protocol generated, next on `conn`
    fn generated(&mut self, conn: usize, data: &[u8]) {
        let (seq, _, len) = request(data).expect("an incomplete request was generated");
        assert_eq!(len, data.len(), "one request was generated: {data:02x?}");
        let conn = &mut self.conns[conn];
        conn.expected.extend(data);
        conn.request_ends.push_back((conn.generated_bytes(), seq));
        conn.generated += 1;
    }

    /// How many leading bytes of the `len` bytes a write offers `conn` it
    /// takes: none while the send buffer is full, and otherwise none (it
    /// just filled), 1, a random part, up to the end of one of the next
    /// requests, or all; a part may fill the buffer too
    fn write_len(&mut self, conn: usize, len: usize) -> usize {
        let coverage = &mut self.coverage;
        let c = &mut self.conns[conn];
        coverage.writes += 1;
        if c.full_polls > 0 {
            coverage.refused_full += 1;
            return 0;
        }
        let taken = match self.rng.random_range(0..100) {
            0..=9 => 0,
            10..=19 => 1,
            20..=44 => self.rng.random_range(1..=len),
            45..=59 => {
                let next = c.request_ends.partition_point(|&(end, _)| end <= c.taken);
                let k = self.rng.random_range(0..4);
                c.request_ends.get(next + k).map_or(len, |&(end, _)| (end - c.taken) as usize)
            }
            _ => len,
        }
        .min(len);
        if taken == 0 || (taken < len && self.rng.random_bool(0.5)) {
            c.full_polls = self.rng.random_range(1..=4);
        }
        if taken == 0 {
            coverage.would_block += 1;
        } else if taken < len {
            let end = c.taken + taken as u64;
            let at_end = c.request_ends.iter().any(|&(e, _)| e == end);
            coverage.cuts_at_end += u64::from(at_end);
            coverage.cuts_inside += u64::from(!at_end);
        }
        coverage.one_byte_writes += u64::from(taken == 1 && len > 1);
        taken
    }

    /// Take `data` into `conn`'s request stream, failing at the first byte
    /// that is not the next one the protocol generated
    fn take(&mut self, id: usize, data: &[u8]) {
        let seed = self.seed;
        let conn = &mut self.conns[id];
        if let Some(i) = first_difference(data, &conn.expected) {
            let offset = conn.taken + i as u64;
            let wrote = &data[i..data.len().min(i + 32)];
            let Some(&(end, seq)) = conn.request_ends.iter().find(|&&(end, _)| end > offset) else {
                panic!(
                    "seed {seed}, connection {id}: request stream offset {offset} is past every \
                     request generated; the write offered {wrote:02x?} there"
                );
            };
            let generated: Vec<_> = conn.expected.iter().skip(i).take(32).collect();
            panic!(
                "seed {seed}, connection {id}: at request stream offset {offset}, in request \
                 {seq} ending at {end}, the write offered {wrote:02x?} but the protocol \
                 generated {generated:02x?}"
            );
        }
        conn.expected.drain(..data.len());
        conn.taken += data.len() as u64;
        while conn.request_ends.front().is_some_and(|&(end, _)| end <= conn.taken) {
            conn.request_ends.pop_front();
        }
        conn.corked.extend_from_slice(data);
        let segments = conn.corked.len() / MSS * MSS;
        if segments > 0 {
            self.coverage.segments += 1;
            self.send_held(id, segments);
        }
    }

    /// Send every connection's held bytes on
    fn flush(&mut self) {
        for id in 0..self.conns.len() {
            let held = self.conns[id].corked.len();
            if held > 0 {
                self.coverage.flushes += 1;
                self.send_held(id, held);
            }
        }
    }

    /// Hand the first `len` held bytes of `conn` to the server
    fn send_held(&mut self, conn: usize, len: usize) {
        let corked = &mut self.conns[conn].corked;
        let rest = corked.split_off(len);
        let held = std::mem::replace(corked, rest);
        self.receive(conn, &held);
    }

    /// Answer the whole requests among the bytes `conn` received so far
    fn receive(&mut self, conn: usize, data: &[u8]) {
        let conn = &mut self.conns[conn];
        conn.inbound.extend_from_slice(data);
        let mut at = 0;
        while let Some((seq, cmd, len)) = request(&conn.inbound[at..]) {
            at += len;
            reply(seq, cmd, &mut conn.out);
            conn.ends.push_back((conn.written(), seq));
            conn.answered += 1;
        }
        conn.inbound.drain(..at);
    }

    /// Let reads take more of each connection's replies: all of them, some
    /// whole replies more, or some bytes more
    fn release(&mut self) {
        for conn in &mut self.conns {
            let written = conn.written();
            if conn.released == written {
                continue;
            }
            conn.released = match self.rng.random_range(0..10) {
                0..=3 => written,
                4..=6 => {
                    let next = conn.ends.partition_point(|&(end, _)| end <= conn.released);
                    let k = self.rng.random_range(0..64);
                    conn.ends.get(next + k).map_or(written, |&(end, _)| end)
                }
                _ => (conn.released + self.rng.random_range(1..=8 * MSS as u64)).min(written),
            };
        }
    }

    /// How many bytes the next read of `conn` takes: 1, the next length of
    /// the sweep, a random length up to two segments or up to the whole
    /// spare buffer, up to the end of one of the next 8 replies, or all
    ///
    /// The sweep moves on only once a read had its length.
    fn read_len(&mut self, conn: usize, readable: usize) -> usize {
        let len = match self.rng.random_range(0..100) {
            0..=9 => 1,
            10..=49 => {
                let len = self.sweep;
                if len <= readable {
                    self.sweep = self.sweep % SWEPT + 1;
                }
                len
            }
            50..=69 => self.rng.random_range(1..=SWEPT),
            70..=96 => {
                let conn = &self.conns[conn];
                let k = self.rng.random_range(0..8);
                let end = conn.ends.get(k).map_or(conn.released, |&(end, _)| end);
                (end.min(conn.released) - conn.read) as usize
            }
            97..=98 => self.rng.random_range(1..=RECV_SPARE),
            _ => readable,
        };
        len.min(readable)
    }
}

/// Where `data` first differs from the front of `expected` or runs past its
/// end
fn first_difference(data: &[u8], expected: &VecDeque<u8>) -> Option<usize> {
    let (front, back) = expected.as_slices();
    let f = data.len().min(front.len());
    let b = (data.len() - f).min(back.len());
    for (got, want, at) in [(&data[..f], &front[..f], 0), (&data[f..f + b], &back[..b], f)] {
        if got != want {
            return got.iter().zip(want).position(|(g, w)| g != w).map(|i| at + i);
        }
    }
    (f + b < data.len()).then_some(f + b)
}

/// The sequence number, command and length of the request at the front of
/// `data`, `None` while it is incomplete. Xylem writes the sequence number as
/// a u32 and the command as a u8: `[seq, cmd, ...]`.
fn request(data: &[u8]) -> Option<(u16, u8, usize)> {
    let &[array @ 0x92..=0x9f, 0xce, 0, 0, hi, lo, 0xcc, cmd, ..] = data else {
        assert!(data.len() < 8, "not a Masstree request: {:02x?}", &data[..8]);
        return None;
    };
    let mut len = 8;
    for _ in 2..array & 0x0f {
        len += value_len(data.get(len..)?)?;
    }
    Some((u16::from_be_bytes([hi, lo]), cmd, len))
}

/// The length of the msgpack value at the front of `data`, of the types
/// Masstree requests hold, `None` while it is incomplete
fn value_len(data: &[u8]) -> Option<usize> {
    let marker = *data.first()?;
    let len = match marker {
        0x00..=0x7f | 0xe0..=0xff | 0xc2 | 0xc3 => 1,
        0xcc => 2,
        0xcd => 3,
        0xce => 5,
        0xa0..=0xbf => 1 + usize::from(marker & 0x1f),
        0xd9 => 2 + usize::from(*data.get(1)?),
        0xda => 3 + usize::from(u16::from_be_bytes([*data.get(1)?, *data.get(2)?])),
        0x80..=0x8f => {
            let mut len = 1;
            for _ in 0..2 * (marker & 0x0f) {
                len += value_len(data.get(len..)?)?;
            }
            len
        }
        _ => panic!("unexpected msgpack marker {marker:#04x} in a Masstree request"),
    };
    (data.len() >= len).then_some(len)
}

/// Append `mtd`'s reply to request `seq` of command `cmd`, its integers in
/// msgpack's shortest form: a GET's 64-byte value (71 bytes in all from
/// sequence number 256 on), REPLACE's `Updated` (6), or the handshake's
/// acceptance
fn reply(seq: u16, cmd: u8, out: &mut VecDeque<u8>) {
    if cmd == 14 {
        out.extend(&[0x95, 0, 15, 0xc3, 0, 0xa3, b'B', b'a', b'g']);
        return;
    }
    out.push_back(0x93);
    match seq {
        0..=0x7f => out.push_back(seq as u8),
        0x80..=0xff => out.extend(&[0xcc, seq as u8]),
        _ => out.extend(&[0xcd, (seq >> 8) as u8, seq as u8]),
    }
    match cmd {
        2 => {
            out.extend(&[3, 0xd9, 64]);
            out.extend(&[b'x'; 64]);
        }
        8 => out.extend(&[9, 2]),
        _ => panic!("unexpected Masstree command {cmd}"),
    }
}

/// Masstree, telling the server every request it generates, in order, as
/// the bytes its connection must carry next
struct Recorded {
    protocol: MasstreeProtocol,
    server: Arc<Mutex<Server>>,
}

impl Recorded {
    fn record(&self, conn_id: usize, request: &Request<(usize, u16)>) {
        self.server.lock().unwrap().generated(conn_id, &request.data);
    }
}

// Every method `MasstreeProtocol` implements goes to it
impl Protocol for Recorded {
    type RequestId = (usize, u16);

    fn next_request(&mut self, conn_id: usize) -> Request<Self::RequestId> {
        let request = self.protocol.next_request(conn_id);
        self.record(conn_id, &request);
        request
    }

    fn next_request_in(&mut self, conn_id: usize, storage: Vec<u8>) -> Request<Self::RequestId> {
        let request = self.protocol.next_request_in(conn_id, storage);
        self.record(conn_id, &request);
        request
    }

    fn parse_response<'a>(
        &mut self,
        conn_id: usize,
        data: &'a [u8],
    ) -> anyhow::Result<Parsed<'a, Self::RequestId>> {
        self.protocol.parse_response(conn_id, data)
    }

    fn steady_request_response(&self, conn_id: usize) -> bool {
        self.protocol.steady_request_response(conn_id)
    }

    fn can_send(&self, conn_id: usize) -> bool {
        self.protocol.can_send(conn_id)
    }

    fn setup_pending(&self, conn_id: usize) -> bool {
        self.protocol.setup_pending(conn_id)
    }

    fn preload_pending(&self, conn_id: usize) -> bool {
        self.protocol.preload_pending(conn_id)
    }

    fn bind_connections(&mut self, ids: &[usize]) {
        self.protocol.bind_connections(ids)
    }

    fn verification_report(&self) -> Option<VerificationReport> {
        self.protocol.verification_report()
    }

    fn name(&self) -> &'static str {
        self.protocol.name()
    }

    fn reset(&mut self) {
        self.protocol.reset()
    }
}

#[derive(Clone)]
struct MtdFactory(Arc<Mutex<Server>>);

struct MtdGroup(Arc<Mutex<Server>>);

impl TransportFactory for MtdFactory {
    type Group = MtdGroup;

    fn create_group(&self) -> xylem_transport::Result<MtdGroup> {
        Ok(MtdGroup(self.0.clone()))
    }
}

impl ConnectionGroup for MtdGroup {
    // As ntcp's group without NIC timestamps
    fn user_timestamped_stream(&self) -> bool {
        true
    }

    fn add_connection(&mut self, _: &SocketAddr) -> xylem_transport::Result<usize> {
        let mut server = self.0.lock().unwrap();
        server.conns.push(Conn::default());
        Ok(server.conns.len() - 1)
    }

    fn send(&mut self, conn_id: usize, data: &[u8]) -> xylem_transport::Result<SendReceipt> {
        self.0.lock().unwrap().take(conn_id, data);
        Ok(SendReceipt { timestamp: Timestamp::now(), tx: None })
    }

    fn try_send(&mut self, conn_id: usize, data: &[u8]) -> xylem_transport::Result<SendProgress> {
        let server = &mut *self.0.lock().unwrap();
        let accepted = server.write_len(conn_id, data.len());
        server.take(conn_id, &data[..accepted]);
        server.conns[conn_id].unsent = accepted < data.len();
        let receipt = SendReceipt { timestamp: Timestamp::now(), tx: None };
        Ok(SendProgress { accepted, receipt })
    }

    fn set_write_interest(
        &mut self,
        conn_id: usize,
        interested: bool,
    ) -> xylem_transport::Result<()> {
        self.0.lock().unwrap().conns[conn_id].write_interest = interested;
        Ok(())
    }

    fn flush(&mut self) -> xylem_transport::Result<()> {
        self.0.lock().unwrap().flush();
        Ok(())
    }

    fn recv(&mut self, conn_id: usize, buf: &mut [u8]) -> xylem_transport::Result<RecvOutcome> {
        let server = &mut *self.0.lock().unwrap();
        let conn = &server.conns[conn_id];
        let readable = ((conn.released - conn.read) as usize).min(buf.len());
        if readable == 0 {
            return Ok(RecvOutcome::WouldBlock);
        }
        let len = server.read_len(conn_id, readable);
        let conn = &mut server.conns[conn_id];
        let (front, back) = conn.out.as_slices();
        let f = len.min(front.len());
        buf[..f].copy_from_slice(&front[..f]);
        buf[f..len].copy_from_slice(&back[..len - f]);
        conn.out.drain(..len);
        conn.read += len as u64;
        let mut boundary = false;
        while let Some(&(end, seq)) = conn.ends.front().filter(|&&(end, _)| end <= conn.read) {
            conn.ends.pop_front();
            conn.replies_read += 1;
            conn.last_read = Some(seq);
            boundary = end == conn.read;
        }
        let coverage = &mut server.coverage;
        coverage.reads += 1;
        coverage.boundary_reads += u64::from(boundary);
        coverage.one_byte_reads += u64::from(len == 1);
        coverage.longest_read = coverage.longest_read.max(len);
        if let Some(seen) = coverage.lengths.get_mut(len) {
            *seen = true;
        }
        Ok(RecvOutcome::Data { len, timestamp: Timestamp::now() })
    }

    /// Send the held bytes on, and report a random part of the connections
    /// with bytes to read or, with write interest, room to write, in random
    /// order
    fn poll(&mut self, _: Duration, ready: &mut Vec<usize>) -> xylem_transport::Result<()> {
        let server = &mut *self.0.lock().unwrap();
        let seed = server.seed;
        for (id, conn) in server.conns.iter_mut().enumerate() {
            assert_eq!(
                conn.write_interest, conn.unsent,
                "seed {seed}, connection {id}: write interest after the last write"
            );
            conn.full_polls = conn.full_polls.saturating_sub(1);
        }
        server.flush();
        server.release();
        ready.clear();
        ready.extend(
            server
                .conns
                .iter()
                .enumerate()
                .filter(|(_, c)| c.released > c.read || (c.write_interest && c.full_polls == 0))
                .map(|(id, _)| id),
        );
        if ready.len() > 1 {
            ready.shuffle(&mut server.rng);
            let keep = server.rng.random_range(1..=ready.len());
            ready.truncate(keep);
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.0.lock().unwrap().conns.len()
    }

    fn close(&mut self, _: usize) -> xylem_transport::Result<()> {
        Ok(())
    }

    fn close_all(&mut self) -> xylem_transport::Result<()> {
        Ok(())
    }
}

/// Check that each connection matched exactly the replies it read whole,
/// the last one last, and awaits every other request it generated
fn check_matched(worker: &Worker<MtdGroup, Recorded>, server: &mut Server, passes: u64) {
    let seed = server.seed;
    for (id, _, last_matched) in worker.pool.last_matched_by_connection() {
        let conn = &server.conns[id];
        let expected = conn.last_read.map(|seq| format!("{:?}", (id, seq)));
        assert_eq!(
            last_matched, expected,
            "seed {seed}, pass {passes}, connection {id}: last match after {} bytes read",
            conn.read
        );
        let state = worker.pool.get_state(id).unwrap();
        let pending = state.pending_count() as u64;
        assert_eq!(
            pending,
            conn.generated - conn.replies_read,
            "seed {seed}, pass {passes}, connection {id}: pending requests after {} bytes read",
            conn.read
        );
        server.coverage.capped_blocked +=
            u64::from(pending == MAX_PENDING as u64 && state.is_write_blocked());
    }
}

/// Run `replies` replies through `conns` connections of up to 1024
/// outstanding requests each, `get` of them GETs and the rest SETs, with
/// the transport's choices drawn from `seed` and its sweep of read lengths
/// going on from `sweep`
fn run(seed: u64, conns: usize, get: f64, replies: u64, sweep: &mut usize) -> Coverage {
    let server = Arc::new(Mutex::new(Server::new(seed, *sweep)));
    let protocol = MasstreeProtocol::with_workload_and_options(
        MasstreeOp::Get,
        KeyGeneration::random_with_seed(100_000, Some(seed)),
        64,
        "key:".into(),
        false,
        Some(seed),
        None,
    )
    .with_operations(Box::new(
        WeightedCommandSelector::with_seed(
            vec![(MasstreeOp::Get, get), (MasstreeOp::Set, 1. - get)],
            Some(seed),
        )
        .unwrap(),
    ));
    let mut stats = TupleStatsCollector::new(SamplingPolicy::Unlimited, Duration::from_secs(1));
    stats.set_keep_records(false);
    let mut worker = Worker::new(
        &MtdFactory(server.clone()),
        Recorded { protocol, server: server.clone() },
        stats,
        WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_secs(1),
            conn_count: conns,
            max_pending_per_conn: MAX_PENDING,
            drain_timeout: Duration::from_millis(20),
        },
        Box::new(UniformPolicyScheduler::closed_loop()),
    )
    .unwrap();
    worker.anchor_schedules(0);
    // A depth above one keeps the pool off its steady path, as in the
    // measured runs
    worker.bind_steady();
    assert!(!worker.pool.steady());

    let read = |server: &Server| server.conns.iter().map(|c| c.replies_read).sum::<u64>();
    let progress = |server: &Server| server.conns.iter().map(|c| c.taken + c.read).sum::<u64>();
    // Up to three receive passes per send pass, so reads outnumber sends
    let mut rng = SmallRng::seed_from_u64(!seed);
    let mut passes = 0;
    let mut max_outstanding = 0;
    let mut last_progress = 0;
    let mut idle_passes = 0;
    loop {
        let sending = read(&server.lock().unwrap()) < replies;
        if sending {
            worker.send_requests_before(timing::time_ns(), u64::MAX).unwrap();
        }
        for _ in 0..rng.random_range(1..=3) {
            if let Err(error) = worker.process_responses(Duration::ZERO) {
                panic!("seed {seed}, pass {passes}: {error}");
            }
            passes += 1;
            check_matched(&worker, &mut server.lock().unwrap(), passes);
        }
        let server = server.lock().unwrap();
        max_outstanding = server
            .conns
            .iter()
            .map(|c| c.answered - c.replies_read)
            .max()
            .unwrap()
            .max(max_outstanding);
        // Polls make room in full send buffers, so a worker that writes
        // what it queued moves on within a few passes
        let now = progress(&server);
        idle_passes = if now == last_progress {
            idle_passes + 1
        } else {
            0
        };
        last_progress = now;
        assert!(idle_passes < 1000, "seed {seed}, pass {passes}: no byte written or read");
        let done = server
            .conns
            .iter()
            .all(|c| c.expected.is_empty() && c.corked.is_empty() && c.read == c.written());
        if !sending && done {
            break;
        }
    }

    let counts = worker.stats.request_counts_global();
    let mut server = server.lock().unwrap();
    let answered: u64 = server.conns.iter().map(|c| c.answered).sum();
    let generated: u64 = server.conns.iter().map(|c| c.generated).sum();
    // The handshakes are setup requests
    assert_eq!((generated, answered), (read(&server), read(&server)), "seed {seed}");
    assert_eq!(
        (counts.sent, counts.completed, counts.errors),
        (answered - conns as u64, answered - conns as u64, 0),
        "seed {seed}"
    );
    assert_eq!(max_outstanding, MAX_PENDING as u64, "seed {seed}: pipelines never filled");
    let Coverage {
        reads,
        boundary_reads,
        one_byte_reads,
        longest_read,
        writes,
        would_block,
        refused_full,
        one_byte_writes,
        cuts_inside,
        cuts_at_end,
        capped_blocked,
        ..
    } = server.coverage;
    eprintln!(
        "seed {seed}: {answered} replies on {conns} connections in {reads} reads \
         ({boundary_reads} ending at a reply's end, {one_byte_reads} of 1 byte, \
         longest {longest_read} bytes) and {writes} writes ({would_block} would block, \
         {refused_full} refused while full, {one_byte_writes} took 1 byte, {cuts_inside} \
         cut inside a request, {cuts_at_end} at a request's end), {passes} passes, \
         {capped_blocked} times a connection at its limit waited to write"
    );
    *sweep = server.sweep;
    std::mem::take(&mut server.coverage)
}

#[test]
fn masstree_streams_cut_at_every_length_stay_whole_and_in_order() {
    let runs = [(1, 16, 0.95, 100_000), (2, 16, 0.5, 50_000), (3, 48, 0.95, 80_000)];
    let mut lengths = vec![false; SWEPT + 1];
    let mut longest = 0;
    let mut total = Coverage::default();
    let mut sweep = 1;
    for (seed, conns, get, replies) in runs {
        let coverage = run(seed, conns, get, replies, &mut sweep);
        for (seen, &now) in lengths.iter_mut().zip(&coverage.lengths) {
            *seen |= now;
        }
        longest = longest.max(coverage.longest_read);
        let Coverage { reads, boundary_reads, .. } = coverage;
        assert!(boundary_reads > reads / 10, "seed {seed}: {boundary_reads} of {reads} reads");
        total.writes += coverage.writes;
        total.would_block += coverage.would_block;
        total.refused_full += coverage.refused_full;
        total.one_byte_writes += coverage.one_byte_writes;
        total.cuts_inside += coverage.cuts_inside;
        total.cuts_at_end += coverage.cuts_at_end;
        total.segments += coverage.segments;
        total.flushes += coverage.flushes;
        total.capped_blocked += coverage.capped_blocked;
    }
    let missed: Vec<_> = (1..=SWEPT).filter(|&len| !lengths[len]).collect();
    assert!(missed.is_empty(), "no read of these lengths: {missed:?}");
    assert!(longest > 16 * MSS, "longest read {longest} bytes");
    let Coverage {
        writes,
        would_block,
        refused_full,
        one_byte_writes,
        cuts_inside,
        cuts_at_end,
        segments,
        flushes,
        capped_blocked,
        ..
    } = total;
    let cut = [would_block, refused_full, one_byte_writes, cuts_inside, cuts_at_end];
    assert!(cut.iter().all(|&n| n > writes / 50), "{cut:?} of {writes} writes");
    assert!(segments > 0 && flushes > 0, "{segments} segments, {flushes} flushes");
    assert!(capped_blocked > 0, "no connection waited to write at its pending limit");
}
