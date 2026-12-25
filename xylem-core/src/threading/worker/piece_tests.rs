//! Large driven messages go out in pieces, and requests that fall due in
//! between them go before the next one, but never inside a message
//!
//! No clock decides here: the tests put a due time between two chosen
//! writes, and count the bytes written before the request.

use super::*;
use crate::connection::test_support::{FakeFactory, FakeGroup, FakeIo};
use crate::scheduler::{Policy, PolicyScheduler};
use crate::stats::SamplingPolicy;
use crate::timing::test_clock::{self, TestClock};
use std::sync::{LazyLock, Mutex, MutexGuard};
use xylem_common::Request;

const HEADER: usize = 8;
/// Payload of a driven message: three and a half pieces, so that the last
/// one leaves room that the next message must not take
const MESSAGE: usize = DRIVEN_PIECE_BYTES * 7 / 2;
/// Messages the peer asks for on each connection, all in one read
const PULLS: usize = 8;
const PIECES: usize = 2 * PULLS * MESSAGE.div_ceil(DRIVEN_PIECE_BYTES);
const REQUEST: usize = HEADER + 8;
/// When the first requests are due, and the later one, after the clock's
/// start: neither comes by itself in a test
const FIRST_NS: u64 = 1_000_000_000;
const LATER_NS: u64 = 3_600_000_000_000;

/// Every message's payload is a slice of this from another offset
static PATTERN: LazyLock<Vec<u8>> =
    LazyLock::new(|| (0..MESSAGE + 2 * PULLS).map(|i| (i % 251) as u8).collect());

fn payload(conn: usize, seq: usize) -> &'static [u8] {
    &PATTERN[conn * PULLS + seq..][..MESSAGE]
}

fn header(kind: &[u8; 4], len: usize) -> Vec<u8> {
    [&kind[..], &(len as u32).to_le_bytes()].concat()
}

/// A protocol like NVMe/TCP writes: a `PULL` from the peer makes it send a
/// large message on the connection, and completes nothing. A reply is the
/// request's ID.
#[derive(Default)]
struct PullProtocol {
    next_id: u64,
    pulls: HashMap<usize, usize>,
    /// Payload bytes given on each connection
    given: HashMap<usize, usize>,
}

impl Protocol for PullProtocol {
    type RequestId = u64;

    fn next_request(&mut self, _: usize) -> Request<u64> {
        let id = self.next_id;
        self.next_id += 1;
        Request::measurement([&header(b"REQ ", 8)[..], &id.to_le_bytes()].concat(), id)
    }

    fn parse_response<'a>(
        &mut self,
        conn_id: usize,
        data: &'a [u8],
    ) -> anyhow::Result<Parsed<'a, u64>> {
        if data.starts_with(b"PULL") {
            *self.pulls.entry(conn_id).or_default() += 1;
            return Ok(Parsed::Absorbed(4));
        }
        let Some(id) = data.first_chunk() else {
            return Ok(Parsed::Incomplete);
        };
        Ok(Parsed::ok(8, u64::from_le_bytes(*id)))
    }

    fn drain_outbox(&mut self, conn_id: usize, outbox: &mut Outbox) {
        let end = self.pulls.get(&conn_id).copied().unwrap_or(0) * MESSAGE;
        let given = self.given.entry(conn_id).or_default();
        if outbox.room > 0 && *given < end {
            let (seq, from) = (*given / MESSAGE, *given % MESSAGE);
            if from == 0 {
                outbox.data.extend(header(b"MSG ", MESSAGE));
            }
            let len = outbox.room.min(MESSAGE - from);
            outbox.data.extend_from_slice(&payload(conn_id, seq)[from..from + len]);
            outbox.room -= len;
            *given += len;
        }
        outbox.rest = match end - *given {
            0 => Rest::Nothing,
            _ if given.is_multiple_of(MESSAGE) => Rest::WholeMessages,
            _ => Rest::OpenMessage,
        };
    }

    fn name(&self) -> &'static str {
        "Pull"
    }
    fn reset(&mut self) {}
}

/// Requests due at these times, then none
#[derive(Clone)]
struct At(VecDeque<u64>);

impl Policy for At {
    fn next_send_time(&mut self, _: u64) -> Option<u64> {
        Some(self.0.front().copied().unwrap_or(u64::MAX))
    }
    fn intended_send_time(&self) -> Option<u64> {
        self.0.front().copied()
    }
    fn on_request_sent(&mut self, _: u64) {
        self.0.pop_front();
    }
    fn reset(&mut self) {}
    fn name(&self) -> &'static str {
        "At"
    }
}

struct Lists(Vec<At>);

impl PolicyScheduler for Lists {
    fn assign_policy(&mut self, conn_id: usize) -> Box<dyn Policy> {
        Box::new(self.0[conn_id].clone())
    }
    fn name(&self) -> &'static str {
        "Lists"
    }
}

/// A worker with two connections, each with a request sent
struct Bench {
    worker: Worker<FakeGroup, PullProtocol>,
    io: Arc<Mutex<FakeIo>>,
    later_ns: u64,
    _clock: TestClock,
}

impl Bench {
    /// `later` has a second request due on it at [`LATER_NS`]
    fn new(later: Option<usize>) -> Self {
        let clock = TestClock::start();
        let start = timing::time_ns();
        let (first_ns, later_ns) = (start + FIRST_NS, start + LATER_NS);
        let at = |conn| {
            At([first_ns]
                .into_iter()
                .chain((later == Some(conn)).then_some(later_ns))
                .collect())
        };
        let mut stats = TupleStatsCollector::default();
        stats.register_group_policy(0, SamplingPolicy::Limited { max_samples: 1000, rate: 1.0 });
        let config = WorkerConfig {
            target: "127.0.0.1:1".parse().unwrap(),
            duration: Duration::from_nanos(2 * LATER_NS),
            conn_count: 2,
            max_pending_per_conn: 4,
            drain_timeout: Duration::from_secs(1),
        };
        let factory = FakeFactory::default();
        let io = factory.0.clone();
        let scheduler = Box::new(Lists(vec![at(0), at(1)]));
        let protocol = PullProtocol::default();
        let mut worker = Worker::new(&factory, protocol, stats, config, scheduler).unwrap();
        worker.reschedule_all_connections();
        test_clock::advance(Duration::from_nanos(FIRST_NS));
        assert_eq!(worker.send_requests().unwrap(), 2);
        assert_eq!(io.lock().unwrap().sent_on, [0, 1]);
        Self { worker, io, later_ns, _clock: clock }
    }

    fn io(&self) -> MutexGuard<'_, FakeIo> {
        self.io.lock().unwrap()
    }

    /// The peer asks for [`PULLS`] messages on each connection; both reads
    /// come out of the next poll
    fn pull(&self, then: impl Fn(u64) -> Vec<u8>) {
        let mut io = self.io();
        for conn in 0..2 {
            io.responses.push_back(Ok([b"PULL".repeat(PULLS), then(conn)].concat()));
        }
        io.response_ids = vec![0, 1];
    }

    /// The later request falls due now
    fn fall_due(&self) {
        let now = timing::time_ns();
        assert!(now < self.later_ns, "a poll waited though there was something to send");
        test_clock::advance(Duration::from_nanos(self.later_ns - now));
    }

    /// The run loop: due requests, then a poll that may wait
    fn round(&mut self) {
        self.worker.send_requests().unwrap();
        self.receive();
    }

    fn receive(&mut self) {
        self.worker.process_responses(Duration::from_secs(1)).unwrap();
    }

    fn writes(&self) -> usize {
        self.io().sent.len()
    }

    /// Everything written on `conn` by the first `writes` writes
    fn stream(&self, conn: usize, writes: usize) -> Vec<u8> {
        let io = self.io();
        let sent = io.sent.iter().zip(&io.sent_on).take(writes);
        let on_conn: Vec<&[u8]> =
            sent.filter(|&(_, &on)| on == conn).map(|(data, _)| &data[..]).collect();
        on_conn.concat()
    }

    /// The frames written on `conn`: `None` for a message, which must be the
    /// connection's next one, whole and unbroken, or a request's ID
    fn frames(&self, conn: usize) -> Vec<Option<u64>> {
        let stream = self.stream(conn, usize::MAX);
        let (frames, open) = parse(conn, &stream);
        assert!(!open, "connection {conn} ends inside a frame");
        frames
    }
}

/// The whole frames of a connection's stream, and whether it ends inside one
fn parse(conn: usize, mut stream: &[u8]) -> (Vec<Option<u64>>, bool) {
    let mut frames = Vec::new();
    let mut seq = 0;
    while let Some((header, rest)) = stream.split_at_checked(HEADER) {
        let len = u32::from_le_bytes(header[4..].try_into().unwrap()) as usize;
        let Some((body, rest)) = rest.split_at_checked(len) else {
            break;
        };
        match &header[..4] {
            b"REQ " => frames.push(Some(u64::from_le_bytes(body.try_into().unwrap()))),
            b"MSG " => {
                assert!(body == payload(conn, seq), "message {seq} on connection {conn}");
                seq += 1;
                frames.push(None);
            }
            other => panic!("no frame starts with {other:?} on connection {conn}"),
        }
        stream = rest;
    }
    (frames, !stream.is_empty())
}

/// A connection's frames: its first request, then its messages, with
/// `later` after the first `n` of them
fn expected(conn: usize, later: Option<usize>) -> Vec<Option<u64>> {
    let mut frames = vec![None; PULLS];
    if let Some(n) = later {
        frames.insert(n, Some(2));
    }
    frames.insert(0, Some(conn as u64));
    frames
}

#[test]
fn a_due_request_waits_for_one_piece_or_for_the_end_of_its_connections_message() {
    let (mut most_other, mut most_same) = (0, 0);
    for conn in 0..2 {
        // The request falls due right after the look for due ones that
        // precedes piece `at`, the worst moment
        for at in 0..PIECES {
            let mut bench = Bench::new(Some(conn));
            bench.pull(|_| Vec::new());
            for _ in 0..at {
                bench.round();
            }
            assert_eq!(bench.writes(), 2 + at, "one piece a round");
            bench.worker.send_requests().unwrap();
            bench.fall_due();
            bench.receive();
            let after_piece = bench.writes();
            assert_eq!(after_piece, 2 + at + 1);
            let (_, waits) = parse(conn, &bench.stream(conn, after_piece));
            for _ in at..PIECES {
                bench.round();
            }
            assert!(!bench.worker.pool.has_owing());

            let request = [&header(b"REQ ", 8)[..], &2u64.to_le_bytes()].concat();
            let io = bench.io();
            let sent_at = io.sent.iter().position(|data| *data == request).unwrap();
            let ahead: usize = io.sent[2 + at..sent_at].iter().map(Vec::len).sum();
            if waits {
                // Only its own connection's message goes ahead of it
                assert!(io.sent_on[after_piece..=sent_at].iter().all(|&on| on == conn));
                assert!(ahead <= HEADER + MESSAGE, "{ahead} bytes ahead at piece {at}");
                most_same = most_same.max(ahead);
            } else {
                assert_eq!(sent_at, after_piece, "piece {at}");
                assert!(ahead <= HEADER + DRIVEN_PIECE_BYTES, "{ahead} bytes ahead at piece {at}");
                most_other = most_other.max(ahead);
            }
            drop(io);
            // Whole messages, in order, with the request between two of them
            let frames = bench.frames(conn);
            let later = frames.iter().position(|&frame| frame == Some(2)).unwrap();
            assert_eq!(frames, expected(conn, Some(later - 1)));
            assert_eq!(bench.frames(1 - conn), expected(1 - conn, None));
        }
    }
    assert_eq!((most_other, most_same), (HEADER + DRIVEN_PIECE_BYTES, HEADER + MESSAGE));
}

#[test]
fn without_a_due_request_the_stream_and_its_byte_count_are_those_of_whole_messages() {
    let mut bench = Bench::new(None);
    bench.pull(|_| Vec::new());
    for _ in 0..PIECES {
        bench.round();
    }
    assert!(!bench.worker.pool.has_owing());
    for conn in 0..2 {
        let mut whole = [&header(b"REQ ", 8)[..], &(conn as u64).to_le_bytes()].concat();
        for seq in 0..PULLS {
            whole.extend(header(b"MSG ", MESSAGE));
            whole.extend_from_slice(payload(conn, seq));
        }
        assert!(bench.stream(conn, usize::MAX) == whole, "connection {conn}");
    }
    let tx_bytes: u64 = bench.worker.stats.entries().map(|(_, entry)| entry.tx_bytes).sum();
    assert_eq!(tx_bytes, (2 * (REQUEST + PULLS * (HEADER + MESSAGE))) as u64);
    // No poll waited while there was a piece left to send
    let io = bench.io();
    assert!(io.timeouts[1..].iter().all(Duration::is_zero), "{:?}", io.timeouts);
}

#[test]
fn nothing_is_polled_or_read_between_two_pieces_of_one_message() {
    let mut bench = Bench::new(None);
    bench.pull(|_| Vec::new());
    let polls = |bench: &Bench| bench.io().timeouts.len();
    for piece in 0..PIECES {
        let open = (0..2).any(|conn| parse(conn, &bench.stream(conn, usize::MAX)).1);
        let before = polls(&bench);
        bench.round();
        assert_eq!(bench.writes(), 2 + piece + 1);
        // A request may wait for an open message's end, so nothing puts it
        // off; before each message, one poll takes what arrived
        assert_eq!(polls(&bench) - before, usize::from(!open), "piece {piece}");
    }
    // An open message that the transport takes no more of is no reason not
    // to poll: only a poll reports that it takes more
    let mut bench = Bench::new(None);
    bench.pull(|_| Vec::new());
    bench.io().capacity = Some(DRIVEN_PIECE_BYTES / 2);
    bench.round();
    let before = polls(&bench);
    bench.round();
    assert_eq!(polls(&bench) - before, 1);
}

#[test]
fn a_blocked_connection_gets_no_more_pieces_until_it_is_writable() {
    let mut bench = Bench::new(Some(0));
    // The transport takes one and a half pieces, all on connection 0
    let takes = DRIVEN_PIECE_BYTES * 3 / 2;
    bench.io().capacity = Some(takes);
    bench.pull(|_| Vec::new());
    bench.round();
    bench.round();
    assert_eq!(bench.stream(0, usize::MAX).len(), REQUEST + takes);
    assert!(bench.worker.pool.get_state(0).unwrap().is_write_blocked());
    bench.io().capacity = None;

    // Connection 1 goes on with its messages; connection 0's protocol is not
    // asked for more, and once connection 1 is done, polls wait again
    bench.worker.send_requests().unwrap();
    bench.fall_due();
    for _ in 0..PIECES {
        bench.round();
    }
    assert_eq!(bench.frames(1), expected(1, None));
    assert_eq!(bench.worker.protocols[&0].given[&0], 2 * DRIVEN_PIECE_BYTES);
    assert_eq!(bench.stream(0, usize::MAX).len(), REQUEST + takes);
    assert!(!bench.io().timeouts.last().unwrap().is_zero());
    assert_eq!(bench.worker.write_blocked_sends(), 0);

    // Writable again, it goes on where it stopped. The request that fell due
    // meanwhile follows the first message and counts as held up by the
    // transport, as one queued behind the whole message would
    bench.io().writable = true;
    for _ in 0..PIECES {
        bench.round();
    }
    assert_eq!(bench.frames(0), expected(0, Some(1)));
    assert_eq!(bench.worker.write_blocked_sends(), 1);
    assert!(bench.io().write_interest.is_empty());
}

#[test]
fn a_write_that_is_cut_short_anywhere_keeps_the_stream_whole() {
    // Every write takes a third of a piece at most, so the pieces, the
    // request behind an open message and its end are all cut
    let mut bench = Bench::new(Some(0));
    bench.io().accept_limit = Some(DRIVEN_PIECE_BYTES / 3);
    bench.io().writable = true;
    bench.pull(|_| Vec::new());
    for _ in 0..3 {
        bench.round();
    }
    bench.fall_due();
    for _ in 0..8 * PIECES {
        bench.round();
    }
    assert_eq!(bench.frames(0), expected(0, Some(1)));
    assert_eq!(bench.frames(1), expected(1, None));
    assert_eq!(bench.worker.stats.request_counts_global().sent, 3);
}

#[test]
fn the_drain_ends_an_open_message_and_the_request_behind_it_counts_as_unsent() {
    let mut bench = Bench::new(Some(0));
    bench.pull(|_| Vec::new());
    bench.round();
    bench.fall_due();
    bench.round();
    let (_, open) = parse(0, &bench.stream(0, usize::MAX));
    assert!(open);
    // The window ends here, as in `run_at`
    let end_ns = timing::time_ns();
    bench.worker.record_unsent(end_ns);
    bench.worker.window_closed_ns = Some(end_ns);
    bench.worker.drain_responses().unwrap();
    assert_eq!(bench.frames(0), expected(0, Some(1)));
    assert_eq!(bench.frames(1), expected(1, None));
    // The peer answered nothing, so the first requests timed out
    let counts = bench.worker.stats.request_counts_global();
    assert_eq!((counts.sent, counts.unsent, counts.timed_out), (2, 1, 2));
    assert_eq!(bench.worker.write_blocked_sends(), 0);
}

#[test]
fn the_drain_ends_an_open_message_though_no_request_is_pending() {
    let mut bench = Bench::new(None);
    bench.pull(|id| id.to_le_bytes().to_vec());
    bench.round();
    assert_eq!(bench.worker.stats.request_counts_global().completed, 2);
    bench.worker.drain_responses().unwrap();
    assert_eq!(bench.frames(0), expected(0, None));
    assert_eq!(bench.frames(1), expected(1, None));
}

#[test]
fn the_drain_waits_for_a_blocked_connection_with_an_open_message() {
    let mut bench = Bench::new(None);
    bench.pull(|id| id.to_le_bytes().to_vec());
    bench.io().capacity = Some(DRIVEN_PIECE_BYTES / 2);
    bench.round();
    // Connection 1 is done but for its messages, and connection 0 is stuck
    // inside its first one; no request is pending on either
    assert_eq!(bench.worker.stats.request_counts_global().completed, 2);
    assert!(bench.worker.pool.get_state(0).unwrap().is_write_blocked());
    let start = timing::time_ns();
    bench.worker.drain_responses().unwrap();
    assert!(timing::time_ns() - start >= 1_000_000_000, "the drain gave up early");
    assert!(parse(0, &bench.stream(0, usize::MAX)).1);

    // Given room, it ends the messages, and then does not wait any longer
    bench.io().capacity = None;
    bench.io().writable = true;
    let start = timing::time_ns();
    bench.worker.drain_responses().unwrap();
    assert!(timing::time_ns() - start < 1_000_000_000, "the drain went on for nothing");
    assert_eq!(bench.frames(0), expected(0, None));
    assert_eq!(bench.frames(1), expected(1, None));
}

#[test]
fn a_message_still_open_when_the_drain_ends_leaves_its_request_timed_out() {
    let mut bench = Bench::new(None);
    bench.pull(|_| Vec::new());
    bench.io().capacity = Some(DRIVEN_PIECE_BYTES * 3 / 2);
    for _ in 0..4 {
        bench.round();
    }
    bench.worker.window_closed_ns = Some(timing::time_ns());
    bench.worker.drain_responses().unwrap();
    assert!(parse(0, &bench.stream(0, usize::MAX)).1);
    let counts = bench.worker.stats.request_counts_global();
    assert_eq!((counts.sent, counts.completed, counts.timed_out), (2, 0, 2));
}

#[test]
fn a_connection_lost_inside_a_message_fails_its_requests_and_sends_no_more() {
    let mut bench = Bench::new(Some(0));
    bench.pull(|_| Vec::new());
    bench.round();
    bench.fall_due();
    bench.round();
    bench.io().send_error = Some((0, || {
        xylem_transport::Error::Closed(Closer::Peer, "Connection reset by peer".into())
    }));
    for _ in 0..PIECES {
        bench.round();
    }
    let (frames, open) = parse(0, &bench.stream(0, usize::MAX));
    assert_eq!((frames, open), (vec![Some(0)], true));
    assert_eq!(bench.worker.protocols[&0].given[&0], 3 * DRIVEN_PIECE_BYTES);
    assert_eq!(bench.frames(1), expected(1, None));
    // Its first request failed, and the one behind the message never went out
    let counts = bench.worker.stats.request_counts_global();
    assert_eq!((counts.sent, counts.completed, counts.failed, counts.unsent), (2, 0, 1, 1));
    assert_eq!(bench.worker.pool.get_state(0).unwrap().rest(), Rest::Nothing);
    assert!(!bench.worker.pool.has_owing());
}

#[test]
#[should_panic(expected = "would land inside a message")]
fn driven_bytes_never_go_inside_an_open_message() {
    let mut bench = Bench::new(None);
    bench.worker.pool.send_piece(0, b"half", Rest::OpenMessage).unwrap();
    let _ = bench.worker.pool.send_driven(0, b"other");
}

#[test]
#[should_panic(expected = "without a piece in between")]
fn a_read_never_ends_an_open_message() {
    let mut bench = Bench::new(None);
    bench.worker.pool.send_piece(0, b"half", Rest::OpenMessage).unwrap();
    bench.worker.pool.hold_back(0, Rest::WholeMessages);
}

#[test]
#[should_panic(expected = "gave nothing for connection 0 with room for a piece")]
fn a_protocol_that_holds_back_must_give_when_there_is_room() {
    let mut bench = Bench::new(None);
    bench.worker.pool.send_piece(0, b"half", Rest::OpenMessage).unwrap();
    let _ = bench.worker.pool.send_piece(0, b"", Rest::Nothing);
}

#[test]
#[should_panic(expected = "is replaced while its protocol holds back OpenMessage")]
fn a_connection_is_not_replaced_inside_a_message() {
    let mut bench = Bench::new(None);
    bench.worker.pool.send_piece(0, b"half", Rest::OpenMessage).unwrap();
    let _ = bench.worker.pool.close_for_reconnect(0);
}
