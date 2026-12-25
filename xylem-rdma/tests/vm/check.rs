//! Checks of the engine over software RDMA; run by `xylem-rdma/tests/vm/run.sh`
//!
//! usage: check [CASE[=RUNS]...]
//!
//! Each case runs in a process of its own with a time limit. It needs root and
//! the devices and addresses that guest.sh sets up.

mod side;

use side::{
    byte, compare, finish, listen, open, repeated, Context, Peer, Plan, Random, Side, Watch,
    CLIENT, SERVER,
};
use std::io::{BufRead, BufReader, IoSlice, IoSliceMut, Write};
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use xylem_rdma::{
    Cause, Config, ConnId, ConnectError, Counters, Device, Event, Listener, OpenError, ReadError,
    Received, WriteError,
};

type Case = (&'static str, fn());

const CASES: &[Case] = &[
    ("one-connection", one_connection),
    ("unknown-neighbour", unknown_neighbour),
    ("slots-and-sizes", slots_and_sizes),
    ("many-connections", many_connections),
    // The server side's points
    ("end-stays-reported", end_stays_reported),
    ("broken-can-be-muted", broken_can_be_muted),
    ("peer-ended", peer_ended),
    ("wait-without-events", wait_without_events),
    ("quick-client-is-accepted", quick_client_is_accepted),
    ("early-messages", early_messages),
    ("ends-unconfirmed", ends_unconfirmed),
    ("backlog", backlog),
    ("burst-of-connects", burst_of_connects),
    ("overload", overload),
    ("one-send-buffer-each", one_send_buffer_each),
    ("small-messages", small_messages),
    ("pause", pause),
    // The rest of the interface
    ("limits", limits),
    ("memlock", memlock),
    ("failing-connects", failing_connects),
    ("old-ids", old_ids),
    ("vectored", vectored),
    ("half-close", half_close),
    ("last-answer", last_answer),
    ("one-does-not-read", one_does_not_read),
    ("close-unread", close_unread),
    ("abort", abort),
    ("reconnects", reconnects),
    ("full-after-aborts", full_after_aborts),
    ("sleep-timer", sleep_timer),
    ("sleeping", sleeping),
    // Two processes, and trouble
    ("two-processes", two_processes),
    ("killed", killed),
    ("stopped", stopped),
    ("vanished", vanished),
    ("one-way-loss", one_way_loss),
    ("lost-neighbour", lost_neighbour),
    ("loss", loss),
    ("loss-short", loss_short),
    ("never-sleeps", never_sleeps),
    ("loss-sleeping", loss_sleeping),
];

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["run", name, _] => run(name),
        ["serve"] => serve(),
        ["memlock"] => memlock_child(),
        _ => check_all(&args),
    }
}

fn run(name: &str) {
    let (_, case) = CASES.iter().find(|(other, _)| *other == name).expect("a case's name");
    case();
}

/// Which run of its case this is, from 0 on
fn round() -> u64 {
    std::env::args().nth(3).unwrap().parse().unwrap()
}

fn me(args: &[&str]) -> Command {
    let mut command = Command::new("/proc/self/exe");
    command.args(args);
    command
}

fn check_all(wanted: &[String]) {
    const LIMIT: Duration = Duration::from_secs(240);
    let mut failed = 0;
    let wanted: Vec<(&str, u64)> = wanted
        .iter()
        .map(|text| match text.split_once('=') {
            Some((name, runs)) => (name, runs.parse().unwrap()),
            None => (text.as_str(), 1),
        })
        .collect();
    for (name, _) in &wanted {
        assert!(CASES.iter().any(|(other, _)| other == name), "no case '{name}'");
    }
    let runs = CASES.iter().flat_map(|(name, _)| {
        let wish = wanted.iter().find(|(other, _)| other == name);
        let runs = wish.map_or(u64::from(wanted.is_empty()), |(_, runs)| *runs);
        (0..runs).map(move |round| (name, round.to_string()))
    });
    for (name, round) in runs {
        let start = Instant::now();
        let mut child = me(&["run", name, &round]).spawn().unwrap();
        let outcome = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status.to_string();
            }
            if start.elapsed() > LIMIT {
                child.kill().unwrap();
                child.wait().unwrap();
                break format!("no end within {LIMIT:?}");
            }
            thread::sleep(Duration::from_millis(20));
        };
        // Whatever it did to the network
        netem("veth0", None);
        netem("veth1", None);
        let took = start.elapsed().as_secs_f32();
        if outcome == "exit status: 0" {
            println!("PASS {name} ({took:.1} s)");
        } else {
            println!("FAIL {name}: {outcome} ({took:.1} s)");
            failed += 1;
        }
    }
    println!("== {failed} cases failed");
    std::process::exit(i32::from(failed > 0));
}

fn config(slots: u16, max_message: u32, wait_limit: u32, max_connections: u32) -> Config {
    Config {
        slots,
        max_message,
        wait_limit,
        max_connections,
        ..Config::default()
    }
}

/// `count` connections with this plan, both sides in one thread
fn exchange(configs: [&Config; 2], count: u64, plan: Plan, skip: [u64; 2]) -> [Side; 2] {
    let seed = count ^ u64::from(configs[0].slots) << 32;
    let mut client = Side::new(CLIENT, configs[0], plan, seed);
    let mut server = Side::new(SERVER, configs[1], plan, !seed);
    let address = listen(&mut server.context);
    for number in 0..count {
        client.connect(address, number);
    }
    finish(&mut client, &mut server, skip);
    settled(&client, &server, count);
    [client, server]
}

/// All connections have finished in order, and both sides agree
fn settled(client: &Side, server: &Side, count: u64) {
    for side in [client, server] {
        side.check_account();
        assert_eq!(side.finished, count);
        let totals = side.context.totals();
        assert_eq!((totals.broken, totals.closes_cut), (0, 0), "{totals:?}");
        assert_eq!((totals.bytes_unsent, totals.bytes_discarded), (0, 0));
        assert_eq!((totals.handshakes_failed, totals.connected + totals.accepted), (0, count));
    }
    let [a, b] = [client, server].map(|side| side.context.totals().counters);
    assert_eq!((a.bytes_sent, b.bytes_sent), (client.plan.up * count, client.plan.down * count));
    compare(&a, &b);
    compare(&b, &a);
}

fn one_connection() {
    let config = config(64, 4096, 65_536, 1);
    let [client, server] = exchange([&config, &config], 1, Plan::new(300_000, 300_000), [1, 1]);
    println!("client {:?}", client.context.totals().counters);
    println!("server {:?}", server.context.totals().counters);
}

/// Connect without the peer's hardware address, again and again: the kernel can
/// miss the answer to its own question (see RESOLVE_LIMIT in context.rs)
fn unknown_neighbour() {
    let config = config(1, 64, 0, 1);
    let mut pair = Pair::new(&config, &config);
    let mut took = Vec::new();
    for _ in 0..60 {
        let flushed = Command::new("ip").args(["neigh", "flush", "all"]).status().unwrap();
        assert!(flushed.success());
        let start = Instant::now();
        let [here, there] = pair.connect();
        took.push(start.elapsed().as_millis());
        pair.client.close(here).unwrap();
        pair.server.close(there).unwrap();
        pair.until("closed", |pair| {
            pair.work(Duration::from_millis(1));
            (pair.client.totals().closing + pair.server.totals().closing == 0).then_some(())
        });
    }
    println!("connected after {took:?} ms");
    assert!(took.iter().all(|ms| *ms < 1500), "{took:?}");
}

/// Few slots, small buffers, small limits, uneven turns: a side that is slow
/// to poll while writes wait
fn slots_and_sizes() {
    let mut counted = Counters::default();
    for (slots, message, wait, connections, skip) in [
        (1, 64, 0, 3, [1, 1]),
        (1, 64, 100, 3, [1, 12]),
        (2, 64, 65_536, 3, [12, 1]),
        (3, 100, 10, 3, [1, 1]),
        (1, 4096, 65_536, 4, [1, 12]),
        (2, 1500, 1, 4, [1, 1]),
        (3, 8192, 100_000, 4, [12, 12]),
        (64, 8192, 0, 4, [1, 1]),
        (64, 64, 1000, 4, [1, 12]),
    ] {
        let config = config(slots, message, wait, connections);
        let bytes = u64::from(message) * 120;
        let plan = Plan::new(bytes, bytes / 2 + 3);
        let start = Instant::now();
        let sides = exchange([&config, &config], connections.into(), plan, skip);
        for side in &sides {
            let counters = side.context.totals().counters;
            assert!(counters.peer_slots_used_max <= slots);
            assert!(wait > 0 || counters.writes_joined == 0);
            counted.writes_joined += counters.writes_joined;
            counted.writes_refused += counters.writes_refused;
        }
        println!("slots {slots}, message {message}, wait {wait}: {:?}", start.elapsed());
    }
    assert!(counted.writes_joined > 100 && counted.writes_refused > 100, "{counted:?}");
    // The two sides needn't agree on anything; writes of up to 1 MB
    let [a, b] = [config(3, 64, 200, 2), config(64, 8192, 65_536, 2)];
    let plan = Plan {
        write: [1, 1 << 20],
        ..Plan::new(40_000, 60_000)
    };
    exchange([&a, &b], 2, plan, [1, 1]);
    exchange([&b, &a], 2, plan, [1, 1]);
    let big = Plan {
        write: [1 << 20, 1 << 20],
        ..Plan::new(1 << 20, 1 << 20)
    };
    exchange([&b, &b], 1, big, [1, 1]);
    // Every write 1 byte, every read 2
    let tiny = Plan {
        write: [1, 1],
        read: [2, 2],
        ..Plan::new(3000, 3000)
    };
    exchange([&b, &b], 2, tiny, [1, 1]);
}

fn many_connections() {
    for count in [16, 64, 256] {
        // rxe has room for 32,767 completions
        let config = config(16, 2048, 8192, count);
        let start = Instant::now();
        exchange([&config, &config], count.into(), Plan::new(20_000, 20_000), [1, 1]);
        println!("{count} connections: {:?}", start.elapsed());
    }
}

// ---- The server side's points ----

/// Two contexts, and a connection between them that both sides know
struct Pair {
    client: Context,
    server: Context,
    address: SocketAddr,
    events: Vec<Event>,
}

impl Pair {
    fn new(client: &Config, server: &Config) -> Self {
        let mut server = open(SERVER, server);
        let address = listen(&mut server);
        Self {
            client: open(CLIENT, client),
            server,
            address,
            events: Vec::new(),
        }
    }

    fn connect(&mut self) -> [ConnId; 2] {
        let here = self.client.connect(self.address, 1).unwrap();
        let there = self.until("accepted", |pair| {
            pair.client.wait(&mut pair.events, 0, Some(Duration::ZERO)).unwrap();
            wait(&mut pair.server).into_iter().find(|event| event.accepted)
        });
        self.until("opened", |pair| {
            wait(&mut pair.client)
                .into_iter()
                .find(|event| event.conn == here && event.opened)
        });
        [here, there.conn]
    }

    /// Connect, but lose the packet that tells the server's kernel so. The
    /// kernels repeat the handshake's end after about 4 s.
    fn connect_unconfirmed(&mut self) -> ConnId {
        let here = self.client.connect(self.address, 1).unwrap();
        // The client doesn't look any more once the server has accepted
        self.until("accepted", |pair| {
            assert!(wait(&mut pair.server).is_empty());
            if pair.server.totals().open == 1 {
                return Some(());
            }
            assert!(wait(&mut pair.client).is_empty(), "opened too early for this check");
            None
        });
        thread::sleep(Duration::from_millis(50));
        netem("veth0", Some("100%"));
        self.until("opened", |pair| wait(&mut pair.client).pop().filter(|event| event.opened));
        thread::sleep(Duration::from_millis(50));
        netem("veth0", None);
        here
    }

    /// Repeat `step` until it returns something
    fn until<T>(&mut self, what: &str, mut step: impl FnMut(&mut Self) -> Option<T>) -> T {
        let start = Instant::now();
        loop {
            if let Some(found) = step(self) {
                return found;
            }
            assert!(start.elapsed() < side::STUCK, "never {what}");
        }
    }

    /// Both work for a while, without looking at any event
    fn work(&mut self, time: Duration) {
        let start = Instant::now();
        while start.elapsed() < time {
            for context in [&mut self.client, &mut self.server] {
                context.wait(&mut self.events, 0, Some(Duration::ZERO)).unwrap();
                assert!(self.events.is_empty());
            }
        }
    }
}

fn wait(context: &mut Context) -> Vec<Event> {
    let mut events = Vec::new();
    context.wait(&mut events, 64, Some(Duration::ZERO)).unwrap();
    events
}

const A_WHILE: Duration = Duration::from_millis(300);

/// Point 1: an event loop whose read filled its buffer finds the end later
fn end_stays_reported() {
    let config = config(8, 4096, 0, 4);
    let mut pair = Pair::new(&config, &config);
    let [here, there] = pair.connect();
    assert_eq!(pair.client.write(here, b"bytes"), Ok(5));
    pair.client.shutdown(here).unwrap();
    pair.work(A_WHILE);
    let mut buffer = [0; 5];
    assert_eq!(pair.server.read(there, &mut buffer), Ok(Received::Bytes(5)));
    let readable = |pair: &mut Pair| {
        let events = wait(&mut pair.server);
        events
            .iter()
            .any(|event| event.conn == there && event.readable && !event.broken)
    };
    for _ in 0..3 {
        assert!(readable(&mut pair));
        assert_eq!(pair.server.read(there, &mut buffer), Ok(Received::End));
    }
    pair.server.watch_readable(there, false).unwrap();
    assert!(!readable(&mut pair));
    // The peer goes without waiting for this side's end: broken, and the end
    // of its stream is still an end
    pair.client.abort(here).unwrap();
    pair.work(A_WHILE);
    for _ in 0..3 {
        let events = wait(&mut pair.server);
        assert!(matches!(events[..], [event] if event.broken && !event.readable), "{events:?}");
        assert_eq!(pair.server.read(there, &mut buffer), Ok(Received::End));
        let write = pair.server.write(there, b"x");
        assert!(matches!(&write, Err(WriteError::Broken(f)) if f.cause == Cause::Disconnected));
    }
    pair.server.close(there).unwrap();
    assert!(wait(&mut pair.server).is_empty());
    assert_eq!(pair.server.read(there, &mut buffer), Err(ReadError::Unknown));
}

/// Point 2
fn broken_can_be_muted() {
    let config = config(8, 4096, 0, 4);
    let mut pair = Pair::new(&config, &config);
    let [here, there] = pair.connect();
    pair.server.watch_readable(there, false).unwrap();
    pair.server.watch_broken(there, false).unwrap();
    assert_eq!(pair.client.write(here, b"bytes"), Ok(5));
    pair.work(A_WHILE);
    pair.client.abort(here).unwrap();
    pair.work(A_WHILE);
    assert!(wait(&mut pair.server).is_empty());
    // A muted failure lets the caller sleep
    pair.until("quiet", |pair| pair.server.arm().unwrap().then_some(()));
    pair.server.watch_broken(there, true).unwrap();
    assert!(!pair.server.arm().unwrap());
    let events = wait(&mut pair.server);
    assert!(matches!(events[..], [event] if event.broken && !event.readable), "{events:?}");
    let mut buffer = [0; 9];
    assert_eq!(pair.server.read(there, &mut buffer), Ok(Received::Bytes(5)));
    for _ in 0..3 {
        let read = pair.server.read(there, &mut buffer);
        assert!(matches!(&read, Err(ReadError::Broken(f)) if f.cause == Cause::Disconnected));
        assert!(wait(&mut pair.server)[0].broken);
    }
}

/// The peer's end alone, for a caller that has `readable` switched off
fn peer_ended() {
    let config = config(8, 4096, 0, 4);
    let connect = || {
        let mut pair = Pair::new(&config, &config);
        let [here, there] = pair.connect();
        pair.server.watch_readable(there, false).unwrap();
        (pair, here, there)
    };
    // `peer_ended` and `broken` of the only event; none of `readable`
    let look = |pair: &mut Pair| match wait(&mut pair.server)[..] {
        [] => None,
        [event] if !event.readable && !event.writable => Some((event.peer_ended, event.broken)),
        ref other => panic!("{other:?}"),
    };
    let quiet = |pair: &mut Pair| {
        pair.until("quiet", |pair| pair.server.arm().unwrap().then_some(()));
    };
    let mut buffer = [0; 9];

    // Without asking nothing is reported, and nothing keeps the caller awake
    let (mut pair, here, there) = connect();
    assert_eq!(pair.client.write(here, b"bytes"), Ok(5));
    pair.client.shutdown(here).unwrap();
    pair.work(A_WHILE);
    let info = pair.server.info(there).unwrap();
    assert_eq!((info.end_received, info.unread_bytes), (true, 5));
    assert_eq!(look(&mut pair), None);
    quiet(&mut pair);
    assert!(!woken(&pair.server, A_WHILE), "woken for nothing");
    // Asked for late, with the bytes before it unread, then read, and after
    // the end was read
    pair.server.watch_peer_end(there, true).unwrap();
    assert!(!pair.server.arm().unwrap(), "asleep in spite of the end");
    for read in [Received::Bytes(5), Received::End, Received::End] {
        for _ in 0..3 {
            assert_eq!(look(&mut pair), Some((true, false)));
        }
        assert_eq!(pair.server.read(there, &mut buffer), Ok(read));
    }
    // Switched off and on again
    pair.server.watch_peer_end(there, false).unwrap();
    assert_eq!(look(&mut pair), None);
    quiet(&mut pair);
    pair.server.watch_peer_end(there, true).unwrap();
    assert_eq!(look(&mut pair), Some((true, false)));
    // The peer breaks off before this side has ended: both hold
    pair.client.abort(here).unwrap();
    pair.until("broken", |pair| {
        wait(&mut pair.client);
        look(pair).filter(|(_, broken)| *broken)
    });
    for _ in 0..3 {
        assert_eq!(look(&mut pair), Some((true, true)));
    }
    pair.server.close(there).unwrap();
    assert_eq!(look(&mut pair), None);
    assert!(pair.server.watch_peer_end(there, true).is_err());

    // The end wakes a caller that sleeps
    let (mut pair, here, there) = connect();
    pair.server.watch_peer_end(there, true).unwrap();
    pair.work(A_WHILE);
    quiet(&mut pair);
    pair.client.shutdown(here).unwrap();
    pair.until("told of the end", |pair| {
        assert!(woken(&pair.server, Duration::from_secs(5)), "slept through the end");
        let seen = look(pair);
        if seen.is_none() {
            // Woken by something else
            quiet(pair);
        }
        seen.map(|seen| assert_eq!(seen, (true, false)))
    });
    // Both have ended, and the connection goes in order: it stays the end
    pair.server.shutdown(there).unwrap();
    pair.work(A_WHILE);
    assert_eq!(look(&mut pair), Some((true, false)));
    // The client hasn't asked, and has the end as `readable`
    let events = wait(&mut pair.client);
    assert!(
        matches!(events[..], [event] if event.readable && !event.peer_ended),
        "{events:?}"
    );

    // A break without an end is no end
    let (mut pair, here, there) = connect();
    pair.server.watch_peer_end(there, true).unwrap();
    assert_eq!(pair.client.write(here, b"bytes"), Ok(5));
    pair.work(A_WHILE);
    assert_eq!(look(&mut pair), None);
    pair.client.abort(here).unwrap();
    let seen = pair.until("broken", |pair| {
        wait(&mut pair.client);
        look(pair)
    });
    assert_eq!(seen, (false, true));
    pair.work(A_WHILE);
    assert_eq!(look(&mut pair), Some((false, true)));

    // Accepted, but not reported before the peer had ended
    let mut pair = Pair::new(&config, &config);
    let here = pair.client.connect(pair.address, 1).unwrap();
    pair.until("open", |pair| {
        pair.server.wait(&mut pair.events, 0, Some(Duration::ZERO)).unwrap();
        wait(&mut pair.client).into_iter().find(|event| event.opened)
    });
    pair.client.shutdown(here).unwrap();
    pair.work(A_WHILE);
    let events = wait(&mut pair.server);
    let there = match events[..] {
        [event] if event.accepted && event.readable && !event.peer_ended => event.conn,
        _ => panic!("{events:?}"),
    };
    pair.server.watch_readable(there, false).unwrap();
    assert_eq!(look(&mut pair), None);
    pair.server.watch_peer_end(there, true).unwrap();
    assert_eq!(look(&mut pair), Some((true, false)));
}

/// Point 3: a refused write repeated with nothing but `wait(0, 0)` between the
/// tries gets on, and no event is lost
fn wait_without_events() {
    let config = config(2, 100, 0, 4);
    let mut pair = Pair::new(&config, &config);
    let [here, there] = pair.connect();
    // The accept of a second one, and bytes on the first, wait meanwhile
    let second = pair.client.connect(pair.address, 2).unwrap();
    assert_eq!(pair.client.write(here, b"for later"), Ok(9));
    let data: Vec<u8> = (0..20_000).map(|at| byte(1, false, at)).collect();
    let (mut sent, mut read, mut refused) = (0, 0, 0);
    let mut buffer = [0; 300];
    let mut nothing = Vec::new();
    let mut opened = false;
    pair.until("written", |pair| {
        match pair.server.write(there, &data[sent..]) {
            Ok(taken) => sent += taken,
            Err(WriteError::NoSlot | WriteError::QueueFull) => refused += 1,
            Err(error) => panic!("{error}"),
        }
        pair.server.wait(&mut nothing, 0, Some(Duration::ZERO)).unwrap();
        assert!(nothing.is_empty());
        for event in wait(&mut pair.client) {
            opened |= event.conn == second && event.opened;
            if event.conn == here && event.readable {
                let Ok(Received::Bytes(bytes)) = pair.client.read(here, &mut buffer) else {
                    panic!("only bytes are on the way");
                };
                assert_eq!(buffer[..bytes], data[read..read + bytes]);
                read += bytes;
            }
        }
        (read == data.len() && opened).then_some(())
    });
    assert!(refused > 100, "{refused}");
    pair.work(A_WHILE);
    // With no limit it returns as well, since there is something to report
    pair.server.wait(&mut nothing, 0, None).unwrap();
    let mut events = Vec::new();
    for _ in 0..2 {
        // One at a time, and none is left out
        pair.server.wait(&mut nothing, 1, Some(Duration::ZERO)).unwrap();
        events.append(&mut nothing);
    }
    assert!(events.iter().any(|event| event.accepted && event.conn != there), "{events:?}");
    assert!(events.iter().any(|event| event.readable && event.conn == there), "{events:?}");
}

/// Point 4: a client that connects, sends, ends and leaves before the server
/// looks. The server only lets the handshake begin.
fn quick_client_is_accepted() {
    for (ends, waits) in [(true, false), (false, false), (true, true)] {
        let config = config(8, 4096, 0, 4);
        let mut pair = Pair::new(&config, &config);
        let here = pair.client.connect(pair.address, 1).unwrap();
        // Until the server has accepted, which it doesn't report yet
        pair.until("open", |pair| {
            if pair.server.totals().open == 0 {
                pair.server.wait(&mut pair.events, 0, Some(Duration::ZERO)).unwrap();
            }
            wait(&mut pair.client).into_iter().find(|event| event.opened)
        });
        assert_eq!(pair.client.write(here, b"quick"), Ok(5));
        if ends {
            pair.client.shutdown(here).unwrap();
        }
        thread::sleep(A_WHILE);
        if waits {
            // Closes in order, and gives up on the silent server
            pair.client.close(here).unwrap();
        } else {
            pair.client.abort(here).unwrap();
        }
        pair.until("left", |pair| {
            wait(&mut pair.client);
            (pair.client.totals().closing == 0).then_some(())
        });
        let mut seen = Vec::new();
        let event = pair.until("accepted and broken", |pair| {
            seen.extend(wait(&mut pair.server));
            seen.last().copied().filter(|event| event.broken)
        });
        assert_eq!(seen.iter().filter(|event| event.accepted).count(), 1, "{seen:?}");
        assert!(seen[0].accepted && event.readable, "{seen:?}");
        let mut buffer = [0; 9];
        let read = pair.server.read(event.conn, &mut buffer);
        assert_eq!((read, &buffer[..5]), (Ok(Received::Bytes(5)), &b"quick"[..]));
        let last = pair.server.read(event.conn, &mut buffer);
        if ends {
            assert_eq!(last, Ok(Received::End));
        } else {
            assert!(matches!(&last, Err(ReadError::Broken(f)) if f.cause == Cause::Disconnected));
        }
        assert_eq!(pair.server.totals().handshakes_failed, 0);
    }
}

/// The packet that completes the handshake is lost, so what the client sends
/// arrives before the server's ESTABLISHED. The server keeps it, reports
/// nothing and sends nothing until the kernels have repeated the handshake.
fn early_messages() {
    let config = config(4, 1024, 0, 2);
    let mut pair = Pair::new(&config, &config);
    let here = pair.connect_unconfirmed();
    // All of its slots, and its end
    for data in [b"1", b"2", b"3", b"4"] {
        assert_eq!(pair.client.write(here, data), Ok(1));
    }
    pair.client.shutdown(here).unwrap();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(1) {
        let early = wait(&mut pair.server);
        assert!(early.is_empty(), "{early:?} after {:?}", start.elapsed());
        assert!(wait(&mut pair.client).is_empty());
    }
    // The peer's device has them all
    let info = pair.client.info(here).unwrap();
    assert_eq!((info.sends_in_flight, info.end_sent, info.free_slots), (0, true, 0));
    let totals = pair.server.totals();
    let sent = totals.counters;
    assert_eq!((sent.data_sent, sent.credit_sent, sent.end_sent), (0, 0, 0));
    assert_eq!((totals.accepted, totals.handshakes_failed), (0, 0));
    let event = pair.until("accepted", |pair| {
        wait(&mut pair.client);
        wait(&mut pair.server).pop()
    });
    println!("established after {:?}", start.elapsed());
    assert!(event.accepted && event.readable && !event.broken, "{event:?}");
    let mut buffer = [0; 9];
    assert_eq!(pair.server.read(event.conn, &mut buffer), Ok(Received::Bytes(4)));
    assert_eq!(&buffer[..4], b"1234");
    assert_eq!(pair.server.read(event.conn, &mut buffer), Ok(Received::End));
    assert_eq!(pair.server.write(event.conn, b"late"), Ok(4));
    pair.server.close(event.conn).unwrap();
    pair.until("answered", |pair| {
        wait(&mut pair.server);
        wait(&mut pair.client).into_iter().find(|event| event.readable)
    });
    assert_eq!(pair.client.read(here, &mut buffer), Ok(Received::Bytes(4)));
    assert_eq!(&buffer[..4], b"late");
}

/// As above, but the connection ends before the handshake is repeated: the
/// server's context is dropped, or the client aborts. That holds up no call,
/// and the other side hears of it.
fn ends_unconfirmed() {
    let config = config(4, 1024, 0, 2);
    for round in 0..10 {
        let mut pair = Pair::new(&config, &config);
        let here = pair.connect_unconfirmed();
        assert_eq!(pair.client.write(here, b"x"), Ok(1));
        pair.until("arrived", |pair| {
            assert!(wait(&mut pair.server).is_empty());
            let totals = pair.server.totals();
            (totals.recv_posted < totals.recv_buffers).then_some(())
        });
        if round % 2 == 0 {
            let Pair { mut client, server, .. } = pair;
            drop(server);
            let start = Instant::now();
            while !wait(&mut client).iter().any(|event| event.broken) {
                assert!(start.elapsed() < Duration::from_secs(3), "{:?}", client.info(here));
            }
            let failure = client.info(here).unwrap().failure.unwrap();
            assert_eq!(failure.cause, Cause::Disconnected);
        } else {
            pair.client.abort(here).unwrap();
            let event = pair.until("accepted and broken", |pair| {
                wait(&mut pair.client);
                wait(&mut pair.server).pop().filter(|event| event.broken)
            });
            assert!(event.readable);
            let mut buffer = [0; 9];
            assert_eq!(pair.server.read(event.conn, &mut buffer), Ok(Received::Bytes(1)));
        }
    }
    println!("{}", repeated());
}

/// Point 5
fn backlog() {
    let limit = "/proc/sys/net/rdma_ucm/max_backlog";
    let any = |backlog| Listener::bind((SERVER, 0).into(), backlog).unwrap();
    assert_eq!(any(4096).backlog(), Some(1024));
    assert_eq!(any(100).backlog(), Some(100));
    std::fs::write(limit, "2").unwrap();
    assert_eq!(any(0).backlog(), Some(2));
    // 4 clients, 2 of them beyond the backlog: nobody is refused, but they
    // get in only when the kernel repeats their request
    let config = Config {
        connect_timeout: Duration::from_secs(20),
        ..config(8, 4096, 0, 8)
    };
    let mut server = open(SERVER, &config);
    let listener = any(4096);
    let address = listener.local_addr();
    server.attach(listener, 7).unwrap();
    let mut client = open(CLIENT, &config);
    let start = Instant::now();
    for number in 0..4 {
        client.connect(address, number).unwrap();
    }
    while start.elapsed() < 2 * A_WHILE {
        assert!(wait(&mut client).is_empty());
    }
    let mut took = Vec::new();
    while took.len() < 4 {
        assert!(start.elapsed() < side::STUCK, "{took:?}");
        wait(&mut server);
        for event in wait(&mut client) {
            assert!(!event.broken, "{:?}", client.info(event.conn));
            if event.opened {
                took.push(start.elapsed().as_secs_f32());
            }
        }
    }
    println!("connected after {took:?} s");
    assert!(took[1] < 3.0 && took[2] > 3.5);
    std::fs::write(limit, "1024").unwrap();
}

/// Point 6: a burst of connects, and then of leaving clients, takes the server
/// at most 4 steps in each call, and the data of others goes on between them
fn burst_of_connects() {
    const BURST: u32 = 200;
    let config = config(8, 1024, 0, BURST + 1);
    let mut pair = Pair::new(&config, &config);
    let [here, there] = pair.connect();
    let mut buffer = [0; 100];
    let mut echoes = [0u32; 2];
    let mut calls = 0;
    let mut conns = Vec::new();
    for (phase, echoed) in echoes.iter_mut().enumerate() {
        if phase == 0 {
            conns.extend((0..BURST).map(|n| pair.client.connect(pair.address, n.into()).unwrap()));
        } else {
            conns.drain(..).for_each(|conn| pair.client.abort(conn).unwrap());
        }
        assert_eq!(pair.client.write(here, b"echo"), Ok(4));
        let mut broken = 0;
        pair.until("through", |pair| {
            let before = pair.server.totals();
            let events = wait(&mut pair.server);
            calls += 1;
            let after = pair.server.totals();
            assert!(after.accepted - before.accepted <= 4, "{before:?} {after:?}");
            assert!(after.broken - before.broken <= 4, "{before:?} {after:?}");
            for event in events {
                if event.conn == there {
                    assert_eq!(pair.server.read(there, &mut buffer), Ok(Received::Bytes(4)));
                    assert_eq!(pair.server.write(there, b"echo"), Ok(4));
                    *echoed += 1;
                } else if event.broken {
                    pair.server.close(event.conn).unwrap();
                    broken += 1;
                }
            }
            for event in wait(&mut pair.client) {
                assert!(!event.broken, "{:?}", pair.client.info(event.conn));
                if event.conn == here && event.readable {
                    assert_eq!(pair.client.read(here, &mut buffer), Ok(Received::Bytes(4)));
                    assert_eq!(pair.client.write(here, b"echo"), Ok(4));
                }
            }
            let all = u64::from(BURST) + 1;
            let connected = [&pair.client, &pair.server]
                .map(|context| context.totals().accepted + context.totals().connected);
            (if phase == 0 {
                connected == [all; 2]
            } else {
                broken == BURST
            })
            .then_some(())
        });
        // Let the last echo come home
        pair.until("home", |pair| {
            for event in wait(&mut pair.server) {
                assert_eq!(pair.server.read(event.conn, &mut buffer), Ok(Received::Bytes(4)));
                assert_eq!(pair.server.write(event.conn, b"echo"), Ok(4));
            }
            let event = wait(&mut pair.client).into_iter().find(|event| event.readable)?;
            pair.client.read(event.conn, &mut buffer).ok()
        });
    }
    println!("{calls} calls, echoes while they came and left: {echoes:?}");
    assert!(echoes.iter().all(|count| *count > 20), "{echoes:?}");
}

/// A server that is always behind: whenever it looks, more completions wait
/// than one round takes. It still hears soon of a client that aborts.
fn overload() {
    const CONNS: u32 = 160;
    const LIMIT: Duration = Duration::from_secs(2);
    let config = config(16, 256, 8192, CONNS);
    let mut server = open(SERVER, &config);
    let address = listen(&mut server);
    let (abort, aborted) = std::sync::mpsc::channel();
    let start = Instant::now();
    let client = thread::spawn(move || {
        let mut client = open(CLIENT, &config);
        let conns: Vec<_> =
            (0..CONNS).map(|n| client.connect(address, n.into()).unwrap()).collect();
        let (mut busy, mut buffer) = (None, [0; 8192]);
        let mut opened = 0;
        // 8 small messages of each connection are always under way
        loop {
            for event in wait(&mut client) {
                let mut again = 0;
                if event.opened {
                    opened += 1;
                    again = 8;
                }
                if event.readable {
                    match client.read(event.conn, &mut buffer) {
                        Ok(Received::Bytes(bytes)) => again = bytes / 32,
                        // The server is done
                        _ => return,
                    }
                }
                for _ in 0..again {
                    let _ = client.write(event.conn, &[1; 32]);
                }
            }
            if opened == CONNS && busy.is_none() {
                busy = Some(Instant::now());
            }
            if busy.is_some_and(|since| since.elapsed() > Duration::from_secs(3)) {
                client.abort(conns[0]).unwrap();
                abort.send(Instant::now()).unwrap();
                busy = Some(Instant::now() + side::STUCK);
            }
        }
    });
    let mut buffer = [0; 8192];
    let mut heard = None;
    while heard.is_none() {
        assert!(start.elapsed() < side::STUCK, "{:?}", server.totals());
        for event in wait(&mut server) {
            if event.broken {
                heard = Some(Instant::now());
            } else if event.readable {
                if let Ok(Received::Bytes(bytes)) = server.read(event.conn, &mut buffer) {
                    let _ = server.write(event.conn, &buffer[..bytes]);
                }
            }
        }
        // The application's work for up to 64 events
        thread::sleep(Duration::from_millis(5));
    }
    let took = heard.unwrap() - aborted.recv().unwrap();
    println!("heard of it after {took:?}");
    drop(server);
    client.join().unwrap();
    assert!(took < LIMIT);
}

/// Point 7: with one send buffer for each connection, a caller that writes to
/// only one gets on, whatever the others hold or wait for
fn one_send_buffer_each() {
    const COUNT: usize = 4;
    let few = Config {
        send_buffers: Some(COUNT as u32),
        ..config(4, 100, 500, COUNT as u32)
    };
    let mut pair = Pair::new(&few, &config(4, 100, 0, COUNT as u32));
    let conns: Vec<_> = (0..COUNT).map(|_| pair.connect()).collect();
    // All have their buffer on its way or waiting, and want another
    for [here, _] in &conns {
        assert_eq!(pair.client.write(*here, &[7; 300]), Ok(92));
        assert_eq!(pair.client.write(*here, &[7; 300]), Err(WriteError::NoSendBuffer));
    }
    let [here, there] = conns[1];
    let (mut sent, mut read, mut refused) = (92, 0, 0);
    let mut buffer = [0; 1000];
    pair.until("written", |pair| {
        match pair.client.write(here, &[7; 300]) {
            Ok(taken) => sent += taken,
            Err(WriteError::NoSendBuffer | WriteError::NoSlot) => refused += 1,
            Err(error) => panic!("{error}"),
        }
        // Not one event is looked at
        pair.client.wait(&mut pair.events, 0, Some(Duration::ZERO)).unwrap();
        wait(&mut pair.server);
        if let Ok(Received::Bytes(bytes)) = pair.server.read(there, &mut buffer) {
            read += bytes;
        }
        (sent > 30_000).then_some(())
    });
    println!("{sent} bytes, {refused} refusals");
    // One gives up, one is closed, one still waits, and is told
    pair.client.watch_writable(conns[0][0], false).unwrap();
    pair.client.close(conns[2][0]).unwrap();
    pair.client.watch_writable(here, false).unwrap();
    let writable = pair.until("writable", |pair| {
        wait(&mut pair.server);
        wait(&mut pair.client).into_iter().find(|event| event.writable)
    });
    assert_eq!(writable.conn, conns[3][0]);
    assert!(pair.client.write(conns[3][0], b"x").is_ok());
}

/// A client that takes only messages of 64 bytes, and reads none, holds no more
/// of the server's send buffers than its part: the next one gets all of its own
fn small_messages() {
    let mut pair = Pair::new(&config(16, 64, 0, 1), &config(16, 4096, 65_536, 2));
    let data = vec![7; 1 << 20];
    let [small, to_small] = pair.connect();
    // 16 messages on their way, and 17 that wait
    assert_eq!(pair.server.write(to_small, &data), Ok(33 * 56));
    assert_eq!(pair.server.write(to_small, &data), Err(WriteError::NoSlot));
    let mut other = open(CLIENT, &config(16, 4096, 0, 1));
    std::mem::swap(&mut pair.client, &mut other);
    let [_, to_other] = pair.connect();
    assert_eq!(pair.server.write(to_other, &data), Ok(16 * 4088 + 65_536));
    // It hears of room once the first client reads
    std::mem::swap(&mut pair.client, &mut other);
    let mut buffer = [0; 4096];
    pair.until("writable", |pair| {
        wait(&mut pair.client);
        let _ = pair.client.read(small, &mut buffer);
        let events = wait(&mut pair.server);
        events.into_iter().find(|event| event.conn == to_small && event.writable)
    });
    assert!(pair.server.write(to_small, b"more").is_ok());
}

/// A server thread that doesn't come to `wait` for 100 ms, again and again,
/// under load: nobody fails, everything arrives
fn pause() {
    let config = config(16, 2048, 8192, 32);
    let plan = Plan::new(60_000, 60_000);
    let mut server = Side::new(SERVER, &config, plan, 1);
    let address = listen(&mut server.context);
    let client = thread::spawn(move || {
        let mut client = Side::new(CLIENT, &config, plan, 2);
        for number in 0..32 {
            client.connect(address, number);
        }
        let mut watch = Watch::new();
        while !client.idle() {
            client.turn(16);
            watch.check(&[&client]);
        }
        client
    });
    let (mut pauses, mut next) = (0, Instant::now());
    let mut watch = Watch::new();
    while server.finished < 32 || !server.idle() {
        server.turn(16);
        watch.check(&[&server]);
        if Instant::now() > next {
            thread::sleep(Duration::from_millis(100));
            next = Instant::now() + Duration::from_millis(20);
            pauses += 1;
        }
    }
    println!("{pauses} pauses");
    assert!(pauses >= 5);
    settled(&client.join().unwrap(), &server, 32);
}

// ---- The rest of the interface ----

/// What the device can't provide is named with both numbers
fn limits() {
    let refused = |config: Config| {
        let config = Config {
            device: Device::WithAddress(SERVER.into()),
            ..config
        };
        let error = Context::open(&config).expect_err("more than there is");
        println!("{error}");
        error
    };
    for (config, name) in [
        (config(64, 64, 0, 256), "max_cqe"),
        (config(5000, 64, 0, 256), "max_srq_wr"),
        (
            Config {
                send_queue: Some(1),
                ..config(1, 64, 0, 1 << 21)
            },
            "max_qp",
        ),
    ] {
        match refused(config) {
            OpenError::Limit { limit, needed, available, .. } => {
                assert!(needed > available && available > 0);
                assert_eq!(limit, name);
            }
            other => panic!("{other}"),
        }
    }
    let few = Config {
        recv_buffers: Some(10),
        ..config(8, 64, 0, 1)
    };
    assert!(matches!(
        refused(few),
        OpenError::Setting { name: "recv_buffers", value: 10, .. }
    ));
    let other = Config {
        device: Device::Named("mlx5_7".to_string()),
        ..Config::default()
    };
    assert!(matches!(Context::open(&other), Err(OpenError::NoDevice(_))));
    assert!(matches!(Context::open(&Config::default()), Err(OpenError::NoDevice(_))));
    // Any peer's address leads to its device
    let toward = Config {
        device: Device::Toward((SERVER, 1).into()),
        ..config(1, 64, 0, 1)
    };
    let mut context = Context::open(&toward).unwrap();
    assert_eq!(context.config().device, Device::Named("rxe0".to_string()));
    // Nobody listens there; and one more connection than there may be
    let conn = context.connect((SERVER, 1).into(), 5).unwrap();
    match context.connect((SERVER, 1).into(), 6) {
        Err(ConnectError::TooManyConnections { max: 1, closing: 0 }) => {}
        other => panic!("{other:?}"),
    }
    let mut events = Vec::new();
    context.wait(&mut events, 1, Some(side::STUCK)).unwrap();
    assert!(events[0].broken && events[0].tag == 5);
    let read = context.read(conn, &mut [0]);
    assert!(
        matches!(&read, Err(ReadError::Broken(f)) if f.cause == Cause::Refused),
        "{read:?}"
    );
    context.close(conn).unwrap();
    context.connect((SERVER, 1).into(), 7).unwrap();
    // A server without a place for one more says so
    let mut pair = Pair::new(&config(8, 64, 0, 2), &config(8, 64, 0, 1));
    pair.connect();
    let conn = pair.client.connect(pair.address, 2).unwrap();
    pair.until("refused", |pair| {
        wait(&mut pair.server);
        wait(&mut pair.client).into_iter().find(|event| event.broken)
    });
    let failure = pair.client.info(conn).unwrap().failure.unwrap();
    assert_eq!(failure.cause, Cause::PeerFull);
    assert_eq!(pair.server.totals().refused_full, 1);
}

/// Who may lock any amount is told by a capability, which a child gives up
fn memlock() {
    assert!(me(&["memlock"]).status().unwrap().success());
}

fn memlock_child() {
    const IPC_LOCK: u32 = 14;
    const VERSION_3: u32 = 0x2008_0522;
    let limit = libc::rlimit { rlim_cur: 1 << 20, rlim_max: 1 << 20 };
    let header = [VERSION_3, 0];
    // Effective, permitted and inheritable, for 32 capabilities each time
    let most = !(1u32 << IPC_LOCK);
    let sets = [[most, most, 0], [0; 3]];
    // SAFETY: one valid limit; a header and two sets as version 3 has them
    let results = unsafe {
        [
            i64::from(libc::setrlimit(libc::RLIMIT_MEMLOCK, &raw const limit)),
            libc::syscall(libc::SYS_capset, header.as_ptr(), sets.as_ptr()),
        ]
    };
    assert_eq!(results, [0; 2]);
    let config = Config {
        device: Device::WithAddress(SERVER.into()),
        ..config(64, 8192, 0, 8)
    };
    let error = Context::open(&config).expect_err("only 1 MiB may be locked");
    println!("{error}");
    match error {
        OpenError::Limit {
            limit: "RLIMIT_MEMLOCK",
            needed,
            available,
            ..
        } => {
            assert_eq!(available, 1 << 20);
            assert!(needed >= 8 * 67 * 8192);
        }
        other => panic!("{other}"),
    }
}

/// Connects that can't succeed, and what each is called: to an address that
/// nobody has, and to a server that doesn't look
fn failing_connects() {
    let connect_timeout = Duration::from_secs(1);
    let mut client = open(CLIENT, &Config { connect_timeout, ..config(4, 256, 0, 2) });
    let silent = Listener::bind((SERVER, 0).into(), 8).unwrap();
    for (address, cause) in [
        (SocketAddr::from(([10, 0, 0, 77], 7000)), Cause::Unreachable),
        (silent.local_addr(), Cause::ConnectTimeout),
    ] {
        let start = Instant::now();
        let conn = client.connect(address, 0).unwrap();
        while !wait(&mut client).iter().any(|event| event.broken) {
            assert!(start.elapsed() < 3 * connect_timeout, "{cause:?}");
        }
        assert_eq!(client.info(conn).unwrap().failure.unwrap().cause, cause);
        client.close(conn).unwrap();
    }
}

/// The id of a closed connection never reaches the next one at its place
fn old_ids() {
    let config = config(4, 256, 0, 1);
    let mut pair = Pair::new(&config, &config);
    let mut old = None;
    for _ in 0..3 {
        let [here, there] = pair.connect();
        assert_eq!(pair.client.write(here, b"secret"), Ok(6));
        pair.work(A_WHILE);
        if let Some(old) = old {
            let mut buffer = [0; 9];
            assert_eq!(pair.server.read(old, &mut buffer), Err(ReadError::Unknown));
            assert_eq!(pair.server.write(old, b"x"), Err(WriteError::Unknown));
            assert_eq!(pair.server.close(old), Err(xylem_rdma::Unknown));
        }
        old = Some(there);
        pair.client.close(here).unwrap();
        pair.server.close(there).unwrap();
        pair.until("closed", |pair| {
            pair.work(Duration::from_millis(1));
            (pair.client.totals().closing + pair.server.totals().closing == 0).then_some(())
        });
    }
}

/// Several slices in one call, across messages, as if they were one
fn vectored() {
    let config = config(4, 64, 4096, 1);
    let mut pair = Pair::new(&config, &config);
    let [here, there] = pair.connect();
    let data: Vec<u8> = (0..1000).map(|at| byte(1, true, at)).collect();
    let parts = [&data[..3], &[], &data[3..700], &data[700..]].map(IoSlice::new);
    assert_eq!(pair.client.write_vectored(here, &parts), Ok(data.len()));
    let mut got = Vec::<u8>::new();
    pair.until("read", |pair| {
        pair.work(Duration::from_millis(1));
        let (mut first, mut last) = ([0; 5], [0; 90]);
        let mut parts = [&mut first[..], &mut [], &mut last[..]].map(IoSliceMut::new);
        match pair.server.read_vectored(there, &mut parts) {
            Ok(Received::Bytes(bytes)) => got.extend(&[&first[..], &last[..]].concat()[..bytes]),
            other => assert_eq!(other, Err(ReadError::Empty)),
        }
        (got.len() >= data.len()).then_some(())
    });
    assert!(got == data);
}

/// The client ends first, and the answer is much longer than its slots
fn half_close() {
    for slots in [1, 2, 5] {
        let config = config(slots, 512, 0, 2);
        let plan = Plan {
            answer_last: true,
            ..Plan::new(1000, 60_000)
        };
        let [client, _] = exchange([&config, &config], 2, plan, [1, 1]);
        assert!(client.context.totals().counters.credit_sent > 10);
    }
}

/// The last answer, then END and at once a close: nothing is lost
fn last_answer() {
    // The server waits this long for the client's connection manager, which
    // doesn't answer while nobody looks
    let close_timeout = Duration::from_millis(200);
    let config = Config {
        close_timeout,
        ..config(16, 1024, 65_536, 1)
    };
    let mut pair = Pair::new(&config, &config);
    for round in 0..50 {
        let [here, there] = pair.connect();
        pair.client.shutdown(here).unwrap();
        let answer: Vec<u8> = (0..12_000).map(|at| byte(round, false, at)).collect();
        assert_eq!(pair.server.write(there, &answer), Ok(answer.len()));
        pair.server.close(there).unwrap();
        // The client looks at nothing until the server is done and gone
        pair.until("gone", |pair| {
            wait(&mut pair.server);
            (pair.server.totals().closing == 0).then_some(())
        });
        let (mut got, mut buffer) = (Vec::<u8>::new(), [0; 777]);
        pair.until("read", |pair| {
            wait(&mut pair.client);
            match pair.client.read(here, &mut buffer) {
                Ok(Received::Bytes(bytes)) => got.extend(&buffer[..bytes]),
                Ok(Received::End) => return Some(()),
                Err(ReadError::Empty) => {}
                Err(error) => panic!("{error}"),
            }
            None
        });
        assert!(got == answer);
        assert_eq!(pair.client.info(here).unwrap().failure, None);
        pair.client.close(here).unwrap();
        pair.until("closed", |pair| {
            pair.work(Duration::from_millis(1));
            (pair.client.totals().closing == 0).then_some(())
        });
    }
    let totals = pair.server.totals();
    assert_eq!((totals.closes_cut, totals.broken), (0, 0), "{totals:?}");
}

/// One connection isn't read; the others go on, and it does once it is
fn one_does_not_read() {
    let config = config(4, 1024, 4096, 8);
    let plan = Plan::new(50_000, 50_000);
    let mut client = Side::new(CLIENT, &config, plan, 5);
    let mut server = Side::new(SERVER, &config, plan, 6);
    let address = listen(&mut server.context);
    let deaf = client.connect(address, 0);
    client.context.watch_readable(deaf, false).unwrap();
    client.peers.get_mut(&deaf).unwrap().deaf = true;
    for number in 1..8 {
        client.connect(address, number);
    }
    let mut watch = Watch::new();
    while client.finished < 7 || server.finished < 7 {
        client.turn(16);
        server.turn(16);
        watch.check(&[&client, &server]);
    }
    let info = client.context.info(deaf).unwrap();
    assert_eq!((info.unread_messages, info.counters.own_slots_used_max), (4, 4), "{info:?}");
    client.context.watch_readable(deaf, true).unwrap();
    client.peers.get_mut(&deaf).unwrap().deaf = false;
    finish(&mut client, &mut server, [1, 1]);
    settled(&client, &server, 8);
}

/// Closing with unread bytes, while more arrive, is in order for both
fn close_unread() {
    let config = config(4, 1024, 65_536, 2);
    let mut pair = Pair::new(&config, &config);
    let [here, there] = pair.connect();
    assert_eq!(pair.client.write(here, &[1; 30_000]), Ok(30_000));
    pair.work(A_WHILE);
    assert_eq!(pair.server.info(there).unwrap().unread_messages, 4);
    pair.server.close(there).unwrap();
    pair.client.close(here).unwrap();
    pair.until("closed", |pair| {
        pair.work(Duration::from_millis(1));
        (pair.client.totals().closing + pair.server.totals().closing == 0).then_some(())
    });
    let [client, server] = [pair.client.totals(), pair.server.totals()];
    assert_eq!((client.closes_cut, server.closes_cut), (0, 0), "{client:?} {server:?}");
    assert_eq!((client.bytes_unsent, server.bytes_discarded), (0, 30_000));
    // A peer that never ends: the close is cut after its limit, and says so
    let [here, there] = pair.connect();
    let start = Instant::now();
    pair.server.close(there).unwrap();
    pair.until("cut", |pair| {
        pair.work(Duration::from_millis(1));
        (pair.server.totals().closing == 0).then_some(())
    });
    assert!((1.9..3.5).contains(&start.elapsed().as_secs_f32()), "{:?}", start.elapsed());
    let totals = pair.server.totals();
    assert_eq!(totals.closes_cut, 1);
    println!("{:?}", totals.last_cut);
    // It saw the end, and then the break
    pair.work(A_WHILE);
    assert_eq!(pair.client.read(here, &mut [0]), Ok(Received::End));
    assert!(matches!(pair.client.write(here, b"x"), Err(WriteError::Broken(_))));
}

fn abort() {
    let config = config(4, 1024, 65_536, 2);
    let mut pair = Pair::new(&config, &config);
    let [here, there] = pair.connect();
    assert_eq!(pair.client.write(here, &[1; 2000]), Ok(2000));
    pair.work(A_WHILE);
    pair.client.abort(here).unwrap();
    assert_eq!(pair.client.abort(here), Err(xylem_rdma::Unknown));
    pair.work(A_WHILE);
    assert_eq!(pair.server.read(there, &mut [0; 5000]), Ok(Received::Bytes(2000)));
    let Err(ReadError::Broken(failure)) = pair.server.read(there, &mut [0]) else {
        panic!("an abort is no end");
    };
    assert_eq!((failure.cause, failure.by_peer()), (Cause::Disconnected, true));
    let totals = pair.client.totals();
    assert_eq!((totals.broken, totals.closes_cut, totals.closing), (0, 0, 0), "{totals:?}");
}

fn descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// Many short connections that end in every way, few places, old ids
fn reconnects() {
    let config = config(3, 256, 1000, 8);
    let mut pair = Pair::new(&config, &config);
    let mut random = Random(9 + round());
    let mut old: Vec<ConnId> = Vec::new();
    let (mut started, mut before) = (0u64, 0);
    let mut buffer = [0; 2000];
    let mut watch = Instant::now();
    while started < 1500 || pair.client.totals().open > 0 {
        if started == 100 {
            before = descriptors();
        }
        if started < 1500 {
            if let Ok(id) = pair.client.connect(pair.address, started) {
                assert!(!old.contains(&id), "{id:?} was used before");
                old.push(id);
                started += 1;
                watch = Instant::now();
            }
        }
        assert!(watch.elapsed() < side::STUCK * 2, "{:?}", pair.client.totals());
        for (context, is_client) in [(&mut pair.client, true), (&mut pair.server, false)] {
            for event in wait(context) {
                let id = event.conn;
                // Bytes sometimes, and an end of one kind or another
                let _ = context.write(id, &buffer[..random.below(1500) as usize + 1]);
                let _ = context.read(id, &mut buffer);
                match random.below(6) {
                    0 => context.abort(id).unwrap(),
                    1 | 2 => context.close(id).unwrap(),
                    3 => context.shutdown(id).unwrap(),
                    _ if event.broken => context.close(id).unwrap(),
                    _ => {}
                }
                if is_client && !old.is_empty() {
                    let some = old[random.below(old.len() as u64) as usize];
                    let known = context.info(some).is_some();
                    assert_eq!(context.set_tag(some, 1).is_ok(), known);
                }
            }
        }
    }
    pair.until("closed", |pair| {
        for event in wait(&mut pair.server) {
            pair.server.close(event.conn).unwrap();
        }
        pair.work(Duration::from_millis(1));
        let [a, b] = [pair.client.totals(), pair.server.totals()];
        (a.closing + b.closing + a.open + b.open == 0).then_some(())
    });
    println!("{}", repeated());
    assert!(descriptors() <= before, "{before} descriptors became {}", descriptors());
    for context in [&pair.client, &pair.server] {
        let totals = context.totals();
        println!("{totals:?}");
        assert_eq!(
            (totals.recv_posted, totals.send_free),
            (totals.recv_buffers, totals.send_buffers)
        );
        assert_eq!((totals.drains_cut, totals.late_completions), (0, 0));
    }
}

/// After many aborts the device must still have every receive buffer: with
/// room for one connection, only 3 may be missing before a message finds none.
///
/// A message is one packet here. Software RDMA (Linux 6.12, rxe_resp.c) takes
/// a buffer with a message's first packet, and loses it if the connection stops
/// before the last one. With 8 packets this check fails every time.
fn full_after_aborts() {
    const PACKET: u32 = 1024;
    const BYTES: usize = 60_000;
    let config = config(4, PACKET, 65_536, 1);
    let mut pair = Pair::new(&config, &config);
    let mut random = Random(3);
    for _ in 0..60 {
        let [here, there] = pair.connect();
        let _ = pair.client.write(here, &[1; BYTES]);
        let _ = pair.server.write(there, &[2; BYTES]);
        thread::sleep(Duration::from_micros(random.below(3000)));
        let [first, second] = if random.below(2) == 0 { [0, 1] } else { [1, 0] };
        for side in [first, second] {
            match side {
                0 => pair.client.abort(here).unwrap(),
                _ => pair.server.abort(there).unwrap(),
            }
            pair.work(Duration::from_millis(1));
        }
        pair.until("closed", |pair| {
            pair.work(Duration::from_millis(1));
            (pair.client.totals().closing + pair.server.totals().closing == 0).then_some(())
        });
    }
    let conns: Vec<_> = (0..1).map(|_| pair.connect()).collect();
    for [here, there] in &conns {
        assert_eq!(pair.client.write(*here, &[1; BYTES]), Ok(BYTES));
        assert_eq!(pair.server.write(*there, &[2; BYTES]), Ok(BYTES));
    }
    pair.work(A_WHILE);
    let mut lost = [0; 2];
    for [here, there] in &conns {
        for (i, info) in [pair.client.info(*here), pair.server.info(*there)].iter().enumerate() {
            let info = info.as_ref().unwrap();
            if info.failure.is_some() || info.unread_messages != 4 {
                println!("{info:?}");
                lost[i] += 1;
            }
        }
    }
    assert_eq!(lost, [0; 2], "connections (client, server) that found no buffer for a slot");
}

// ---- Sleeping ----

/// How a side slept: how often, and how often nothing woke it although there
/// was something to do
#[derive(Clone, Copy, Debug, Default)]
struct Slept {
    times: u32,
    missed: u32,
}

/// Work until `done`, asleep on the descriptor whenever there is nothing to
/// do. No other look at anything: a sleep of 5 s whose next round then finds
/// something was a wake-up that didn't come.
fn asleep(side: &mut Side, done: impl Fn(&Side) -> bool) -> Slept {
    const LONG: i32 = 5_000;
    let mut slept = Slept::default();
    let mut watch = Watch::new();
    while !done(side) {
        if side.turn(16) || !side.context.arm().unwrap() {
            continue;
        }
        let progress = side.progress;
        let mut poll = libc::pollfd {
            fd: side.context.fd().as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid `pollfd`
        let ready = unsafe { libc::poll(&raw mut poll, 1, LONG) };
        slept.times += 1;
        if ready == 0 {
            let before = side.context.totals().counters;
            side.turn(16);
            if side.progress != progress || side.context.totals().counters != before {
                slept.missed += 1;
                println!("MISSED WAKE-UP: {}", side.describe());
            }
        }
        watch.check(&[side]);
    }
    slept
}

/// Sleep until the context's descriptor wakes, or for 10 s
fn sleep(context: &Context) {
    woken(context, Duration::from_secs(10));
}

/// Sleep, and say whether the context's descriptor woke within `limit`
fn woken(context: &Context, limit: Duration) -> bool {
    let mut entry = libc::pollfd {
        fd: context.fd().as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one valid entry
    unsafe { libc::poll(&raw mut entry, 1, limit.as_millis() as libc::c_int) > 0 }
}

/// A caller that sleeps while a close waits for a silent peer: its time limit
/// wakes it
fn sleep_timer() {
    let config = config(4, 256, 0, 1);
    let mut pair = Pair::new(&config, &config);
    let [_, there] = pair.connect();
    pair.server.close(there).unwrap();
    pair.work(A_WHILE);
    let start = Instant::now();
    while pair.server.totals().closing > 0 {
        // `arm` may finish the close itself, and then nothing is left to wake
        if pair.server.arm().unwrap() && pair.server.totals().closing > 0 {
            sleep(&pair.server);
        }
        wait(&mut pair.server);
    }
    let took = start.elapsed();
    assert!(took < Duration::from_secs(4), "closed after {took:?}");
}

/// Both sides sleep on their descriptors, each in a thread of its own
fn both_asleep(config: &Config, count: u64, rounds: u64, plan: Plan) -> [Slept; 2] {
    let mut server = Side::new(SERVER, config, plan, 1);
    let address = listen(&mut server.context);
    let total = count * rounds;
    let config = config.clone();
    let client = thread::spawn(move || {
        let mut client = Side::new(CLIENT, &config, plan, 2);
        let mut slept = Slept::default();
        for round in 0..rounds {
            for number in 0..count {
                client.connect(address, round * count + number);
            }
            let more = asleep(&mut client, Side::idle);
            slept.times += more.times;
            slept.missed += more.missed;
        }
        (client, slept)
    });
    let there = asleep(&mut server, |side| side.finished == total && side.idle());
    let (client, here) = client.join().unwrap();
    println!("{total} connections: client slept {here:?}, server {there:?}");
    settled(&client, &server, total);
    [here, there]
}

fn sleeping() {
    let slept = both_asleep(&config(4, 1024, 4096, 16), 16, 4, Plan::new(30_000, 30_000));
    assert!(slept.iter().all(|slept| slept.times > 50 && slept.missed == 0), "{slept:?}");
}

fn loss_sleeping() {
    netem("veth0", Some("1%"));
    netem("veth1", Some("1%"));
    let few = config(2, 1024, 0, 4);
    let [mut times, mut missed] = [0; 2];
    let start = Instant::now();
    for _ in 0..20 {
        // Small messages that go to and fro: a sleep after nearly each
        let plan = Plan {
            write: [1, 2000],
            ..Plan::new(20_000, 20_000)
        };
        for slept in both_asleep(&few, 4, 1, plan) {
            times += slept.times;
            missed += slept.missed;
        }
        if start.elapsed() > Duration::from_secs(150) {
            break;
        }
    }
    println!("asleep {times} times, {missed} without a wake-up");
    assert!(times > 500 && missed == 0);
}

// ---- Two processes, and trouble ----

const SHARED: (Plan, u16, u32, u32, u32) = (Plan::new(400_000, 400_000), 16, 2048, 8192, 16);

fn shared_config() -> Config {
    let (_, slots, message, wait, connections) = SHARED;
    config(slots, message, wait, connections)
}

/// The server process: says its address, works until its input ends and every
/// connection is gone, and then says what it counted
fn serve() {
    let mut server = Side::new(SERVER, &shared_config(), SHARED.0, 3);
    server.may_break = true;
    println!("{}", listen(&mut server.context));
    let input = thread::spawn(|| std::io::stdin().read_line(&mut String::new()).unwrap());
    while !input.is_finished() || !server.idle() {
        server.turn(16);
    }
    server.check_account();
    println!("{} {}", server.finished, numbers(&server.context.totals().counters));
}

fn numbers(counters: &Counters) -> String {
    let c = counters;
    let all = [
        c.data_sent,
        c.data_received,
        c.credit_sent,
        c.credit_received,
        c.end_sent,
        c.end_received,
        c.bytes_sent,
        c.bytes_received,
        c.credits_sent,
        c.credits_received,
        c.ended_control_unconfirmed,
        c.ended_data_unconfirmed,
    ];
    all.map(|number| number.to_string()).join(" ")
}

struct Server {
    child: Child,
    output: BufReader<std::process::ChildStdout>,
    address: SocketAddr,
}

impl Server {
    fn start() -> Self {
        let mut child =
            me(&["serve"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        Self {
            child,
            output,
            address: line.trim().parse().unwrap(),
        }
    }

    fn signal(&self, signal: i32) {
        // SAFETY: no pointers
        assert_eq!(unsafe { libc::kill(self.child.id() as i32, signal) }, 0);
    }

    /// Let it finish, and return what it counted
    fn finish(mut self) -> (u64, Counters) {
        writeln!(self.child.stdin.take().unwrap(), "done").unwrap();
        let mut line = String::new();
        self.output.read_line(&mut line).unwrap();
        assert!(self.child.wait().unwrap().success());
        let numbers: Vec<u64> =
            line.split_whitespace().map(|number| number.parse().unwrap()).collect();
        let [finished, a, b, c, d, e, f, g, h, i, j, k, l] = numbers[..] else {
            panic!("the server says {line:?}");
        };
        let counters = Counters {
            data_sent: a,
            data_received: b,
            credit_sent: c,
            credit_received: d,
            end_sent: e,
            end_received: f,
            bytes_sent: g,
            bytes_received: h,
            credits_sent: i,
            credits_received: j,
            ended_control_unconfirmed: k,
            ended_data_unconfirmed: l,
            ..Counters::default()
        };
        (finished, counters)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A client with `count` connections to a server process that are well under
/// way
fn under_load(server: &Server, count: u64) -> Side {
    let mut client = Side::new(CLIENT, &shared_config(), SHARED.0, 4);
    for number in 0..count {
        client.connect(server.address, number);
    }
    let mut watch = Watch::new();
    while client.peers.values().any(|peer: &Peer| peer.read < 5000) {
        client.turn(16);
        watch.check(&[&client]);
    }
    assert_eq!(client.finished, 0, "the load is too short");
    client.may_break = true;
    client
}

fn two_processes() {
    let server = Server::start();
    let mut client = Side::new(CLIENT, &shared_config(), SHARED.0, 4);
    for number in 0..16 {
        client.connect(server.address, number);
    }
    let mut watch = Watch::new();
    while !client.idle() {
        client.turn(16);
        watch.check(&[&client]);
    }
    client.check_account();
    let mine = client.context.totals().counters;
    let (finished, theirs) = server.finish();
    assert_eq!((client.finished, finished), (16, 16));
    compare(&mine, &theirs);
    compare(&theirs, &mine);
}

/// Every connection of `client` breaks, by the peer's fault; none ends
fn all_break(client: &mut Side, causes: &[Cause]) -> Duration {
    let start = Instant::now();
    let mut watch = Watch::new();
    while !client.idle() {
        client.turn(16);
        watch.check(&[client]);
    }
    assert_eq!((client.finished, client.broken.len()), (0, 16));
    for failure in &client.broken {
        assert!(causes.contains(&failure.cause) && failure.by_peer(), "{failure:?}");
    }
    println!("{} after {:?}", client.broken[0], start.elapsed());
    client.check_account();
    start.elapsed()
}

fn killed() {
    let server = Server::start();
    let mut client = under_load(&server, 16);
    server.signal(libc::SIGKILL);
    all_break(&mut client, &[Cause::Disconnected, Cause::NotAnswering]);
}

/// A stopped process: its device still takes what there are buffers for. A
/// close is cut after its limit.
fn stopped() {
    let server = Server::start();
    let mut client = under_load(&server, 16);
    server.signal(libc::SIGSTOP);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(2) {
        client.turn(16);
    }
    assert!(client.broken.is_empty() && client.peers.len() == 16);
    let conns: Vec<_> = client.peers.keys().copied().collect();
    let start = Instant::now();
    for conn in conns {
        client.context.close(conn).unwrap();
    }
    client.peers.clear();
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "closing took {:?}",
        start.elapsed()
    );
    while !client.idle() {
        client.turn(16);
        assert!(start.elapsed() < Duration::from_secs(8), "{:?}", client.context.totals());
    }
    let totals = client.context.totals();
    println!("closed after {:?}: {:?}", start.elapsed(), totals.last_cut);
    assert_eq!(totals.closes_cut, 16);
    client.check_account();
}

fn netem(device: &str, loss: Option<&str>) {
    let mut tc = Command::new("tc");
    match loss {
        Some(loss) => {
            let args = ["qdisc", "replace", "dev", device, "root", "netem", "loss", loss];
            assert!(tc.args(args).status().unwrap().success());
        }
        None => {
            let args = ["qdisc", "del", "dev", device, "root"];
            // An error says that there is none
            let _ = tc.args(args).stderr(Stdio::null()).status().unwrap();
        }
    }
}

/// A host that isn't there any more: the device gives up
fn vanished() {
    let server = Server::start();
    let mut client = under_load(&server, 16);
    netem("veth0", Some("100%"));
    netem("veth1", Some("100%"));
    all_break(&mut client, &[Cause::NotAnswering]);
}

/// Both sides have sent END, but one end never arrived: in order for the side
/// that has the other's, counted as unconfirmed, and as DATA if there was some
fn one_way_loss() {
    for with_data in [false, true] {
        let config = config(4, 1024, 0, 2);
        let mut pair = Pair::new(&config, &config);
        let [here, there] = pair.connect();
        // The server's end has to arrive. If the kernel asked for the client's
        // address just now, the answer would be lost and the end never sent;
        // `lost_neighbour` is about that.
        let address = std::fs::read_to_string("/sys/class/net/veth0/address").unwrap();
        let known = ["neigh", "replace", "10.0.0.1", "lladdr", address.trim(), "dev", "veth1"];
        let known = Command::new("ip").args(known).args(["nud", "reachable"]).status().unwrap();
        assert!(known.success());
        // Nothing of the client's arrives any more
        netem("veth0", Some("100%"));
        if with_data {
            assert_eq!(pair.client.write(here, b"lost"), Ok(4));
        }
        pair.client.shutdown(here).unwrap();
        pair.server.shutdown(there).unwrap();
        pair.until("ended", |pair| {
            pair.work(Duration::from_millis(1));
            pair.client.info(here).unwrap().end_received.then_some(())
        });
        assert_eq!(pair.client.read(here, &mut [0]), Ok(Received::End));
        let start = Instant::now();
        pair.client.close(here).unwrap();
        pair.until("closed", |pair| {
            pair.work(Duration::from_millis(1));
            (pair.client.totals().closing == 0).then_some(())
        });
        let totals = pair.client.totals();
        println!("data {with_data}: closed after {:?}: {totals:?}", start.elapsed());
        assert!(start.elapsed() < Duration::from_secs(4));
        assert_eq!((totals.broken, totals.closes_cut), (0, 0));
        let counters = totals.counters;
        let kinds = (counters.ended_data_unconfirmed, counters.ended_control_unconfirmed);
        assert_eq!(kinds, if with_data { (1, 0) } else { (0, 1) });
        assert_eq!(totals.bytes_unconfirmed, if with_data { 4 } else { 0 });
        // The server never saw the client's end: that is a failure, never an
        // end
        pair.until("broken", |pair| wait(&mut pair.server).into_iter().find(|event| event.broken));
        assert!(matches!(pair.server.read(there, &mut [0]), Err(ReadError::Broken(_))));
        netem("veth0", None);
    }
}

/// How many queue pairs the server's device has
fn queue_pairs() -> u32 {
    let out = Command::new("rdma").args(["resource", "show"]).output().unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    let line = text.lines().find(|line| line.contains(" rxe1:")).unwrap();
    let mut words = line.split_whitespace().skip_while(|word| *word != "qp").skip(1);
    words.next().unwrap().parse().unwrap()
}

/// The peer goes, and then the kernel's knowledge of its hardware address, as
/// happens after a while. The last packets to it wait in the kernel until it
/// stops asking, after 3 s, and software RDMA destroys no queue pair before
/// they are gone. The thread must not wait with it.
fn lost_neighbour() {
    let config = config(4, 1024, 0, 2);
    let mut pair = Pair::new(&config, &config);
    let without = queue_pairs();
    let [_, there] = pair.connect();
    assert_eq!(queue_pairs(), without + 1);
    netem("veth0", Some("100%"));
    assert_eq!(pair.server.write(there, b"lost"), Ok(4));
    // The device gives up after more than 4 s. Its last tries shall wait.
    pair.work(Duration::from_millis(2500));
    let forget = ["neigh", "del", "10.0.0.1", "dev", "veth1"];
    assert!(Command::new("ip").args(forget).status().unwrap().success());
    pair.until("broken", |pair| wait(&mut pair.server).into_iter().find(|event| event.broken));
    let start = Instant::now();
    pair.server.close(there).unwrap();
    assert_eq!(queue_pairs(), without + 1);
    // It goes later, which also wakes a caller that sleeps
    while queue_pairs() > without {
        if pair.server.arm().unwrap() && queue_pairs() > without {
            sleep(&pair.server);
        }
        wait(&mut pair.server);
    }
    let took = start.elapsed();
    println!("destroyed {took:?} after the break");
    assert!(took < Duration::from_secs(8), "destroyed after {took:?}");
}

fn loss() {
    netem("veth0", Some("1%"));
    netem("veth1", Some("1%"));
    let config = config(8, 2048, 8192, 16);
    exchange([&config, &config], 16, Plan::new(60_000, 60_000), [1, 1]);
}

/// How often this thread gave up the CPU by itself
fn sleeps() -> libc::c_long {
    // SAFETY: plain numbers, for which zero is valid
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: room for one
    assert_eq!(unsafe { libc::getrusage(libc::RUSAGE_THREAD, &raw mut usage) }, 0);
    usage.ru_nvcsw
}

/// While data flows, no call sleeps, not even for a moment, although packets
/// get lost: the thread's other connections would wait as well
fn never_sleeps() {
    let config = config(8, 2048, 8192, 1);
    let mut pair = Pair::new(&config, &config);
    let conns = pair.connect();
    netem("veth0", Some("1%"));
    netem("veth1", Some("1%"));
    let (mut buffer, mut got) = ([0; 5000], [0; 2]);
    let before = sleeps();
    pair.until("done", |pair| {
        for (n, context) in [&mut pair.client, &mut pair.server].into_iter().enumerate() {
            context.wait(&mut pair.events, 1, Some(Duration::from_millis(1))).unwrap();
            match context.write(conns[n], &[1; 3000]) {
                Ok(_)
                | Err(WriteError::NoSlot | WriteError::QueueFull | WriteError::NoSendBuffer) => {}
                Err(other) => panic!("{other}"),
            }
            if let Ok(Received::Bytes(bytes)) = context.read(conns[n], &mut buffer) {
                got[n] += bytes;
            }
        }
        (got[0].min(got[1]) > 3_000_000).then_some(())
    });
    assert_eq!(sleeps() - before, 0, "{got:?}");
}

/// Many short connections whose sides end at about the same time
fn loss_short() {
    netem("veth0", Some("1%"));
    netem("veth1", Some("1%"));
    let config = config(4, 1024, 4096, 8);
    let plan = Plan::new(200, 200);
    let mut client = Side::new(CLIENT, &config, plan, 7);
    let mut server = Side::new(SERVER, &config, plan, 8);
    let address = listen(&mut server.context);
    let (mut started, start) = (0, Instant::now());
    let mut slowest = Duration::ZERO;
    let mut last = Instant::now();
    let mut watch = Watch::new();
    while started < 600 && start.elapsed() < Duration::from_secs(150) || !client.idle() {
        if started < 600
            && start.elapsed() < Duration::from_secs(150)
            && client.context.totals().open < 4
        {
            if let Ok(id) = client.context.connect(address, started) {
                let peer = Peer { number: Some(started), ..Peer::default() };
                client.peers.insert(id, peer);
                started += 1;
            }
        }
        let before = client.finished;
        client.turn(16);
        server.turn(16);
        if client.finished != before {
            slowest = slowest.max(last.elapsed());
            last = Instant::now();
        }
        watch.check(&[&client, &server]);
    }
    let mut watch = Watch::new();
    while !server.idle() {
        server.turn(16);
        watch.check(&[&server]);
    }
    for side in [&client, &server] {
        side.check_account();
        let totals = side.context.totals();
        println!("{totals:?}");
        assert_eq!((side.finished, totals.broken, totals.closes_cut), (started, 0, 0));
        assert_eq!(totals.handshakes_failed, 0, "{:?}", totals.last_handshake_failure);
    }
    println!("{started} connections in {:?}, longest pause {slowest:?}", start.elapsed());
    assert!(started >= 100);
}
