//! One side of the checks: a context and what its application does with it
//!
//! It acts only on what `wait` reports. It reads after `readable`, and after a
//! refused write it writes again only after `writable`. So a report that is
//! missing shows as a connection that gets no further.
//!
//! No call of the engine may wait for a peer, so each is timed as well.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::ops::{Deref, DerefMut};
use std::time::{Duration, Instant};
use xylem_rdma::{
    Config, ConnId, ConnectError, ContextError, Counters, Device, Event, Failure, Listener,
    OpenError, ReadError, Received, Unknown, WriteError,
};

pub const CLIENT: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 1);
pub const SERVER: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 2);

/// Without any progress for this long, something is stuck
pub const STUCK: Duration = Duration::from_secs(25);

/// Longer than this, a call has held up all connections of its thread
const CALL_LIMIT: Duration = Duration::from_secs(1);

/// The engine's context, but any call that takes too long fails the case
#[derive(Debug)]
pub struct Context(Option<xylem_rdma::Context>);

/// `call`, which may take `allowed` longer than any other
fn timed<T>(what: &str, allowed: Duration, call: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = call();
    let took = start.elapsed();
    assert!(took < CALL_LIMIT + allowed, "one {what} took {took:?}; {}", repeated());
    result
}

/// What the kernels' connection managers had to send again so far
pub fn repeated() -> String {
    let count = |device, kind| {
        let path = format!("/sys/class/infiniband/{device}/ports/1/cm_tx_retries/{kind}");
        std::fs::read_to_string(path).map_or("?".to_string(), |text| text.trim().to_string())
    };
    let of =
        |device| format!("{device}: {} REP, {} DREQ", count(device, "rep"), count(device, "dreq"));
    format!("sent again by {}; {}", of("rxe0"), of("rxe1"))
}

impl Context {
    pub fn open(config: &Config) -> Result<Self, OpenError> {
        xylem_rdma::Context::open(config).map(|context| Self(Some(context)))
    }

    pub fn wait(
        &mut self,
        events: &mut Vec<Event>,
        max: usize,
        timeout: Option<Duration>,
    ) -> Result<(), ContextError> {
        // Without a limit, a check waits only for what is there already
        let allowed = timeout.unwrap_or_default();
        timed("wait", allowed, || (**self).wait(events, max, timeout))
    }

    pub fn arm(&mut self) -> Result<bool, ContextError> {
        timed("arm", Duration::ZERO, || (**self).arm())
    }

    pub fn connect(&mut self, peer: SocketAddr, tag: u64) -> Result<ConnId, ConnectError> {
        timed("connect", Duration::ZERO, || (**self).connect(peer, tag))
    }

    pub fn read(&mut self, conn: ConnId, buffer: &mut [u8]) -> Result<Received, ReadError> {
        timed("read", Duration::ZERO, || (**self).read(conn, buffer))
    }

    pub fn write(&mut self, conn: ConnId, data: &[u8]) -> Result<usize, WriteError> {
        timed("write", Duration::ZERO, || (**self).write(conn, data))
    }

    pub fn shutdown(&mut self, conn: ConnId) -> Result<(), Unknown> {
        timed("shutdown", Duration::ZERO, || (**self).shutdown(conn))
    }

    pub fn close(&mut self, conn: ConnId) -> Result<(), Unknown> {
        timed("close", Duration::ZERO, || (**self).close(conn))
    }

    pub fn abort(&mut self, conn: ConnId) -> Result<(), Unknown> {
        timed("abort", Duration::ZERO, || (**self).abort(conn))
    }
}

impl Deref for Context {
    type Target = xylem_rdma::Context;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref().expect("only `drop` takes it")
    }
}

impl DerefMut for Context {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0.as_mut().expect("only `drop` takes it")
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        let inner = self.0.take();
        if !std::thread::panicking() {
            timed("drop of a context", Duration::ZERO, || drop(inner));
        }
    }
}

pub struct Random(pub u64);

impl Random {
    pub fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let x = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (x ^ (x >> 31)) % limit
    }

    /// Small and large values are equally likely
    fn size(&mut self, [low, high]: [usize; 2]) -> usize {
        let bits = (high / low).ilog2() as u64 + 1;
        let top = (low << self.below(bits + 1)).min(high);
        low + self.below((top - low + 1) as u64) as usize
    }
}

/// What travels on each connection
#[derive(Clone, Copy, Debug)]
pub struct Plan {
    /// Bytes from the client, of which the first 8 name the connection, and
    /// from the server
    pub up: u64,
    pub down: u64,
    /// Smallest and largest write and read
    pub write: [usize; 2],
    pub read: [usize; 2],
    /// The server answers only after the client's end
    pub answer_last: bool,
}

impl Plan {
    pub const fn new(up: u64, down: u64) -> Self {
        Self {
            up,
            down,
            write: [1, 20_000],
            read: [1, 20_000],
            answer_last: false,
        }
    }
}

/// The byte at `position` of a stream of connection `number`
pub fn byte(number: u64, up: bool, position: u64) -> u8 {
    if up && position < 8 {
        return number.to_le_bytes()[position as usize];
    }
    let x = (position ^ number << 40 ^ u64::from(up) << 39).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (x >> 56) as u8
}

#[derive(Debug, Default)]
pub struct Peer {
    /// Known to the server once it has read it
    pub number: Option<u64>,
    pub first: Vec<u8>,
    pub written: u64,
    pub read: u64,
    /// A write was refused: wait for `writable`
    pub refused: bool,
    pub shut: bool,
    pub saw_end: bool,
    /// Don't read, whatever is reported
    pub deaf: bool,
}

pub struct Side {
    pub context: Context,
    pub plan: Plan,
    server: bool,
    pub peers: BTreeMap<ConnId, Peer>,
    pub random: Random,
    events: Vec<Event>,
    /// Connections that came to their end in order, with every byte right
    pub finished: u64,
    /// Those that broke, and why
    pub broken: Vec<Failure>,
    /// Whether a break is part of the case
    pub may_break: bool,
    /// Grows with everything that happens
    pub progress: u64,
    data: Vec<u8>,
}

pub fn open(ip: Ipv4Addr, config: &Config) -> Context {
    let config = Config {
        device: Device::WithAddress(ip.into()),
        ..config.clone()
    };
    Context::open(&config).unwrap_or_else(|error| panic!("cannot open {ip}: {error}"))
}

pub fn listen(context: &mut Context) -> SocketAddr {
    let listener = Listener::bind((SERVER, 0).into(), 1024).unwrap();
    let address = listener.local_addr();
    context.attach(listener, 7).unwrap();
    address
}

impl Side {
    pub fn new(ip: Ipv4Addr, config: &Config, plan: Plan, seed: u64) -> Self {
        Self {
            context: open(ip, config),
            plan,
            server: ip == SERVER,
            peers: BTreeMap::new(),
            random: Random(seed),
            events: Vec::new(),
            finished: 0,
            broken: Vec::new(),
            may_break: false,
            progress: 0,
            data: Vec::new(),
        }
    }

    pub fn connect(&mut self, to: SocketAddr, number: u64) -> ConnId {
        let id = self.context.connect(to, number).unwrap_or_else(|error| panic!("{error}"));
        self.peers.insert(id, Peer { number: Some(number), ..Peer::default() });
        id
    }

    /// One round: report at most `max` events and act on them. Returns whether
    /// there was anything to do.
    pub fn turn(&mut self, max: usize) -> bool {
        let mut events = std::mem::take(&mut self.events);
        self.context.wait(&mut events, max, Some(Duration::ZERO)).unwrap();
        let mut any = !events.is_empty();
        assert!(events.len() <= max);
        for event in events.drain(..) {
            self.act(event);
        }
        self.events = events;
        // Those that stopped writing of their own accord
        let willing: Vec<_> = self
            .peers
            .iter()
            .filter(|(_, peer)| self.can_write(peer))
            .map(|(id, _)| *id)
            .collect();
        for id in willing {
            any |= self.write(id);
        }
        any
    }

    fn total(&self) -> u64 {
        if self.server {
            self.plan.down
        } else {
            self.plan.up
        }
    }

    fn can_write(&self, peer: &Peer) -> bool {
        peer.number.is_some()
            && !peer.refused
            && !peer.shut
            && (!self.server || !self.plan.answer_last || peer.saw_end)
    }

    fn act(&mut self, event: Event) {
        let id = event.conn;
        if event.accepted {
            assert!(self.server && event.tag == 7);
            assert!(self.peers.insert(id, Peer::default()).is_none(), "accepted twice");
            self.context.set_tag(id, id.index() as u64 + 100).unwrap();
            self.progress += 1;
        } else if event.opened {
            assert_eq!(Some(event.tag), self.peers[&id].number);
            assert_eq!(self.context.peer_addr(id).unwrap().ip(), SERVER);
            assert_eq!(self.context.local_addr(id).unwrap().ip(), CLIENT);
            self.progress += 1;
        } else if self.server {
            assert_eq!(event.tag, id.index() as u64 + 100);
        }
        assert!(!event.peer_ended, "no side watches the peer's end");
        let peer = self.peers.get_mut(&id).expect("an event of a connection that is closed");
        if event.writable {
            assert!(peer.refused, "writable without a refused write");
            peer.refused = false;
        }
        if event.readable && !peer.deaf {
            self.read(id);
        } else if event.broken {
            assert!(event.readable || self.peers[&id].deaf, "a failure can always be read");
        }
    }

    fn read(&mut self, id: ConnId) {
        let size = self.random.size(self.plan.read);
        self.data.resize(size.max(self.data.len()), 0);
        match self.context.read(id, &mut self.data[..size]) {
            Ok(Received::Bytes(bytes)) => {
                assert!(bytes > 0);
                self.check(id, bytes);
            }
            Ok(Received::End) => {
                let total = if self.server {
                    self.plan.up
                } else {
                    self.plan.down
                };
                let peer = self.peers.get_mut(&id).unwrap();
                assert_eq!(peer.read, total, "the end came early");
                if !peer.saw_end {
                    peer.saw_end = true;
                    self.progress += 1;
                    // It would be reported until the close
                    self.context.watch_readable(id, false).unwrap();
                }
                self.close_if_done(id);
            }
            Err(ReadError::Broken(failure)) => self.broke(id, failure),
            Err(error) => panic!("readable, but the read says: {error}"),
        }
    }

    fn check(&mut self, id: ConnId, bytes: usize) {
        let peer = self.peers.get_mut(&id).unwrap();
        let data = &self.data[..bytes];
        if self.server && peer.number.is_none() {
            let missing = (8 - peer.first.len()).min(bytes);
            peer.first.extend(&data[..missing]);
            if let Ok(number) = <[u8; 8]>::try_from(peer.first.as_slice()) {
                peer.number = Some(u64::from_le_bytes(number));
            }
        }
        if let Some(number) = peer.number {
            for (position, got) in (peer.read..).zip(data) {
                let wanted = byte(number, self.server, position);
                assert_eq!(*got, wanted, "connection {number}, byte {position}");
            }
        }
        peer.read += bytes as u64;
        self.progress += 1;
    }

    /// Write until something is refused or enough was written for one turn
    fn write(&mut self, id: ConnId) -> bool {
        let total = self.total();
        for _ in 0..4 {
            let peer = self.peers.get_mut(&id).unwrap();
            if peer.written == total {
                peer.shut = true;
                self.context.shutdown(id).unwrap();
                self.progress += 1;
                self.close_if_done(id);
                return true;
            }
            let number = peer.number.unwrap();
            let left = total - peer.written;
            let size = (self.random.size(self.plan.write) as u64).min(left);
            let positions = peer.written..peer.written + size;
            let data: Vec<u8> = positions.map(|at| byte(number, !self.server, at)).collect();
            match self.context.write(id, &data) {
                Ok(taken) => {
                    assert!(taken > 0);
                    peer.written += taken as u64;
                    peer.refused = taken < data.len();
                    self.progress += 1;
                }
                Err(WriteError::Broken(failure)) => {
                    // What had arrived is still read first
                    assert!(self.may_break, "{failure}");
                    peer.refused = true;
                    return true;
                }
                Err(WriteError::Unknown | WriteError::Ended) => panic!("it is open"),
                Err(_) => peer.refused = true,
            }
            if peer.refused {
                break;
            }
        }
        true
    }

    fn broke(&mut self, id: ConnId, failure: Failure) {
        assert!(self.may_break, "{failure}: {:?}", self.context.info(id));
        assert_eq!(self.context.info(id).unwrap().failure.as_ref(), Some(&failure));
        self.broken.push(failure);
        self.peers.remove(&id);
        self.context.close(id).unwrap();
        self.progress += 1;
    }

    fn close_if_done(&mut self, id: ConnId) {
        let peer = &self.peers[&id];
        if peer.shut && peer.saw_end {
            self.peers.remove(&id);
            self.context.close(id).unwrap();
            assert!(self.context.info(id).is_none(), "closed, so unknown");
            self.finished += 1;
            self.progress += 1;
        }
    }

    pub fn idle(&self) -> bool {
        self.peers.is_empty() && self.context.totals().closing == 0
    }

    /// No connection is left: everything must be back in its place
    pub fn check_account(&self) {
        let totals = self.context.totals();
        assert_eq!((totals.open, totals.closing), (0, 0));
        assert_eq!((totals.recv_posted, totals.recv_held), (totals.recv_buffers, 0));
        assert_eq!(totals.send_free, totals.send_buffers);
        assert_eq!((totals.drains_cut, totals.late_completions), (0, 0), "{totals:?}");
    }

    pub fn describe(&self) -> String {
        let mut text = format!("{:?}\n", self.context.totals());
        for (id, peer) in self.peers.iter().take(6) {
            text += &format!("{id:?} {peer:?}\n    {:?}\n", self.context.info(*id));
        }
        text
    }
}

/// Both sides have counted the same, seen from the one that sent
pub fn compare(from: &Counters, to: &Counters) {
    assert_eq!(from.data_sent, to.data_received, "DATA");
    assert_eq!(from.bytes_sent, to.bytes_received, "bytes");
    assert_eq!(from.end_sent, to.end_received, "END");
    if from.ended_control_unconfirmed == 0 {
        assert_eq!(from.credit_sent, to.credit_received, "CREDIT");
        assert_eq!(from.credits_sent, to.credits_received, "credits");
    } else {
        // The last CREDIT of each such connection may not have arrived
        let missing = from.credit_sent - to.credit_received;
        assert!(missing <= 2 * from.ended_control_unconfirmed, "{missing} CREDIT missing");
        assert!(from.credits_sent >= to.credits_received);
    }
}

/// Fails once nothing has happened for [`STUCK`]
pub struct Watch {
    progress: u64,
    since: Instant,
}

impl Watch {
    pub fn new() -> Self {
        Self { progress: 0, since: Instant::now() }
    }

    pub fn check(&mut self, sides: &[&Side]) {
        let progress = sides.iter().map(|side| side.progress).sum();
        if progress != self.progress {
            *self = Self { progress, since: Instant::now() };
        } else if self.since.elapsed() > STUCK {
            let all: Vec<_> = sides.iter().map(|side| side.describe()).collect();
            panic!("stuck for {STUCK:?}:\n{}", all.join("\n"));
        }
    }
}

/// Let both sides work in one thread until every connection has finished.
/// Side `i` gets a turn in one of `skip[i]` rounds.
pub fn finish(client: &mut Side, server: &mut Side, skip: [u64; 2]) {
    let mut watch = Watch::new();
    loop {
        for _ in 0..64 {
            if client.random.below(skip[0]) == 0 {
                client.turn(16);
            }
            if client.random.below(skip[1]) == 0 {
                server.turn(16);
            }
        }
        if client.idle() && server.idle() {
            return;
        }
        watch.check(&[client, server]);
    }
}
