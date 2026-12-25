//! The context: one thread's device queues, buffers and connections

use crate::api::*;
use crate::format::{Hello, EXTRA_BUFFERS, MIN_MESSAGE};
use crate::pool::{SendPool, Share};
use crate::sleep::{wait_readable, Sleeper};
use crate::stream::{
    wait_buffers, Drain, Drained, Limits, RecvBuf, Refusal, Returns, SendBuf, Stream, Wire,
    CONTROL_SENDS,
};
use crate::verbs::{self, Channel, CmEvent, CmId, CmKind, Completion, Failed, Qp, QpState};
use crate::verbs::{Queues, Sizes, Status, Work, BATCH};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::io::{IoSlice, IoSliceMut};
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Steps for connections that arrive or leave in one round of work: events of
/// the connection manager or the device, connections taken down, time limits
/// that are over. Each takes system calls, up to hundreds of microseconds, and
/// the data of the other connections waits meanwhile.
const STEPS: u32 = 4;

/// Limit for one attempt to resolve an address; there are as many as fit into
/// `connect_timeout`.
///
/// It can't be long. The kernel (`rdma_resolve_ip`) looks for the neighbour's
/// address, asks for it if it isn't known, and only then queues itself to be
/// woken by the answer. An answer that comes in between wakes nobody, and it
/// sleeps for the whole limit, to find the address there.
const RESOLVE_LIMIT: Duration = Duration::from_millis(250);

/// How long the device gets to finish with a queue pair that was stopped. It
/// takes microseconds; without a limit a faulty device could keep a connection
/// forever.
const DRAIN_LIMIT: Duration = Duration::from_secs(1);

/// How long a finished queue pair is kept if the peer hasn't confirmed all of
/// its messages
///
/// Software RDMA (`rdma_rxe`) sends its packets through the kernel's network
/// stack, and `ibv_destroy_qp` waits until all of them are gone. Those for a
/// neighbour that doesn't answer stay until the kernel stops asking for its
/// address: 3 s with its defaults (`mcast_solicit` times `retrans_time_ms`).
/// Cards build their packets themselves, and only keep the queue pair longer.
/// Meanwhile the device can have more of them than `max_connections`.
const LINGER: Duration = Duration::from_secs(4);

// The descriptors of the epoll set; a listener's name is its ID
const CONNECTIONS: u64 = 0;
const DEVICE: u64 = 1;
const NOTIFIER: u64 = 2;
const FIRST_LISTENER: u64 = 3;

/// An address that is listened on
///
/// It belongs to no context until it is attached to one, and can be moved to
/// that context's thread. Dropping it stops the listening.
///
/// One listener serves one context for now. Several server threads on one port
/// will need no other interface: the listener becomes `Clone`, each thread
/// attaches a clone to its context, and each new connection arrives in one.
#[derive(Debug)]
pub struct Listener {
    // Events of new connections arrive on a channel of the listener's own, so
    // that it depends on no context. The connection moves to the context's
    // channel when it is accepted.
    channel: Arc<Channel>,
    _id: CmId,
    address: SocketAddr,
    backlog: Option<u32>,
}

/// The most that the system allows for a listener's backlog. Only the host's
/// own network namespace shows it.
fn max_backlog() -> Option<u32> {
    std::fs::read_to_string("/proc/sys/net/rdma_ucm/max_backlog")
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// What the kernel makes of a backlog (`ucma_listen`)
fn effective_backlog(asked: u32, max: u32) -> u32 {
    if asked == 0 {
        max
    } else {
        asked.min(max)
    }
}

impl Listener {
    /// Listen on `address`, on every device if its IP is unspecified; port 0
    /// picks a free one
    ///
    /// `backlog` is the most requests to connect that no `wait` has looked at
    /// yet; 0 asks for the most the system allows. Asking for more than that
    /// is no error: the system takes its own limit
    /// (`net.rdma_ucm.max_backlog`, 1,024 by default), and
    /// [`backlog`](Self::backlog) tells what is in effect.
    ///
    /// A client beyond the backlog is not refused. The kernel drops its request
    /// without an answer, and the client's connection manager repeats it after
    /// more than 4 s. So the client sees a slow connect, or a
    /// [`ConnectTimeout`](crate::Cause::ConnectTimeout) if its limit is below
    /// that.
    pub fn bind(address: SocketAddr, backlog: u32) -> Result<Self, ListenError> {
        let listen = || {
            let channel = Channel::open()?;
            let id = CmId::new(&channel, 0)?;
            id.bind(address)?;
            id.listen(backlog)?;
            let [local, _] = id.addresses();
            let backlog = max_backlog().map(|max| effective_backlog(backlog, max));
            Ok(Self {
                channel,
                _id: id,
                address: local.unwrap_or(address),
                backlog,
            })
        };
        listen().map_err(|Failed { call, error }| ListenError { address, call, error })
    }

    /// The address in use, with the port that was picked
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// The backlog in effect since [`bind`](Self::bind): what was asked for,
    /// or the system's limit if that is less. `None` if the system doesn't
    /// tell its limit, as in a network namespace other than the host's.
    pub fn backlog(&self) -> Option<u32> {
        self.backlog
    }
}

/// How far a connection is
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// No connection has this place
    Free,
    /// By `connect`, before the peer's answer. The device has received
    /// nothing for it yet.
    Connecting,
    /// From a listener and accepted; the peer hasn't confirmed yet
    Accepted,
    Open,
    /// The queue pair is stopped, and the device not yet finished with it
    Stopping,
    /// Without a queue pair: what is left are bytes to read, and the peer's
    /// answer to the disconnect
    Gone,
}

#[derive(Debug)]
struct Conn {
    me: ConnId,
    stage: Stage,
    tag: u64,
    // The queue pair goes before the ID
    qp: Option<Qp>,
    /// Its number in `Context::by_qp`
    qp_number: Option<u32>,
    id: Option<CmId>,
    /// From the peer's hello on
    stream: Option<Stream>,
    /// Buffers of the messages whose completions are outstanding, in order
    sending: VecDeque<Option<SendBuf>>,
    /// The last ones of them, which the device refused to take: no completion
    /// follows for these
    unposted: usize,
    share: Share,
    drain: Drain,
    /// Why it is being stopped, for once it is drained
    pending: Option<Failure>,
    /// Why there never was a stream
    not_connected: Option<Failure>,
    /// The connection manager needs nothing more from this side
    disconnected: bool,
    /// What `expired` acts on
    deadline: Option<Instant>,
    local: Option<SocketAddr>,
    peer: Option<SocketAddr>,

    from_listener: bool,
    /// The handshake is complete, or the caller started it: `event` may name
    /// it. One from a listener that never gets here is only counted.
    visible: bool,
    /// The caller has given it up (or never had it)
    closed: bool,
    /// By `close`, while it wasn't broken: not finishing in order is counted
    in_order: bool,
    aborted: bool,
    /// Until when it may take to leave after `close` or `abort`, all in all
    leave_by: Option<Instant>,
    /// `shutdown` was called while connecting
    shut_early: bool,

    /// Report that it opened or was accepted
    announce: bool,
    watch_readable: bool,
    watch_writable: bool,
    watch_broken: bool,
    watch_peer_end: bool,

    /// Is in `Context::ready`, `dirty`, `draining`
    queued: bool,
    dirty: bool,
    draining: bool,
}

impl Conn {
    fn free(me: ConnId) -> Self {
        Self {
            me,
            stage: Stage::Free,
            tag: 0,
            qp: None,
            qp_number: None,
            id: None,
            stream: None,
            sending: VecDeque::new(),
            unposted: 0,
            share: Share::default(),
            drain: Drain::Receiving,
            pending: None,
            not_connected: None,
            disconnected: false,
            deadline: None,
            local: None,
            peer: None,
            from_listener: false,
            visible: false,
            closed: false,
            in_order: false,
            aborted: false,
            leave_by: None,
            shut_early: false,
            announce: false,
            watch_readable: true,
            watch_writable: false,
            watch_broken: true,
            watch_peer_end: false,
            queued: false,
            dirty: false,
            draining: false,
        }
    }

    fn failure(&self) -> Option<&Failure> {
        self.not_connected.as_ref().or_else(|| self.stream.as_ref()?.failure())
    }

    /// What there is to report of it now
    fn event(&mut self, pool: &mut SendPool) -> Option<Event> {
        if self.closed || !self.visible {
            return None;
        }
        // The end and the failure stay: an event loop whose read filled its
        // buffer may find them only later, and would wait for ever otherwise
        let failed = self.failure().is_some();
        let (readable, writable, peer_ended) = match &self.stream {
            None => (failed, false, false),
            Some(stream) => {
                let writable = self.watch_writable
                    && stream.room(pool.available(&self.share)).unwrap_or_else(|| {
                        // Only a buffer is missing: `serve_pool` comes back
                        pool.wait(&mut self.share, self.me);
                        false
                    });
                (stream.readable(), writable, self.watch_peer_end && stream.peer_ended())
            }
        };
        let event = Event {
            conn: self.me,
            tag: self.tag,
            opened: self.announce && !self.from_listener,
            accepted: self.announce && self.from_listener,
            readable: readable && self.watch_readable,
            writable,
            broken: failed && self.watch_broken,
            peer_ended,
        };
        let any = self.announce || event.readable || event.writable || event.broken || peer_ended;
        any.then_some(event)
    }
}

/// What the connections share while one of them acts
#[derive(Debug)]
struct Shared {
    queues: Arc<Queues>,
    pool: SendPool,
    /// Messages to post with one call
    batch: Vec<verbs::Send>,
}

/// A connection's way to the device
struct Link<'a> {
    me: ConnId,
    queues: &'a Queues,
    pool: &'a mut SendPool,
    batch: &'a mut Vec<verbs::Send>,
    share: &'a mut Share,
    sending: &'a mut VecDeque<Option<SendBuf>>,
}

impl Wire for Link<'_> {
    fn take(&mut self) -> Option<SendBuf> {
        self.pool.take(self.share)
    }
    fn give_back(&mut self, buffer: SendBuf) {
        self.pool.give_back(self.share, self.me, buffer);
    }
    fn fill(&mut self, buffer: &SendBuf, at: usize, bytes: &[u8]) {
        self.queues.fill(buffer, at, bytes);
    }
    fn copy_out(&self, buffer: &RecvBuf, at: usize, bytes: &mut [u8]) {
        self.queues.copy_out(buffer, at, bytes);
    }
    fn send(&mut self, header: crate::format::Header, buffer: Option<SendBuf>) {
        self.batch.push(self.queues.message(header, buffer.as_ref()));
        self.sending.push_back(buffer);
    }
}

/// Let the stream of `conn` act, if it has one, and post what it sends.
/// [`Context::after`] must follow.
fn drive<R>(
    conn: &mut Conn,
    shared: &mut Shared,
    act: impl FnOnce(&mut Stream, &mut Link<'_>) -> R,
) -> Option<R> {
    let stream = conn.stream.as_mut()?;
    let Shared { queues, pool, batch } = shared;
    let (share, sending) = (&mut conn.share, &mut conn.sending);
    let result = act(
        stream,
        &mut Link {
            me: conn.me,
            queues,
            pool,
            batch,
            share,
            sending,
        },
    );
    if !batch.is_empty() {
        let qp = conn.qp.as_ref().expect("a stream is stopped before its queue pair goes");
        let (posted, outcome) = qp.send(batch);
        if let Err(failed) = outcome {
            stream.stop();
            conn.unposted = batch.len() - posted;
            conn.pending = Some(local(failed.to_string()));
        }
        batch.clear();
    }
    Some(result)
}

/// Read into the buffers in turn. An end or a failure is returned only if
/// there were no bytes before it; the next read finds it again.
fn read_into(
    stream: &mut Stream,
    buffers: &mut [IoSliceMut<'_>],
    link: &Link<'_>,
    returns: &mut Returns,
) -> Option<Result<Received, Failure>> {
    let mut total = 0;
    for buffer in buffers.iter_mut().filter(|buffer| !buffer.is_empty()) {
        match stream.read(buffer, link, returns) {
            Some(Ok(Received::Bytes(bytes))) => {
                total += bytes;
                if bytes < buffer.len() {
                    break;
                }
            }
            end if total == 0 => return end,
            _ => break,
        }
    }
    Some(Ok(Received::Bytes(total)))
}

fn local(detail: String) -> Failure {
    Failure { cause: Cause::Local, detail }
}

/// The peer's hello, if a connection can be made with it
fn usable_hello(data: &[u8]) -> Result<Hello, String> {
    match Hello::decode(data)? {
        Hello { slots: 0, .. } => Err("a hello with 0 slots".to_string()),
        hello => Ok(hello),
    }
}

/// Queue pair numbers are spread well enough by one multiplication
#[derive(Debug, Default)]
struct NumberHasher(u64);

impl Hasher for NumberHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("only for u32");
    }
    fn write_u32(&mut self, number: u32) {
        self.0 = u64::from(number).wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(32);
    }
}

type ByNumber = HashMap<u32, u32, BuildHasherDefault<NumberHasher>>;

/// One thread's engine: see the [crate's page](crate)
///
/// Dropping it breaks off every connection without waiting for any peer. For
/// an orderly end, [`close`](Self::close) them and [`wait`](Self::wait) until
/// [`totals`](Self::totals) has no `closing` left. With software RDMA the drop
/// can take about 3 s if a peer has become unreachable just before.
#[derive(Debug)]
pub struct Context {
    config: Config,
    device: String,
    hello: Hello,
    limits: Limits,

    /// By index. A connection that is gone leaves its place, with the next
    /// generation, at the end of `free`.
    conns: Vec<Conn>,
    free: VecDeque<u32>,
    by_qp: ByNumber,
    listeners: Vec<(u64, u64, Listener)>,
    next_listener: u64,

    /// Connections that may have something to report. Whatever changes one
    /// adds it (`touch`), and `report` removes it once it has nothing.
    ready: VecDeque<u32>,
    /// Connections to tell that the finished buffers are posted again
    dirty: Vec<u32>,
    /// Connections whose device was told to stop, or has stopped by itself
    draining: Vec<u32>,
    /// Time limits. One that isn't its connection's `deadline` any more is
    /// out of date.
    deadlines: BinaryHeap<Reverse<(Instant, ConnId)>>,
    /// Queue pairs that no connection has any more, and when to destroy them
    /// (see [`LINGER`]), in this order
    lingering: VecDeque<(Instant, Qp)>,

    returns: Returns,
    completions: Vec<Completion>,
    /// Receive buffers the device has
    recv_posted: u32,
    /// Next time to ask for what only a system call tells
    look_at: Instant,
    /// Steps left in this round (see [`STEPS`]), and whether something had to
    /// be left for the next one
    steps: u32,
    more: bool,
    /// Which source of events comes first in the next round
    turn: usize,
    failed: Option<ContextError>,
    /// The counts of `totals` that outlive a connection
    past: ContextInfo,

    sleeper: Sleeper,
    channel: Arc<Channel>,
    shared: Shared,
}

/// The settings with every `None` replaced, and what they need
fn resolve(config: &Config) -> Result<(Config, Sizes), OpenError> {
    let setting = |name, value: u64, ok: bool, allowed: String| {
        if ok {
            Ok(())
        } else {
            Err(OpenError::Setting { name, value, allowed })
        }
    };
    let mut config = config.clone();
    let send_message = *config.send_message.get_or_insert(config.max_message);
    let send_queue = *config.send_queue.get_or_insert(config.slots);
    let connections = u64::from(config.max_connections);
    for (name, value) in [
        ("slots", u64::from(config.slots)),
        ("send_queue", send_queue.into()),
        ("max_connections", connections),
    ] {
        setting(name, value, value >= 1, "at least 1".to_string())?;
    }
    for (name, value) in [("max_message", config.max_message), ("send_message", send_message)] {
        let ok = (MIN_MESSAGE..=1 << 30).contains(&value);
        setting(name, value.into(), ok, format!("{MIN_MESSAGE} to {}", 1 << 30))?;
    }

    // Too many for the device's queues, whose sizes are 32 bits as well
    let count = |limit, needed: u64, settings| {
        u32::try_from(needed).map_err(|_| OpenError::Limit {
            limit,
            needed,
            available: u32::MAX.into(),
            settings,
        })
    };
    let recv = connections * u64::from(u32::from(config.slots) + EXTRA_BUFFERS);
    let recv = count("max_srq_wr", recv, "max_connections * (slots + 3)")?;
    let recv_buffers = *config.recv_buffers.get_or_insert(recv);
    let allowed = format!("at least {recv}: max_connections * (slots + 3)");
    setting("recv_buffers", recv_buffers.into(), recv_buffers >= recv, allowed)?;

    let waiting = wait_buffers(config.wait_limit, send_message);
    let send = connections * (u64::from(send_queue) + u64::from(waiting));
    let send_buffers = match config.send_buffers {
        Some(buffers) => buffers,
        None => count("send_buffers", send, "max_connections, send_queue and wait_limit")?,
    };
    config.send_buffers = Some(send_buffers);
    let allowed = format!("at least {connections}: one for each of max_connections");
    let enough = send_buffers >= config.max_connections;
    setting("send_buffers", send_buffers.into(), enough, allowed)?;

    let sizes = Sizes {
        connections: config.max_connections,
        recv_buffers,
        max_message: config.max_message,
        send_buffers,
        send_message,
        sends: u32::from(send_queue) + CONTROL_SENDS,
    };
    Ok((config, sizes))
}

/// The name of the device that `config` asks for
fn find_device(config: &Config) -> Result<String, OpenError> {
    let of = |id: &CmId, what: String| {
        id.device().ok_or_else(|| OpenError::NoDevice(format!("no RDMA device {what}")))
    };
    match &config.device {
        Device::Named(name) => Ok(name.clone()),
        Device::Only => {
            let names = verbs::device_names()?;
            match names.as_slice() {
                [name] => Ok(name.clone()),
                [] => Err(OpenError::NoDevice("this host has no RDMA device".to_string())),
                names => Err(OpenError::NoDevice(format!(
                    "this host has several RDMA devices, choose one: {}",
                    names.join(", ")
                ))),
            }
        }
        Device::WithAddress(ip) => {
            let what = format!("has the address {ip}");
            let id = CmId::new(&Channel::open()?, 0)?;
            match id.bind(SocketAddr::new(*ip, 0)) {
                Ok(()) => of(&id, what),
                Err(failed) => Err(OpenError::NoDevice(format!("no RDMA device {what}: {failed}"))),
            }
        }
        Device::Toward(peer) => {
            let nothing = |why: String| {
                OpenError::NoDevice(format!("no RDMA device leads to {}: {why}", peer.ip()))
            };
            let channel = Channel::open()?;
            let id = CmId::new(&channel, 0)?;
            let limit = config.connect_timeout;
            let resolve = || {
                let limit = limit.min(RESOLVE_LIMIT);
                id.resolve_address(*peer, limit).map_err(|failed| nothing(failed.to_string()))
            };
            resolve()?;
            let deadline = Instant::now() + limit;
            loop {
                match channel.next()? {
                    Some(CmEvent { kind: CmKind::AddressResolved, .. }) => {
                        return of(&id, format!("leads to {}", peer.ip()));
                    }
                    Some(CmEvent { kind: CmKind::AddressTimedOut, .. }) => resolve()?,
                    Some(event) => return Err(nothing(reason(event.status))),
                    None => {}
                }
                let left = deadline.saturating_duration_since(Instant::now());
                let ready = wait_readable(channel.fd(), left)
                    .map_err(|error| OpenError::System { call: "poll", error })?;
                if !ready && left.is_zero() {
                    return Err(nothing(format!("no answer within {limit:?}")));
                }
            }
        }
    }
}

/// The status of a connection manager's event, for people
fn reason(status: i32) -> String {
    if status < 0 {
        std::io::Error::from_raw_os_error(-status).to_string()
    } else {
        format!("reason {status}")
    }
}

impl ConnId {
    /// As the number that the connection manager keeps for it
    fn key(self) -> u64 {
        u64::from(self.generation) << 32 | u64::from(self.index)
    }

    fn from_key(key: u64) -> Self {
        Self {
            index: key as u32,
            generation: (key >> 32) as u32,
        }
    }
}

impl Context {
    /// Open a context, with all its buffers registered and posted
    ///
    /// Fails if a setting is invalid, or if the device or the system can't
    /// provide what the settings need; the error then names the limit, the
    /// value needed and the value available.
    pub fn open(config: &Config) -> Result<Self, OpenError> {
        let (mut config, sizes) = resolve(config)?;
        let device = find_device(&config)?;
        config.device = Device::Named(device.clone());
        let queues = Queues::open(&device, sizes)?;
        let channel = Channel::open()?;
        let system = |call| move |error| OpenError::System { call, error };
        let sleeper = Sleeper::new().map_err(system("epoll_create1"))?;
        for (fd, name) in [
            (channel.fd(), CONNECTIONS),
            (queues.async_fd(), DEVICE),
            (queues.notification_fd(), NOTIFIER),
        ] {
            sleeper.add(fd, name).map_err(system("epoll_ctl"))?;
        }
        // All buffers of all connections are posted before any hello is sent
        let mut buffers = queues.all_recv_buffers();
        queues.post_recv(&mut buffers)?;

        let hello = Hello {
            slots: config.slots,
            max_message: config.max_message,
        };
        let limits = Limits {
            hello,
            send_message: sizes.send_message,
            send_queue: sizes.sends - CONTROL_SENDS,
            wait_limit: config.wait_limit as usize,
            wait_buffers: wait_buffers(config.wait_limit, sizes.send_message) as usize,
        };
        Ok(Self {
            device,
            hello,
            limits,
            conns: (0..sizes.connections)
                .map(|index| Conn::free(ConnId { index, generation: 0 }))
                .collect(),
            free: (0..sizes.connections).collect(),
            by_qp: ByNumber::default(),
            listeners: Vec::new(),
            next_listener: FIRST_LISTENER,
            ready: VecDeque::new(),
            dirty: Vec::new(),
            draining: Vec::new(),
            deadlines: BinaryHeap::new(),
            lingering: VecDeque::new(),
            returns: Returns::default(),
            completions: Vec::with_capacity(BATCH),
            recv_posted: sizes.recv_buffers,
            look_at: Instant::now(),
            steps: 0,
            more: false,
            turn: 0,
            failed: None,
            past: ContextInfo {
                recv_buffers: sizes.recv_buffers,
                send_buffers: sizes.send_buffers,
                ..ContextInfo::default()
            },
            sleeper,
            channel,
            shared: Shared {
                queues,
                pool: SendPool::new(sizes.send_buffers, sizes.connections),
                batch: Vec::new(),
            },
            config,
        })
    }

    /// The settings in effect, with every `None` replaced by its value, and
    /// the device by its name
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Do the context's work, and report connections with something to report
    ///
    /// Clears `events` and puts at most `max` into it, one per connection;
    /// the others come first in the next call. Returns at once with a
    /// `timeout` of zero, even without an event. Otherwise it spins until
    /// there is one or the time is over (`None`: no limit). The cost doesn't
    /// depend on the number of connections without anything to report.
    ///
    /// With a `max` of 0 it does all the work, reports nothing and loses
    /// nothing: whatever there is to report, `opened` and `accepted` included,
    /// is left for the next call with room. (It returns as soon as there is
    /// something.) So a caller that can't take events just now may repeat a
    /// refused write with `wait(events, 0, Some(Duration::ZERO))` between the
    /// tries, and gets on.
    ///
    /// Handshakes, disconnects and time limits need a system call to be
    /// noticed, so a `wait` looks for them only every `check_interval`, or if
    /// the caller has slept since the last one (see [`arm`](Self::arm)). As
    /// they take system calls to handle as well, one round of work takes at
    /// most 4 such steps. The rest follows in the next one, without waiting for
    /// `check_interval`, so data never waits behind a burst of connections that
    /// arrive or leave.
    pub fn wait(
        &mut self,
        events: &mut Vec<Event>,
        max: usize,
        timeout: Option<Duration>,
    ) -> Result<(), ContextError> {
        events.clear();
        let start = Instant::now();
        let mut now = start;
        loop {
            self.round(now)?;
            let any = if max > 0 {
                self.report(events, max);
                !events.is_empty()
            } else {
                self.has_event()
            };
            if any || timeout.is_some_and(|timeout| now - start >= timeout) {
                return Ok(());
            }
            std::hint::spin_loop();
            now = Instant::now();
        }
    }

    /// One round of work: some steps for connections that arrive or leave, if
    /// it is time to look for them, and one batch of completions. Returns the
    /// number of completions.
    fn round(&mut self, now: Instant) -> Result<usize, ContextError> {
        self.steps = STEPS;
        if std::mem::take(&mut self.more) || now >= self.look_at {
            self.look(now)?;
            self.look_at = now + self.config.check_interval;
        }
        self.poll()
    }

    /// Whether there is a step left in this round, with `keep` others kept
    /// back; if not, the next round goes on at once
    fn step(&mut self, keep: u32) -> bool {
        if self.steps <= keep {
            self.more = true;
            return false;
        }
        self.steps -= 1;
        true
    }

    /// A descriptor to sleep on, in an epoll set or with poll(2), always for
    /// reading. Neither read from it nor close it.
    pub fn fd(&self) -> BorrowedFd<'_> {
        self.sleeper.fd()
    }

    /// Prepare to sleep on [`fd`](Self::fd); needed before every sleep
    ///
    /// With `true` the caller may sleep: the descriptor becomes readable with
    /// whatever happens from now on, time limits included, even if it happens
    /// before the caller sleeps. With `false` there is something to report or
    /// to do already: call [`wait`](Self::wait) instead. After waking up, call
    /// `wait`, which may have nothing to report. Calls on connections between
    /// `arm` and the sleep are allowed, but `arm` again after them.
    ///
    /// `arm` does the work that is due, like `wait`. A caller that sleeps until
    /// [`totals`](Self::totals) say something, such as that no close is under
    /// way, must look at them after `arm`: what is done by then wakes nobody.
    pub fn arm(&mut self) -> Result<bool, ContextError> {
        // First ask, then look: a completion causes a notification only if it
        // comes after the request, so one from before would be slept through.
        // The other descriptors stay readable until their events are read.
        if let Err(failed) = self.shared.queues.request_notification() {
            return Err(self.fail(failed.to_string()));
        }
        self.look_at = Instant::now();
        while self.round(self.look_at)? == BATCH {}
        if self.more || self.has_event() {
            return Ok(false);
        }
        while let Some(&Reverse((when, id))) = self.deadlines.peek() {
            if self.has_deadline(id, when) {
                break;
            }
            self.deadlines.pop();
        }
        let limit = self.deadlines.peek().map(|Reverse((when, _))| *when);
        let destroy = self.lingering.front().map(|(when, _)| *when);
        let next = limit.into_iter().chain(destroy).min();
        let after = next.map(|when| when.saturating_duration_since(Instant::now()));
        if let Err(error) = self.sleeper.set_timer(after) {
            return Err(self.fail(format!("timerfd_settime: {error}")));
        }
        self.look_at = Instant::now();
        Ok(true)
    }

    /// Accept connections of `listener` from now on, inside `wait`, and report
    /// each with `accepted` and this `tag`
    pub fn attach(&mut self, listener: Listener, tag: u64) -> Result<ListenerId, ContextError> {
        let name = self.next_listener;
        self.sleeper
            .add(listener.channel.fd(), name)
            .map_err(|error| ContextError(format!("cannot attach the listener: {error}")))?;
        self.next_listener += 1;
        self.listeners.push((name, tag, listener));
        Ok(ListenerId(name))
    }

    /// Give a listener back: to stop listening, drop it. Connections already
    /// reported go on; handshakes under way are still completed.
    pub fn detach(&mut self, listener: ListenerId) -> Result<Listener, Unknown> {
        let position = self.listeners.iter().position(|(name, ..)| *name == listener.0);
        let (_, _, listener) = self.listeners.remove(position.ok_or(Unknown)?);
        self.sleeper.remove(listener.channel.fd()).expect("it was added");
        Ok(listener)
    }

    /// Start to connect to `peer`. The outcome is an event: `opened` or
    /// `broken`. The connection is the caller's to close in both cases.
    pub fn connect(&mut self, peer: SocketAddr, tag: u64) -> Result<ConnId, ConnectError> {
        let Some(&index) = self.free.front() else {
            let closing = self.conns.iter().filter(|conn| conn.closed).count() as u32;
            return Err(ConnectError::TooManyConnections {
                max: self.config.max_connections,
                closing,
            });
        };
        let conn_id = self.id_of(index);
        let limit = self.config.connect_timeout;
        let start = || {
            let id = CmId::new(&self.channel, conn_id.key())?;
            id.resolve_address(peer, limit.min(RESOLVE_LIMIT))?;
            Ok(id)
        };
        let id = start().map_err(|Failed { call, error }| ConnectError::System { call, error })?;
        self.free.pop_front();
        let conn = &mut self.conns[index as usize];
        conn.stage = Stage::Connecting;
        conn.tag = tag;
        conn.id = Some(id);
        conn.peer = Some(peer);
        conn.visible = true;
        self.set_deadline(index, Instant::now() + limit);
        Ok(conn_id)
    }

    /// Change the value that every event of the connection carries
    pub fn set_tag(&mut self, conn: ConnId, tag: u64) -> Result<(), Unknown> {
        let index = self.find(conn)?;
        self.conns[index as usize].tag = tag;
        Ok(())
    }

    /// Read what has arrived, up to the size of `buffer`, with one copy
    ///
    /// One read goes across messages. What doesn't fit of a message stays,
    /// and its slot goes back to the peer once all of it was read.
    pub fn read(&mut self, conn: ConnId, buffer: &mut [u8]) -> Result<Received, ReadError> {
        self.read_vectored(conn, &mut [IoSliceMut::new(buffer)])
    }

    /// [`read`](Self::read) into several buffers, as if they were one
    pub fn read_vectored(
        &mut self,
        conn: ConnId,
        buffers: &mut [IoSliceMut<'_>],
    ) -> Result<Received, ReadError> {
        let index = self.find(conn).map_err(|Unknown| ReadError::Unknown)?;
        let conn = &mut self.conns[index as usize];
        if let Some(failure) = &conn.not_connected {
            return Err(ReadError::Broken(failure.clone()));
        }
        let returns = &mut self.returns;
        let result =
            drive(conn, &mut self.shared, |stream, link| read_into(stream, buffers, link, returns));
        let Some(result) = result else {
            return Err(ReadError::Connecting);
        };
        if self.returns.len() > 0 {
            self.mark_dirty(index);
            // The bytes are the caller's even if the device failed just now;
            // the next `wait` says so
            let _ = self.settle();
        }
        match result {
            None => Err(ReadError::Empty),
            Some(result) => result.map_err(ReadError::Broken),
        }
    }

    /// Write `data`, which the caller may reuse at once, with one copy
    ///
    /// Returns how many bytes were taken, the first ones. If that is fewer
    /// than given, the rest was refused: `writable` is reported once there is
    /// room. If it would be none, the [`WriteError`] says why.
    ///
    /// With a free slot the bytes go out at once, as one message if they fit
    /// into one: never held back for others to come. Without one they wait
    /// here, up to `wait_limit`, and are joined into the next messages.
    pub fn write(&mut self, conn: ConnId, data: &[u8]) -> Result<usize, WriteError> {
        self.write_vectored(conn, &[IoSlice::new(data)])
    }

    /// [`write`](Self::write) the bytes of several slices, as if they were one
    pub fn write_vectored(
        &mut self,
        conn: ConnId,
        data: &[IoSlice<'_>],
    ) -> Result<usize, WriteError> {
        let id = conn;
        let index = self.find(id).map_err(|Unknown| WriteError::Unknown)?;
        let conn = &mut self.conns[index as usize];
        let written = drive(conn, &mut self.shared, |stream, link| stream.write(data, link));
        let Some((taken, refusal)) = written else {
            if let Some(failure) = &conn.not_connected {
                return Err(WriteError::Broken(failure.clone()));
            }
            conn.watch_writable = true;
            return Err(WriteError::Connecting);
        };
        let pool = &mut self.shared.pool;
        let error = match refusal {
            None => {
                conn.watch_writable = false;
                pool.forget(&mut conn.share, id);
                None
            }
            Some(Refusal::NoSendBuffer) => {
                conn.watch_writable = true;
                pool.wait(&mut conn.share, id);
                Some(WriteError::NoSendBuffer)
            }
            Some(refusal @ (Refusal::NoSlot | Refusal::QueueFull)) => {
                conn.watch_writable = true;
                pool.forget(&mut conn.share, id);
                Some(match refusal {
                    Refusal::NoSlot => WriteError::NoSlot,
                    _ => WriteError::QueueFull,
                })
            }
            Some(Refusal::Ended) => Some(WriteError::Ended),
            // Gone in order counts as ended, not as broken
            Some(Refusal::Broken) => {
                Some(conn.failure().map_or(WriteError::Ended, |f| WriteError::Broken(f.clone())))
            }
        };
        self.after(index);
        self.serve_pool();
        match error {
            Some(error) if taken == 0 => Err(error),
            _ => Ok(taken),
        }
    }

    /// Whether `wait` reports `readable`; it does until told otherwise
    ///
    /// Without it a caller can leave bytes unread: the peer runs out of slots
    /// and has to wait, the other connections go on. `broken` is reported
    /// all the same, and so is `peer_ended` if it is watched.
    ///
    /// `readable` holds after a read has returned the end or the failure, too,
    /// so a caller that keeps such a connection open switches it off here.
    pub fn watch_readable(&mut self, conn: ConnId, watch: bool) -> Result<(), Unknown> {
        let index = self.find(conn)?;
        self.conns[index as usize].watch_readable = watch;
        self.touch(index);
        Ok(())
    }

    /// Whether `wait` reports `broken`; it does until told otherwise
    ///
    /// For a connection that the application hasn't taken yet, or doesn't look
    /// at for a while: with this, `watch_readable` and `watch_peer_end`
    /// switched off, a broken one doesn't make every `wait` return at once. Nothing is lost: switched
    /// on again, the failure is reported.
    pub fn watch_broken(&mut self, conn: ConnId, watch: bool) -> Result<(), Unknown> {
        let index = self.find(conn)?;
        self.conns[index as usize].watch_broken = watch;
        self.touch(index);
        Ok(())
    }

    /// Whether `wait` reports `peer_ended`; it doesn't until told to
    ///
    /// For a caller that has `readable` switched off and still wants to know
    /// that the peer has ended its stream, as with epoll's EPOLLRDHUP and
    /// EPOLLHUP. Switched on after the end has arrived, the next `wait` reports
    /// it. It stays, like `readable` at the end: until the connection is
    /// closed or this is switched off, every `wait` returns at once, and
    /// [`arm`](Self::arm) says not to sleep.
    pub fn watch_peer_end(&mut self, conn: ConnId, watch: bool) -> Result<(), Unknown> {
        let index = self.find(conn)?;
        self.conns[index as usize].watch_peer_end = watch;
        self.touch(index);
        Ok(())
    }

    /// Whether `wait` reports `writable`
    ///
    /// A write that is refused, in whole or in part, turns it on, and one
    /// that is taken whole turns it off. So it is only needed to give up on a
    /// refused write or to wait for room without having tried. Switched off, no
    /// `writable` follows a refused write any more, and the connection leaves
    /// the queue for send buffers at once.
    pub fn watch_writable(&mut self, conn: ConnId, watch: bool) -> Result<(), Unknown> {
        let id = conn;
        let index = self.find(id)?;
        let conn = &mut self.conns[index as usize];
        conn.watch_writable = watch;
        if !watch {
            self.shared.pool.forget(&mut conn.share, id);
            self.serve_pool();
        }
        self.touch(index);
        Ok(())
    }

    /// End this side's stream after everything written so far. Never waits.
    /// The other direction goes on: keep reading until [`Received::End`].
    pub fn shutdown(&mut self, conn: ConnId) -> Result<(), Unknown> {
        let index = self.find(conn)?;
        let conn = &mut self.conns[index as usize];
        if conn.stage == Stage::Connecting {
            // Nothing was written, and an end before the hello can't be sent
            conn.shut_early = true;
            return Ok(());
        }
        drive(conn, &mut self.shared, |stream, link| stream.shutdown(link));
        self.after(index);
        Ok(())
    }

    /// Close in order: send what still waits, end the stream, throw away what
    /// is unread or still arrives, wait for the peer's end, and disconnect
    ///
    /// Never waits itself: later calls of [`wait`](Self::wait) do the work,
    /// for at most `close_timeout`. What isn't complete by then is cut off,
    /// and counted in [`totals`](Self::totals). The id is unknown from here
    /// on, and no event names it any more.
    pub fn close(&mut self, conn: ConnId) -> Result<(), Unknown> {
        let index = self.find(conn)?;
        self.leave(index, false);
        Ok(())
    }

    /// Break the connection off without an end: the peer gets an error, and
    /// bytes on their way may be lost. Never waits; the id is unknown from
    /// here on.
    pub fn abort(&mut self, conn: ConnId) -> Result<(), Unknown> {
        let index = self.find(conn)?;
        self.leave(index, true);
        Ok(())
    }

    /// This side's address; `None` for an unknown connection, or while it
    /// isn't known yet
    pub fn local_addr(&self, conn: ConnId) -> Option<SocketAddr> {
        self.conns[self.find(conn).ok()? as usize].local
    }

    /// The peer's address; `None` for an unknown connection
    pub fn peer_addr(&self, conn: ConnId) -> Option<SocketAddr> {
        self.conns[self.find(conn).ok()? as usize].peer
    }

    /// The connection's state and counters as of the last call; a plain read
    /// that changes nothing. `None` for an unknown connection.
    pub fn info(&self, conn: ConnId) -> Option<ConnInfo> {
        let conn = &self.conns[self.find(conn).ok()? as usize];
        Some(match &conn.stream {
            Some(stream) => stream.info(),
            None => ConnInfo::without_stream(conn.not_connected.clone(), conn.shut_early),
        })
    }

    /// The context's state and counters, a plain read as well. Its cost grows
    /// with the number of connections: not for the data path.
    pub fn totals(&self) -> ContextInfo {
        let mut info = self.past.clone();
        info.recv_posted = self.recv_posted;
        info.recv_held = self.returns.len() as u32;
        info.send_free = self.shared.pool.free();
        for conn in self.conns.iter().filter(|conn| conn.stage != Stage::Free) {
            if conn.closed {
                info.closing += 1;
            } else {
                info.open += 1;
            }
            if let Some(stream) = &conn.stream {
                info.counters.add(stream.counters());
                info.recv_held += stream.unread_messages();
            }
        }
        info
    }

    // ---- Finding connections ----

    fn id_of(&self, index: u32) -> ConnId {
        self.conns[index as usize].me
    }

    /// The place of a connection that isn't released yet
    fn current(&self, id: ConnId) -> Option<u32> {
        let conn = self.conns.get(id.index as usize)?;
        (conn.me == id && conn.stage != Stage::Free).then_some(id.index)
    }

    /// The place of a connection that is the caller's
    fn find(&self, id: ConnId) -> Result<u32, Unknown> {
        let index = self.current(id).ok_or(Unknown)?;
        let conn = &self.conns[index as usize];
        if conn.visible && !conn.closed {
            Ok(index)
        } else {
            Err(Unknown)
        }
    }

    // ---- Reporting ----

    /// Its state has changed: it may have something to report
    fn touch(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        if !conn.queued {
            conn.queued = true;
            self.ready.push_back(index);
        }
    }

    /// What there is to report of a connection now
    fn event(&mut self, index: u32) -> Option<Event> {
        self.conns[index as usize].event(&mut self.shared.pool)
    }

    /// Whether there is anything to report; it stays where it is
    fn has_event(&mut self) -> bool {
        while let Some(&index) = self.ready.front() {
            if self.event(index).is_some() {
                return true;
            }
            self.ready.pop_front();
            self.conns[index as usize].queued = false;
        }
        false
    }

    fn report(&mut self, events: &mut Vec<Event>, max: usize) {
        for _ in 0..self.ready.len() {
            if events.len() >= max {
                return;
            }
            let index = self.ready.pop_front().expect("as many as there were");
            if let Some(event) = self.event(index) {
                events.push(event);
                self.conns[index as usize].announce = false;
                // Until it has nothing to report any more; behind the others
                self.ready.push_back(index);
            } else {
                self.conns[index as usize].queued = false;
            }
        }
    }

    // ---- The device's work ----

    fn fail(&mut self, why: String) -> ContextError {
        let error = ContextError(format!("{}: {why}", self.device));
        self.failed.get_or_insert(error).clone()
    }

    /// Look at what takes a system call: connection events, device events and
    /// time limits, as far as the steps of this round go
    fn look(&mut self, now: Instant) -> Result<(), ContextError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let ready = match self.sleeper.ready() {
            Ok(ready) => ready,
            Err(error) => return Err(self.fail(format!("epoll_wait: {error}"))),
        };
        // Only `arm` cares for the notifier
        let mut sources: VecDeque<u64> = ready.filter(|name| *name != NOTIFIER).collect();
        // One event of each in turn, so that no source waits for another's
        // burst to end
        if !sources.is_empty() {
            sources.rotate_left(self.turn % sources.len());
            self.turn = self.turn.wrapping_add(1);
        }
        // Events come first in a round. In a long burst they would leave no
        // step for connections that only have to be taken down.
        let keep = if self.draining.is_empty() {
            0
        } else {
            STEPS / 2
        };
        while let Some(source) = sources.pop_front() {
            if !self.step(keep) {
                return Ok(());
            }
            if self.next_from(source)? {
                sources.push_back(source);
            }
        }
        while let Some(&Reverse((when, id))) = self.deadlines.peek() {
            if when > now {
                break;
            }
            let current = self.has_deadline(id, when);
            if current && !self.step(keep) {
                return Ok(());
            }
            // Before anything else: what follows may set new ones
            self.deadlines.pop();
            if current {
                self.conns[id.index()].deadline = None;
                self.expired(id.index)?;
            }
        }
        while self.lingering.front().is_some_and(|(when, _)| *when <= now) {
            if !self.step(keep) {
                return Ok(());
            }
            self.lingering.pop_front();
        }
        Ok(())
    }

    /// Handle one event of a source; false if it had none
    fn next_from(&mut self, source: u64) -> Result<bool, ContextError> {
        if source == DEVICE {
            return self.device_event();
        }
        let listener = self.listeners.iter().find(|(name, ..)| *name == source);
        let (channel, tag) = match listener {
            Some((_, tag, listener)) => (Arc::clone(&listener.channel), *tag),
            None if source == CONNECTIONS => (Arc::clone(&self.channel), 0),
            None => return Ok(false),
        };
        let event = match channel.next() {
            Ok(Some(event)) => event,
            Ok(None) => return Ok(false),
            Err(failed) => return Err(self.fail(failed.to_string())),
        };
        match event {
            CmEvent {
                kind: CmKind::Request(id),
                rnr_retries,
                data,
                ..
            } => {
                self.request(id, tag, rnr_retries, &data);
            }
            event if source == CONNECTIONS => self.connection_event(event)?,
            // Of the listener itself, which has nothing to lose
            _ => {}
        }
        Ok(true)
    }

    fn device_event(&mut self) -> Result<bool, ContextError> {
        let event = self.shared.queues.next_async();
        let Some((kind, qp)) = event.map_err(|failed| self.fail(failed.to_string()))? else {
            return Ok(false);
        };
        let conn = self.by_qp.get(&qp).copied();
        match (kind, conn) {
            (verbs::LAST_BUFFER, Some(index)) => {
                // Its completions can still be in the queue: `poll` goes on
                let entries = self.shared.queues.entries();
                self.conns[index as usize].drain.stopped(entries);
                self.start_draining(index);
            }
            (
                verbs::QP_FAILED | verbs::QP_REQUEST_FAILED | verbs::QP_ACCESS_FAILED,
                Some(index),
            ) => {
                // The reason comes with a completion, if there is one. So only
                // make sure that it stops, and drain it first.
                if let Some(qp) = &self.conns[index as usize].qp {
                    let _ = qp.stop();
                }
            }
            (verbs::CQ_FAILED, _) => {
                return Err(self.fail("the completion queue failed".to_string()));
            }
            (verbs::SRQ_FAILED, _) => {
                return Err(self.fail("the shared receive queue failed".to_string()));
            }
            (verbs::DEVICE_FAILED, _) => {
                return Err(self.fail("the device failed".to_string()));
            }
            _ => {}
        }
        Ok(true)
    }

    /// Process one batch of completions and what follows from them. Returns
    /// their number: fewer than [`BATCH`] if there are no more.
    fn poll(&mut self) -> Result<usize, ContextError> {
        let got = self.collect()?;
        if !self.draining.is_empty() {
            self.finish_drains(got);
            self.settle()?;
        }
        Ok(got)
    }

    fn collect(&mut self) -> Result<usize, ContextError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let mut completions = std::mem::take(&mut self.completions);
        let got = self.shared.queues.poll(&mut completions);
        for completion in completions.drain(..) {
            self.complete(completion);
        }
        self.completions = completions;
        let got = got.map_err(|failed| self.fail(failed.to_string()))?;
        // Every message of the batch is noted by now. This posts their buffers
        // again, and only then uses what the messages brought.
        self.settle()?;
        Ok(got)
    }

    fn complete(&mut self, completion: Completion) {
        let Completion { qp, status, work } = completion;
        if matches!(work, Work::Received(..)) {
            self.recv_posted -= 1;
        }
        let Some(&index) = self.by_qp.get(&qp) else {
            self.past.late_completions += 1;
            if let Work::Received(buffer, _) = work {
                self.returns.push(buffer);
            }
            return;
        };
        let conn = &mut self.conns[index as usize];
        let stream = conn.stream.as_mut().expect("nothing is posted for one without a stream");
        let mut broken = None;
        match work {
            Work::Received(buffer, arrived) if status.is_ok() => {
                // It may be faster than the peer's confirmation of the
                // handshake, and is kept until that comes. `rdma_notify` must
                // not hurry it: if the connection ends right after that call,
                // the kernel (6.12, `cm_establish_handler`) never cancels its
                // own answer to the peer, repeats it for more than a minute,
                // and `rdma_destroy_id` blocks for as long.
                if let Err(rule) = stream.receive(buffer, arrived, &mut self.returns) {
                    let detail = format!("the peer broke the format: {rule}");
                    broken = Some(Failure { cause: Cause::Violation(rule), detail });
                }
            }
            Work::Received(buffer, _) => {
                self.returns.push(buffer);
                let failure = receive_failure(status);
                if matches!(failure.cause, Cause::Violation(_)) {
                    stream.violate();
                }
                broken = Some(failure);
            }
            Work::Sent => {
                if let Some(Some(buffer)) = conn.sending.pop_front() {
                    self.shared.pool.give_back(&mut conn.share, conn.me, buffer);
                }
                if status.is_ok() {
                    stream.sent();
                } else {
                    stream.send_failed();
                    broken = Some(send_failure(status));
                }
            }
        }
        self.mark_dirty(index);
        if let Some(failure) = broken {
            self.break_off(index, failure);
        }
    }

    fn mark_dirty(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        if !conn.dirty {
            conn.dirty = true;
            self.dirty.push(index);
        }
    }

    /// Post the finished buffers again, and then let the connections they
    /// came from use what that allows
    fn settle(&mut self) -> Result<(), ContextError> {
        let count = self.returns.len() as u32;
        if count == 0 && self.dirty.is_empty() {
            return Ok(());
        }
        let mut dirty = std::mem::take(&mut self.dirty);
        let queues = Arc::clone(&self.shared.queues);
        let posted = match self.returns.post(|buffers| queues.post_recv(buffers)) {
            Ok(posted) => posted,
            Err(failed) => return Err(self.fail(failed.to_string())),
        };
        self.recv_posted += count;
        for &index in &dirty {
            let conn = &mut self.conns[index as usize];
            conn.dirty = false;
            drive(conn, &mut self.shared, |stream, link| stream.posted(&posted, link));
        }
        for index in dirty.drain(..) {
            self.after(index);
        }
        if self.dirty.is_empty() {
            self.dirty = dirty;
        }
        self.serve_pool();
        Ok(())
    }

    /// Whatever a stream did may have been its last step, or have failed
    fn after(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        if matches!(conn.stage, Stage::Open | Stage::Accepted) {
            if let Some(failure) = conn.pending.take() {
                self.break_off(index, failure);
            } else if conn.stream.as_ref().is_some_and(Stream::finished) {
                self.stop(index, local("disconnected after both ends".to_string()));
            }
        }
        self.touch(index);
    }

    /// Tell connections that were refused a send buffer about free ones
    fn serve_pool(&mut self) {
        while let Some(id) = self.shared.pool.next() {
            // Whoever waits is there: `forget` comes before a place is freed
            self.shared.pool.grant(&mut self.conns[id.index()].share);
            self.touch(id.index);
        }
    }

    // ---- Handshakes ----

    fn connection_event(&mut self, event: CmEvent) -> Result<(), ContextError> {
        let CmEvent { key, kind, status, data, .. } = event;
        // An ID gives no events once it is destroyed, but a connection's place
        // is looked up by generation all the same
        let Some(index) = self.current(ConnId::from_key(key)) else {
            return Ok(());
        };
        let conn = &mut self.conns[index as usize];
        let step = match (kind, conn.stage) {
            (CmKind::AddressResolved, Stage::Connecting) => self.address_resolved(index),
            // Again, until the handshake's limit is over
            (CmKind::AddressTimedOut, Stage::Connecting) => self.resolve_again(index),
            (CmKind::RouteResolved, Stage::Connecting) => self.route_resolved(index),
            (CmKind::Response, Stage::Connecting) => self.response(index, &data),
            (CmKind::Rejected, Stage::Connecting) => Err(rejection(status, &data)),
            (CmKind::Rejected, Stage::Accepted) => Err(Failure {
                cause: Cause::HelloRefused,
                detail: format!("the peer refused the acceptance ({})", reason(status)),
            }),
            (CmKind::Established, Stage::Accepted) => {
                self.established(index);
                self.after(index);
                Ok(())
            }
            (CmKind::Failed(what), Stage::Connecting | Stage::Accepted) => {
                let detail = format!("{what} ({})", reason(status));
                Err(Failure { cause: Cause::Unreachable, detail })
            }
            // Refused after all: the peer ended it before it had this side's
            // confirmation
            (CmKind::Disconnected | CmKind::Rejected, _) => {
                self.disconnected(index);
                Ok(())
            }
            (CmKind::Removed, _) => return Err(self.fail("the device was removed".to_string())),
            _ => Ok(()),
        };
        if let Err(failure) = step {
            self.break_off(index, failure);
        }
        Ok(())
    }

    fn resolve_again(&mut self, index: u32) -> Result<(), Failure> {
        let conn = &self.conns[index as usize];
        let (Some(id), Some(peer)) = (&conn.id, conn.peer) else {
            return Ok(());
        };
        id.resolve_address(peer, RESOLVE_LIMIT)
            .map_err(|failed| local(failed.to_string()))
    }

    fn address_resolved(&mut self, index: u32) -> Result<(), Failure> {
        let id = self.conns[index as usize].id.as_ref().expect("it connects");
        let device = id.device().unwrap_or_default();
        if device != self.device {
            let detail = format!("the way there is device '{device}', not '{}'", self.device);
            return Err(Failure { cause: Cause::Unreachable, detail });
        }
        id.resolve_route(self.config.connect_timeout)
            .map_err(|failed| local(failed.to_string()))
    }

    fn route_resolved(&mut self, index: u32) -> Result<(), Failure> {
        let conn = &mut self.conns[index as usize];
        let id = conn.id.as_ref().expect("it connects");
        let connect = || {
            let qp = Qp::new(&self.shared.queues)?;
            qp.move_to(QpState::Init, id)?;
            id.connect(self.hello.encode(), &qp)?;
            Ok(qp)
        };
        conn.qp = Some(connect().map_err(|failed: Failed| local(failed.to_string()))?);
        Ok(())
    }

    /// The peer accepted, with its hello
    fn response(&mut self, index: u32, data: &[u8]) -> Result<(), Failure> {
        let conn = &mut self.conns[index as usize];
        let (Some(id), Some(qp)) = (&conn.id, &conn.qp) else {
            return Err(local("a response before the request".to_string()));
        };
        let peer = usable_hello(data).map_err(|why| {
            // Best effort: the connection ends in any case
            let _ = id.reject(self.hello.encode());
            Failure {
                cause: Cause::BadHello,
                detail: format!("the peer answered with {why}"),
            }
        })?;
        let ready = || {
            qp.move_to(QpState::Receive, id)?;
            qp.move_to(QpState::Send, id)
        };
        ready().map_err(|failed| local(failed.to_string()))?;
        // From here on the peer may send
        id.establish().map_err(|failed| local(failed.to_string()))?;
        conn.qp_number = Some(qp.number());
        self.by_qp.insert(qp.number(), index);
        conn.stream = Some(Stream::new(self.limits, peer));
        let shut = conn.shut_early;
        self.established(index);
        if shut {
            let conn = &mut self.conns[index as usize];
            drive(conn, &mut self.shared, |stream, link| stream.shutdown(link));
        }
        self.after(index);
        Ok(())
    }

    /// A peer wants to connect to a listener
    fn request(&mut self, mut id: CmId, tag: u64, rnr_retries: u32, data: &[u8]) {
        let full = Hello { slots: 0, ..self.hello };
        // Refusing is best effort: the ID is destroyed, which refuses as well
        let mut refuse = |hello: Hello| {
            self.past.refused_hello += 1;
            let _ = id.reject(hello.encode());
        };
        // The number the peer announces is for this side's messages, and says
        // how it would treat its own faults
        let Ok(peer) = usable_hello(data).and_then(|peer| match rnr_retries {
            0 => Ok(peer),
            other => Err(format!("rnr_retry_count {other}")),
        }) else {
            return refuse(self.hello);
        };
        if id.device().as_ref() != Some(&self.device) {
            // No buffers on that device
            return refuse(full);
        }
        let Some(&index) = self.free.front() else {
            self.past.refused_full += 1;
            let _ = id.reject(full.encode());
            return;
        };
        let key = self.id_of(index).key();
        let mut accept = || {
            id.adopt(&self.channel, key)?;
            let qp = Qp::new(&self.shared.queues)?;
            for state in [QpState::Init, QpState::Receive, QpState::Send] {
                qp.move_to(state, &id)?;
            }
            // Its buffers are posted: they are since `open`
            id.accept(self.hello.encode(), &qp)?;
            Ok::<_, Failed>(qp)
        };
        let qp = match accept() {
            Ok(qp) => qp,
            Err(failed) => {
                self.past.handshakes_failed += 1;
                self.past.last_handshake_failure = Some(failed.to_string());
                let _ = id.reject(full.encode());
                return;
            }
        };
        self.free.pop_front();
        let conn = &mut self.conns[index as usize];
        conn.stage = Stage::Accepted;
        conn.tag = tag;
        conn.from_listener = true;
        conn.stream = Some(Stream::new(self.limits, peer));
        conn.qp_number = Some(qp.number());
        self.by_qp.insert(qp.number(), index);
        conn.qp = Some(qp);
        conn.id = Some(id);
        self.set_deadline(index, Instant::now() + self.config.connect_timeout);
    }

    fn established(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        if matches!(conn.stage, Stage::Connecting | Stage::Accepted) {
            conn.stage = Stage::Open;
            conn.deadline = None;
        }
        conn.visible = true;
        conn.announce = true;
        if let Some(id) = &conn.id {
            let [local, peer] = id.addresses();
            conn.local = local;
            conn.peer = peer.or(conn.peer);
        }
        if conn.from_listener {
            self.past.accepted += 1;
        } else {
            self.past.connected += 1;
        }
        self.touch(index);
    }

    // ---- Ends ----

    /// The peer has disconnected, or answered this side's disconnect
    fn disconnected(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        conn.disconnected = true;
        match conn.stage {
            Stage::Accepted | Stage::Open => {
                if conn.stage == Stage::Accepted {
                    // Its confirmation got lost, but it had one to send: only
                    // a complete connection can be disconnected
                    self.established(index);
                }
                let detail = "the peer disconnected without ending its stream: it aborted, or its \
                              process is gone";
                let failure = Failure {
                    cause: Cause::Disconnected,
                    detail: detail.to_string(),
                };
                self.stop(index, failure);
            }
            Stage::Stopping | Stage::Gone => {
                if let Some(id) = &conn.id {
                    // If both asked at once, the peer still waits for an
                    // answer. An error says that it doesn't.
                    let _ = id.disconnect();
                }
                if conn.stage == Stage::Gone {
                    conn.id = None;
                    self.try_release(index);
                }
            }
            Stage::Connecting | Stage::Free => {}
        }
    }

    /// The connection is broken, for this reason unless there is one already
    fn break_off(&mut self, index: u32, failure: Failure) {
        let conn = &mut self.conns[index as usize];
        match conn.stage {
            Stage::Connecting => {
                conn.not_connected = Some(failure);
                self.past.broken += 1;
                self.drop_unconnected(index);
                self.touch(index);
            }
            Stage::Accepted | Stage::Open => self.stop(index, failure),
            // What arrived before the connection went is still looked at. The
            // first rule found broken is the reason then, whatever came first.
            Stage::Stopping => {
                let names_rule = |failure: &Failure| matches!(failure.cause, Cause::Violation(_));
                if names_rule(&failure) && !conn.pending.as_ref().is_some_and(names_rule) {
                    conn.pending = Some(failure);
                }
            }
            Stage::Free | Stage::Gone => {}
        }
    }

    /// Free what a connection has that never received anything
    fn drop_unconnected(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        conn.qp = None;
        conn.id = None;
        conn.disconnected = true;
        conn.deadline = None;
        conn.stage = Stage::Gone;
    }

    /// Stop the queue pair and disconnect. What has arrived is still processed;
    /// [`Self::gone`] follows once the device has finished.
    fn stop(&mut self, index: u32, failure: Failure) {
        let conn = &mut self.conns[index as usize];
        // Without the peer's confirmation there is nothing to disconnect and
        // no answer to wait for: destroying the ID refuses the peer
        conn.disconnected |= conn.stage == Stage::Accepted;
        conn.stage = Stage::Stopping;
        conn.pending = Some(failure);
        if let Some(stream) = &mut conn.stream {
            stream.stop();
        }
        // Neither can be helped if it fails: then a time limit follows
        if let Some(qp) = &conn.qp {
            let _ = qp.stop();
        }
        if let Some(id) = &conn.id {
            let _ = id.disconnect();
        }
        self.set_deadline(index, Instant::now() + DRAIN_LIMIT);
        self.start_draining(index);
    }

    fn start_draining(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        if !conn.draining {
            conn.draining = true;
            self.draining.push(index);
        }
    }

    /// The completion queue gave `got` of [`BATCH`] completions, all processed:
    /// see which stopped connections are finished with
    fn finish_drains(&mut self, got: usize) {
        let mut draining = std::mem::take(&mut self.draining);
        draining.retain(|&index| {
            let conn = &mut self.conns[index as usize];
            conn.drain.polled(got, BATCH);
            if matches!(conn.stage, Stage::Accepted | Stage::Open) && conn.drain == Drain::Emptied {
                // No completion has told a reason
                self.stop(index, local("the device stopped the connection".to_string()));
            }
            self.fail_unposted(index);
            let conn = &self.conns[index as usize];
            let stream = conn.stream.as_ref().filter(|_| conn.stage == Stage::Stopping);
            let Some(drained) = stream.and_then(|stream| conn.drain.finish(stream)) else {
                return true;
            };
            if !self.step(0) {
                return true;
            }
            self.conns[index as usize].draining = false;
            self.gone(index, drained);
            false
        });
        draining.append(&mut self.draining);
        self.draining = draining;
    }

    /// Messages the device refused to take get no completion. Once those
    /// before them have theirs, it is their turn.
    fn fail_unposted(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        if conn.unposted == 0 || conn.sending.len() > conn.unposted {
            return;
        }
        conn.unposted = 0;
        for buffer in conn.sending.drain(..) {
            if let Some(stream) = &mut conn.stream {
                stream.send_failed();
            }
            if let Some(buffer) = buffer {
                self.shared.pool.give_back(&mut conn.share, conn.me, buffer);
            }
        }
    }

    /// Everything that arrived was handed over, and the device has finished:
    /// the end or the failure can be reported
    fn gone(&mut self, index: u32, drained: Drained) {
        let conn = &mut self.conns[index as usize];
        // From here on no work request refers to its buffers
        let qp = conn.qp.take();
        if conn.stream.as_ref().is_some_and(Stream::unconfirmed) {
            self.lingering.extend(qp.map(|qp| (Instant::now() + LINGER, qp)));
        } else {
            drop(qp);
        }
        if let Some(number) = conn.qp_number.take() {
            self.by_qp.remove(&number);
        }
        conn.stage = Stage::Gone;
        let failure = conn.pending.take().unwrap_or_else(|| local("no reason known".to_string()));
        drive(conn, &mut self.shared, |stream, link| stream.gone(drained, failure, link));
        for buffer in conn.sending.drain(..).flatten() {
            self.shared.pool.give_back(&mut conn.share, conn.me, buffer);
        }
        self.shared.pool.forget(&mut conn.share, conn.me);
        if !conn.visible && conn.stream.as_ref().is_some_and(Stream::has_received) {
            // Its confirmation got lost, but a message proves that its
            // handshake was complete: the caller hears of it
            self.established(index);
        }
        let conn = &mut self.conns[index as usize];
        if conn.visible {
            self.past.broken += u64::from(conn.failure().is_some() && !conn.aborted);
        } else {
            // Its handshake was never complete, and no message arrived
            conn.closed = true;
            self.past.handshakes_failed += 1;
            self.past.last_handshake_failure = conn.failure().map(Failure::to_string);
        }
        // The connection manager repeats a lost request to disconnect, but
        // only for as long as the ID exists
        let now = Instant::now();
        let limit = conn.leave_by.unwrap_or(now + self.config.close_timeout);
        if conn.disconnected || limit <= now || !conn.visible {
            conn.id = None;
            conn.deadline = None;
        } else {
            self.set_deadline(index, limit);
        }
        self.touch(index);
        self.try_release(index);
        self.serve_pool();
    }

    /// The caller gives the connection up
    fn leave(&mut self, index: u32, abort: bool) {
        let conn = &mut self.conns[index as usize];
        conn.closed = true;
        conn.in_order = !abort && conn.failure().is_none();
        conn.aborted = abort;
        let leave_by = Instant::now() + self.config.close_timeout;
        conn.leave_by = Some(leave_by);
        self.shared.pool.forget(&mut conn.share, conn.me);
        if let Some(stream) = &mut conn.stream {
            stream.discard(&mut self.returns);
        }
        match conn.stage {
            Stage::Connecting => self.drop_unconnected(index),
            Stage::Open if abort => self.stop(index, local("aborted by this side".to_string())),
            _ => {}
        }
        self.mark_dirty(index);
        // If the device failed just now, the next `wait` says so
        let _ = self.settle();
        let conn = &mut self.conns[index as usize];
        if conn.stage == Stage::Open {
            drive(conn, &mut self.shared, |stream, link| stream.shutdown(link));
            self.set_deadline(index, leave_by);
            self.after(index);
        }
        self.try_release(index);
        self.serve_pool();
    }

    /// Free the place of a connection that nobody needs any more
    fn try_release(&mut self, index: u32) {
        let conn = &mut self.conns[index as usize];
        if conn.stage != Stage::Gone || !conn.closed || conn.id.is_some() {
            return;
        }
        let me = ConnId {
            index,
            generation: conn.me.generation.wrapping_add(1),
        };
        let next = Conn::free(me);
        let mut conn = std::mem::replace(conn, next);
        if let Some(stream) = &mut conn.stream {
            // Nothing is left of what `leave` threw away
            stream.discard(&mut self.returns);
            let past = &mut self.past;
            past.counters.add(stream.counters());
            let [unsent, unconfirmed, discarded] = stream.lost();
            past.bytes_unsent += unsent;
            past.bytes_unconfirmed += unconfirmed;
            past.bytes_discarded += discarded;
            if let Some(failure) = stream.failure().filter(|_| conn.in_order) {
                past.closes_cut += 1;
                let peer = conn.peer.map_or("?".to_string(), |peer| peer.to_string());
                past.last_cut = Some(format!(
                    "{peer}: {failure} ({unsent} bytes unsent, {unconfirmed} unconfirmed)"
                ));
            }
        }
        // Lists still name the place
        let place = &mut self.conns[index as usize];
        place.queued = conn.queued;
        place.dirty = conn.dirty;
        place.draining = conn.draining;
        self.free.push_back(index);
    }

    // ---- Time limits ----

    fn set_deadline(&mut self, index: u32, when: Instant) {
        self.conns[index as usize].deadline = Some(when);
        if self.deadlines.len() > 4 * self.conns.len() + 64 {
            // Many quick connections leave many limits that are out of date
            let mut deadlines = std::mem::take(&mut self.deadlines);
            deadlines.retain(|Reverse((when, id))| self.has_deadline(*id, *when));
            self.deadlines = deadlines;
        }
        self.deadlines.push(Reverse((when, self.id_of(index))));
    }

    fn has_deadline(&self, id: ConnId, when: Instant) -> bool {
        self.current(id)
            .is_some_and(|index| self.conns[index as usize].deadline == Some(when))
    }

    fn expired(&mut self, index: u32) -> Result<(), ContextError> {
        let conn = &mut self.conns[index as usize];
        match conn.stage {
            Stage::Connecting | Stage::Accepted => {
                let limit = self.config.connect_timeout;
                let failure = if conn.qp.is_none() {
                    let detail = format!("the peer's address wasn't found within {limit:?}");
                    Failure { cause: Cause::Unreachable, detail }
                } else {
                    let detail = format!("the handshake took longer than {limit:?}");
                    Failure { cause: Cause::ConnectTimeout, detail }
                };
                self.break_off(index, failure);
            }
            // Only a closed one has a limit
            Stage::Open => {
                let limit = self.config.close_timeout;
                self.stop(index, local(format!("not closed within {limit:?} (close_timeout)")));
            }
            Stage::Stopping => self.check_drain(index)?,
            Stage::Gone => {
                conn.id = None;
                conn.disconnected = true;
                self.try_release(index);
            }
            Stage::Free => {}
        }
        Ok(())
    }

    /// A connection that is being stopped took its time. Is it the device's
    /// fault, or only that others were served first?
    fn check_drain(&mut self, index: u32) -> Result<(), ContextError> {
        // The device may have said long ago that it has finished
        while self.conns[index as usize].drain == Drain::Receiving && self.device_event()? {}
        let conn = &self.conns[index as usize];
        let finished = match (conn.drain, &conn.stream) {
            (Drain::Receiving, _) => false,
            (Drain::Stopped { .. }, _) => true,
            // Then the sends must have failed or arrived as well
            (Drain::Emptied, Some(stream)) => conn.drain.finish(stream).is_some(),
            (Drain::Emptied, None) => true,
        };
        if finished {
            // The next rounds take it down
            self.set_deadline(index, Instant::now() + DRAIN_LIMIT);
            return Ok(());
        }
        self.cut_drain(index)
    }

    /// The device doesn't say that it has finished with the queue pair
    fn cut_drain(&mut self, index: u32) -> Result<(), ContextError> {
        self.past.drains_cut += 1;
        self.draining.retain(|other| *other != index);
        let conn = &mut self.conns[index as usize];
        conn.draining = false;
        // The queue comes first: some drivers (mlx5) take a queue pair's
        // completions out with it, and messages and buffers would be lost
        self.collect_all()?;
        // Without the queue pair it adds no completion. Those in the queue are
        // still found by its number, which can't be another's until then.
        self.conns[index as usize].qp = None;
        self.collect_all()?;
        self.gone(index, Drain::give_up());
        self.settle()
    }

    /// Process all that the completion queue holds now, even if others keep it
    /// from ever being empty
    fn collect_all(&mut self) -> Result<(), ContextError> {
        let mut left = self.shared.queues.entries();
        while left > 0 && self.collect()? == BATCH {
            left = left.saturating_sub(BATCH);
        }
        Ok(())
    }
}

/// Why the peer, or its connection manager, refused to connect
fn rejection(status: i32, data: &[u8]) -> Failure {
    /// Nobody listens on the port
    const INVALID_SERVICE: i32 = 8;
    let (cause, detail) = match Hello::decode(data) {
        _ if status == INVALID_SERVICE => {
            (Cause::Refused, "connection refused: nobody listens there".to_string())
        }
        Ok(Hello { slots: 0, .. }) => {
            (Cause::PeerFull, "the peer has no buffers for another connection".to_string())
        }
        Ok(hello) => {
            let detail = format!("the peer refused this side's hello; its own is {hello:?}");
            (Cause::HelloRefused, detail)
        }
        Err(_) => (Cause::Refused, format!("connection refused ({})", reason(status))),
    };
    Failure { cause, detail }
}

/// Why the device failed a receive. There is one buffer in each, of
/// `max_message` bytes, and what the peer sent didn't go in. Devices agree on
/// that, but not on its name.
fn receive_failure(status: Status) -> Failure {
    let detail = match status.code() {
        Status::TOO_LONG => format!("the peer broke the format: {}: {status}", Rule::TooLong),
        Status::LOCAL_OPERATION | Status::REMOTE_INVALID => format!(
            "the peer broke the format, by all appearances with {}: the device says {status}",
            Rule::TooLong
        ),
        Status::FLUSHED => return local(format!("the device stopped the connection: {status}")),
        _ => return local(format!("receiving failed: {status}")),
    };
    Failure {
        cause: Cause::Violation(Rule::TooLong),
        detail,
    }
}

fn send_failure(status: Status) -> Failure {
    let (cause, what) = match status.code() {
        Status::NO_ANSWER => (Cause::NotAnswering, "the peer's device doesn't answer any more"),
        Status::NO_BUFFER => (Cause::NoBuffer, "the peer had no buffer for a message"),
        Status::REMOTE_INVALID | Status::REMOTE_ACCESS | Status::REMOTE_OPERATION => {
            (Cause::NoBuffer, "the peer's buffer didn't fit the message")
        }
        Status::FLUSHED => (Cause::Local, "the device stopped the connection"),
        _ => (Cause::Local, "sending failed"),
    };
    Failure {
        cause,
        detail: format!("{what}: {status}"),
    }
}

impl AsRawFd for Context {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.fd().as_raw_fd()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{Header, Kind};
    use crate::stream::Arrived;

    #[test]
    fn a_context_can_move_to_another_thread() {
        fn is_send<T: std::marker::Send>() {}
        is_send::<Context>();
        is_send::<Listener>();
    }

    #[test]
    fn the_backlog_in_effect_is_the_kernels() {
        assert_eq!(effective_backlog(4096, 1024), 1024);
        assert_eq!(effective_backlog(128, 1024), 128);
        assert_eq!(effective_backlog(0, 1024), 1024);
    }

    #[test]
    fn an_id_survives_the_connection_manager() {
        let id = ConnId { index: 7, generation: u32::MAX };
        assert_eq!(ConnId::from_key(id.key()), id);
    }

    /// For streams that send nothing
    struct NoWire;

    impl Wire for NoWire {
        fn take(&mut self) -> Option<SendBuf> {
            None
        }
        fn give_back(&mut self, _: SendBuf) {
            unreachable!("none was taken");
        }
        fn fill(&mut self, _: &SendBuf, _: usize, _: &[u8]) {
            unreachable!("none was taken");
        }
        fn copy_out(&self, _: &RecvBuf, _: usize, _: &mut [u8]) {}
        fn send(&mut self, _: Header, _: Option<SendBuf>) {
            unreachable!("nothing is written");
        }
    }

    /// An open connection without a device, whose caller doesn't watch
    /// `readable`
    struct Quiet(Conn, SendPool);

    impl Quiet {
        fn new() -> Self {
            let hello = Hello { slots: 4, max_message: 64 };
            let limits = Limits {
                hello,
                send_message: 64,
                send_queue: 4,
                wait_limit: 0,
                wait_buffers: 0,
            };
            let mut conn = Conn::free(ConnId { index: 0, generation: 0 });
            conn.stage = Stage::Open;
            conn.visible = true;
            conn.watch_readable = false;
            conn.stream = Some(Stream::new(limits, hello));
            Self(conn, SendPool::new(1, 1))
        }

        fn arrive(&mut self, kind: Kind, length: u32) {
            let header = Header { kind, credits: 0, length }.encode();
            let bytes = HEADER_BYTES + length;
            let arrived = Arrived { header, bytes, immediate: false };
            let stream = self.0.stream.as_mut().unwrap();
            stream.receive(RecvBuf(0), arrived, &mut Returns::default()).unwrap();
        }

        fn break_off(&mut self) {
            let stream = self.0.stream.as_mut().unwrap();
            stream.gone(Drain::give_up(), local("broken".to_string()), &mut NoWire);
        }

        /// `readable`, `broken` and `peer_ended` of its event, if there is one
        fn event(&mut self) -> Option<[bool; 3]> {
            let event = self.0.event(&mut self.1)?;
            Some([event.readable, event.broken, event.peer_ended])
        }
    }

    #[test]
    fn the_peers_end_is_reported_for_as_long_as_it_is_watched() {
        let mut quiet = Quiet::new();
        quiet.0.watch_peer_end = true;
        quiet.arrive(Kind::Data, 5);
        assert_eq!(quiet.event(), None);
        // With the 5 bytes before it unread
        quiet.arrive(Kind::End, 0);
        for _ in 0..3 {
            assert_eq!(quiet.event(), Some([false, false, true]));
        }
        quiet.0.watch_readable = true;
        assert_eq!(quiet.event(), Some([true, false, true]));
        quiet.0.watch_readable = false;
        quiet.0.watch_peer_end = false;
        assert_eq!(quiet.event(), None);
        quiet.0.watch_peer_end = true;
        assert_eq!(quiet.event(), Some([false, false, true]));
        // A break doesn't take the end back
        quiet.break_off();
        assert_eq!(quiet.event(), Some([false, true, true]));
        quiet.0.closed = true;
        assert_eq!(quiet.event(), None);
    }

    #[test]
    fn nobody_hears_of_the_peers_end_without_asking() {
        let mut quiet = Quiet::new();
        quiet.arrive(Kind::End, 0);
        assert_eq!(quiet.event(), None);
        quiet.0.watch_readable = true;
        assert_eq!(quiet.event(), Some([true, false, false]));
        // The same for one that is reported as accepted only now
        (quiet.0.from_listener, quiet.0.announce) = (true, true);
        assert_eq!(quiet.event(), Some([true, false, false]));
        quiet.0.watch_peer_end = true;
        assert_eq!(quiet.event(), Some([true, false, true]));
    }

    #[test]
    fn a_break_without_the_peers_end_is_only_a_break() {
        let mut quiet = Quiet::new();
        quiet.0.watch_peer_end = true;
        quiet.arrive(Kind::Data, 5);
        quiet.break_off();
        assert_eq!(quiet.event(), Some([false, true, false]));
        // One that never got a stream
        let mut quiet = Quiet::new();
        quiet.0.watch_peer_end = true;
        (quiet.0.stream, quiet.0.not_connected) = (None, Some(local("refused".to_string())));
        assert_eq!(quiet.event(), Some([false, true, false]));
    }

    #[test]
    fn the_settings_say_how_many_buffers_are_needed() {
        let config = Config {
            slots: 10,
            max_message: 108,
            wait_limit: 250,
            max_connections: 4,
            ..Config::default()
        };
        let (resolved, sizes) = resolve(&config).unwrap();
        assert_eq!((sizes.recv_buffers, sizes.send_buffers, sizes.sends), (52, 52, 14));
        assert_eq!((resolved.send_message, resolved.send_queue), (Some(108), Some(10)));
        assert_eq!((resolved.recv_buffers, resolved.send_buffers), (Some(52), Some(52)));
        // What was resolved stays as it is
        assert_eq!(resolve(&resolved).unwrap().0, resolved);
    }

    #[test]
    fn a_setting_that_is_too_small_is_named_with_what_is_needed() {
        let good = Config {
            slots: 10,
            max_connections: 4,
            ..Config::default()
        };
        for (config, wanted) in [
            (Config { slots: 0, ..good.clone() }, "slots is 0, but must be at least 1"),
            (
                Config { max_message: 63, ..good.clone() },
                "max_message is 63, but must be 64 to",
            ),
            (Config { send_queue: Some(0), ..good.clone() }, "send_queue is 0"),
            (
                Config { recv_buffers: Some(51), ..good.clone() },
                "recv_buffers is 51, but must be at least 52: max_connections * (slots + 3)",
            ),
            (
                Config { send_buffers: Some(3), ..good.clone() },
                "send_buffers is 3, but must be",
            ),
            (
                Config {
                    slots: u16::MAX,
                    max_connections: 1 << 20,
                    ..good
                },
                "max_srq_wr is too small: max_connections * (slots + 3) need 68721573888",
            ),
        ] {
            let error = resolve(&config).unwrap_err().to_string();
            assert!(error.starts_with(wanted), "{error}");
        }
    }

    #[test]
    fn a_rejection_says_who_refused_what() {
        let hello = |slots| Hello { slots, max_message: 4096 }.encode();
        for (status, data, cause) in [
            (8, &[][..], Cause::Refused),
            (28, &hello(0)[..], Cause::PeerFull),
            (28, &hello(64)[..], Cause::HelloRefused),
            (28, &[0; 16][..], Cause::Refused),
        ] {
            assert_eq!(rejection(status, data).cause, cause);
        }
    }

    #[test]
    fn a_failed_message_says_whose_fault_it_is() {
        for (code, cause) in [
            (Status::NO_ANSWER, Cause::NotAnswering),
            (Status::NO_BUFFER, Cause::NoBuffer),
            (Status::REMOTE_INVALID, Cause::NoBuffer),
            (Status::FLUSHED, Cause::Local),
        ] {
            assert_eq!(send_failure(Status::of(code)).cause, cause);
        }
        for (code, cause) in [
            (Status::TOO_LONG, Cause::Violation(Rule::TooLong)),
            (Status::LOCAL_OPERATION, Cause::Violation(Rule::TooLong)),
            (Status::REMOTE_INVALID, Cause::Violation(Rule::TooLong)),
            (Status::FLUSHED, Cause::Local),
        ] {
            assert_eq!(receive_failure(Status::of(code)).cause, cause);
        }
    }
}
