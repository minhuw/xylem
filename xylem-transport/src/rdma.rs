//! Byte streams over RDMA (Linux only, `rdma` feature)
//!
//! Each connection is a reliable RDMA connection that carries a byte stream
//! like TCP's. The group never sleeps in [`ConnectionGroup::poll`]: it looks
//! at every connection until one is ready or the timeout passes.

mod rsocket;

use crate::{
    Closer, ConnectionGroup, Error, RdmaCounters, RecvOutcome, Result, SendProgress, SendReceipt,
    Timestamp, TransportFactory,
};
use rsocket::{End, Socket};
use std::io;
use std::net::SocketAddr;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

/// How long `add_connection` waits for the handshake
///
/// The kernel's connection manager repeats a lost handshake packet only after
/// 4.6 s, so TCP's 5 s would let one lost packet fail the run. This leaves
/// room for three repeats.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// How long `close_all` waits for the connections to close
const CLOSE_LINGER: Duration = Duration::from_secs(2);

/// Fewest message slots of a queue: the library's default
const MIN_SLOTS: usize = 384;

/// Most requests in flight a connection's queue has slots for
pub const MAX_PENDING: usize = rsocket::MAX_SLOTS - rsocket::CONTROL_SLOTS;

/// Message slots of each queue for `max_pending` requests in flight: one for
/// each request and those the library keeps for itself
fn slots(max_pending: usize) -> usize {
    (max_pending + rsocket::CONTROL_SLOTS).max(MIN_SLOTS)
}

/// Fail if the connection got less of `what` than it asked for
fn check_granted(what: &str, asked: usize, granted: usize) -> Result<()> {
    if granted < asked {
        return Err(Error::Config(format!(
            "The RDMA device grants {granted} {what} of the {asked} asked for; lower \
             max_pending_per_connection or rdma.slots"
        )));
    }
    Ok(())
}

struct Conn {
    id: usize,
    socket: Socket,
    /// The end of the stream was read
    eof: bool,
}

/// A group of RDMA connections
pub struct RdmaConnectionGroup {
    /// Slots of each connection's queues: for what it sends, and for what it
    /// holds for its peer
    send_slots: usize,
    receive_slots: usize,
    /// Writes `try_send` took only a part of, or nothing
    refused_writes: u64,
    /// The open connections, and what to poll each for, in the same order
    conns: Vec<Conn>,
    polled: Vec<rsocket::pollfd>,
    /// Where each connection ID is in them, `None` once closed
    index: Vec<Option<usize>>,
    /// Closes under way, each on a thread of its own that reports here
    closing: usize,
    closed: (Sender<()>, Receiver<()>),
    /// Closes under way when `close_all` gave up on them
    close_linger_timeouts: u64,
}

impl RdmaConnectionGroup {
    fn new(max_pending: usize, receive_slots: Option<usize>) -> Self {
        let send_slots = slots(max_pending);
        Self {
            send_slots,
            receive_slots: receive_slots.unwrap_or(send_slots),
            refused_writes: 0,
            conns: Vec::new(),
            polled: Vec::new(),
            index: Vec::new(),
            closing: 0,
            closed: channel(),
            close_linger_timeouts: 0,
        }
    }

    fn position(&self, conn_id: usize) -> Result<usize> {
        self.index
            .get(conn_id)
            .copied()
            .flatten()
            .ok_or_else(|| Error::Connection(format!("Connection {conn_id} not found")))
    }

    /// Wait until `socket` is connected to `target`, with the queues it
    /// asked for
    fn connect(&mut self, socket: &Socket, target: &SocketAddr, send_buffer: usize) -> Result<()> {
        let failed = |e: io::Error| {
            let hint = if e.raw_os_error() == Some(libc::ENOMEM) {
                "; the buffers are locked memory, see `ulimit -l`"
            } else {
                ""
            };
            let error = io::Error::new(e.kind(), format!("{target}: {e}{hint}"));
            Error::connect_failed(error)
        };
        socket.connect(target).map_err(failed)?;
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        loop {
            let mut fds = [socket.pollfd(libc::POLLOUT)];
            rsocket::poll_now(&mut fds)?;
            let events = fds[0].revents;
            if events & libc::POLLERR != 0 {
                return Err(failed(socket.take_error()?));
            }
            if events & libc::POLLHUP != 0 {
                return Err(gone());
            }
            if events & libc::POLLOUT != 0 {
                break;
            }
            if Instant::now() >= deadline {
                return Err(Error::Connection(format!(
                    "Connection failed: {target} did not answer within {CONNECT_TIMEOUT:?}"
                )));
            }
            thread::sleep(Duration::from_micros(50));
        }
        let [send, receive, buffer] = socket.granted()?;
        check_granted("send slots", self.send_slots, send)?;
        check_granted("receive slots", self.receive_slots, receive)?;
        // The library may round a small queue up
        self.receive_slots = receive;
        check_granted("send buffer bytes", send_buffer, buffer)
    }

    fn write(&mut self, conn_id: usize, data: &[u8], spin: bool) -> Result<SendProgress> {
        let conn = &self.conns[self.position(conn_id)?];
        let mut accepted = 0;
        while accepted < data.len() {
            match conn.socket.send(&data[accepted..]) {
                Ok(n) => accepted += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock && spin => std::hint::spin_loop(),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(broke("send", e)),
            }
        }
        Ok(SendProgress {
            accepted,
            receipt: SendReceipt { timestamp: Timestamp::now(), tx: None },
        })
    }

    /// Close `socket` on a thread of its own: closing blocks for as long as a
    /// stopped peer leaves its queue full, and cannot be given a limit. Such
    /// a thread sleeps until the process exits, which frees the connection.
    fn start_close(&mut self, socket: Socket) -> Result<()> {
        let done = self.closed.0.clone();
        thread::Builder::new()
            .name("rdma-close".to_string())
            .stack_size(256 << 10)
            .spawn(move || {
                socket.close();
                // The group may be gone already
                let _ = done.send(());
            })?;
        self.closing += 1;
        Ok(())
    }
}

/// The error of a connection that ended without an end of its stream
fn gone() -> Error {
    Error::Closed(
        Closer::Peer,
        "RDMA connection broke before the end of the stream: the peer died, or closed it \
         without shutting down its sending side first"
            .to_string(),
    )
}

/// The error of a `call` that failed with `e`. A connection whose end shows
/// there broke, as in [`gone`]: a read reports the end of a stream as such.
fn broke(call: &str, e: io::Error) -> Error {
    match Error::stream(call, e) {
        Error::Closed(closer, cause) => {
            Error::Closed(closer, format!("RDMA connection broke: {cause}"))
        }
        error => error,
    }
}

impl ConnectionGroup for RdmaConnectionGroup {
    fn user_timestamped_stream(&self) -> bool {
        true
    }

    fn add_connection(&mut self, target: &SocketAddr) -> Result<usize> {
        let send_buffer = self.send_slots * rsocket::MESSAGE_BYTES;
        let socket = Socket::open(target, self.send_slots, self.receive_slots, send_buffer)
            .map_err(|e| Error::Connection(format!("Cannot open an RDMA socket: {e}")))?;
        if let Err(e) = self.connect(&socket, target, send_buffer) {
            self.start_close(socket)?;
            return Err(e);
        }
        let id = self.index.len();
        self.index.push(Some(self.conns.len()));
        self.polled.push(socket.pollfd(libc::POLLIN));
        self.conns.push(Conn { id, socket, eof: false });
        Ok(id)
    }

    fn send(&mut self, conn_id: usize, data: &[u8]) -> Result<SendReceipt> {
        Ok(self.write(conn_id, data, true)?.receipt)
    }

    /// Takes nothing while the peer has no free slot or buffer, or while
    /// this side's are in use by sends the peer's device has not taken yet
    fn try_send(&mut self, conn_id: usize, data: &[u8]) -> Result<SendProgress> {
        let progress = self.write(conn_id, data, false)?;
        self.refused_writes += u64::from(progress.accepted < data.len());
        Ok(progress)
    }

    fn set_write_interest(&mut self, conn_id: usize, interested: bool) -> Result<()> {
        let position = self.position(conn_id)?;
        self.polled[position].events = if interested {
            libc::POLLIN | libc::POLLOUT
        } else {
            libc::POLLIN
        };
        Ok(())
    }

    fn recv(&mut self, conn_id: usize, buf: &mut [u8]) -> Result<RecvOutcome> {
        let position = self.position(conn_id)?;
        let conn = &mut self.conns[position];
        if conn.eof {
            return Ok(RecvOutcome::Eof);
        }
        match conn.socket.recv(buf) {
            Ok(0) => match conn.socket.end()? {
                End::Shutdown => {
                    conn.eof = true;
                    Ok(RecvOutcome::Eof)
                }
                End::Gone => Err(gone()),
                // The library's error for a send that the peer's device did
                // not take, however often this one repeated it
                End::Failed(e) if e.raw_os_error() == Some(libc::EIO) => Err(Error::Closed(
                    Closer::Peer,
                    format!("RDMA connection broke: the peer stopped answering ({e})"),
                )),
                End::Failed(e) => Err(Error::Io(e)),
            },
            Ok(len) => Ok(RecvOutcome::Data { len, timestamp: Timestamp::now() }),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(RecvOutcome::WouldBlock),
            Err(e) => Err(broke("recv", e)),
        }
    }

    fn poll(&mut self, timeout: Duration, ready: &mut Vec<usize>) -> Result<()> {
        ready.clear();
        let start = Instant::now();
        while rsocket::poll_now(&mut self.polled)? == 0 {
            if start.elapsed() >= timeout {
                return Ok(());
            }
            std::hint::spin_loop();
        }
        let polled = self.conns.iter().zip(&self.polled);
        ready.extend(polled.filter(|(_, fd)| fd.revents != 0).map(|(conn, _)| conn.id));
        Ok(())
    }

    fn local_addr(&self, conn_id: usize) -> Option<SocketAddr> {
        self.conns[self.position(conn_id).ok()?].socket.local_addr()
    }

    fn peer_addr(&self, conn_id: usize) -> Option<SocketAddr> {
        self.conns[self.position(conn_id).ok()?].socket.peer_addr()
    }

    fn len(&self) -> usize {
        self.conns.len()
    }

    fn close(&mut self, conn_id: usize) -> Result<()> {
        // Closed already, as for TCP
        let Ok(position) = self.position(conn_id) else {
            return Ok(());
        };
        self.index[conn_id] = None;
        self.polled.swap_remove(position);
        let conn = self.conns.swap_remove(position);
        if let Some(moved) = self.conns.get(position) {
            self.index[moved.id] = Some(position);
        }
        self.start_close(conn.socket)
    }

    fn close_all(&mut self) -> Result<()> {
        while let Some(conn) = self.conns.last() {
            self.close(conn.id)?;
        }
        let deadline = Instant::now() + CLOSE_LINGER;
        while self.closing > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if self.closed.1.recv_timeout(left).is_err() {
                tracing::warn!(
                    "RDMA: {} connection(s) still closing after {CLOSE_LINGER:?}; the peer takes \
                     nothing from its queue",
                    self.closing
                );
                break;
            }
            self.closing -= 1;
        }
        self.close_linger_timeouts = self.closing as u64;
        Ok(())
    }

    fn close_linger_timeouts(&self) -> Option<u64> {
        Some(self.close_linger_timeouts)
    }

    /// The library sends what it takes at once, so it joins no writes, and
    /// it doesn't tell the peer's slots
    fn rdma_counters(&self) -> Option<RdmaCounters> {
        Some(RdmaCounters {
            slots: self.receive_slots,
            peer_slots: None,
            joined_writes: 0,
            refused_writes: self.refused_writes,
        })
    }
}

/// Factory for RDMA connection groups
#[derive(Debug, Clone)]
pub struct RdmaTransportFactory {
    max_pending: usize,
    slots: Option<usize>,
}

impl RdmaTransportFactory {
    /// Connections whose own queue takes `max_pending` requests of up to
    /// 2 KiB each before it holds one back; at most [`MAX_PENDING`]
    pub fn new(max_pending: usize) -> Self {
        Self { max_pending, slots: None }
    }

    /// Connections that hold up to `slots` messages for their peer until
    /// they are read; without it, as many as they can have in flight
    pub fn with_slots(mut self, slots: Option<usize>) -> Self {
        self.slots = slots;
        self
    }
}

impl TransportFactory for RdmaTransportFactory {
    type Group = RdmaConnectionGroup;

    fn create_group(&self) -> Result<Self::Group> {
        if self.max_pending > MAX_PENDING {
            return Err(Error::Config(format!(
                "An RDMA connection has queue slots for at most {MAX_PENDING} requests in \
                 flight, not {}",
                self.max_pending
            )));
        }
        Ok(RdmaConnectionGroup::new(self.max_pending, self.slots))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_queue_has_a_slot_for_every_pending_request() {
        assert_eq!(slots(1), MIN_SLOTS);
        assert_eq!(slots(1024), 1024 + rsocket::CONTROL_SLOTS);
        assert_eq!(slots(MAX_PENDING), rsocket::MAX_SLOTS);
        assert!(RdmaTransportFactory::new(MAX_PENDING).create_group().is_ok());
        assert!(RdmaTransportFactory::new(MAX_PENDING + 1).create_group().is_err());
    }

    #[test]
    fn the_slots_setting_sizes_only_what_is_held_for_the_peer() {
        let factory = RdmaTransportFactory::new(1024);
        let derived = factory.create_group().unwrap();
        assert_eq!((derived.send_slots, derived.receive_slots), (1028, 1028));
        let set = factory.with_slots(Some(64)).create_group().unwrap();
        assert_eq!((set.send_slots, set.receive_slots), (1028, 64));
        let counters = set.rdma_counters().unwrap();
        assert_eq!((counters.slots, counters.peer_slots), (64, None));
    }

    #[test]
    fn a_smaller_queue_than_asked_for_is_an_error() {
        check_granted("send slots", 1028, 1028).unwrap();
        let error = check_granted("send slots", 1028, 1027).unwrap_err().to_string();
        assert!(error.contains("grants 1027 send slots of the 1028"), "{error}");
    }

    #[test]
    fn unknown_connections_are_errors_and_closing_one_is_not() {
        let mut group = RdmaTransportFactory::new(1).create_group().unwrap();
        assert!(matches!(group.try_send(0, b"x"), Err(Error::Connection(_))));
        assert!(matches!(group.recv(0, &mut [0]), Err(Error::Connection(_))));
        group.close(0).unwrap();
        group.close_all().unwrap();
        assert_eq!((group.len(), group.close_linger_timeouts()), (0, Some(0)));
    }
}
