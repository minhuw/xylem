//! Byte streams over RDMA (Linux only, `rdma` feature)
//!
//! Each connection is a reliable RDMA connection that carries a byte stream
//! like TCP's. [`xylem_rdma`] does the work; a group is one of its contexts,
//! whose completion queue tells about all connections at once. The group
//! never sleeps in [`ConnectionGroup::poll`]: it looks until a connection is
//! ready or the timeout passes.

use crate::{
    Closer, ConnectionGroup, Error, RdmaCounters, RecvOutcome, Result, SendProgress, SendReceipt,
    Timestamp, TransportFactory,
};
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};
use xylem_rdma::{
    Cause, Config, ConnId, Context, ContextError, Device, Event, Failure, OpenError, ReadError,
    Received, WriteError,
};

/// How long a closed connection may take until both sides' streams have ended
const CLOSE_LINGER: Duration = Duration::from_secs(2);

/// Most connects a group has under way at once
///
/// With one at a time, the first connection waits for every later connect:
/// for each one's way to the server and back, and for more than 4 s if a
/// packet is lost. With no limit, the connects of a few threads overflow a
/// server's backlog, which drops requests without an answer, and each of those
/// costs more than 4 s as well.
const CONNECTS_AT_ONCE: usize = 8;

/// A group of RDMA connections
pub struct RdmaConnectionGroup {
    /// `None` only before [`Self::open`]
    context: Option<Context>,
    /// The engine's connection of each connection ID, `None` once closed. The
    /// engine's events carry the connection ID as their tag.
    conns: Vec<Option<ConnId>>,
    open: usize,
    events: Vec<Event>,
    /// The fewest slots and the smallest `max_message` of any peer
    peer_slots: usize,
    peer_max_message: usize,
    /// Writes `try_send` took only a part of, or nothing
    refused_writes: u64,
    /// Closes given up because the peer didn't end its stream in time, or cut
    /// short by a break
    close_linger_timeouts: u64,
}

/// The error of a connection that broke with `failure`, by the peer's end or
/// by this side's
fn broke(failure: &Failure) -> Error {
    let text = format!("RDMA connection broke: {failure}");
    if failure.by_peer() {
        Error::Closed(Closer::Peer, text)
    } else {
        Error::Connection(text)
    }
}

/// The error of a connect to `target` that failed with `failure`
fn not_connected(target: &SocketAddr, failure: &Failure) -> Error {
    let text = match failure.cause {
        Cause::Refused => format!("Connection failed: {target}: Connection refused"),
        _ => format!("Connection failed: {target}: {failure}"),
    };
    if failure.by_peer() {
        Error::Closed(Closer::Peer, text)
    } else {
        Error::Connection(text)
    }
}

fn not_opened(error: &OpenError) -> Error {
    let text = format!("Cannot open the RDMA transport: {error}");
    match error {
        OpenError::Setting { .. } | OpenError::Limit { .. } => Error::Config(text),
        OpenError::NoDevice(_) | OpenError::System { .. } => Error::Connection(text),
    }
}

fn device_failed(error: ContextError) -> Error {
    Error::Connection(format!("RDMA: {error}"))
}

impl RdmaConnectionGroup {
    fn new() -> Self {
        Self {
            context: None,
            conns: Vec::new(),
            open: 0,
            events: Vec::new(),
            peer_slots: usize::MAX,
            peer_max_message: usize::MAX,
            refused_writes: 0,
            close_linger_timeouts: 0,
        }
    }

    /// Open the device and register all buffers, which takes long on a slow host
    fn open(&mut self, config: &Config) -> Result<()> {
        self.context = Some(Context::open(config).map_err(|error| not_opened(&error))?);
        Ok(())
    }

    /// Start to connect to `target`; [`Self::connected`] tells the outcome
    fn start_connect(&mut self, target: &SocketAddr) -> Result<()> {
        let context = self.context.as_mut().ok_or_else(|| {
            Error::Connection(format!("Connection failed: {target}: no RDMA device is open"))
        })?;
        let conn = context
            .connect(*target, self.conns.len() as u64)
            .map_err(|error| Error::Connection(format!("Connection failed: {target}: {error}")))?;
        self.conns.push(Some(conn));
        self.open += 1;
        Ok(())
    }

    /// Whether the connection to `target` that `event` names is established;
    /// an error if its connect failed
    fn connected(&mut self, event: Event, target: &SocketAddr) -> Result<bool> {
        let info = self.context.as_ref().and_then(|context| context.info(event.conn));
        let Some(info) = info else {
            return Ok(false);
        };
        if event.opened {
            self.peer_slots = self.peer_slots.min(info.peer_slots.into());
            self.peer_max_message = self.peer_max_message.min(info.peer_max_message as usize);
            return Ok(true);
        }
        let Some(failure) = info.failure else {
            return Ok(false);
        };
        self.close(event.tag as usize)?;
        Err(not_connected(target, &failure))
    }

    fn get(&mut self, conn_id: usize) -> Result<(&mut Context, ConnId)> {
        let conn = self.conns.get(conn_id).copied().flatten();
        match (&mut self.context, conn) {
            (Some(context), Some(conn)) => Ok((context, conn)),
            _ => Err(Error::Connection(format!("Connection {conn_id} not found"))),
        }
    }

    /// Offer `data` once; returns how many bytes were taken
    fn write(&mut self, conn_id: usize, data: &[u8]) -> Result<usize> {
        let (context, conn) = self.get(conn_id)?;
        match context.write(conn, data) {
            Ok(taken) => Ok(taken),
            Err(WriteError::Broken(failure)) => Err(broke(&failure)),
            Err(error @ (WriteError::Ended | WriteError::Unknown)) => {
                Err(Error::Connection(format!("Connection {conn_id}: {error}")))
            }
            Err(_) => Ok(0),
        }
    }
}

fn receipt() -> SendReceipt {
    SendReceipt { timestamp: Timestamp::now(), tx: None }
}

impl ConnectionGroup for RdmaConnectionGroup {
    fn user_timestamped_stream(&self) -> bool {
        true
    }

    fn add_connection(&mut self, target: &SocketAddr) -> Result<usize> {
        let ids = self.add_connections(std::slice::from_ref(target), &mut |_| ());
        ids.map(|ids| ids[0]).map_err(|(_, error)| error)
    }

    /// Has up to [`CONNECTS_AT_ONCE`] connects under way. One that takes long
    /// keeps its place among them, and the others go on.
    fn add_connections(
        &mut self,
        targets: &[SocketAddr],
        starting: &mut dyn FnMut(usize),
    ) -> std::result::Result<Vec<usize>, (usize, Error)> {
        let first = self.conns.len();
        let mut started = 0;
        // Indexes into `targets`
        let mut connecting = Vec::with_capacity(CONNECTS_AT_ONCE);
        loop {
            while started < targets.len() && connecting.len() < CONNECTS_AT_ONCE {
                starting(started);
                self.start_connect(&targets[started]).map_err(|error| (started, error))?;
                connecting.push(started);
                started += 1;
            }
            let (Some(&oldest), Some(context)) = (connecting.first(), &mut self.context) else {
                return Ok((first..first + started).collect());
            };
            // Whatever it reports of other connections, it will report again
            context
                .wait(&mut self.events, usize::MAX, Some(Duration::ZERO))
                .map_err(|error| (oldest, device_failed(error)))?;
            let events = std::mem::take(&mut self.events);
            for event in &events {
                let index = (event.tag as usize).checked_sub(first);
                let place = connecting.iter().position(|other| Some(*other) == index);
                let Some(place) = place else {
                    continue;
                };
                let index = connecting[place];
                if self.connected(*event, &targets[index]).map_err(|error| (index, error))? {
                    connecting.remove(place);
                }
            }
            self.events = events;
            if !connecting.is_empty() {
                thread::sleep(Duration::from_micros(50));
            }
        }
    }

    fn send(&mut self, conn_id: usize, mut data: &[u8]) -> Result<SendReceipt> {
        while !data.is_empty() {
            let taken = self.write(conn_id, data)?;
            data = &data[taken..];
            if let (false, Some(context)) = (data.is_empty(), &mut self.context) {
                // Work on, but leave every event for the next `poll`
                let none = Some(Duration::ZERO);
                context.wait(&mut self.events, 0, none).map_err(device_failed)?;
            }
        }
        Ok(receipt())
    }

    /// Takes bytes the peer has no free slot for up to the waiting limit, and
    /// nothing beyond it
    fn try_send(&mut self, conn_id: usize, data: &[u8]) -> Result<SendProgress> {
        let accepted = self.write(conn_id, data)?;
        self.refused_writes += u64::from(accepted < data.len());
        Ok(SendProgress { accepted, receipt: receipt() })
    }

    fn set_write_interest(&mut self, conn_id: usize, interested: bool) -> Result<()> {
        let (context, conn) = self.get(conn_id)?;
        context
            .watch_writable(conn, interested)
            .map_err(|error| Error::Connection(format!("Connection {conn_id}: {error}")))
    }

    fn recv(&mut self, conn_id: usize, buf: &mut [u8]) -> Result<RecvOutcome> {
        self.recv_at(conn_id, buf, None)
    }

    fn recv_at(
        &mut self,
        conn_id: usize,
        buf: &mut [u8],
        ready_at: Option<&Timestamp>,
    ) -> Result<RecvOutcome> {
        let (context, conn) = self.get(conn_id)?;
        match context.read(conn, buf) {
            Ok(Received::Bytes(len)) => Ok(RecvOutcome::Data {
                len,
                timestamp: Timestamp::received(ready_at, None),
            }),
            Ok(Received::End) => Ok(RecvOutcome::Eof),
            Err(ReadError::Empty | ReadError::Connecting) => Ok(RecvOutcome::WouldBlock),
            Err(ReadError::Broken(failure)) => Err(broke(&failure)),
            Err(error @ ReadError::Unknown) => {
                Err(Error::Connection(format!("Connection {conn_id}: {error}")))
            }
        }
    }

    fn poll(&mut self, timeout: Duration, ready: &mut Vec<usize>) -> Result<()> {
        ready.clear();
        let Some(context) = &mut self.context else {
            thread::sleep(timeout);
            return Ok(());
        };
        context
            .wait(&mut self.events, usize::MAX, Some(timeout))
            .map_err(device_failed)?;
        ready.extend(self.events.iter().map(|event| event.tag as usize));
        Ok(())
    }

    fn local_addr(&self, conn_id: usize) -> Option<SocketAddr> {
        self.context.as_ref()?.local_addr((*self.conns.get(conn_id)?)?)
    }

    fn peer_addr(&self, conn_id: usize) -> Option<SocketAddr> {
        self.context.as_ref()?.peer_addr((*self.conns.get(conn_id)?)?)
    }

    /// Without what arrived since the last [`Self::poll`]
    fn readable_bytes(&self, conn_id: usize) -> Option<usize> {
        let info = self.context.as_ref()?.info((*self.conns.get(conn_id)?)?)?;
        Some(info.unread_bytes as usize)
    }

    fn len(&self) -> usize {
        self.open
    }

    /// Returns at once; `poll` and `close_all` do the rest
    fn close(&mut self, conn_id: usize) -> Result<()> {
        // Closed already, as for TCP
        let Ok((context, conn)) = self.get(conn_id) else {
            return Ok(());
        };
        context
            .close(conn)
            .map_err(|error| Error::Connection(format!("Connection {conn_id}: {error}")))?;
        self.conns[conn_id] = None;
        self.open -= 1;
        Ok(())
    }

    fn close_all(&mut self) -> Result<()> {
        for conn_id in 0..self.conns.len() {
            self.close(conn_id)?;
        }
        let Some(context) = &mut self.context else {
            return Ok(());
        };
        // The engine gives each close up in time. If it ever didn't, the run's
        // results must not be lost to it.
        let deadline = Instant::now() + 2 * CLOSE_LINGER;
        let mut totals = context.totals();
        while totals.closing > 0 && Instant::now() < deadline {
            let step = Some(Duration::from_millis(1));
            context.wait(&mut self.events, usize::MAX, step).map_err(device_failed)?;
            totals = context.totals();
        }
        // Not the closes that only lack the answer to their disconnect: both
        // streams have ended, or the connection was broken before
        self.close_linger_timeouts = totals.closes_cut + u64::from(totals.closing);
        if self.close_linger_timeouts > 0 {
            tracing::warn!(
                "RDMA: {} connection(s) did not close in order; the last: {}",
                self.close_linger_timeouts,
                totals.last_cut.as_deref().unwrap_or("still closing")
            );
        }
        Ok(())
    }

    fn close_linger_timeouts(&self) -> Option<u64> {
        Some(self.close_linger_timeouts)
    }

    fn rdma_counters(&self) -> Option<RdmaCounters> {
        let context = self.context.as_ref()?;
        let config = context.config();
        let counters = context.totals().counters;
        Some(RdmaCounters {
            slots: config.slots.into(),
            peer_slots: self.peer_slots,
            max_message: config.max_message as usize,
            peer_max_message: self.peer_max_message,
            wait_limit: config.wait_limit as usize,
            joined_writes: counters.writes_joined,
            refused_writes: self.refused_writes,
            ended_data_unconfirmed: counters.ended_data_unconfirmed,
            ended_control_unconfirmed: counters.ended_control_unconfirmed,
        })
    }
}

/// Factory for RDMA connection groups
#[derive(Debug, Clone)]
pub struct RdmaTransportFactory {
    config: Config,
}

impl RdmaTransportFactory {
    /// Groups of up to `connections` connections, on the device that leads to
    /// `target`
    pub fn new(target: SocketAddr, connections: u32) -> Self {
        let config = Config {
            device: Device::Toward(target),
            max_connections: connections,
            close_timeout: CLOSE_LINGER,
            ..Config::default()
        };
        Self { config }
    }

    /// Give a connect up after `timeout`, 15 s by default
    ///
    /// The kernel repeats a lost packet of the handshake only after more than
    /// 4 s, so with less than about 5 s one lost packet fails a connect.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.config.connect_timeout = timeout;
        self
    }

    /// Hold up to `slots` messages for a peer until they are read
    pub fn slots(mut self, slots: u16) -> Self {
        self.config.slots = slots;
        self
    }

    /// Send and receive messages of up to `bytes`, 8 of them the header
    pub fn max_message(mut self, bytes: u32) -> Self {
        self.config.max_message = bytes;
        self
    }

    /// Let up to `bytes` of a connection's writes wait for a free slot
    pub fn wait_limit(mut self, bytes: u32) -> Self {
        self.config.wait_limit = bytes;
        self
    }
}

impl TransportFactory for RdmaTransportFactory {
    type Group = RdmaConnectionGroup;

    /// Opens the device, so that no connection's setup pays for it
    fn create_group(&self) -> Result<Self::Group> {
        let mut group = RdmaConnectionGroup::new();
        group.open(&self.config)?;
        Ok(group)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(cause: Cause) -> Failure {
        Failure { cause, detail: "why".to_string() }
    }

    #[test]
    fn a_broken_connection_says_so_and_whose_end_it_was() {
        for cause in [Cause::Disconnected, Cause::NotAnswering, Cause::NoBuffer] {
            let error = broke(&failure(cause));
            assert!(matches!(&error, Error::Closed(Closer::Peer, _)), "{error:?}");
            assert!(error.to_string().contains("RDMA connection broke: why"), "{error}");
        }
        let error = broke(&failure(Cause::Local));
        assert!(matches!(&error, Error::Connection(_)), "{error:?}");
    }

    #[test]
    fn a_failed_connect_names_its_target() {
        let target = "10.0.0.2:7000".parse().unwrap();
        let refused = not_connected(&target, &failure(Cause::Refused));
        assert!(matches!(&refused, Error::Closed(Closer::Peer, _)), "{refused:?}");
        assert!(refused.to_string().contains("10.0.0.2:7000: Connection refused"), "{refused}");
        let timeout = not_connected(&target, &failure(Cause::ConnectTimeout));
        assert!(matches!(&timeout, Error::Connection(_)), "{timeout:?}");
        assert!(timeout.to_string().contains("10.0.0.2:7000: why"), "{timeout}");
    }

    #[test]
    fn unknown_connections_are_errors_and_closing_one_is_not() {
        let mut group = RdmaConnectionGroup::new();
        assert!(matches!(group.try_send(0, b"x"), Err(Error::Connection(_))));
        assert!(matches!(group.recv(0, &mut [0]), Err(Error::Connection(_))));
        assert_eq!((group.local_addr(0), group.peer_addr(0)), (None, None));
        assert_eq!(group.readable_bytes(0), None);
        group.close(0).unwrap();
        group.close_all().unwrap();
        assert_eq!((group.len(), group.close_linger_timeouts()), (0, Some(0)));
        assert_eq!(group.rdma_counters(), None);
    }

    /// Not only with the first connection, whose setup deadline would run
    /// meanwhile. No RDMA device leads to the loopback address.
    #[test]
    fn creating_a_group_opens_its_device() {
        let factory = RdmaTransportFactory::new("127.0.0.1:7000".parse().unwrap(), 1);
        let error = factory.create_group().err().expect("opened a device");
        assert!(error.to_string().contains("Cannot open the RDMA transport: "), "{error}");
    }
}
