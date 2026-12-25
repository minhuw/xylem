//! The RDMA test server: protocol.rs's answers over xylem-rdma, in one thread
//!
//! usage: server http|redis ADDR PORT [OPTION=N...]
//!   slots         messages each connection can hold for its client
//!   connections   most connections at once; it refuses any beyond them
//!   backlog       requests to connect it can have waiting (128)
//!   delay_us      wait before each answer, reading nothing meanwhile
//!   close_after   after N answers, end the connection's stream, wait for the
//!                 client to close, and close
//!   drop_after    after N answers, break the connection off at once
//!   stop_after    stop the process (SIGSTOP) once it accepted N connections

mod protocol;

use protocol::Protocol;
use std::collections::BTreeMap;
use std::os::fd::AsRawFd;
use std::time::{Duration, Instant};
use xylem_rdma::{Config, ConnId, Context, Device, Listener, ReadError, Received, WriteError};

/// Most bytes of requests a connection keeps, and reads at once
const INPUT_BYTES: usize = 1 << 20;

#[derive(Default)]
struct Options {
    delay: Duration,
    close_after: Option<u64>,
    drop_after: Option<u64>,
}

#[derive(Default)]
struct Client {
    /// Read and not answered yet
    input: Vec<u8>,
    /// The answer being written, and how much of it was taken
    output: Vec<u8>,
    taken: usize,
    /// When the delay before the next answer is over
    due: Option<Instant>,
    answered: u64,
    /// Its stream has ended, or this side's
    ended: bool,
    finishing: bool,
}

struct Server {
    context: Context,
    protocol: Protocol,
    options: Options,
    clients: BTreeMap<ConnId, Client>,
    buffer: Vec<u8>,
}

impl Server {
    /// Read once, if the client isn't waiting for an answer
    fn read(&mut self, id: ConnId) {
        let client = self.clients.get_mut(&id).unwrap();
        let room = INPUT_BYTES - client.input.len();
        assert!(room > 0, "a request of more than {INPUT_BYTES} bytes");
        match self.context.read(id, &mut self.buffer[..room]) {
            Ok(Received::Bytes(_)) if client.finishing => {}
            Ok(Received::Bytes(bytes)) => client.input.extend(&self.buffer[..bytes]),
            Ok(Received::End) => client.ended = true,
            Err(ReadError::Empty) => {}
            Err(ReadError::Broken(failure)) => {
                eprintln!("{id:?}: {failure}");
                self.close(id);
            }
            Err(error) => panic!("{error}"),
        }
    }

    fn close(&mut self, id: ConnId) {
        self.clients.remove(&id);
        self.context.close(id).unwrap();
    }

    /// Answer what was read, as far as it goes now
    fn answer(&mut self, id: ConnId) {
        while let Some(client) = self.clients.get_mut(&id) {
            if client.taken < client.output.len() {
                match self.context.write(id, &client.output[client.taken..]) {
                    Ok(taken) => client.taken += taken,
                    Err(WriteError::Broken(failure)) => {
                        eprintln!("{id:?}: {failure}");
                        return self.close(id);
                    }
                    Err(_) => {}
                }
                if client.taken < client.output.len() {
                    // `writable` follows
                    return self.context.watch_readable(id, false).unwrap();
                }
                client.answered += 1;
                if Some(client.answered) == self.options.drop_after {
                    self.clients.remove(&id);
                    return self.context.abort(id).unwrap();
                }
                if Some(client.answered) == self.options.close_after {
                    self.context.shutdown(id).unwrap();
                    client.finishing = true;
                    client.input.clear();
                }
            }
            let request = self.protocol.request_len(&client.input);
            let Some(len) = request.filter(|_| !client.finishing) else {
                if client.ended {
                    return self.close(id);
                }
                return self.context.watch_readable(id, true).unwrap();
            };
            if !self.options.delay.is_zero() {
                let now = Instant::now();
                let due = *client.due.get_or_insert(now + self.options.delay);
                if due > now {
                    return self.context.watch_readable(id, false).unwrap();
                }
                client.due = None;
            }
            client.output = self.protocol.answer(&client.input[..len]);
            client.taken = 0;
            client.input.drain(..len);
        }
    }

    /// Sleep until something happens or a delay is over
    fn sleep(&mut self) {
        if !self.context.arm().unwrap() {
            return;
        }
        let due = self.clients.values().filter_map(|client| client.due).min();
        let time = due.map(|due| due.saturating_duration_since(Instant::now()));
        let time = time.map_or(-1, |time| time.as_millis() as i32 + 1);
        let events = libc::POLLIN;
        let mut entry = libc::pollfd {
            fd: self.context.fd().as_raw_fd(),
            events,
            revents: 0,
        };
        // SAFETY: one valid entry
        unsafe { libc::poll(&raw mut entry, 1, time) };
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [protocol, address, port, options @ ..] = &args[..] else {
        panic!("usage: server http|redis ADDR PORT [OPTION=N...]");
    };
    let mut config = Config {
        device: Device::WithAddress(address.parse().unwrap()),
        ..Config::default()
    };
    let mut server_options = Options::default();
    let mut stop_after = None;
    let mut backlog = 128;
    for option in options {
        let (name, value) = option.split_once('=').expect("OPTION=N");
        let value: u64 = value.parse().unwrap();
        match name {
            "slots" => config.slots = value.try_into().unwrap(),
            "connections" => config.max_connections = value.try_into().unwrap(),
            "backlog" => backlog = value.try_into().unwrap(),
            "delay_us" => server_options.delay = Duration::from_micros(value),
            "close_after" => server_options.close_after = Some(value),
            "drop_after" => server_options.drop_after = Some(value),
            "stop_after" => stop_after = Some(value),
            _ => panic!("no option {name}"),
        }
    }
    let mut server = Server {
        context: Context::open(&config).unwrap_or_else(|error| panic!("{error}")),
        protocol: Protocol::named(protocol).expect("http or redis"),
        options: server_options,
        clients: BTreeMap::new(),
        buffer: vec![0; INPUT_BYTES],
    };
    let address = format!("{address}:{port}").parse().unwrap();
    server.context.attach(Listener::bind(address, backlog).unwrap(), 0).unwrap();
    println!("listening");
    let (mut events, mut accepted) = (Vec::new(), 0);
    loop {
        server.context.wait(&mut events, 64, Some(Duration::ZERO)).unwrap();
        for event in &events {
            if event.accepted {
                server.clients.insert(event.conn, Client::default());
                accepted += 1;
                if Some(accepted) == stop_after {
                    // SAFETY: no pointers
                    assert_eq!(unsafe { libc::raise(libc::SIGSTOP) }, 0);
                }
            }
            if event.broken {
                // Its reads and writes say so
                server.context.watch_broken(event.conn, false).unwrap();
            }
            if event.readable {
                server.read(event.conn);
            }
            server.answer(event.conn);
        }
        let now = Instant::now();
        let due = |client: &Client| client.due.is_some_and(|due| due <= now);
        let ids: Vec<_> = server
            .clients
            .iter()
            .filter(|(_, client)| due(client))
            .map(|(id, _)| *id)
            .collect();
        for id in &ids {
            server.answer(*id);
        }
        if events.is_empty() && ids.is_empty() {
            server.sleep();
        }
    }
}
