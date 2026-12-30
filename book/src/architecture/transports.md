# Transport Layer

The transport layer (`xylem-transport`) provides network I/O for Xylem: TCP, UDP and Unix domain sockets, driven through one API for groups of connections.

## Connection Groups

A worker thread owns one `ConnectionGroup`, created by a `TransportFactory` (`TcpTransportFactory`, `UdpTransportFactory` or `UnixTransportFactory`). All I/O goes through the group by connection ID:

- `add_connection(target)` opens a connection and returns its ID (`add_connection_path` for Unix sockets).
- `send(conn, data)` writes every byte, waiting while the socket is full, and returns a `SendReceipt`: the send timestamp and, when TX timestamps are on, the TX range of the send.
- `try_send(conn, data)` writes what the socket takes now, possibly nothing, and returns how many bytes with their `SendReceipt`. The worker sends this way: it keeps the rest queued and sets `set_write_interest(conn, true)` until the connection can take more.
- `poll(timeout, &mut ready)` waits once for all connections and fills `ready` with readable connection IDs, and those with write interest that can take more bytes (level-triggered).
- `recv(conn, buf)` reads what is available and returns a `RecvOutcome`: `Data` with its receive timestamp, `WouldBlock` or `Eof`.
- `poll_tx_timestamps(&mut out)` collects kernel TX timestamps that arrived since the last call.

Each group has one readiness multiplexer, fixed at compile time: epoll on Linux, mio (kqueue) elsewhere. So one syscall checks every connection of a thread. Connection pooling, pipelining and request tracking live in `xylem-core` (`ConnectionPool`), on top of this API. Groups need not be `Send`, so a user-space network stack can implement the trait too.

See the [crate documentation](https://github.com/minhuw/xylem/blob/main/xylem-transport/src/lib.rs) for the full API.

## Timestamps

The built-in transports sample the CPU cycle counter at send completion. For receives, the worker samples it once when `poll` returns a nonempty batch, before TX timestamp lookup or response parsing. On pipelined kernel TCP and Unix sockets, bytes arriving between `poll` and `recv` may share the earlier `poll` sample. If a read answers sends accepted after that sample, only those replies share a later sample taken while processing completions. A direct `recv` samples at read completion. By default these user-space timestamps are all Xylem uses.

On Linux, TCP and UDP groups can also use kernel timestamps (`SO_TIMESTAMPING`), configured through `TimestampConfig`:

- **Hardware** timestamps from the NIC, when an interface is configured and has hardware timestamping switched on (checked with `SIOCGHWTSTAMP`). With `require_hardware`, a group that cannot get them fails instead of falling back.
- **Kernel software** timestamps, when requested explicitly.

A profile chooses the source per traffic group with [`timestamps`](../guide/configuration/transport.md#timestamps); `{ hardware = "..." }` always requires hardware timestamps.

Each group logs the source in effect once, at info level. Each read on these sockets keeps its own kernel software or raw NIC timestamp when available. A latency uses kernel timestamps only when RX is at or after TX on the same clock (the system clock for software stamps, the NIC's clock for hardware stamps). Otherwise it uses the cycle counts of both events. The cycles of both events are kept either way, so the [latency breakdown](../guide/output-formats.md#latency-breakdown) can subtract the kernel round trip from the user-space one.

TX timestamps arrive later than the send that caused them, and are matched to sends by a per-connection counter: bytes for TCP and datagrams for UDP. A TCP stamp covers every send up to the byte it reports. A UDP stamp covers exactly one datagram. The [correlation contract](https://github.com/minhuw/xylem/blob/main/xylem-transport/src/lib.rs) is documented in the crate.

## Supported Transports

- **TCP** - Connection-oriented byte streams using TCP sockets. Every
  connection sets `TCP_NODELAY`, so Nagle's algorithm never holds back a small
  or pipelined request and inflates its latency.
- **UDP** - Connectionless datagram communication
- **Unix Domain Sockets** - Local inter-process communication
- **ntcp** - User-space TCP ([ntcp](https://github.com/minhuw/ntcp)), one
  stack per worker thread, over a TUN device, a DPDK port or AF_XDP sockets
  (Linux, `ntcp`, `ntcp-dpdk` and `ntcp-af-xdp` build features). With DPDK, NIC RX timestamps are converted to
  xylem's clock by a per-thread calibration, and TX timestamps mark when
  the stack scheduled the request's last byte for transmission.
- **RDMA** - Byte streams over reliable RDMA connections (Linux, `rdma` build
  feature). The crate `xylem-rdma` carries them with SEND and RECV, one
  completion queue per worker thread, and never sleeps.

Detailed documentation for each transport is available in the [Transports](../guide/transports.md) section of the User Guide.

## See Also

- [Transport implementations in User Guide](../guide/transports.md)
- [Architecture Overview](./overview.md)
- [Protocol Layer](./protocols.md)
