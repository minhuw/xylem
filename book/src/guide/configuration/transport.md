# Transport Configuration

Each `[[traffic_groups]]` section specifies its own `transport` and `target`. Transport defaults to `"tcp"`. Groups sharing a thread must use the same transport.

## Available Transports

- `tcp` - TCP/IP connections
- `udp` - UDP connections
- `unix` - Unix domain sockets
- `ntcp` - User-space TCP over a TUN device; needs the `ntcp` build feature and an `[ntcp]` section (see [ntcp](../transports/ntcp.md))
- `rdma` - Byte streams over RDMA; needs the `rdma` build feature (see [RDMA](../transports/rdma.md))

## Configuration

### TCP (IP:port)

```toml
[[traffic_groups]]
transport = "tcp"
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
# ...
```

### Unix Domain Socket (filesystem path)

```toml
[[traffic_groups]]
transport = "unix"
name = "main"
protocol = "redis"
target = "/var/run/redis/redis.sock"
# ...
```

### UDP (IP:port)

UDP works with the protocols that frame requests as datagrams and match
replies by request ID:

| Protocol | Over UDP |
|----------|----------|
| `memcached-ascii` | memcached's UDP frame header; multi-datagram responses are reassembled |
| `memcached-binary` | the same frame header; verified against memcached 1.6.45 |
| `dns` | one bare DNS message per datagram (no 2-byte length); truncated responses count as error kind `TC` |
| `xylem-echo` | one 16-byte request per datagram, for `xylem-echo-server`'s UDP listener |

`redis`, `http`, `http2`, `grpc`, `masstree`, `nvme-tcp` and `clickhouse` with
`transport = "udp"` fail validation.

```toml
[[traffic_groups]]
transport = "udp"
name = "main"
protocol = "memcached-ascii"
target = "127.0.0.1:11211"
request_timeout = "500ms"   # optional; default 1s for UDP
# ...
```

memcached 1.5.6 and later disable UDP; start it with `-U <port>`.

#### Datagrams

xylem parses each received datagram on its own; bytes of one datagram are
never joined with the next. A protocol may absorb a datagram that completes no
request yet, such as one fragment of a multi-datagram response, a duplicate,
or a reply for an unknown request ID.

#### memcached frame header

Every memcached datagram starts with the 8-byte header of memcached's
`protocol.txt` ("UDP protocol"), big-endian u16 fields:

```text
[request id][sequence number][total datagrams][reserved = 0]
```

A request is one datagram whose request id is the low 16 bits of the
connection's request counter, so a request with its value must fit one
datagram: values above 64,987 bytes fail validation. memcached splits a
response into datagrams of at most 1400 bytes, numbered `0..total`. xylem
reassembles them per connection by request id and sequence number in any
arrival order, and drops duplicates and datagrams for unknown request ids. A
response that lost a datagram never completes; its request times out.

#### Request timeout

UDP does not retransmit, so a lost request or response would leave its request
pending, and a closed-loop connection with pipeline depth D would stall after
D losses. Each UDP group therefore has a `request_timeout` (such as `"500ms"`,
default `1s`), counted from the send. A request still pending when it expires:

- frees its pipeline slot, so the connection sends again;
- counts in `requests.timed_out`;
- records no latency: the latency is censored, not set to the timeout.

A response that arrives later is dropped by request ID and counted in
`requests.late_responses`. Open-loop schedules keep their intended send times;
a timeout only frees the slot that a full pipeline was waiting on, and the
delay still shows as send lag and `unsent`. Timeouts also run during the
drain, and warmup requests time out without being counted. Stream transports
(`tcp`, `unix`, `ntcp`, `rdma`) retransmit, never time out requests, and reject
`request_timeout`.

## Timestamps

`timestamps` chooses where a traffic group's send and receive timestamps come
from. It applies to `tcp` and `udp` groups on Linux, and `"nic"` to `ntcp`
groups with the DPDK backend:

```toml
[[traffic_groups]]
transport = "udp"
timestamps = "kernel"        # "user" (default), "kernel", or { hardware = "data0" }
# ...
```

- `"user"` (default): only the CPU timestamp counter, read in user space at
  send completion and once per [ready batch](../../architecture/transports.md#timestamps)
  when the poll returns. If a read answers sends accepted after that sample,
  the worker takes one later sample while processing those replies.
  No `SO_TIMESTAMPING` and no error-queue reads.
- `"kernel"`: also kernel software timestamps (`SO_TIMESTAMPING`, on the
  system clock): a TX timestamp when the request leaves the kernel's stack for
  the driver, read back from the socket's error queue, and an RX timestamp
  when the response enters the stack. Any interface has them, loopback too.
- `{ hardware = "<interface>" }`: NIC hardware timestamps, on the NIC's PTP
  clock, and every socket is bound to the interface. The interface must
  already have hardware timestamping switched on, for example by a PTP daemon
  or with linuxptp's `hwstamp_ctl -i data0 -t 1 -r 1` as root. When the run
  starts, before any worker, xylem reads the interface's setting with
  `SIOCGHWTSTAMP` and fails with an error if it is off or unsupported. It
  leaves the interface's timestamp settings unchanged.
- `"nic"` is available only for `ntcp` groups with `ntcp.backend = "dpdk"`.
  TX marks host-side pre-DMA scheduling and cannot confirm successful
  submission to the NIC, hardware TX completion or wire departure. Xylem
  converts the NIC's hardware RX timestamp to its own clock using the
  worker's clock fit. See
  [ntcp NIC timestamps](../transports/ntcp.md#nic-timestamps-dpdk).

Every timestamp keeps its user-space cycles. For a split, xylem first checks
that TX and RX use the same clock, then requires RX to be at or after TX.
The [latency breakdown](../output-formats.md#latency-breakdown) records RX
minus TX as `service_us` and `network_server_us`, including zero for equal
timestamps. It records the user-space round trip in `user_round_trip_us`
and the remainder in `host_stack_us`. If `network_server_us` exceeds the
user-space round trip, the split still counts, `host_stack_us` is zero and
`host_stack_clamped` increases by one.

Without a split, `service_us` uses the two user-space cycle readings. The
request's latency still includes any send lag. `kernel_split_count` counts
valid splits. In `kernel_split_missing`, missing timestamps count in `tx`,
`rx` or both. Two different clocks count only in `clock_mismatch`. RX
strictly before TX on the same clock counts once in `reversed` alone.

A response can arrive before its request's TX timestamp was read from the
error queue: a NIC reports a hardware TX timestamp only once the transmit
completed, which can be later than a fast round trip. Such a response
completes its request at once, so the connection sends its next request on
schedule and an adaptive traffic policy gets the latency measured so far, in
cycles; only the latency sample waits for the TX timestamp, for at most
`experiment.tx_timestamp_timeout` (default 10 ms; see the
[experiment fields](../../reference/schema.md#fields)). A stamp that arrives
in time goes through the same clock and order checks. If the wait expires
or the drain ends first, the sample uses cycles and counts in
`kernel_split_missing.tx`. Either way it counts in the time bucket of its
response's receive, and in the measurement window if the response arrived in
it, however late it is recorded. Sampling only the requests whose stamp came
first would favour slow requests, more so the faster the server.

With `"kernel"` or `{ hardware = ... }`, xylem never falls back to
user-space timestamps without saying so:

- Each socket must accept `SO_TIMESTAMPING` (and, for hardware timestamps,
  `SO_BINDTODEVICE`). If one refuses, the run fails while it opens its
  connections, with an error naming the traffic group, the connection, the
  socket option and the errno, as in `Traffic group 0: cannot open a
  connection to 10.0.0.2:2117: Could not enable kernel software timestamps on
  TCP connection 3: setsockopt(SOL_SOCKET, SO_TIMESTAMPING, 0x89a) failed:
  ...`.
- Reading a socket's error queue (`recvmsg` with `MSG_ERRQUEUE`) for TX
  timestamps fails the run on any error but an empty queue, and on a message
  that carries no TX timestamp.
- A group that splits only some service samples reports `clock = "mixed"`
  and logs a warning with the counts. A group with service samples and no
  splits reports `clock = "user_space"` and fails the default
  [`kernel_split` validity check](../thresholds.md#validity) (exit status 3,
  results written). The failure gives the `kernel_split_missing` counts and
  the likely fix. This check covers `"nic"` groups too. For missing kernel
  timestamps, check software-transmit or software-receive with
  `ethtool -T <interface>` on the interface that reaches the target. For
  missing hardware RX timestamps, check the NIC's `hwstamp_ctl` RX filter.

- `unix` and `rdma` groups reject anything but `"user"`, and `ntcp` groups
  anything but `"user"` and (with the DPDK backend) `"nic"`: none has kernel
  packet timestamps.
- Traffic groups that share a thread share its connection group, whose
  sockets are configured alike, so they must use the same `timestamps`.
- Kernel timestamps cost an error-queue read per poll for each connection
  with sends not yet stamped, and a `recvmsg` with ancillary data per read.
  Compare runs with the same source.

See the [Architecture - Transport Layer](../../architecture/transports.md) for implementation details.
