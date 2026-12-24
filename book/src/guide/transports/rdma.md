# RDMA

`transport = "rdma"` carries each connection's byte stream over a reliable RDMA connection instead of TCP. Any protocol that runs over `tcp` runs over it. It never falls back to TCP: without an RDMA device that reaches the target, the run fails while it connects.

## Building

The transport is opt-in and Linux-only. On x86_64 Linux the flake's `rdma` package has it:

```bash
nix build github:minhuw/xylem#rdma
```

The package is built for the CPU of the host that builds it. It needs no RDMA library from the host: rdma-core and its drivers for the cards come with it.

Or build xylem with the `rdma` feature inside the nix dev shell, which provides rdma-core on x86_64 Linux:

```bash
nix develop --command cargo build --release --features xylem-cli/rdma
```

A build without the feature rejects `transport = "rdma"`.

## Server

The server must take its connections over RDMA too, in the same byte-stream format as xylem. An ordinary TCP server doesn't.

A server in Rust can use xylem's own implementation, the crate `xylem-rdma` of this repository. It depends on no other crate of xylem.

A server with an implementation of its own follows the wire format, version 1, which [`xylem-rdma/FORMAT.md`](https://github.com/minhuw/xylem/blob/main/xylem-rdma/FORMAT.md) describes.

Give the server a long backlog for its listener. Requests to connect beyond the backlog are dropped without an answer, and the client's kernel repeats them only after more than 4 s. So a server with a small backlog makes a run start slowly, which looks like a fault of xylem.

## Configuration

`target` is the numeric `"ip:port"` or `"[ipv6]:port"` of an address on an RDMA device. The `[rdma]` section is optional:

```toml
[[traffic_groups]]
name = "main"
transport = "rdma"
protocol = "redis"
target = "10.0.0.2:6379"
threads = [0, 1]
connections_per_thread = 16
max_pending_per_connection = 1
traffic_policy = { type = "closed-loop" }

[traffic_groups.protocol_config.keys]
strategy = "round-robin"
max = 1000
value_size = 64

[rdma]
slots = 64
max_message = 4096
wait_limit = 65536
```

- `slots` (integer, 1 to 65,535, default 64): how many messages each connection can hold for the server until xylem reads them. When all are taken, the server has to wait with its answers. It is also the most messages of a connection that can be on their way to the server at once.
- `max_message` (integer, at least 64, default 4,096): bytes of the largest message xylem receives and sends, its 8-byte header included. Longer requests are split into several messages, and each message takes a slot, however short it is.
- `wait_limit` (integer, default 65,536): how many bytes of each connection's requests may wait in the transport while the server has no slot free, see [below](#sends-the-transport-holds-back). With 0 none do.

The default `wait_limit` is meant for lost packets. RDMA repeats a lost packet after about a second, and until then the server hands no slots back. 64 KiB hold 1,000 requests of 64 bytes, on top of the 64 messages on their way. Raise it if a connection sends more than that in a second, or accept that xylem holds back what doesn't fit.

Nothing is reduced silently: if the device or the system can't provide what the settings need, the run fails while it connects, and the error names the limit, the value needed and the value available. All buffers are locked memory, for each connection about (2 x `slots` + 3) x `max_message` + `wait_limit` bytes. If the error names `RLIMIT_MEMLOCK`, raise the limit on locked memory (`ulimit -l`).

Validation rejects what the transport can't do:

- any `timestamps` but `"user"`, the default;
- `max_requests_per_connection`: it doesn't reconnect;
- `request_timeout`: RDMA repeats lost packets, as TCP does.

A worker thread on this transport never sleeps while it waits for responses, so it uses its whole CPU at any load.

## When a connection ends

- A server that ends its stream and then waits for xylem to close is reported as `Connection closed by peer`.
- Any other end is reported as `RDMA connection broke`, with what is known of the cause: the server died, for example, or closed without ending its stream first.

Both count as [lost connections](../thresholds.md#lost-connections) and make the run invalid.

A server process that hangs ends nothing: its open requests count in `requests.timed_out` once `experiment.drain_timeout` passes. It doesn't end its streams either, so xylem gives up closing the connections to it after 2 s. `close_linger_timeouts` of the [worker threads](../output-formats.md#worker-threads) counts them.

A host that vanished is noticed only while a message is on its way to it: its connections count as broken after about 6 s without an answer. A connection that only waits for an answer then stays open, since there is no keepalive, and its request ends in `requests.timed_out` too. The same can happen if the server gives a connection up and the packet that says so is lost.

At the end of a run, xylem and the server both end their streams and disconnect. The last confirmation can get lost with that. It isn't an error, but `ended_data_unconfirmed` and `ended_control_unconfirmed` count such ends.

## Sends the transport holds back

Without a free slot at the server, requests first wait in the transport, up to `wait_limit` bytes per connection. They go out joined into as few messages as possible once the server has read. Beyond that limit the transport refuses further bytes. The requests this holds back count in the worker's `write_blocked_sends`. `cap_blocked_sends` counts those that found `max_pending_per_connection` requests pending. One request can count in both, and once the requests held back fill the cap, later ones count as blocked by the cap. Neither count makes a run invalid by itself. With a rate-driven policy, such requests go out late or not at all, which the `late_sends` and `unsent` [validity checks](../thresholds.md#validity) judge.

A closed loop has no such check. A request that is still held back when its window ends is in no count of requests, not even `write_blocked_sends`.

Each worker thread also reports [`rdma`](../output-formats.md#worker-threads): the settings of both sides, and how many writes the transport joined or refused while the server had no slot free. A write that waits in the transport to be joined counts as sent. Total latency includes the wait, but it looks like time the server took, and `late_sends`, `unsent` and `write_blocked_sends` don't see it. `joined_writes` above zero is the sign of such waits.

## Slow connects

A connect may take up to 15 s, because the kernel repeats a lost handshake packet only after more than 4 s. [`experiment.setup_timeout`](../../reference/schema.md) (10 s by default) starts with each connect too, and runs on while the other connections open. It applies to protocols that set up a connection first, such as Redis with AUTH or HTTP/2, so there a slow connect can fail the run sooner. Raise it if the network loses packets.

## Testing

`just test-rdma` runs xylem against the test server over software RDMA in a VM, and `just test-rdma-engine` checks `xylem-rdma` alone in the same way. Both need x86_64 Linux and the nix dev shell, but no RDMA device, root or KVM. Without KVM the VM is emulated, so its numbers say nothing about performance. `RDMA_XYLEM=<path>` makes `just test-rdma` test a xylem that is already built, such as the package's.
