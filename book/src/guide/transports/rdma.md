# RDMA

`transport = "rdma"` carries each connection's byte stream over a reliable RDMA connection instead of TCP. Any protocol that runs over `tcp` runs over it. It never falls back to TCP: without an RDMA device that reaches the target, the run fails while it connects.

## Building

The transport is opt-in and Linux-only. Build xylem with the `rdma` feature inside the nix dev shell, which provides rdma-core on x86_64 Linux:

```bash
nix develop --command cargo build --release --features xylem-cli/rdma
```

A build without the feature rejects `transport = "rdma"`.

## Server

The server must take its connections over RDMA too, in the same byte-stream format as xylem. An ordinary TCP server doesn't.

> **To be written: the wire format.** The format of this version is a stand-in and will change. Don't build a server for it yet.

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
slots = 512
```

- `slots` (integer, 1 to 65,535): how many messages each connection can hold for the server until xylem reads them. When all are taken, the server has to wait with its answers. Left out, xylem derives it from `max_pending_per_connection`. The results report the value in effect, which can be higher for very small values.

Each connection's buffers are locked memory. If connecting fails with `Cannot allocate memory`, raise the limit on locked memory (`ulimit -l`).

Validation rejects what the transport can't do:

- any `timestamps` but `"user"`, the default;
- `max_requests_per_connection`: it doesn't reconnect;
- `request_timeout`: RDMA repeats lost packets, as TCP does.

A worker thread on this transport never sleeps while it waits for responses, so it uses its whole CPU at any load.

## When a connection ends

- A server that ends its stream and then waits for xylem to close is reported as `Connection closed by peer`.
- Any other end is reported as `RDMA connection broke`, with what is known of the cause: the server died, for example, or closed without ending its stream first.

Both count as [lost connections](../thresholds.md#lost-connections) and make the run invalid.

A server that stops answering ends nothing: its open requests count in `requests.timed_out` once `experiment.drain_timeout` passes. Closing the connections to it can take longer than xylem waits. `close_linger_timeouts` of the [worker threads](../output-formats.md#worker-threads) counts those it gave up on.

## Sends the transport holds back

A server that is slow to read makes the transport refuse further bytes. The requests this holds back count in the worker's `write_blocked_sends`. `cap_blocked_sends` counts those that found `max_pending_per_connection` requests pending. One request can count in both, and once the requests held back fill the cap, later ones count as blocked by the cap. Neither count makes a run invalid by itself. With a rate-driven policy, such requests go out late or not at all, which the `late_sends` and `unsent` [validity checks](../thresholds.md#validity) judge.

A closed loop has no such check. A request that is still held back when its window ends is in no count of requests, not even `write_blocked_sends`.

Each worker thread also reports [`rdma`](../output-formats.md#worker-threads): the slots of both sides, and how many writes the transport joined or refused while the server had no slot free. A write that waits in the transport to be joined counts as sent. Total latency includes the wait, but it looks like time the server took, and `late_sends`, `unsent` and `write_blocked_sends` don't see it. `joined_writes` above zero is the sign of such waits.

## Slow connects

A connect may take up to 15 s, because the kernel repeats a lost handshake packet only after more than 4 s. [`experiment.setup_timeout`](../../reference/schema.md) (10 s by default) starts with each connect too, and runs on while the other connections open. It applies to protocols that set up a connection first, such as Redis with AUTH or HTTP/2, so there a slow connect can fail the run sooner. Raise it if the network loses packets.

## Testing

`just test-rdma` runs xylem against the test server over software RDMA in a VM. It needs x86_64 Linux and the nix dev shell, but no RDMA device, root or KVM. The VM is emulated without KVM, so its numbers say nothing about performance.
