# Configuration Schema

Xylem uses TOML configuration files to define experiments. This reference documents the complete schema for experiment profiles.

## Overview

A complete Xylem configuration file contains the following sections:

```text
[experiment]       # Experiment metadata and duration
[scan]             # Optional rate list or search on the same connections
[[traffic_groups]] # One or more traffic generation groups with protocol_config
[output]           # Output format and destination
[stats]            # Optional statistics settings
[request_dump]     # Optional request CSV dump settings
[thresholds]       # Optional pass/fail limits on the results
[validity]         # Optional checks that the run applied its load
[outcome]          # Optional run classification
```

Every section, and every table inside one, rejects unknown keys, except that
the keys of `[thresholds]` are metric names; see
[unknown and removed keys](../guide/configuration.md#unknown-and-removed-keys).

## Experiment Section

The `[experiment]` section defines metadata and experiment-wide settings.

```toml
[experiment]
name = "redis-bench"
description = "Redis benchmark with latency/throughput agent separation"
duration = "30s"
seed = 42
```

### Fields

- `name` (string, required): Name of the experiment
- `description` (string, optional): Description of the experiment
- `duration` (string, required): Duration in format "Ns", "Nm", "Nh" (seconds, minutes, hours)
- `seed` (integer, optional) sets the master seed. Xylem draws one if omitted.
  The log, `experiment.seed` in the results and `seed` in a
  [failure report](../guide/thresholds.md#failed-runs) record it either way.
  Each measurement has its own [request sequence](#request-sequences) per
  worker in each group. Xylem seeds `poisson` arrivals separately, by
  connection position in the group or, with group dispatch, by position in
  `threads`, counting repeats. In a scan, each load gets its own arrival
  seed, including the first. Random latency sampling is independent of
  `experiment.seed`.
- `warmup` (string, default `"0s"`): how long to send load before the
  measurement window starts. Its requests are excluded from every statistic,
  except that the counts of the optional response verification (`http`,
  `masstree`, `memcached-ascii` and `stream`) include them.
  The load runs at its full rate from the start, unless a `poisson` group has
  a [warm-up ramp](#warm-up-ramp). If the only group is `closed-loop` with
  unlimited sampling, `"user"` timestamps and no `max_requests_per_connection`,
  and `include_records` is off, the threads reserve memory for their samples
  after the warm-up, and the window starts 10 ms after the last one is done.
  Until then they receive the replies still pending, which do not count, and
  send no request.
- `drain_timeout` (string, default `"1s"`): after the measurement window, how
  long to wait for responses that are still pending. No new request is sent
  during the drain, only what the pending ones still need: the rest of a partly
  written request, the data of an NVMe/TCP write that the target asks for, and
  HTTP/2 body and control frames. Requests still pending when it ends count as
  `timed_out`; see [run phases](../guide/output-formats.md#run-phases).
- `setup_timeout` (string, default `"10s"`, more than zero): how long a
  connection may take to set up, counted from the start of its connect, so it
  includes the connect and the wait for the other threads to open theirs.
  A connection whose protocol setup (such as Redis AUTH, the ClickHouse
  Hello or the HTTP/2 preface) has not finished by then fails the run. It
  also bounds preload (such as an `insert_phase`): a thread that receives
  nothing for this long while it preloads fails the run, however long the
  whole preload takes; see
  [run phases](../guide/output-formats.md#run-phases).
- `tx_timestamp_timeout` (string, default `"10ms"`, more than zero): with
  `timestamps = "kernel"` or `{ hardware = ... }`, how long the latency
  sample of a response that arrived before its request's TX timestamp waits
  for the stamp, counted from the receive. The request completes at once; a
  sample whose stamp did not arrive by then is measured in cycles and counts
  in `kernel_split_missing.tx`; see
  [timestamps](../guide/configuration/transport.md#timestamps).
- `busy_poll_us` (integer, optional, at least 1): turn on busy polling with
  this budget in microseconds; see [busy polling](#busy-polling). Off when
  unset.
- `numa_membind` (boolean, default `true`): bind each worker thread's memory
  to the NUMA node of the CPU it is pinned to; see
  [NUMA memory binding](#numa-memory-binding).

### Request sequences

Each traffic group numbers distinct workers from zero in order of first
appearance in `threads`. Repeated entries share one protocol. `insert_phase`
uses the same worker index to divide the keys. When repinning, preserve group
order, worker order and the pattern of repeats, as in `[9, 3, 9]` → `[0, 1, 0]`.

The CLI derives `protocol_seed` from `experiment.seed`, the group index and
that worker index. Preload and warm-up use this seed. Before each load's
warm-up, Xylem prepares a separate sequence for new requests and starts
using it only when measurement begins. Neither warm-up nor an earlier
measurement advances it.

- A run without a scan uses `derive_seed(protocol_seed, "measurement")`.
- A [scan](#scan) uses `derive_seed(protocol_seed, "measurement/scan/{k}")`,
  where `k` is 0 for the first load, 1 for the second and so on.

Weighted choices, random keys and blocks, value sizes and random `SET` data
come from this new sequence. Workers restart sequential and round-robin
access at the first configured key or block. A worker cycling through
[gRPC request bodies](../guide/protocols/grpc.md) starts each measurement
with the first message in `messages_file`.

For the same seed, profile, load position and sequence of protocol calls,
each worker repeats its choices for new requests. Timing, request counts,
connection assignments and IDs on the wire can differ.

Starting measurement leaves `xylem-echo` and other protocol IDs, verification,
queued and pending requests and partial writes intact. It does not clear
server data or caches. `stream` continues its byte pattern from the current
offset using `protocol_config.seed`.

Older versions used one sequence across warm-up, measurement and scan loads.
Some derived protocol seeds from CPU IDs or reused the master seed, and split
inserts by ascending CPU ID. Replaying those runs can change both draws and
insert ownership.

### Busy polling

By default a worker thread that has nothing to send waits in its transport's
poll (`epoll_wait` for the kernel transports) until a connection is ready or
its next deadline comes, so the kernel has to wake it for each response.
With `busy_poll_us = N`, for `N` microseconds after each send and after each
poll that finds a ready connection, the thread polls with a zero timeout
instead, and sees a response without that wakeup. Once `N` microseconds pass
with neither, it waits in its poll as without busy polling, until the next
send or event. The budget counts from the start of the run too.

```toml
[experiment]
name = "nvme-qd1"
duration = "30s"
busy_poll_us = 1000
```

**CPU cost: every worker thread keeps its core at 100% while it spins.** With
a budget longer than the gaps between a thread's sends and responses, which
is the usual case under load, that is the whole run. A smaller budget bounds
the burn when a thread is idle, such as between widely spaced open-loop
sends; a request whose response takes longer than the budget waits in a
poll. Pin each thread to a core of its own (`threads`) and keep that core
free of other work.

Busy polling helps where the wakeup is a large part of the latency: one
request in flight on a fast target, such as NVMe/TCP at queue depth 1. It
works the same for every transport and protocol, and changes neither where
timestamps are taken nor when sends, timeouts, the end of the window and the
drain happen. ntcp's DPDK and AF_XDP backends already spin in their polls,
so it changes nothing there; with TUN, ntcp drives its stack on each poll
instead of sleeping on the device. The JSON results record the budget as
`experiment.busy_poll_us`, `null` without busy polling.

### NUMA memory binding

Each worker thread is pinned to the CPU of its thread ID (`threads`). On a
host with more than one NUMA node, xylem also binds each worker thread's
memory to its CPU's node (`set_mempolicy(MPOL_BIND)`), from the thread's
first allocation on: its stack, its malloc arena, and everything its worker
builds, such as connections, buffers and statistics. The kernel's NUMA
balancing then neither moves that memory nor pauses the thread about once a
second to scan it for misplaced pages, which otherwise delays sends by a few
hundred microseconds.

```toml
[experiment]
name = "no-binding"
duration = "30s"
numa_membind = false
```

- Memory the main thread allocated before the worker threads started, such
  as the parsed profile, stays where it is.
- The binding replaces any memory policy the process started with, such as
  `numactl --membind`'s, for the worker threads. Set `numa_membind = false`
  to keep it.
- A bound thread allocates only from its node. If that node runs out of
  memory, the kernel's OOM killer acts rather than take memory from another
  node.
- On a single-node host, or when the threads are not pinned, xylem logs that
  it binds nothing and runs as with `numa_membind = false`.
- If the kernel refuses the binding (a container or a seccomp filter may),
  the run fails before it starts, with the errno; set `numa_membind = false`
  to run without it. Xylem never changes host settings such as
  `kernel.numa_balancing`.

The JSON results record each worker thread's memory policy as the thread
reported it before it built its worker; see
[worker threads](../guide/output-formats.md#worker-threads).

## Transport and Target

Each traffic group specifies its own `transport` (`"tcp"`, `"udp"`, `"unix"`, or,
in builds with the feature of that name, `"ntcp"` or `"rdma"`)
and `target`. Transport defaults to `"tcp"`; there is no global `[target]` section.
Groups sharing a thread must use the same transport. TCP, UDP and RDMA targets must be
numeric socket addresses, such as `"127.0.0.1:6379"` or `"[::1]:6379"`; hostname
resolution is not supported. Unix targets are filesystem paths.

In `[ntcp]`, a smaller `receive_burst` (1 to 64 packets per `Network::drive`
call, default 64) means more ACKs and more calls on large downloads.

## Traffic Groups

Traffic groups define how workload is distributed across threads and connections. Each group has its own protocol, target, and configuration. You can define multiple `[[traffic_groups]]` sections.

```toml
[[traffic_groups]]
name = "main"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0, 1, 2, 3]
connections_per_thread = 25
max_pending_per_connection = 10

[traffic_groups.protocol_config.keys]
strategy = "zipfian"
n = 1000000
theta = 0.99
value_size = 64

[traffic_groups.protocol_config.operations]
strategy = "fixed"
operation = "get"

[traffic_groups.traffic_policy]
type = "fixed-rate"
rate = 100.0

[traffic_groups.sampling_policy]
type = "unlimited"
```

### Traffic Group Fields

- `name` (string, required): Name for this traffic group
- `protocol` (string, required): Application protocol for this group. Supported values:
  - `"redis"`
  - `"http"`
  - `"memcached-binary"`
  - `"memcached-ascii"`
  - `"xylem-echo"` (testing only)
- `target` (string, required): Target address for this group. Format depends on transport:
  - TCP/UDP/RDMA: numeric `"ip:port"` or `"[ipv6]:port"`
  - Unix socket: `"/path/to/socket"`
- `transport` (string, default `"tcp"`): `"tcp"`, `"udp"`, `"unix"`, `"ntcp"`
  (user-space TCP, needs the top-level `[ntcp]` section, whose keys, such as
  `retained_receive_packets`, are listed in
  [its guide](../guide/transports/ntcp.md#configuration)) or `"rdma"` (byte
  streams over [RDMA](../guide/transports/rdma.md), with an optional top-level
  `[rdma]` section)
- `timestamps` selects the [timestamp source](../guide/configuration/transport.md#timestamps).
  Groups sharing a thread must use the same source. The default is `"user"`.
  On Linux, `tcp` and `udp` also support `"kernel"` and
  `{ hardware = "<interface>" }`. With the DPDK backend, `ntcp` also supports
  [`"nic"`](../guide/transports/ntcp.md#nic-timestamps-dpdk). It pairs a
  host-side pre-DMA TX scheduling timestamp with a hardware RX timestamp
  converted to xylem's clock using the worker's clock fit.
- `threads` (array of integers, required): Thread IDs to use for this group.
  Each worker thread is pinned to the CPU of its ID; if a thread cannot be
  pinned (its CPU is outside the CPUs xylem may run on, for instance), the run
  fails before it starts, with exit status 1, no results and a
  [failure report](../guide/thresholds.md#failed-runs)
- `connections_per_thread` (integer, required) sets the number of load
  connections for each entry in `threads`, including repeats.
- `max_pending_per_connection` (integer, default 10): Maximum pending requests per connection
  - `1` = no pipelining (accurate latency measurement)
  - Higher values = pipelining enabled
- `max_requests_per_connection` (integer, optional, `tcp` and `ntcp` only):
  close each connection after this many responses, and open another for its
  next request. Left out, connections stay open for the whole run. See
  [one request per connection](../guide/protocols/http.md#one-request-per-connection)
- `on_error` (string, default `"count"`): what an error reply (a Redis error,
  an HTTP 4xx or 5xx, a memcached `SERVER_ERROR`, ...) does
  - `"count"` = it completes its request and counts in `requests.errors`; see
    [error replies](../guide/output-formats.md#error-replies)
  - `"abort"` = the run fails at the first one, naming the group, connection
    and reply; no results are written

### Protocol Configuration

**`[traffic_groups.protocol_config.keys]`** - Key distribution for KV protocols:

- `strategy` (string, required): Distribution strategy
  - `"sequential"`: Sequential keys starting from `start`
  - `"random"`: Uniform random distribution
  - `"round-robin"`: Cycle through keys
  - `"zipfian"`: Zipfian distribution (power law, hot keys)
  - `"gaussian"`: Normal distribution (temporal locality)
- `n` (integer, required for zipfian): Key space size
- `max` (integer, required for random/round-robin): Maximum key value
- `start` (integer, optional for sequential): Starting key (default: 0)
- `theta` (float, required for zipfian): Skew parameter (0.99 = high skew)
- `mean_pct` (float, required for gaussian): Mean as percentage of keyspace (0.0-1.0)
- `std_dev_pct` (float, required for gaussian): Standard deviation as percentage (0.0-1.0)
- `value_size` (integer, required): Size of values in bytes

For Memcached, Masstree and Redis, [`protocol_config.insert_phase.key_count`](../guide/protocols/memcached.md#insert-phase) counts keys for the whole group.

**`[traffic_groups.protocol_config.operations]`** - Operation configuration:

Fixed operation:
```toml
[traffic_groups.protocol_config.operations]
strategy = "fixed"
operation = "get"  # or "set", "incr"
```

Weighted operations:
```toml
[traffic_groups.protocol_config.operations]
strategy = "weighted"

[[traffic_groups.protocol_config.operations.commands]]
name = "get"
weight = 0.8

[[traffic_groups.protocol_config.operations.commands]]
name = "set"
weight = 0.2
```

**`[traffic_groups.protocol_config.value_size]`** - Optional value size configuration:

```toml
[traffic_groups.protocol_config.value_size]
strategy = "fixed"
size = 128
```

Or variable sizes:
```toml
[traffic_groups.protocol_config.value_size]
strategy = "uniform"
min = 64
max = 4096
```

**Redis connection setup** - Optional fields directly in `[traffic_groups.protocol_config]`, sent once by every connection before any other request:

- `auth` (table, optional): Authenticate with `AUTH`. Set exactly one of `password` and `password_env`.
  - `username` (string, optional): ACL user (Redis 6+); without it, `AUTH <password>` checks `requirepass`
  - `password` (string): Password
  - `password_env` (string): Environment variable holding the password, read when the run starts; an unset variable fails validation
- `db` (integer, optional): Database to `SELECT`, 0 to 2147483647 (default: none, so database 0)
- `resp` (integer, optional): `2` (default, no HELLO) or `3` (sends `HELLO 3`)

```toml
[traffic_groups.protocol_config]
auth = { username = "bench", password_env = "REDIS_PASSWORD" }
db = 3
resp = 3
```

Setup requests are not measured, counted or dumped, and an error reply to one fails the run. See [Redis connection setup](../guide/protocols/redis.md#connection-setup-auth-select-and-hello).

### Traffic Policy

**`[traffic_groups.traffic_policy]`** - Rate control:

- `type` (string, required):
  - `"closed-loop"`: Send as fast as possible (max throughput)
  - `"fixed-rate"`: Evenly spaced sends at a fixed rate
  - `"poisson"`: Poisson arrival process (open-loop)
- `rate` (float, required for fixed-rate/poisson): Requests per second of the
  whole group, across all its threads and connections
- `dispatch` (string, rate-driven policies only): how the arrivals reach the
  connections, `"connection"` (default) or `"group"`; see
  [group dispatch](#group-dispatch)
- `warmup_ramp` (table, `poisson` only): start below `rate` and reach it during
  the warm-up; see [warm-up ramp](#warm-up-ramp)

Every policy except `closed-loop` is rate-driven, including `adaptive` and the
time-varying `sinusoidal`, `ramp`, `spike` and `sawtooth` patterns. Each
connection of a rate-driven group follows an *intended schedule*: every
request is due one inter-arrival time after the previous request's intended
time, not after its actual send.

The rates are the group's, shared by its `N` connections
(`connections_per_thread` times the length of `threads`), numbered
`c = 0 .. N-1` across its threads. Every connection of every thread and group
counts its schedule from one start time that all threads share, set once every
thread has connected. `fixed-rate` interleaves the connections into one stream:
connection `c` sends its `k`-th request `(c + k·N)/rate` seconds after the
start (to the nanosecond, rounded down, without accumulating error), so the
group sends one request every `1/rate` seconds and no two connections share a
send time. A `poisson` connection is a Poisson process at `rate/N`, its first
arrival one exponential inter-arrival after the start. `adaptive` and the
patterns run each connection at `1/N` of the configured rates, connection `c`
starting `c/N` of a request into its schedule, and a pattern's time counts from
the start. A connection that can first send after the start, because it was
still connecting or setting up, begins at its first intended time from then
on; the sends it missed are not counted as `unsent`.
Inter-arrival times are fixed (`fixed-rate`), exponential samples (`poisson`),
one interval at the current rate (`adaptive`), or, for patterns, the time until
the pattern's rate, held constant over 10 ms steps, accumulates one request.
A pattern that drops to zero schedules nothing, so a pause leaves no backlog.

A connection sends when its next intended time has arrived, its pipeline has
room and its protocol is ready. When the sender falls behind (a full pipeline,
a slow server, preemption), the overdue requests go out back to back as soon as
it can send again; none is skipped. A request's latency is measured from its
intended send time: the *send lag* (actual minus intended send time) plus the
service latency from the send to the response. Without this, the delay of
requests that could not be sent on time would be omitted from the results
(coordinated omission). `adaptive` adjusts its rate from these latencies, so a
growing backlog backs its rate off. `closed-loop` requests have no intended time
and no send lag. See [request accounting](../guide/output-formats.md#request-accounting).

```toml
[traffic_groups.traffic_policy]
type = "closed-loop"
```

```toml
[traffic_groups.traffic_policy]
type = "fixed-rate"
rate = 100.0  # 100 req/s for the group, evenly spaced
```

```toml
[traffic_groups.traffic_policy]
type = "poisson"
rate = 50.0  # Mean 50 req/s for the group
```

#### Group dispatch

By default every connection runs its own schedule, so a request due on a
connection whose pipeline is full waits for that connection even while others
are idle. With `max_pending_per_connection = 1`, which protocols without
pipelining such as HTTP/1.1 need, the arrivals then wait for responses: their
sends go out late, and the load is no longer open-loop.

With `dispatch = "group"`, each of the `T` entries in `threads` runs one
schedule at `1/T` of the group's rates. The rules above apply with entry
position `t` in place of connection `c`. The `fixed-rate` schedules interleave
into one evenly spaced stream, and each `poisson` schedule is a Poisson
process at `rate/T`, seeded per entry from `experiment.seed`. Each entry
sends arrivals on its longest-idle connection. A connection is idle when
setup is complete, its protocol is ready and its pipeline has room.
An arrival due while none is idle waits for the first to free up, with
its send lag and latency counted from its intended time. A request sent
more than 100 µs late counts in `late_sends`. Arrivals still waiting at the
end of the window count in `unsent`. The schedule starts when the first
connection is set up. Give the group enough connections to cover the rate
times the latency, plus bursts.
`closed-loop` takes no `dispatch`.

```toml
[traffic_groups.traffic_policy]
type = "poisson"
rate = 20000.0
dispatch = "group"  # one arrival process per entry in threads
```

#### Warm-up ramp

With `warmup_ramp`, a `poisson` group starts at `start_rate` and rises
linearly to `rate` during the warm-up:

```toml
[experiment]
name = "gradual-start"
duration = "30s"
warmup = "4s"

[traffic_groups.traffic_policy]
type = "poisson"
rate = 20000.0
warmup_ramp = { start_rate = 1000.0, duration = "2s" }
```

- `start_rate` (float, required): requests per second of the whole group at the
  start of the warm-up, from 0 to `rate`
- `duration` (string, required): time from the start of the warm-up until the
  full rate, more than zero and at most `experiment.warmup`, so a ramp never
  reaches into the measurement window. Leave some seconds of warm-up after it;
  see [what the ramp is for](../guide/configuration/workload.md#gradual-start).

The arrivals stay Poisson during the ramp. Each schedule is sampled at its full
rate, and an arrival a time `t` into the ramp is dropped with probability
`(1 - start_rate/rate)·(1 - t/duration)`, which leaves a Poisson process at the
ramp's rate. After the ramp nothing is dropped. What is dropped is drawn from a
seed of its own, derived from `experiment.seed`, so with a seed the intended
send times after the ramp are those of the same profile without `warmup_ramp`,
arrival for arrival; without one, they have the same distribution. A connection
that sets up again after a reconnect (`max_requests_per_connection`) restarts
its schedule and is the exception. The ramp does not advance a worker's
[request sequence](#request-sequences) for measurement. Scheduling can still
pair an arrival with a different request.

Under group dispatch, the ramp applies to each `threads` entry's schedule.
The results keep the full rate in the group's `policy` and record
the ramp in its [`warmup_ramp`](../guide/output-formats.md#request-accounting).

### Scan

Use `[scan]` with one `fixed-rate` or `poisson` group on persistent TCP,
Unix or ntcp connections, JSON output and [outcome](#run-outcome) with
`max_backlog_growth`. Omit `[thresholds]`. Choose either `rates` or
`search_from`. Rates are positive finite numbers in requests per second for
the whole group. See the [examples](../guide/configuration/workload.md#scan).

- `rates` lists one or more loads in order. Each rate must reach
  `warmup_ramp.start_rate` if set. Each load uses `experiment.warmup` and
  runs for `experiment.duration` unless you set `accuracy`. With `accuracy`,
  the duration must divide into 48 equal blocks of whole `stats.bucket_duration`
  buckets. Xylem checks p99 after 6, 12, 24 and 48 blocks.
- `search_from` is required for adaptive search and sets the starting rate
  when `peak_hint` is absent. Search also requires `accuracy`, exactly
  `experiment.duration = "60s"` and `stats.bucket_duration = "1s"`.
  Omit `warmup_ramp`.
- `accuracy` is a fraction strictly between 0 and 1, such as `0.05` for ±5%.
  It requires `user` or `nic` timestamps.
- `peak_hint` (optional positive finite `f64`, search only) gives the total
  rate from a matching closed-loop run. Xylem starts at 90% of the hint
  and tries 102% if that holds.
- `check_carryover` (boolean, default `false`, search only) adds two
  half-load repeats to check whether earlier loads affect later ones.

Search uses the configured warm-up for the first load. For later loads it
caps that warm-up at 2 seconds for `search` and 3 seconds for other roles.
Both lists and searches keep the full `experiment.drain_timeout`. Xylem
drains requests and writes the load file and index before the next warm-up,
with no added delay.

#### Scan files

For `output.file = "run.json"`, each load gets a full `run.load-01.json`,
`run.load-02.json`, etc. The index `run.json` lists files, rates, measurement
edges in Unix microseconds, outcomes and reasons to continue or stop. Completing
the list exits 0 even with `over` or `invalid`. A `fault` or expired drain stops
the scan with status 3. Program errors exit 1.
Each load also records `warmup_start_unix_us` when the first worker starts warm-up,
`drain_end_unix_us` when the last worker finishes draining, `sorted_unix_us` when
results are ready to write and `written_unix_us` when the load file is written.
The time to the next warm-up includes writing the index and the start delay.

For rate lists and searches alike, each `scan.loads[]` entry includes both
`pdu_wait_upper_estimate` and `client_late_sends` (the load's
`unblocked_late_sends` minus that estimate).

With `accuracy`, the index records each load's `role`, `share` as a fraction
of the proposed limit when applicable, and live `decisions`. Each decision's
`at_secs` gives the length of the prefix checked. The p50 estimate and bounds
(`p50_us`, `p50_low_us`, `p50_high_us`) use the same deciding prefix as
`p99_us`, `p99_low_us` and `p99_high_us`. All six fields are `null` when
unmeasured, including when a block has no samples. An early decision leaves
at least one more bucket before the window closes at a bucket edge, subject
to the load's cap.

With `search_from`, `scan.loads[]` records every attempt, including its
`cap_blocked_sends` (sum of the workers' final counts) and `duration_secs`
(chosen measurement window in seconds). `scan.rate_counts` groups all
attempts by exact offered `rate` in ascending order, regardless of the
bracket. Each row includes `rate` and counts for `good`, `over`, `invalid`,
`failed`, `fault` and `undecided`, including zeros. Counts use the recorded
outcome, so an `invalid` load that steers the search as capped counts as
`invalid`.

#### Adaptive search

Xylem compares backlog growth with `outcome.max_backlog_growth`. Live checks
use a nominal 99% interval relative to the requested rate. The finished
[outcome](../guide/thresholds.md#run-outcome) uses a 95% interval relative
to the actual offered rate.

- A `search` probe runs for up to 15 seconds or 60 on a full retry. A due send
  blocked by the pending request cap can end a probe early, even before
  the first growth check. Send lag alone does not establish that a send
  was cap-blocked. Starting at 3 seconds, Xylem checks each second whether
  the lower growth bound exceeds the limit. From 5 seconds it also checks
  for a tentative hold when the upper bound falls below the limit.
- Xylem halves the rate if it starts too high or doubles it as needed to
  bracket the limit, then bisects at the arithmetic midpoint. Tentative
  probe results guide these steps.
- Before the first full hold, Xylem rechecks the upper rate (`role = "confirm"`,
  `share = null`) at 15, 30 and 60 seconds as needed unless that rate already
  has a finished `over` or `failed` outcome.
- At the proposed limit (`role = "confirm"`, `share = 1.0`), Xylem measures
  for the full 60 seconds unless it detects overload. Holding requires a live
  upper bound below the growth limit and a finished `good` outcome.
- If the proposed limit overloads or stays undecided before the first full
  hold, Xylem goes straight to a full confirmation 1.5% lower, midway between
  `rate * 0.97` and `rate`.

Before stopping a `confirm` load at 15 or 30 seconds, Xylem uses approximate
live histograms to estimate the smallest of the pooled per-second latency
medians, taking the upper middle sample for even counts. If the estimate
exceeds `outcome.max_request_window_ratio` times
the window, Xylem continues the same load to the next check, up to 60 seconds.
The finished outcome determines validity.

`low` is the highest rate that held for the full 60 seconds during the
search. A full upper check or retry also qualifies if the live upper bound
is below the growth limit and the finished outcome is `good`. Xylem searches
above `low` without reconfirming it. `high` is the nearest valid overload
strictly above `low`. A cap-blocked `invalid` load can guide the search but
cannot establish `high`. Search ends as soon as `(high - low) / low <= 0.03`.
Xylem never rechecks `high` or reopens the search during the curve.

The full hold supplies the 100% point. Xylem starts the curve at 50% of
`low`, then measures 10%, 30%, 70%, 80%, 90% and 95% in seed-dependent order.
When neighbouring p99s differ by a factor greater than 1.5, Xylem adds
midpoints between their rates, largest ratio first, up to 14 distinct
rates. An overloaded point stays in the index but leaves a gap in the
curve. When choosing midpoints, Xylem ignores the overloaded p99 and never
compares points across the gap. With `check_carryover = true`, it repeats
50% just after 10% and at the end.

If a midpoint slot remains, Xylem uses one slot to repeat the first curve
load that finishes `over` or `failed` strictly below the rate held for
60 seconds. This happens at most once and must fit within `max_duration`.
Xylem runs another load in between when possible. The `overload_repeat`
uses the same rate and measured window with a fresh seed. Xylem excludes
it from midpoint selection and the 50% carryover check. A `good` repeat
cannot restore the revoked bracket. Because the first overload triggered
the repeat, the pair cannot estimate overload frequency.

#### P99 precision

For each latency bin, Xylem averages the fraction of requests above it
across blocks and computes a nominal 99% band for that mean. For the mean
and each bound separately, it takes the first downward crossing of 50% for
p50 and 1% for p99. Only p99 determines precision. Both p99 bounds must lie
within ±`accuracy` of the estimate.

Adaptive `curve` loads (including the first 50% point and midpoints) and
`repeat` loads have a 30-second cap. At 10, 20 and 30 seconds, Xylem checks
one p99 interval over all completed one-second blocks since measurement
began. The first passing check signals a stop. If the 30-second check fails,
the index keeps the measured interval with `accuracy_reached = false`.

At `share = 1.0`, the sole p99 check uses all 60 one-second blocks. A load's
`accuracy_reached` is true only if the deciding look meets the precision
rule, the finished outcome is `good` and there was no live overload or
cap-blocked send. It stays false for search probes, upper rechecks,
full retries and loads with fewer than four blocks.

#### Search outcomes

Each load keeps its usual outcome. `next` explains how Xylem used it and
the live checks. A timed-out request stops the search with status 3 even
if another check determined the outcome. A finished `over` or `failed`
counts as overload, including a failure for `write-blocked sends`. If live
growth showed overload but the finished outcome is `good` or `undecided`
without a cap-blocked send, the search stops with status 3.

An `invalid` load cannot establish either bound. For `window too short` or
`backlog not measured`, a live overload or a cap-blocked send can still
steer the search. Without that evidence, Xylem can retry a shortened load once
at the same rate, role and share. The retry takes its only live look at
30 seconds for `curve` and `repeat` or 60 seconds for `search` and `confirm`.
If the retry would exceed `max_duration` or a full window still
lacks data without evidence of overload, the search ends with status 3.
Other invalid outcomes also stop the search with status 3. These include
`unblocked late sends`, a failed `late_sends` validity check,
`client idle time` and `client idle time not measured`. A fixed `rates`
list continues after an invalid load.

A cap-blocked send with a `good` or `undecided` outcome rules out
confirmation. Below `share = 1.0`,
any live overload, cap-blocked send or `over` or `failed` outcome does so,
including at the first half-load and its repeats. Xylem excludes invalid
loads from curve interpolation and from the comparison of half-load intervals.

`scan.loads_affect_each_other` is `null` when `check_carryover` is off.
When enabled, Xylem compares p99 intervals at `share = 0.5` using a fixed
5% margin independent of `scan.accuracy`. The result is `true` as soon as
one valid interval's lower bound exceeds 1.05 times another's upper bound.
It is `false` only when all three valid intervals are available and each
upper bound is at most 1.05 times the lower bound of each of the other two.
Otherwise it is `null`. Overlap alone does not establish equivalence.

With `search_from`, the index always includes `scan.limit_bracket`. When
`scan.limit_confirmed` is true, this object gives the final rates `low` and
`high` in requests per second and their `relative_gap`, `(high - low) / low`.
`low` equals `scan.limit`. Confirmation requires `0 < low < high` and
`(high - low) / low <= 0.03`. `scan.limit_bracket.mixed_rates` lists rates
in `[low, high]` with both a valid `good` hold (even a shorter one) and a
valid overload, in ascending order. The array is `[]` if none qualify.

For all other `search_from` results, `scan.limit_confirmed` is false and
`scan.limit_bracket` is JSON `null`. This includes a pending retry and any
stop with status 3. Revoking confirmation leaves the numeric `scan.limit` in
place.

`scan.curve_complete` is a boolean. It is `true` only when Xylem finishes
the planned sequence, including any midpoints and requested repeats. It is
`false` while work is pending or the curve is partial. Check
`scan.limit_confirmed` separately for the bracket and each load's
`accuracy_reached` for precision. A `rates` list omits `scan.curve_complete`
and `scan.limit_bracket` with or without `accuracy`.

#### When a scan stops

If the search cannot make progress, it stops with status 3. `scan.ended`
and the last load's `next` give the same reason.

- `The search exceeded the step limit.` Xylem allows 30 steps to narrow
  and confirm the bracket, counting the first overload.
- `The search cannot bisect the bracket further.` The midpoint falls on a bound.
- `The search cannot advance the rate further.` The next step would leave the
  rate unchanged or take it outside the range of positive finite rates.

With `max_duration`, Xylem starts a load only if the remaining time covers
its warm-up, full measurement cap and full drain timeout. Even a 600-second
budget can leave a partial curve. If the next load would exceed it, Xylem
exits 0 with `The next load would exceed max_duration.` A full retry that
would exceed the budget exits 3 instead. Before Xylem finds a limit, both
`scan.limit` and `scan.limit_bracket` are `null`. A budget stop during the
curve preserves a confirmed bracket.

### Sampling Policy

**`[traffic_groups.sampling_policy]`** - Latency storage. If the section is
omitted, the group uses an auto-resizing HDR histogram with 3 significant
figures, which records every latency and merges independently of order.

- `type` (string, required):
  - `"hdr-histogram"` (default): HDR histogram of every latency.
    - `sigfigs` (integer 1-5, default 3): precision of each value.
    - `max_value_us` (integer, optional): upper bound in microseconds. Unset,
      the histogram grows to fit every value. Set, larger values are recorded
      as the bound and counted in the `clamped_samples` output field.
  - `"unlimited"`: store every latency; exact nearest-rank percentiles, memory
    grows with the request count.
  - `"limited"`: keep a uniform random sample (reservoir) of at most
    `max_samples` latencies per bucket and connection. Merging weights each
    part by the number of latencies it saw, so percentiles describe the whole
    run, not its first requests.
    - `rate` (float, default 1.0): fraction of latencies offered to the sample.
    - `max_samples` (integer, default 131072).
  - `"dd-sketch"` (`alpha`, `max_bins`) and `"t-digest"` (`compression`):
    mergeable quantile sketches. T-digest `compression` must be a positive
    integer; it defaults to 1000. Higher values use more memory and generally
    improve accuracy. This requirement applies to both group and global policies.
  - `"none"`: Disable latency sampling (throughput/bytes still recorded)

For every type except `none`, the mean, min, max, standard deviation and
sample count are computed exactly from every recorded latency; only the
percentiles depend on the storage type.

DDSketch 0.4.2 uses floor-based value-to-bin mapping and corresponding bin
representatives; 0.3.x used ceiling-based mapping. Approximate percentiles,
and therefore percentile threshold results, can change for the same samples
and `alpha`. `max_bins` limits the number of logarithmic bins, not a numeric
latency range. When the observed values require more than that many bins, the
lowest bins collapse and their estimates can exceed the configured relative
error. Xylem places values up to and including 1 ns in the zero bucket and
truncates estimated values to whole nanoseconds; these can also prevent a
strict relative error bound, especially near zero.

The dependency's public count saturates at `usize::MAX` on 32-bit targets;
Xylem's independently tracked `u64` sample count preserves the recorded count.

```toml
[traffic_groups.sampling_policy]
type = "unlimited"
```

```toml
[traffic_groups.sampling_policy]
type = "limited"
rate = 0.01      # 1% sampling
max_samples = 10000
```

```toml
# Disable latency sampling for this group
[traffic_groups.sampling_policy]
type = "none"
```

### Stats Config

Top-level stats configuration (`[stats]`).

- `bucket_duration` (string, default `"1s"`): time bucket for per-connection records
- `include_records` (bool, default false)
- `sampling_policy` (optional): global latency sampling policy; set to `type = "none"` to disable global latency recording; if omitted, the first traffic group’s policy is used

Other keys are rejected. The former `streaming` (Parquet) section was removed, so profiles that still set it fail to load.

## Output Section

The `[output]` section configures where and how results are written.

```toml
[output]
format = "json"
file = "/tmp/results.json"
real_time = false
```

### Fields

- `format` (string, default `"json"`): Output format
  - `"json"`: Detailed JSON with experiment metadata, global and per-group statistics
  - `"human"`: Human-readable console output
  - `"html"`: HTML report with charts
  - `"both"`: Both JSON and HTML
- `file` (string, required): Output file path
- `real_time` (boolean, default false): Must be false; real-time updates are not supported.
- `html.library` (string, default `"chartjs"`): Only `"chartjs"` is supported.
- `html.theme` (string, default `"light"`): Only `"light"` is supported.

In the global and per-group [latency breakdown](../guide/output-formats.md#latency-breakdown),
`latency_breakdown.kernel_split_missing.reversed` counts requests whose RX
timestamp precedes TX on the same clock. Their service latency uses the two
user-space cycle readings. Equal timestamps give a valid zero-duration split.
`latency_breakdown.host_stack_clamped` counts valid splits where
`network_server_us` exceeds `user_round_trip_us`. The host residual is then
zero. Every `kernel_split_missing` object includes `reversed`. Only scopes
with splits include `host_stack_clamped`. Both counts are numeric, even
when zero. Older JSON may omit either field.

In `traffic_groups[].connection_addrs[]`, `window_requests_completed` counts
replies received in the measurement window that match measured requests.
Each reply, including an error reply, counts on receipt even if the latency
sample must wait for the request's TX timestamp. Replies to setup, preload
and warm-up requests, unsolicited frames and replies received during the
drain do not count. `0` means no measured request completed in the window.
If older JSON omits the field, the count is unknown.

## Thresholds and Validity

`[thresholds]` maps a metric, optionally filtered to a traffic group, to a
list of expressions; `[validity]` tunes the checks that a run applied its
configured load:

```toml
[thresholds]
"latency" = ["p99 < 250us", "p99.9 < 1ms"]
"latency{group=latency-agent}" = ["p50 < 80us"]
"requests.timed_out" = ["rate < 0.001"]
"requests.errors" = ["rate < 0.01"]

[validity]
enabled = true
max_unsent_ratio = 0.001
max_late_send_ratio = 0.01
skip = []
```

- `thresholds` (table of string lists, default empty): see
  [Thresholds and Validity](../guide/thresholds.md) for metrics (including
  `requests.errors`, `error_latency` and the `latency_breakdown` parts),
  aggregations, units and evaluation. Its keys are checked as metrics, not as
  profile keys.
- `validity.enabled` (bool, default true): false disables every check but
  `lost_connections`: a connection the peer ended after setup still makes
  the run invalid.
- `validity.max_unsent_ratio` (number from 0 to 1, default 0.001)
- `validity.max_late_send_ratio` (number from 0 to 1, default 0.01 or 1%)
  independently limits `late_sends / sent` using all late sends, including
  those counted in `pdu_wait_upper_estimate`.
- `validity.skip` (list of `"requests_sent"`, `"unsent"`, `"late_sends"`,
  `"kernel_split"`, `"verification"`, `"stalled_connections"`, default empty)

Other `[validity]` keys are rejected.

## Run outcome

`[outcome]` enables the [run outcome](../guide/thresholds.md#run-outcome). All six values are finite fractions from 0 to 1 inclusive. The limit for GET misses is always zero.

- `max_backlog_growth` (required) limits backlog growth relative to the offered rate.
- `min_idle_ratio` (default 0.05) and `max_cpu_wait_ratio` (default 0.01) bound time in empty polls and time waiting for a CPU.
- `max_request_window_ratio` (default 0.02) limits the smallest bucket median as a share of the window.
- `min_throughput_ratio` (default 0.97) sets the minimum share of offered requests answered in the window.
- `max_unblocked_late_ratio` (default 0.005 or 0.5%) applies to each open-loop
  group. The outcome is `invalid` for `unblocked late sends` only if
  `(unblocked_late_sends - pdu_wait_upper_estimate) / sent` strictly exceeds
  the limit. See [request accounting](../guide/output-formats.md#request-accounting).

## Request Dump

Use `[request_dump]` to record outgoing requests as CSV files:

```toml
[request_dump]
directory = "/tmp/xylem-requests"
prefix = "requests"
rotation = "hourly"
encoding = "hex"
```

The directory is required. Rotation defaults to `"never"`; other values are
`"minutely"`, `"hourly"`, `"daily"`, or `{ size = 1048576 }` for a byte limit.
Encoding defaults to `"hex"`; `"base64"`, `"utf8"`, `"escaped"`, and `"none"` are
also available. `max_files` optionally limits retained dump files.

## Generated JSON Schema

The checked-in [profile schema](https://github.com/minhuw/xylem/blob/main/schema/profile.schema.json)
is generated directly from the Rust configuration types. Regenerate it with:

```bash
cargo run --quiet --bin xylem -- schema > schema/profile.schema.json
```

Keep stdout separate from Cargo diagnostics on stderr. CI checks JSON validity
and compares the committed schema to the command's output. The schema describes
the configuration's shape; runtime validation also checks supported options,
addresses, and protocol settings. `detailed-json` is obsolete; use `json`.

## Complete Example

```toml
[experiment]
name = "redis-bench"
description = "Redis benchmark with latency/throughput separation"
duration = "30s"
seed = 42

# Latency agent - accurate latency measurement
[[traffic_groups]]
transport = "tcp"
name = "latency-agent"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [0]
connections_per_thread = 10
max_pending_per_connection = 1

[traffic_groups.protocol_config.keys]
strategy = "zipfian"
n = 1000000
theta = 0.99
value_size = 64

[traffic_groups.protocol_config.operations]
strategy = "fixed"
operation = "get"

[traffic_groups.traffic_policy]
type = "poisson"
rate = 100.0

[traffic_groups.sampling_policy]
type = "unlimited"

# Throughput agent - high throughput generation
[[traffic_groups]]
name = "throughput-agent"
protocol = "redis"
target = "127.0.0.1:6379"
threads = [1, 2, 3]
connections_per_thread = 25
max_pending_per_connection = 32

[traffic_groups.protocol_config.keys]
strategy = "zipfian"
n = 1000000
theta = 0.99
value_size = 64

[traffic_groups.protocol_config.operations]
strategy = "weighted"

[[traffic_groups.protocol_config.operations.commands]]
name = "get"
weight = 0.8

[[traffic_groups.protocol_config.operations.commands]]
name = "set"
weight = 0.2

[traffic_groups.traffic_policy]
type = "closed-loop"

[traffic_groups.sampling_policy]
type = "limited"
rate = 0.01
max_samples = 10000

[output]
format = "json"
file = "/tmp/redis-bench-results.json"
real_time = false
```

## See Also

- [Configuration Guide](../guide/configuration.md)
- [Thresholds and Validity](../guide/thresholds.md)
- [Protocol Configuration](../guide/configuration/workload.md)
- [CLI Reference](../guide/cli-reference.md)
- [Example Profiles](https://github.com/minhuw/xylem/tree/main/profiles)
