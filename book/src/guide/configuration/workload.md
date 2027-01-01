# Protocol Configuration

Protocol configuration in Xylem is defined per-traffic-group using the `protocol_config` section. This is where you specify how each traffic group generates load: which keys to access, what operations to perform, and how data sizes vary.

## Configuration Structure

All protocol-specific configuration lives under `[[traffic_groups]]` in the `protocol_config` section. Its keys depend on the group's protocol, and a key the protocol does not take is an error rather than ignored:

```toml
[[traffic_groups]]
name = "main"
threads = [0, 1, 2, 3]
connections_per_thread = 25
max_pending_per_connection = 10

[traffic_groups.protocol_config.keys]
strategy = "zipfian"
n = 1000000
theta = 0.99
value_size = 128

[traffic_groups.protocol_config.operations]
strategy = "weighted"

[[traffic_groups.protocol_config.operations.commands]]
name = "get"
weight = 0.8

[[traffic_groups.protocol_config.operations.commands]]
name = "set"
weight = 0.2

[traffic_groups.traffic_policy]
type = "fixed-rate"
rate = 100.0
```

## Key Distribution Strategies

The `keys` section determines which keys your benchmark accesses.

### Sequential Keys

Access keys in order - useful for baselines:

```toml
[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 128
```

### Random Keys

Uniform random access - worst case for caching:

```toml
[traffic_groups.protocol_config.keys]
strategy = "random"
max = 1000000
value_size = 128
```

### Round-Robin Keys

Cycle through keys predictably:

```toml
[traffic_groups.protocol_config.keys]
strategy = "round-robin"
max = 100000
value_size = 128
```

### Zipfian Distribution

Model real-world hot key patterns where some keys receive far more traffic:

```toml
[traffic_groups.protocol_config.keys]
strategy = "zipfian"
n = 1000000
theta = 0.99      # Higher = more skewed
value_size = 128
```

At theta=0.99, the top 1% of keys might receive 80% of requests.

### Gaussian Distribution

Model temporal locality where recent data is hot:

```toml
[traffic_groups.protocol_config.keys]
strategy = "gaussian"
mean_pct = 0.5      # Center of hot zone (50% of keyspace)
std_dev_pct = 0.1   # How concentrated (10% of keyspace)
max = 10000
value_size = 128
```

## Operations Configuration

Control what operations your benchmark performs.

### Fixed Operation

Single operation type:

```toml
[traffic_groups.protocol_config.operations]
strategy = "fixed"
operation = "get"
```

### Weighted Operations

Mix operations with specified probabilities:

```toml
[traffic_groups.protocol_config.operations]
strategy = "weighted"

[[traffic_groups.protocol_config.operations.commands]]
name = "get"
weight = 0.7  # 70% reads

[[traffic_groups.protocol_config.operations.commands]]
name = "set"
weight = 0.3  # 30% writes
```

Common patterns:
- **Cache workload**: GET 0.95, SET 0.05
- **Session store**: GET 0.7, SET 0.3
- **Counter system**: GET 0.5, INCR 0.5

## Value Size Configuration

Configure value sizes in the `protocol_config`:

```toml
[traffic_groups.protocol_config.value_size]
strategy = "fixed"
size = 128
```

Or use variable sizes:

```toml
[traffic_groups.protocol_config.value_size]
strategy = "uniform"
min = 64
max = 4096
```

```toml
[traffic_groups.protocol_config.value_size]
strategy = "normal"
mean = 512.0
std_dev = 128.0
min = 64
max = 4096
```

Or draw sizes from a weighted list, such as a measured size histogram; weights
are relative and need not sum to 1:

```toml
[traffic_groups.protocol_config.value_size]
strategy = "weighted"
sizes = [
    { size = 32, weight = 0.6 },
    { size = 512, weight = 0.3 },
    { size = 8192, weight = 0.1 },
]
```

`strategy = "per_command"` gives commands their own size (`distribution` is
`fixed`, `uniform`, `normal` or `weighted`) and the others `default`. The sizes
apply to the values a request sends: Redis SET (and the other writing
commands), Memcached SET, ADD and REPLACE, and Masstree SET and each PUT
column. Without a `value_size` section, every value has `keys.value_size`
bytes.

Command names in `value_size.commands` ignore ASCII case. Xylem rejects
profiles that define both `set` and `SET`, for example.

## Redis Connection Setup

Redis groups can authenticate, select a database and switch to RESP3 on every connection before the workload starts:

```toml
[traffic_groups.protocol_config]
auth = { password = "secret" }   # or { username = "bench", password_env = "REDIS_PASSWORD" }
db = 3
resp = 3
```

These commands are connection setup, not part of the operation mix. See [Redis connection setup](../protocols/redis.md#connection-setup-auth-select-and-hello).

## Gradual Start

A rate-driven group sends at its full rate from the start of the warm-up, on all its connections at once. A server that drops packets or builds up a queue in that moment may still be recovering when the measurement window starts. To load it gradually instead, a `poisson` group can start at a lower rate and reach its full rate during the warm-up, with arrivals that stay Poisson:

```toml
[experiment]
name = "gradual-start"
duration = "30s"
warmup = "4s"
seed = 42

[traffic_groups.traffic_policy]
type = "poisson"
rate = 20000.0
warmup_ramp = { start_rate = 1000.0, duration = "2s" }
```

The ramp must end within `experiment.warmup`. Let some seconds at the full rate follow it, as here, so that the window measures a settled load; whether a ramp makes a difference for a given server has to be measured. With a seed, the measurement window has the same intended send times as without the ramp. See [warm-up ramp](../../reference/schema.md#warm-up-ramp).

## Scan

Run a lighter load again after a heavier one on the same connections.

```toml
[experiment]
name = "scan"
duration = "10s"
[traffic_groups.traffic_policy]
type = "fixed-rate"
rate = 1000.0
[scan]
rates = [1000, 10000, 1000]
[stats]
include_records = true
bucket_duration = "1s"
[outcome]
max_backlog_growth = 0.01
```

Xylem connects and inserts once. Each rate replaces the group's total rate.
Each load warms up, measures for `experiment.duration`, then drains outstanding
requests. Xylem writes the results and index before the next warm-up,
with no added delay.
See the [scan reference](../../reference/schema.md#scan) for limits and files.

The two loads at 1000 requests per second get different
[measurement seeds](../../reference/schema.md#request-sequences) because they
occupy positions 0 and 2. If two adaptive scans take different paths, the
same rate can fall at different positions and draw different requests.

### Find the limit and measure a curve

This example keeps the same traffic policy and `[outcome]` settings.
Adaptive search requires exactly 60 seconds per full window and
one-second buckets.

```toml
[experiment]
name = "search"
duration = "60s"
warmup = "5s"

[traffic_groups.traffic_policy]
type = "fixed-rate"
rate = 1000.0

[stats]
include_records = true
bucket_duration = "1s"

[outcome]
max_backlog_growth = 0.01

[scan]
search_from = 1000
accuracy = 0.05
peak_hint = 10000.0
check_carryover = false
max_duration = "600s"
```

Use `peak_hint` only if you have the total requests per second from a
closed-loop run with the same workload, target and connections. Here Xylem
tries 90% of that rate (9000), then 102% (10200) if the first rate holds.
Without a hint it starts at `search_from`, which is required either way.
Xylem halves the rate if it starts too high or doubles it as needed to find
an upper bound. It then tries the arithmetic midpoint of the bounds.
Tentative probe results guide the search. A cap-blocked send on an invalid
load can steer the search but cannot establish the upper bound.

The first load gets the full five-second warm-up. Later search probes get
two seconds and other loads get three. Each search probe measures for up
to 15 seconds or 60 seconds on a full retry. Before the first full hold,
Xylem rechecks the upper rate at 15, 30 and 60 seconds as needed unless
a load at that rate has already finished `over` or `failed`.

Xylem measures the proposed limit for all 60 seconds unless it detects
overload. The rate holds only if the live upper bound for
[backlog growth](../thresholds.md#run-outcome) is below `max_backlog_growth`
and the finished outcome is `good`. If the proposed limit overloads or stays
undecided before the first full hold, Xylem tries another full confirmation
1.5% lower without an intervening short probe.

At 15 and 30 seconds, Xylem defers an early stop if the live histograms
suggest the confirmation window is too short under `max_request_window_ratio`.
The same load continues to the next check, up to 60 seconds.

The limit is the highest rate that held for 60 seconds, including during
an upper check or retry. Xylem searches above that rate without reconfirming
it. Search ends as soon as the nearest valid overload above that limit is
within 3%, even if recorded earlier.

For a confirmed bracket, `scan.limit_bracket.mixed_rates` lists rates
between the bounds, inclusive, with both a valid `good` hold of any length
and a valid overload. The array is sorted in ascending order and is `[]`
if none qualify.

### Read the curve

The full confirmation supplies the 100% point. Xylem starts the curve at
50%, then measures 10%, 30%, 70%, 80%, 90% and 95% in seed-dependent order.
Where neighbouring p99s differ by more than a factor of 1.5, Xylem adds
midpoints, steepest first, up to 14 distinct rates. An overloaded point
leaves a gap. Xylem reports the attempt but skips both adjacent intervals
without comparing the points across the gap.

If a curve load below the limit finishes `over` or `failed` and a midpoint
slot remains, Xylem spends one slot on the first such load. It repeats the
same rate and measured window once with a fresh seed. This `overload_repeat`
must fit within `max_duration`. Even a `good` repeat leaves the
bracket revoked. `scan.limit` keeps the original limit and `scan.rate_counts`
counts every attempt by rate and outcome. Because an overload triggered
the repeat, the pair cannot tell you how often that rate overloads.

For `curve` loads (including midpoints) and half-load `repeat` loads, Xylem
measures for at most 30 seconds. At 10, 20 and 30 seconds, it checks one
nominal 99% [p99 interval](../../reference/schema.md#p99-precision) over all
completed one-second blocks. With `accuracy = 0.05`, it signals a stop as
soon as both bounds lie within ±5% of the estimate. If the check still
fails at 30 seconds, the index keeps the interval and `accuracy_reached`
stays `false`. Xylem also reports p50, which does not affect stopping.

Set `check_carryover = true` to repeat half-load just after 10% and at the
end. The [scan index](../../reference/schema.md#scan) reports
`loads_affect_each_other` as `true` if any two valid half-load p99 intervals
are more than 5% apart and `false` only if all three show agreement within
5% across every pair. Wide intervals can overlap and still leave the result
`null`. It is also `null` when you skip the repeats.

The 600-second budget can leave a partial curve, even with a confirmed
limit. Check `scan.curve_complete` for completion, `scan.limit_confirmed`
for the bracket and each load's `accuracy_reached` for p99 precision.

## Complete Example

Here's a complete traffic group configuration for a session store workload:

```toml
[[traffic_groups]]
name = "session-store"
threads = [0, 1, 2, 3]
connections_per_thread = 25
max_pending_per_connection = 10

# Temporal locality - recent sessions are hot
[traffic_groups.protocol_config.keys]
strategy = "gaussian"
mean_pct = 0.6
std_dev_pct = 0.15
max = 10000
value_size = 512

# Read-heavy with significant writes
[traffic_groups.protocol_config.operations]
strategy = "weighted"

[[traffic_groups.protocol_config.operations.commands]]
name = "get"
weight = 0.7

[[traffic_groups.protocol_config.operations.commands]]
name = "set"
weight = 0.3

[traffic_groups.traffic_policy]
type = "fixed-rate"
rate = 100.0  # Requests per second of the whole group

[traffic_groups.sampling_policy]
type = "unlimited"
```

## Multiple Traffic Groups

You can define multiple traffic groups with different configurations:

```toml
# Latency measurement agent - low rate, 100% sampling
[[traffic_groups]]
name = "latency-agent"
threads = [0, 1]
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

# Throughput agent - high rate, sampled
[[traffic_groups]]
name = "throughput-agent"
threads = [2, 3, 4, 5, 6, 7]
connections_per_thread = 25
max_pending_per_connection = 32

[traffic_groups.protocol_config.keys]
strategy = "zipfian"
n = 1000000
theta = 0.99
value_size = 64

[traffic_groups.protocol_config.operations]
strategy = "fixed"
operation = "get"

[traffic_groups.traffic_policy]
type = "closed-loop"

[traffic_groups.sampling_policy]
type = "limited"
rate = 0.01
```

## See Also

- [Redis Protocol](../protocols/redis.md) - Redis-specific operations
- [Traffic Groups](../../reference/schema.md#traffic-groups) - Traffic group configuration
- [Configuration Schema](../../reference/schema.md) - Complete reference
