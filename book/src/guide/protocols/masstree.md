# Benchmarking Masstree with Xylem

When you're benchmarking Masstree, you're speaking MessagePack over TCP—a binary serialization format that's more compact than JSON but still type-safe. Masstree is a research database system designed for high-performance key-value storage with snapshot isolation and multi-version concurrency control. This guide covers the protocol mechanics, supported operations, and how to build workloads that test MVCC behavior and transactional semantics.

## Understanding the Protocol

Masstree's protocol is built on MessagePack, a binary format that's more compact than text-based protocols like RESP. Everything is strongly typed—strings are strings, integers are integers, maps are maps. There's no ambiguity about whether "42" is text or a number.

The communication pattern is straightforward: send a request array, get back a response array. Each request carries a sequence number that matches the response, enabling pipelining and response matching even when they arrive out of order (though Masstree typically preserves order per connection).

Masstree uses numeric command codes instead of text strings. GET is 2, REPLACE is 8, HANDSHAKE is 14. Responses use the command code plus one: GET response is 3, REPLACE response is 9. This makes parsing efficient without string comparisons.

### Connection Handshake

Every connection must handshake before sending operations. This negotiates connection parameters: which CPU core the connection should use (for thread pinning), maximum key length, and protocol version.

The handshake request looks like:
```rust
[0, 14, {"core": -1, "maxkeylen": 255}]
```

That's an array with three elements:
1. Sequence number 0 (handshakes always use seq 0)
2. Command code 14 (CMD_HANDSHAKE)
3. A map with parameters: core=-1 (auto-assign), maxkeylen=255

The server responds with:
```rust
[0, 15, true, 0, "Bag"]
```

That's:
1. Sequence number 0
2. Response code 15 (CMD_HANDSHAKE + 1)
3. Success boolean
4. Index of the server thread that serves the connection
5. The server's row type (`Bag` by default)

A failed handshake (a `maxkeylen` above the server's) is answered with
`[0, 15, false, "bad maxkeylen"]` and the connection is closed; xylem stops
the run with the server's reason.

Xylem handles this automatically for each connection. You never see the handshake—it just works.

### Message Format

Every Masstree message is a MessagePack array. The structure depends on the command:

**GET request**: `[seq, 2, key_string]`
- Three elements: sequence number, command 2, the key

**GET response**: `[seq, 3, column...]`
- A hit carries every column of the row (one for a value stored by SET); a
  miss echoes the request, `[seq, 3, key_string]`
- With verification off, a single column that looks like a key (the prefix followed by decimal digits that fill `key_size`, or 1 to 20 digits when omitted) counts in `requests.misses`, even if it is a stored value.

**SET (REPLACE) request**: `[seq, 8, key_string, value_string]`
- Four elements: sequence, command 8, key, value

**SET (REPLACE) response**: `[seq, 9, result_code]`
- Three elements: sequence, response 9, result (Inserted=1, Updated=2)

**PUT request**: `[seq, 6, key_string, col_idx, value, col_idx, value, ...]`
- Variable length: sequence, command 6, key, then pairs of column indices and values

**REMOVE request**: `[seq, 10, key_string]`
- Three elements: sequence, command 10, key

**SCAN request**: `[seq, 4, firstkey_string, count, field_idx, field_idx, ...]`
- Variable length: sequence, command 4, starting key, count, optional field indices

**SCAN response**: `[seq, 5, key1, value1, key2, value2, ...]`
- Variable length: sequence, response 5, then alternating keys and values;
  a value is a string for a one-column row and an array of columns otherwise

**PUT, REMOVE and CHECKPOINT responses**: `[seq, 7, result_code]`,
`[seq, 11, removed_bool]` and `[seq, 13]`

A request the server does not run is answered `[seq, -1]`. Stackbench's `mtd`
answers CHECKPOINT so on backends without blocking calls and keeps the
connection; xylem counts it as an `Unsupported` error reply.

MessagePack handles the binary encoding. Strings are length-prefixed (so they're binary-safe like RESP bulk strings), integers use the most compact representation (1-5 bytes depending on size), and arrays/maps have efficient headers. This makes the wire format more compact than RESP for numeric-heavy workloads.

### Sequence Numbers and Pipelining

Each request has a 16-bit sequence number. The client picks the sequence, the server echoes it back. This enables pipelining—send multiple requests without waiting, then match responses by sequence number.

Xylem manages sequences per-connection automatically: the handshake uses 0, and the requests after it count from 0 again, wrapping at 2^16. The server answers a connection's requests in order.

## The Operations

Each operation serves specific benchmarking purposes.

**GET** retrieves a value by key. It's your basic read operation. Benchmark GET to measure read latency, snapshot isolation behavior, and how Masstree handles concurrent readers. If the key doesn't exist, the server echoes the key instead of the row's columns.

**SET (REPLACE)** stores or updates a value. Masstree calls it REPLACE because it replaces any existing value atomically. This isn't an upsert in the SQL sense—it's a blind write that doesn't check the old value. Benchmark SET to test write throughput, MVCC overhead, and how concurrent writes interact with readers.

**PUT** updates specific columns within a value. Instead of reading the entire record, modifying a field, and writing it back (read-modify-write), you send only the column updates. For example, updating a user's last login timestamp without touching their profile data. The format is `[seq, 6, key, col0, val0, col1, val1, ...]`. Use this to benchmark partial updates and column-based storage performance.

**REMOVE** deletes a key. Unlike some systems, Masstree removal is immediate (within the current snapshot)—it doesn't wait for garbage collection. Benchmark this to test deletion throughput and how removed keys affect memory and performance.

**SCAN** performs range queries. Each scan starts at a key drawn from the key distribution (inclusive), and returns up to `count` rows with the listed fields. The response alternates keys and values: `[seq, 5, "user:1000", value, "user:1001", value, ...]`. This tests ordered access patterns like leaderboards, time-series queries, and scenarios where sorted iteration matters.

**CHECKPOINT** triggers a database snapshot. Masstree persists state by checkpointing to disk periodically. Calling CHECKPOINT explicitly forces this, which is useful for testing recovery time, checkpoint overhead, and consistency guarantees. The response is immediate, but the actual checkpoint happens asynchronously. A server started without logging (`mtd -n`) has nothing to checkpoint.

### Result Codes

Only PUT and REPLACE carry an integer result code.

- **NotFound (-2)** is accepted as a successful write result.
- **Retry (-1)**: Transient error, try again
- **OutOfDate (0)**: Version conflict (rare in basic workloads)
- **Inserted (1)**: SET created a new key
- **Updated (2)**: SET replaced an existing value
- **Found (3)** and **ScanDone (4)** are also accepted as successful results.

Xylem counts a PUT or REPLACE response with result code Retry or OutOfDate, or a code outside the list above, as an error reply named by the code (`Retry`, `OutOfDate`, `UnknownResult`): it completes its request, counts in `requests.errors`, and its latency goes to `error_latency` (see [Output Formats](../output-formats.md#error-replies)). A missing key is not an error: the server answers a GET miss with the key itself in place of a value, NotFound is a successful result, and so is a REMOVE that removed nothing. Set `on_error = "abort"` on the traffic group to stop the run at the first error reply instead. A failed handshake always stops the run.

## Building Realistic Workloads

Real database workloads exhibit patterns: read-heavy vs write-heavy ratios, hot keys vs uniform access, point queries vs range scans. Xylem provides configuration options to model these patterns.

### Operation Mixes

Start with pure operations. A GET-only workload tests read performance under snapshot isolation:

```toml
[traffic_groups.protocol_config]
operation = "get"
```

But production databases handle mixed workloads. `operations` takes the shape of [Redis's](redis.md): a fixed operation, or a weighted random mix. A typical application with 60% reads, 30% updates, 10% deletes:

```toml
[traffic_groups.protocol_config.operations]
strategy = "weighted"
commands = [
    { name = "get", weight = 0.6 },
    { name = "set", weight = 0.3 },
    { name = "remove", weight = 0.1 },
]
```

Set `operation` or `operations`, not both. In a mix, `scan` takes the parameters `count` and `fields` (column indices) and `put` takes `columns`; without them a command uses the top-level `scan` and `put_columns`. A command may also draw its keys from its own `keys` distribution, with the group's prefix and value size.

Add column-based updates to model partial record modifications. `put_columns` sets how many columns each PUT writes, starting at column 0; each column is a value of the value size:

```toml
[traffic_groups.protocol_config]
operation = "put"
put_columns = 2  # Update columns 0 and 1 (e.g., timestamp and counter)
```

Include range queries for analytics workloads. Each SCAN starts at a key drawn from the key distribution and returns up to `count` records with the listed column indices, or every column if `fields` is empty:

```toml
[traffic_groups.protocol_config]
operation = "scan"
scan = { count = 100, fields = ["0", "1"] }
```

Trigger periodic checkpoints to test persistence overhead from a group of their own at a low rate:

```toml
[[traffic_groups]]
name = "checkpoints"
protocol = "masstree"
target = "127.0.0.1:2117"
threads = [0]
connections_per_thread = 1
traffic_policy = { type = "fixed-rate", rate = 1.0 }  # One checkpoint per second
protocol_config = { operation = "checkpoint" }
```

Now you're testing a realistic mix: mostly reads, some writes, occasional range scans, and periodic checkpoints.

### Key Distributions

`key_size` in `protocol_config` sets the total key length in bytes, including the prefix. With `key_size = 10`, key 7 is `key:000007` during fill and measurement.
The largest key must fit. Group and command keys must use bounded distributions.

Uniform random keys rarely reflect production workloads. Real systems exhibit skew—some records are hot, others are cold.

**Zipfian** distribution models skewed access. With exponent 0.99, a small fraction of keys receive most of the traffic:

```toml
[traffic_groups.protocol_config.keys]
strategy = "zipfian"
n = 1000000
theta = 0.99
value_size = 256
```

This models user databases where active users dominate, e-commerce where bestsellers get most queries, or social networks where popular content drives traffic.

**Gaussian** (normal) distribution clusters keys around a center, modeling temporal locality where recent records are hot:

```toml
[traffic_groups.protocol_config.keys]
strategy = "gaussian"
mean_pct = 0.5  # Center of key space
std_dev_pct = 0.1
max = 10000
value_size = 256
```

Use this for time-series data where recent timestamps matter, or any sliding-window workload.

**Sequential** access walks through keys in order. Perfect for testing SCAN performance or bulk imports:

```toml
[traffic_groups.protocol_config.keys]
strategy = "sequential"
start = 0
value_size = 256
```

This is also how you test worst-case behavior in trees—sequential inserts can stress rebalancing.

### Value Sizes

The `value_size` in keys configuration sets a fixed size. For variable sizes, use the `value_size` section:

```toml
[traffic_groups.protocol_config.value_size]
strategy = "fixed"
size = 256  # All values are 256 bytes
```

But real databases have variation. Some records are small (user preferences), others are large (document content):

```toml
[traffic_groups.protocol_config.value_size]
strategy = "normal"
mean = 1024.0
std_dev = 256.0
min = 128
max = 8192
```

Or use uniform distribution for evenly spread sizes:

```toml
[traffic_groups.protocol_config.value_size]
strategy = "uniform"
min = 512
max = 4096
```

Or a weighted list of sizes, such as a measured histogram:

```toml
[traffic_groups.protocol_config.value_size]
strategy = "weighted"
sizes = [{ size = 64, weight = 0.9 }, { size = 4096, weight = 0.1 }]
```

Each SET value and each PUT column draws its own size; `per_command` gives `set` and `put` different sizes. This models caching patterns where reads are metadata lookups and writes are full document stores.

## MVCC and Snapshot Isolation

Masstree's key differentiator is MVCC. Every read sees a consistent snapshot—a point-in-time view of the database. Even if concurrent transactions are modifying data, reads see the version that existed when the transaction started.

GET operations never block on writes, and writes never block reads. This provides true concurrency without read locks. The tradeoff is version maintenance: Masstree maintains multiple versions of each value, and garbage collection cleans up old versions periodically.

### Benchmarking MVCC Workloads

To test snapshot isolation, run concurrent readers and writers on the same keys, as two traffic groups with the same key distribution:

```toml
[[traffic_groups]]
name = "mvcc-readers"
protocol = "masstree"
target = "127.0.0.1:2117"
threads = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
connections_per_thread = 10
max_pending_per_connection = 1
traffic_policy = { type = "closed-loop" }

[traffic_groups.protocol_config]
operation = "get"
keys = { strategy = "zipfian", n = 1000, theta = 1.2, value_size = 256 }  # Very hot keys

[[traffic_groups]]
name = "mvcc-writers"
protocol = "masstree"
target = "127.0.0.1:2117"
threads = [11, 12, 13, 14, 15]
connections_per_thread = 10
max_pending_per_connection = 1
traffic_policy = { type = "closed-loop" }

[traffic_groups.protocol_config]
operation = "set"
keys = { strategy = "zipfian", n = 1000, theta = 1.2, value_size = 256 }
```

This creates contention on hot keys. Measure:
- **GET latency distribution**: Does P99 stay low even under write pressure?
- **SET throughput**: How many concurrent updates can Masstree handle?
- **Version chain length**: Are old versions accumulating?

You should see GET latencies remain stable even as SET rate increases, because readers don't block. If P99 GET latency spikes, you might be hitting garbage collection pauses or version chain traversal overhead.

### Read-Your-Writes Testing

Read-your-writes consistency means a GET always sees the value of an earlier SET to the same key, even while other clients modify that key. xylem frames GET responses but does not compare the returned value with the one it wrote, so it cannot check this property itself. Use it to load the server with a mixed GET/SET workload on hot keys, as above, and check consistency with a separate client.

## Common Workload Patterns

Here are typical workload patterns and how to model them.

**User Session Store**: 70% GET (check sessions), 20% SET (create/update), 10% REMOVE (logout/expire). Gaussian distribution (active users cluster), small uniform values (256-512B for session tokens). Use PUT to update just the "last_seen" timestamp without rewriting the entire session. Measure P99 latency and verify MVCC keeps reads fast during write spikes.

**E-Commerce Inventory**: 80% GET (check stock), 15% PUT (update counts), 5% SCAN (query ranges). Zipfian (popular products dominate), fixed value sizes (structured inventory records). Use PUT with column 0 for stock count. Test throughput under concurrent updates to the same SKU—MVCC should prevent read stalls.

**Time-Series Metrics**: 30% GET (recent values), 60% SET (new datapoints), 10% SCAN (range queries). Sequential or Gaussian keys (recent timestamps are hot), fixed sizes (metric tuples). High write rate with periodic SCAN to fetch time windows. Measure checkpoint overhead and verify SCAN performance with large result sets.

**Analytics Query Engine**: 20% GET (metadata), 10% SET (cache results), 70% SCAN (aggregations). Uniform distribution (analytics queries hit many keys), variable value sizes (small metadata, large aggregated results). Focus on SCAN throughput and latency, especially with large counts (1000+ records per SCAN).

**Transactional Workload (YCSB-style)**: Mix of GET, SET, REMOVE with Zipfian distribution, hot keys creating contention. This tests MVCC's core value proposition: can you sustain high throughput with strong isolation guarantees? Measure throughput vs latency tradeoff and compare with Redis's single-threaded model.

## Comparing Masstree to Redis

Choosing between Masstree and Redis for benchmarking depends on your consistency requirements.

**Use Masstree when**:
- You need snapshot isolation and MVCC semantics
- Your workload has concurrent readers and writers on the same keys
- You want to test column-based updates (partial record modifications)
- Range queries (SCAN) are a significant part of your workload
- You're benchmarking transaction processing systems

**Use Redis when**:
- You need raw speed above all else (single-threaded execution)
- Your workload is primarily read-heavy with occasional writes
- You want to test caching layers where eventual consistency is fine
- You need pub/sub, Lua scripting, or Redis modules
- You're benchmarking web session stores, rate limiters, or CDN caches

**Key differences**:

| Feature | Masstree | Redis |
|---------|----------|-------|
| **Concurrency** | Multi-threaded MVCC | Single-threaded (per core) |
| **Isolation** | Snapshot isolation | No isolation guarantees |
| **Protocol** | MessagePack (binary) | RESP (text-based) |
| **Updates** | Column-based PUT | Full-value SET only |
| **Range queries** | Native SCAN | Requires sorted sets |
| **Use case** | Transactional systems | Caching, pub/sub |

Masstree trades peak throughput for stronger consistency guarantees. Applications requiring "read committed" or "snapshot isolation" semantics should benchmark against Masstree rather than Redis.

## Advanced Patterns

### Range Query Tuning

SCAN performance depends on how much data you're fetching. With `operation = "scan"`, the `scan` table sets it:

```toml
[traffic_groups.protocol_config]
operation = "scan"
scan = { count = 10, fields = ["0", "1"] }  # 10 records, columns 0 and 1
# scan = { count = 1000 } returns 1000 records with every column
```

Measure:
- **Latency vs count**: Does P99 grow linearly or worse?
- **Throughput impact**: Do large SCANs starve other operations?
- **Network overhead**: Are you transfer-bound with large counts?

Tuning SCAN is about balancing batch size (larger = more efficient) vs latency (larger = longer per-operation time).

### Checkpoint Overhead

Checkpoints serialize the database to disk, consuming time and I/O resources. The rate of the checkpoint group sets how often they run:

```toml
[[traffic_groups]]
protocol_config = { operation = "checkpoint" }
traffic_policy = { type = "fixed-rate", rate = 0.1 }  # one every 10 seconds; 10.0 is ten a second
```

Measure:
- **Latency during checkpoint**: Do other operations slow down?
- **Throughput degradation**: What's the sustained write rate with frequent checkpoints?
- **Recovery time**: How long to load a checkpoint on restart?

This helps you understand the durability vs performance tradeoff.

### Column-Based Update Efficiency

PUT operations are more efficient than read-modify-write cycles:

```toml
# Inefficient: GET + SET (read full record, modify, write back)
# This requires two network round-trips and full value transfer

# Efficient: PUT (update specific columns)
[traffic_groups.protocol_config]
operation = "put"
put_columns = 1  # Only update column 0
```

Benchmark the difference:
- **Latency**: PUT should be ~2x faster (one round-trip vs two)
- **Bandwidth**: PUT uses less network (only changed columns vs full record)
- **Contention**: PUT reduces lock time (Masstree only locks affected columns)

For structured data with frequent partial updates, PUT is the right model.

### Deterministic Value Verification

The group splits [insert_phase](memcached.md#insert-phase) across its threads, starting at `keys.start` for `sequential` and zero otherwise.

Set `verify = true` (and optional `verify_seed`, default `0`) to check every `GET` response byte-for-byte against a deterministic function of `(verify_seed, key_bytes, value_size, col_idx)`. When enabled, `SET` (`REPLACE`), `PUT`, and `insert_phase` write that exact byte pattern, and verification requires a fixed value size (if `insert_phase` is configured, its resolved `value_size` must match):

```toml
[traffic_groups.protocol_config]
keys = { strategy = "round-robin", max = 1000, value_size = 512 }
insert_phase = {}
verify = true
verify_seed = 42
operations = { strategy = "weighted", commands = [
  { name = "get", weight = 0.8 },
  { name = "set", weight = 0.2 },
] }
```

#### Pattern Formula

An external or synthetic responder can reproduce the exact byte sequence for `(seed: u64, key: &[u8], value_size: usize, col_idx: u32)` as follows:

1. Hash `key` with 64-bit FNV-1a (offset basis `0xcbf29ce484222325`, prime `0x00000100000001b3`):
   `h = fnv1a_64(key)`
2. Define `splitmix64(x)`:
   - `x = x.wrapping_add(0x9e3779b97f4a7c15)`
   - `x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9)`
   - `x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb)`
   - return `x ^ (x >> 31)`
3. Compute the per-key base word:
   `base = splitmix64(seed ^ h ^ (value_size as u64).wrapping_mul(0x9e3779b97f4a7c15) ^ (col_idx as u64).wrapping_mul(0xbf58476d1ce4e5b9))`
4. For each 8-byte chunk `w = 0, 1, 2, ...`, emit `splitmix64(base.wrapping_add(w.wrapping_mul(0x9e3779b97f4a7c15))).to_le_bytes()`, truncated to `value_size` bytes. `SET` (`REPLACE`), `insert_phase`, and `GET` column 0 use `col_idx = 0`; multi-column `PUT` uses each column's index `0..columns`.

#### Verification Errors and Run Verdict

Any mismatch is counted as a named error in `requests.errors` / `requests.errors_by_kind`, recorded in `traffic_groups[].verification` (including `verified`, `failures`, and `first_mismatch` with `kind`, `key`, `offset`, `expected`, `actual`, `expected_len`, `actual_len`, `detail`), and fails the `verification` validity check (`verdict = "invalid_run"`, exit code `3`):

- `ValueMismatch` — a byte differs from the expected pattern, the column is longer than `value_size`, or the first GET column is not a MessagePack string/binary value. Also a `GET` response to another command (`first_mismatch` then names no key), or another command's response to a `GET`.
- `ShortValue` — the returned value is shorter than `value_size`.
- `UnexpectedMiss` — the server echoed `[seq, 3, key]` (Masstree `mtd` miss response).

## Wrapping Up

Masstree benchmarking focuses on MVCC behavior and transactional semantics. Xylem provides the configuration primitives: operation mixes, key distributions, value sizes, column-based updates, range queries. The goal is modeling your actual database workload.

Start with baseline measurements. Benchmark pure GET and SET with uniform keys to understand Masstree's baseline performance. Then add realistic complexity: hot keys with Zipfian distribution, mixed operations with production ratios, column updates with PUT, range queries with SCAN. Pipeline aggressively since Masstree handles concurrency well, and watch for MVCC overhead—version chains, garbage collection, checkpoint pauses.

Your benchmarks should provide concrete insights. Not just "Masstree can do 50K QPS," but "our transactional system can handle 10K concurrent users with snapshot isolation, P99 latency under 5ms, and checkpoint every 10 seconds without stalling operations." This data determines whether MVCC overhead is justified for your use case.

## See Also

- [Workload Configuration](../configuration/workload.md) - Detailed configuration guide
- [Configuration Schema](../../reference/schema.md) - Complete reference
- [Masstree Paper](https://pdos.csail.mit.edu/papers/masstree:eurosys12.pdf) - Original research paper
- [MessagePack Format](https://msgpack.org/index.html) - Wire format specification
