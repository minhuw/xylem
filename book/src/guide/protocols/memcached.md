# Memcached Protocol

xylem speaks memcached's ASCII (`memcached-ascii`) and binary
(`memcached-binary`) protocols over `tcp`, `unix` and `udp`, with GET, SET,
ADD, REPLACE, DELETE, INCR, DECR, TOUCH and multi-key GET.

```toml
[[traffic_groups]]
name = "main"
protocol = "memcached-ascii"
target = "127.0.0.1:11211"
threads = [0]
connections_per_thread = 4
max_pending_per_connection = 8

[traffic_groups.protocol_config]
operation = "GET"   # every request; or a mix with `operations`, below

[traffic_groups.protocol_config.keys]
strategy = "round-robin"
max = 10000
value_size = 4096

[traffic_groups.protocol_config.insert_phase]
key_count = 10000   # SET every key as warmup before measuring

[traffic_groups.traffic_policy]
type = "closed-loop"
```

`key_size` in `protocol_config` sets the total key length in bytes, including the prefix.
With `key_size = 10`, key 7 is `key:000007` during both fill and measurement.
The largest key must fit, and group and command keys must use bounded distributions.

## Operations

| Name | ASCII request | Binary request | Parameters |
|------|---------------|----------------|------------|
| `get` | `get <key>` | GETK | |
| `set`, `add`, `replace` | `<name> <key> 0 0 <size>` and the value | SET, ADD, REPLACE | |
| `delete` | `delete <key>` | DELETE | |
| `incr`, `decr` | `<name> <key> <delta>` | INCREMENT, DECREMENT; a missing key is not created | `delta` (default 1) |
| `touch` | `touch <key> <exptime>` | TOUCH | `exptime` in seconds (default 0: never expires) |
| `mget` | `get <key> <key> ...` | a GETKQ per key, then NOOP | `count` keys (default 10) |

Every key of a request, each key of an `mget` included, is drawn from the key
distribution. `incr` and `decr` need a numeric value; the values xylem writes
are `x` bytes, so on keys xylem stored they get a `CLIENT_ERROR` (binary:
`DELTA_BADVAL`) error reply, and on missing keys a `NOT_FOUND` result.

`operation` sends one operation in every request, with default parameters.
`operations` takes the shape of [Redis's](redis.md): a fixed operation, or a
weighted random mix whose commands may take `params` and their own `keys`
distribution (with the group's prefix and value size). Set `operation` or
`operations`, not both.

```toml
[traffic_groups.protocol_config.operations]
strategy = "weighted"
commands = [
    { name = "get", weight = 0.80 },
    { name = "set", weight = 0.10 },
    { name = "mget", weight = 0.05, params = { count = 8 } },
    { name = "delete", weight = 0.03 },
    { name = "touch", weight = 0.02, params = { exptime = 300 } },
]
```

The `value_size` section sets the size of SET, ADD and REPLACE values, drawn
per request, in place of `keys.value_size`; see
[Value Size Configuration](../configuration/workload.md#value-size-configuration).
With `per_command`, `set`, `add` and `replace` take their own sizes.

## Insert Phase

`insert_phase` writes `key_count` consecutive keys once per traffic group in
Memcached, Redis and Masstree. The count defaults to the keyspace size and is
required for `sequential`. The first key is `keys.start` for `sequential` and
zero otherwise. Number distinct workers from zero in order of first appearance
in `threads`. Worker `w` starts at the first key plus `w` and advances by the
number of distinct workers. For `[9, 3, 9]`, the connections on CPU 9 share
keys at offsets 0, 2, 4 and so on. CPU 3 takes offsets 1, 3, 5 and so on.
Even workers with no keys wait for every [preload](../output-formats.md#run-phases)
reply before warm-up or measurement. An insert error fails the run.
`insert_phase.value_size` accepts a fixed size or, for Memcached, a distribution. It defaults to Memcached's `value_size` if set, otherwise `keys.value_size`.

## Value Verification

Set `verify = true` (and optional `verify_seed`, default `0`) to check every GET
reply against the GET it answers: the returned key must be the key that was
asked for, in order on that connection, and every byte of the value must match a
deterministic function of `(verify_seed, key, value_size)`. So a server that
sends a whole, well-formed answer on the wrong connection is noticed. SET and
`insert_phase` then write that pattern instead of `x` bytes. It is
[Masstree's pattern](masstree.md#pattern-formula) with `col_idx = 0`.

```toml
[traffic_groups.protocol_config]
keys = { strategy = "round-robin", max = 1000, value_size = 64 }
insert_phase = {}
verify = true
verify_seed = 42
operations = { strategy = "weighted", commands = [
  { name = "get", weight = 0.95 },
  { name = "set", weight = 0.05 },
] }
```

Verification needs `memcached-ascii` over `tcp` or another stream transport, a
fixed value size (also in `insert_phase`, if it sets one) and no operations but
`get` and `set`. Any other combination, `memcached-binary` and `udp` included, is
rejected when the profile loads.

A failed check has the consequences it has
[for Masstree](masstree.md#verification-errors-and-run-verdict), under the same
error names:

- `ValueMismatch`: the reply is for another key, holds no value, a byte differs
  from the pattern, or the value is longer than `value_size`. Also any reply but
  `STORED` to a SET or an insert; `first_mismatch` then names no key.
- `ShortValue`: the value is shorter than `value_size`.
- `UnexpectedMiss`: `END` without a value. Every key must have been stored, so
  it does not count in `requests.misses`.

`verified` counts replies to GETs only. Error lines keep their own names.

## Error Replies

An error reply completes its request and counts in `requests.errors`, with
its latency in `error_latency` rather than the latency distribution (see
[Output Formats](../output-formats.md#error-replies)):

- ASCII: an `ERROR`, `CLIENT_ERROR ...` or `SERVER_ERROR ...` line, by that
  keyword. An error line also ends a GET response after any values before it.
- Binary: a non-zero response status, by its name in memcached's
  `protocol_binary.h` (`E2BIG`, `DELTA_BADVAL`, `ENOMEM`, ...;
  `UNKNOWN_STATUS` for others). A multi-get with several reports the first.

A miss or a failed condition is a successful reply, not an error: a GET's
`END` without a value, `NOT_FOUND`, `NOT_STORED` and `EXISTS`, and the binary
statuses `KEY_ENOENT`, `NOT_STORED` and `KEY_EEXISTS`.
A multi-get counts once in `requests.misses` if it finds no keys and zero times if it finds even one.

Error replies are classified the same way over UDP. Set `on_error = "abort"`
on the traffic group to stop the run at the first error reply instead. A
reply xylem cannot parse still stops the run.

## Over UDP

Set `transport = "udp"` on the group; no other setting changes. memcached 1.5.6
and later disable UDP, so start it with `-U <port>`, for example
`memcached -p 11211 -U 11211`.

- Every datagram carries memcached's 8-byte UDP frame header. xylem numbers
  each connection's requests and sends the low 16 bits as the request id.
- Responses are matched by request id, so lost and reordered datagrams are
  tolerated. memcached splits large responses into 1400-byte datagrams; xylem
  reassembles them in any arrival order and drops duplicates.
- A request must fit one datagram, so values, every size a `value_size`
  distribution can draw included, are limited to 64,987 bytes.
- `mget` is TCP- and Unix-only: memcached answers a multi-get over UDP with a
  datagram per value, each marked as a whole response, so its end is unknown.
- [`verify`](#value-verification) needs a stream transport.
- Both ASCII and binary work over UDP; binary was verified against
  memcached 1.6.45.
- Lost datagrams time out after the group's `request_timeout` (default 1 s)
  and count in `requests.timed_out`.

See [Transport Configuration: UDP](../configuration/transport.md#udp-ipport).

## See Also

- [Protocol Configuration](../configuration/protocol.md)
