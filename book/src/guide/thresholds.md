# Thresholds and Validity

A run can gate CI or a regression benchmark. After the run, xylem checks
two things against the final results:

- **Validity**: did the run apply the load it was configured with? If not,
  the run is *invalid*: its statistics describe some other load.
- **Thresholds** check the default timeout limits and the expressions in `[thresholds]`.

The run's *verdict* appears in the results file, the console summary,
the HTML report, and the exit status.

```toml
[experiment]
name = "api-regression"
duration = "30s"

[[traffic_groups]]
name = "latency-agent"
protocol = "xylem-echo"
target = "127.0.0.1:9999"
threads = [0]
connections_per_thread = 4
traffic_policy = { type = "poisson", rate = 20000.0 }

[[traffic_groups]]
name = "load"
protocol = "xylem-echo"
target = "127.0.0.1:9999"
threads = [1, 2]
connections_per_thread = 16
max_pending_per_connection = 8
traffic_policy = { type = "fixed-rate", rate = 80000.0 }

[output]
format = "json"
file = "results.json"

[thresholds]
"latency"                      = ["p99 < 250us", "p99.9 < 1ms"]   # global
"latency{group=latency-agent}" = ["p50 < 80us"]                    # one traffic group
"send_lag"                     = ["p99 < 20us"]
"requests.timed_out"           = ["rate < 0.001"]                  # fraction of requests.sent
"requests.errors"              = ["rate < 0.01"]                   # error replies
"requests.failed"              = ["== 0"]
"throughput"                   = ["> 90000"]

[validity]
max_unsent_ratio = 0.001        # the defaults
max_late_send_ratio = 0.01
```

## Run outcome

Set `max_backlog_growth` in `[outcome]` (required, e.g. `0.01` for 1%), `[stats] include_records = true`, `validity.enabled = true` and a duration of 10 to 10,000 buckets.
The first match across all groups and threads gives the [outcome](./output-formats.md#run-outcome). The verdict and exit status stay independent.

1. **fault** — an answer that failed its group's optional verification (`wrong answers`), an error reply, lost connection, failed request, stall or load connection that expected replies but received no bytes in the window when its group offered at least ten requests per load connection on average.
2. **invalid** — any `requests.misses` gives `GETs found nothing`, with the total across groups as `observed` and zero as `limit`.
   Next, xylem checks whether a thread spent less than `min_idle_ratio` (0.05) of the window in empty polls where measured, or more than `max_cpu_wait_ratio` (0.01) waiting for a CPU. On ntcp’s TUN backend empty poll time says nothing about saturation. Set `min_idle_ratio = 0` to disable that check. If the profile sets a value above 0, a run without this measurement (kernel transports) is invalid too, `client idle time not measured`.
3. **invalid** — an open loop expecting replies has fewer than three sampled buckets (`backlog not measured`) or its smallest bucket median exceeds `max_request_window_ratio` (0.02) of the window (`window too short`). The 2% default flags long, steady requests before the throughput check can fail because replies in the drain don’t count.
4. **over** — the whole 95% interval of an open loop's backlog growth lies above `max_backlog_growth`, or a due open-loop send had to wait because its connection was at its cap of pending requests (`cap-blocked sends`). With group dispatch, no connection on the shared schedule could take the arrival and at least one was at its cap.
5. **fault** — requests remained after the drain or expired on UDP.
6. **failed** — an open-loop group fails for `write-blocked sends` if its share of late, write-blocked sends `(late_sends - unblocked_late_sends + one_way_blocked_late) / (sent + one_way_sent)` exceeds `validity.max_late_send_ratio`.
   Otherwise it fails for the same reason if `write_blocked_unsent / (sent + one_way_sent + unsent)` exceeds `validity.max_unsent_ratio`. Both checks require a positive denominator. Only the second is skipped when `unsent_capped` is true.
   [`write_blocked_unsent`](./output-formats.md#request-accounting) includes arrivals due while a write held up the schedule through window end. `cap-blocked sends` take precedence in step 4.
   `observed` and `limit` give the ratio that failed and its limit. The [validity check](#validity) still counts all `unsent` requests.
   A group expecting replies also fails if it completed less than `min_throughput_ratio` (0.97) of its offered requests in the window.
7. **invalid** — an open-loop group’s `(unblocked_late_sends - pdu_wait_upper_estimate) / sent` exceeds `max_unblocked_late_ratio` (0.005), or another validity check failed. The [PDU wait estimate](./output-formats.md#request-accounting) stays in total latency and in the separate validity check on all late sends.
8. **undecided** — the interval's upper end reaches `max_backlog_growth`. A longer run narrows the interval.
9. **good** — none of the above.

The window check in step 3 uses buckets with latency samples and skips the last bucket because it can include drain latencies.

At bucket boundaries, workers sample each group’s backlog. It is the running total of measured two-way requests accepted by the transport minus matching replies received in the window. Workers subtract replies, including errors, on receipt, before resolving any deferred TX timestamp. Warmup, one-way sends and the drain are excluded. A bucket with sends and no replies increases the backlog. Timeouts do not reduce it.

Backlog growth is the median change in backlog per second across all pairs of samples (Theil–Sen), divided by the group’s actual offered rate (sent plus unsent per measured second). The approximate slope interval widens with autocorrelation between neighbouring buckets.

## Exit status

| Status | Verdict | Meaning |
|---|---|---|
| 0 | `pass` | Every applicable validity check and threshold passed |
| 1 | | Error: the profile is invalid (including any threshold), the run failed (see [failed runs](#failed-runs)), or a result file could not be written |
| 2 | `thresholds_failed` | The run is valid and exceeded a default timeout limit or failed a configured threshold |
| 3 | `invalid_run` | A validity check failed. Takes precedence over 2: a threshold of an invalid run says nothing about the configured load |

Every result file is written before xylem exits with 2 or 3, so a CI job
can keep the results of a failed run as artifacts.

## Failed runs

A run fails with exit status 1 when a worker thread's error ends it once the
threads started: a response stream that fails to parse, a connection that
the client's own transport ended (see [lost connections](#lost-connections)),
any other error of a thread. It also fails when a worker thread cannot be
pinned to its CPU. Such a run writes no result files. A results file means
the run produced results, and a failed run has none.

Instead, xylem writes a failure report: JSON at the JSON results path with
`.failed` appended (`xylem_results.json.failed` for `output.file =
"xylem_results.json"`, whatever `output.format` is), which no `*.json` glob
matches. If it cannot write the report, it logs an error and still exits 1
with the run's error.

| Field | Content |
|---|---|
| `status` | `"failed"`. There is no `verdict` field |
| `error` | The run's error, as printed on stderr after `Error: ` |
| `seed` | The run's seed, configured or [drawn at its start](../reference/schema.md#experiment-section) |
| `source` | What failed the run: `"parse"` (a response stream), `"local"` (the client: its transport ended a connection, its sockets or memory failed, a thread could not be pinned), `"peer"` (a connection the peer ended during setup or preload), or `"undetermined"` |
| `thread_id` | The thread whose error is the run's, or `null` when no worker ran |
| `connection` | The connection that thread failed at, `{ group_id, connection_id, local_addr, peer_addr }`, or `null` |
| `parse_failure` | For a parse failure, the fields of its `ERROR` line: `stream_offset`, `unparsed`, `before_hex`, `after_hex`, `last_matched`, `oldest_outstanding`, `outstanding`, `queued`; else `null` |
| `ntcp_drops` | Each ntcp thread's discards over its whole run, `[{ thread_id, drops: { REASON: count } }]`, listing only reasons that counted and threads that discarded any |
| `lost_connections` | Each traffic group's lost connections until the run failed, `[{ group_id, group, count, errors }]`, as in the results |

## Thresholds

Each key of `[thresholds]` names a metric, optionally filtered to a traffic
group; its value is a list of expressions, each a separate threshold. Every
threshold is evaluated once, against the final results.

### Default timeout limits

By default, a single timed-out request or a single connection still closing at
its worker's linger deadline fails the run's thresholds. The limits apply
independently, including in profiles that omit `[thresholds]`. A default that
fails adds an entry with the observed count to `thresholds` in JSON and to the
console and HTML summaries. A default that passes adds no entry.

For an overload experiment, set a bound on each timeout you expect. This
profile accepts up to ten timed-out requests across all groups and up to two
connections that reach their close deadline across all workers.

```toml
[thresholds]
"requests.timed_out" = ["<= 10"]
close_linger_timeouts = ["<= 2"]
```

A request timeout threshold can also use `rate`, the fraction of sent requests
that timed out. A group-scoped threshold covers timeouts in that group only.
`close_linger_timeouts` takes a global count. Setting either limit leaves the
other at its default unless you configure both.

### Metrics

Most metrics use the path of a field in a `stats` object of the
[JSON results](./output-formats.md): `global` by default, or the `stats` of
the traffic group named by `{group=name}`. The group's name must be unique
among the traffic groups; quotes around it are optional
(`'latency{group="api"}'`). Any numeric field there is a metric, including
fields added in later versions:

- **Summaries** are objects of durations in microseconds: `latency`,
  `error_latency` (the latencies of [error replies](./output-formats.md#error-replies)),
  `send_lag`, and the parts of the
  [latency breakdown](./output-formats.md#latency-breakdown),
  `latency_breakdown.service_us`, `latency_breakdown.host_stack_us`,
  `latency_breakdown.network_server_us` and
  `latency_breakdown.user_round_trip_us`. An expression on a summary names an
  aggregation, which picks one of its `_us` fields.
- **Single values** are the other numbers: `total_requests`,
  `throughput_rps` (also written `throughput`), `throughput_mbps`,
  `requests.sent`, `requests.completed`, `requests.misses`, `requests.errors`,
  `requests.timed_out`, `requests.failed`, `requests.late_responses`,
  `requests.late_sends`, `requests.one_way_sent`, `requests.one_way_blocked_late`,
  `requests.unsent`, `requests.write_blocked_unsent`, `latency.sample_count`,
  `latency.percentile_sample_count`, `error_latency.sample_count`,
  `error_latency.percentile_sample_count`, `send_lag.sample_count`,
  `latency_breakdown.kernel_split_count`, the `sample_count` of each
  breakdown part, and any `_us` field written in full, such as
  `latency.p99_us`.

The global metric `close_linger_timeouts` sums the `close_linger_timeouts`
counts reported in `worker_threads`. The sum is zero when no worker reports
the field.

An unknown metric is an error that lists the available ones.

`requests.errors_by_kind` is not a metric. Its keys are the error kinds the
run meets (`WRONGTYPE`, `404`, ...), with at most 32 per run and the rest
under `other`, so a key cannot be checked when the profile loads, and a kind
the run never meets would have no value rather than zero. A threshold on it,
or on one of its kinds, is rejected at load; put the limit on
`requests.errors`, which counts every error reply, and read the kinds from
the results.

```toml
[thresholds]
"requests.errors"                     = ["rate < 0.01"]   # error replies / requests.sent
"error_latency"                       = ["p99 < 5ms"]
"latency_breakdown.network_server_us" = ["p99 < 100us"]   # needs kernel or NIC timestamps
"latency_breakdown.user_round_trip_us" = ["p99 < 150us"]  # user-space round trip of split requests
"latency_breakdown.kernel_split_count" = ["rate > 0.99"]  # the split covers the requests
```

### Expressions

An expression is `[aggregation] operator value`:

| Aggregation | Applies to | Compares |
|---|---|---|
| `p50`, `p95`, `p99`, `p99.9`, `p99.99`, `p99.999` | summaries | the percentile field: `p99.9` reads `p999_us` (`p999` works too) |
| `mean`, `min`, `max`, `std_dev`, `confidence_interval` | summaries | `mean_us`, `min_us`, ... |

A latency breakdown part holds `mean`, `p50`, `p99`, `p99.9` and `max` only.
| none | single values | the value |
| `rate` | counts | the count divided by `requests.sent` of the same stats |

Operators are `<`, `<=`, `>`, `>=`, `==` and `!=`. A duration takes a unit:
`ns`, `us` (or `µs`), `ms` or `s`, as in `250us` or `1.5ms`. Counts, rates
and other values are plain numbers: a rate is a fraction, `0.001`, not
`0.1%`. A summary offers only the percentiles its fields hold; `p90` is an
error, as are an unknown aggregation, a missing or extra unit, and a
malformed expression or key.

Every threshold is checked when the profile loads, before any connection
opens: one error lists every invalid threshold, reported together with the
profile's other errors, and xylem exits with 1. The keys of `[thresholds]`
are metric names, so the profile's [unknown-key check](./configuration.md)
accepts any key there and leaves it to this check; `[validity]` is a table
of fixed keys, and an unknown key in it is an error like anywhere else.

### Values the run lacks

A threshold fails when the run has no value for it, and its `observed` is
`null`:

- a `null` field, such as `send_lag` of a closed loop, `latency.min_us` when
  no latency was recorded (see [latency fields](./output-formats.md#latency-fields)),
  or `latency_breakdown.host_stack_us`, `network_server_us` and
  `user_round_trip_us` when no request had a kernel split (user-space
  timestamps, or a transport without kernel timestamps);
- a duration field of `latency` or `error_latency` when its `sample_count`
  is zero;
- `std_dev_us` or `confidence_interval_us` of either summary when its
  `sample_count` is less than two, even if legacy JSON contains a number;
- a percentile of either summary when `percentile_sample_count` is missing,
  `null` or zero, even if `sample_count` is positive;
- a `rate` when `requests.sent` is zero, even for a group that sent one-way
  messages.
- a traffic group absent from the results. A group with only `unsent`
  arrivals still appears, as does one with [lost](#lost-connections) or
  [stalled](#stalled-connections) connections.

These rules apply to summary aggregations and full field paths. JSON uses a
numeric zero placeholder for the mean when no latency was recorded, and for
percentiles when the estimator has no samples; those placeholders do not pass
thresholds. Older files can have a zero sample count even when observations
existed; without a trustworthy positive count, thresholds conservatively treat
the values as unavailable and leave the JSON unchanged. For example, an
`error_latency` ceiling fails when the run has no error replies. A genuine
measured zero can pass when the required counts are available, and the counts
themselves can be checked even when zero.

`--set` can set a threshold whose key has no dot, such as
`--set 'thresholds.latency=["p99 < 1ms"]'`. A dot in the key, as in
`requests.unsent`, makes `--set` build nested tables, which do not load; put
such thresholds in the profile.

## Validity

A rate-driven traffic policy (every policy except `closed-loop`) gives each
request an intended send time. Two checks compare each rate-driven traffic
group's [request accounting](./output-formats.md#request-accounting) with that
schedule, a third checks that a group with kernel, hardware or NIC
[timestamps](configuration/transport.md#timestamps) measured with them, and two
that every group kept its connections and used them:

| Check | Observed | Default limit |
|---|---|---|
| `unsent` | `unsent / (sent + one_way_sent + unsent)` — intended sends that never went out | `max_unsent_ratio = 0.001` |
| `late_sends` | `late_sends / sent` — sends more than 100 µs late among requests expecting a reply | `max_late_send_ratio = 0.01` |
| `kernel_split` | `kernel_split_count / service_us.sample_count` of the [latency breakdown](./output-formats.md#latency-breakdown): completed requests with a kernel split | must be above 0 (fixed) |
| `stalled_connections` | connections that stood still when the run ended | 0 (fixed) |
| `lost_connections` | connections the peer ended after setup | 0 (fixed) |

A closed-loop group is exempt from `unsent` and `late_sends`: it sends
whenever a response frees its pipeline, so it has no schedule to fall behind.
Its `requests.unsent` counts only requests that were never written in full (see
[request accounting](./output-formats.md#request-accounting)).

`kernel_split` applies to groups with `timestamps = "kernel"`,
`{ hardware = ... }` or `"nic"` and at least one service sample, including
closed loops. For `"nic"` the check appears only if a sample lacked a split.
A same-clock RX timestamp earlier than TX counts in
`kernel_split_missing.reversed` and leaves the sample unsplit. Equal
timestamps give a valid split. A split counted in `host_stack_clamped`
still counts toward `kernel_split_count`.

If every sample fell back to user-space cycles (`clock = "user_space"`),
the check fails. Its `reason` gives the group's `kernel_split_missing` counts
and the likely fix. A group with partial coverage (`clock = "mixed"`) passes
this check and logs a warning with the counts. Skipping the check or disabling
validity leaves a warning in either case and omits the check from the results.

```toml
[validity]
enabled = true                # false: only "lost_connections" runs
max_unsent_ratio = 0.001
max_late_send_ratio = 0.01
skip = ["late_sends"]         # leave out single checks: "unsent", "late_sends", "kernel_split",
                              # "stalled_connections"
```

### Stalled connections

A server can stop serving a connection without ending it. If that happens
during the warmup, the connection carries none of the measured load, and a
closed loop simply runs on the others: no request is late, unsent or timed
out. The `stalled_connections` check fails for such a connection, and for one
on which a closed loop's request was never written in full. It applies to
every traffic group, and appears in the results only when it fails.

A run normally ends with requests under way, so a connection only counts as
stalled if a request was under way when the drain ended, `requests.timed_out`
does not count it, and no byte had moved in either direction since the start of
the window (for a request from the warmup) or since its end (for one not
written in full), and for at least 1 s. That is the default
`experiment.drain_timeout`: a measured request that gets no response for that
long counts as timed out and fails the run by default too. With a shorter
drain timeout, a request not written in full only counts as unsent. A response
that takes longer than the window and the drain together stalls its connection
too, since the connection then measured nothing. For such a server, use a longer
window or drain timeout, or skip the check.

`connection_addrs` in the results marks the connections with
[`stalled`](./output-formats.md#latency-fields). For each connection with
requests left after the drain, xylem logs `Connection still has pending requests
after drain timeout` (WARN) with what is left and with `readable_bytes`, the
bytes that arrived and that xylem has not read. With 0 the server is silent;
with more, xylem missed their arrival, or they came at the last moment. On
`rdma`, bytes that came after xylem last looked for any are not counted.

### Lost connections

xylem never reconnects a connection that ended unless it closed the
connection itself. A connection that ends after its setup leaves the run
measuring fewer connections than configured, and what happens next depends
on who ended it, as its transport tells:

| Transport | The peer's end: the connection is lost, the run is invalid | The client's own, or undetermined: the run fails (exit status 1) |
|---|---|---|
| `tcp`, `unix` | EOF (the peer's FIN); a read, write or reconnect failing with `ECONNRESET`, `EPIPE`, `ECONNREFUSED` or `ETIMEDOUT`; a reconnect that does not connect within its connect timeout | Any other error |
| `ntcp` | Close reason `Reset` (the peer's RST), `Normal` (its FIN) or `TimedOut` (the stack retransmitted until R2, the user timeout, or the SYN limit or keepalive gave up on a silent peer) | Close reason `Aborted` (an abort of the client's stack, such as the fast path's of a connection whose sequence state contradicts itself, `FAST_PATH_RX_REWIND` or `FAST_PATH_FLIGHT_MISMATCH`), a stopped network, out of memory, a backend I/O error; `NetworkError` (a hard ICMP error or a failed neighbour) or no reason, as undetermined |
| `rdma` | The end of the peer's stream; a connection that broke, because the peer died, closed it without ending its stream, or stopped taking what was sent | Any other error |

A lost connection's pending measured requests count as `failed`, its unsent
ones as `unsent`, and xylem logs `Connection disconnected: <error>` (WARN).
The group's `lost_connections` in the results gives the count and the
distinct errors (the first 8, each with how many connections it ended), and
the `lost_connections` check fails, for closed loops as well. Connections
lost during the warmup count too, even if none is left for the window and
the group recorded no request. A peer ending a
connection while the drain waits for its responses counts the same. Nothing
turns the check off: `skip` cannot leave it out, and with `enabled = false`
it is the one check that still runs, so a lost connection still makes the
run invalid.

A connection the client's own transport ended means the measuring client
failed, not the server: the run fails at once, as for a parse failure, with
an `ERROR` line and an error naming the thread, traffic group, connection,
its addresses and the cause (`... failed after setup, the client's transport
ended it: ...`). On ntcp, a worker that counted any `FAST_PATH_RX_REWIND` or
`FAST_PATH_FLIGHT_MISMATCH` discard by the time it closed its connections
fails the run the same way, naming the counts, even if no read or write saw
the aborted connection.
`FAST_PATH_SYNC_PENDING` discards fail nothing: the peer retransmits what
they dropped.

Closes xylem makes itself lose nothing: the reconnect after
`max_requests_per_connection` requests, the end of the run, `idle_hold`
(which discards what arrives and closes a connection the peer ends), and a
`stream` receiver that took its byte quota and whose peer then ends the
connection.

### What an invalid run tells you

An invalid run did not apply the configured load. When intended sends never
went out, the run offered less than the configured rate, and the requests
that would have waited longest are missing from the latency statistics.
When sends went out late, their latencies (measured from the intended send
time) include that lag, so the generator shaped part of the tail.

It does not tell you why. Both checks fail when the generator is too slow
(too few threads, a busy or preempted CPU) and when the server is: a slow
server keeps each connection's `max_pending_per_connection` requests
pending, so the sender waits for a free slot. Look at `send_lag`, the
generator's CPU, and the server's latency; more connections or a deeper
pipeline help when the server has capacity left.

It does not say the recorded latencies are wrong: they are correct for the
requests that were sent. To measure a server beyond its capacity on
purpose, which leaves requests unsent by design, skip the checks or use a
closed loop. A valid run does not say the server behaved well either:
timeouts, failures and latency are what thresholds are for.

### Why these defaults

- `unsent` at most 0.1%, not zero: the end of the window can cut off an
  intended send that was due in its last moments, about one per connection
  in a healthy run (a 2 s run at 2,000 requests per second over four
  connections showed 0 to 2). 0.1% absorbs that in runs with at least 1,000
  intended sends per connection. If the missing requests were the slowest,
  0.1% of them shifts a percentile by at most 0.1 points: the reported p99.9
  is at worst the true p99.8. Raise the limit for shorter or slower runs.
- `late_sends` at most 1%: an on-time send lags by a few microseconds, and
  100 µs means the sender missed its schedule. 1% tolerates an occasional
  preemption of the sender, but not a schedule kept late throughout.

## Results

The JSON results record the verdict and every check. Configured thresholds
appear in key order, followed by any failed default timeout checks.

```json
{
  "verdict": "invalid_run",
  "thresholds": [
    {
      "metric": "latency",
      "group": null,
      "expression": "p99 < 1ms",
      "field": "latency.p99_us",
      "observed": 2325741.567,
      "ok": false
    }
  ],
  "validity": [
    {
      "check": "unsent",
      "group": "echo",
      "observed": 0.7882986861688563,
      "limit": 0.001,
      "ok": false,
      "reason": "472980 of 600001 intended sends never went out (78.83%, limit 0.10%): the pipelines were full or the generator fell behind, so the configured rate was not applied"
    },
    {
      "check": "late_sends",
      "group": "echo",
      "observed": 0.9999921272860394,
      "limit": 0.01,
      "ok": false,
      "reason": "127020 of 127021 sends lagged their intended time by more than 100 µs (100.00%, limit 1.00%): the pipelines were full or the generator fell behind its schedule"
    }
  ]
}
```

- `field` is the stats field compared; a rate shows its division, as in
  `requests.timed_out / requests.sent`.
- `observed` is in the unit of that field (microseconds for durations), a
  fraction for rates and validity checks, or `null` when the run lacks it.
- `limit` is the largest fraction that passes, but for `kernel_split`: 0,
  which the observed fraction must exceed (the console prints `limit > 0.00%`).
- `group` is `null` for the global stats.
- `reason` is present only for a failed validity check.

The console summary ends with the same checks:

```text
----------------------------------------------------------------------
VERDICT: PASS
----------------------------------------------------------------------
Validity:
  ok    unsent{group=echo}: 0.00% (limit 0.10%)
  ok    late_sends{group=echo}: 0.00% (limit 1.00%)
Thresholds:
  ok    latency: p99 < 1ms (observed 44.90 μs)
  ok    latency: p99.9 < 5ms (observed 87.36 μs)
  ok    latency{group=echo}: p50 < 200us (observed 23.46 μs)
  ok    requests.timed_out: rate < 0.001 (observed 0.000000)
  ok    send_lag: p99 < 50us (observed 14.26 μs)
  ok    throughput: > 1900 (observed 2000.01)
```

The HTML report shows the checks under **Checks Verdict**, below **Run Outcome**.
The verdict is independent of the run outcome. The checks can pass even when
the outcome is `over`. The report highlights `PASS` in green only when the
outcome is `good` or no outcome was recorded.
