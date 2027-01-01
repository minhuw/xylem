# Output Formats

Set `format` and `file` in the profile's `[output]` section:

```toml
[output]
format = "both"
file = "results"
```

- `json` (default): Experiment metadata, the verdict with its thresholds and
  validity checks (see [Thresholds and Validity](./thresholds.md)), global
  statistics, and per-group statistics.
- `html`: A report with latency and throughput charts.
- `both`: JSON and HTML files.
- `human`: Console statistics only.

The CLI sets the file extension to `.json` or `.html` as appropriate. `file` is
required even for `human`. All formats also print a human-readable summary.

## Run outcome

With [`[outcome]`](./thresholds.md#run-outcome), the console, JSON and HTML
include one result for the run. The HTML report shows it under **Run Outcome**.
Without `[outcome]`, that section reads `No outcome recorded.`

In JSON, the result can look like `"outcome": {"name":"over","reason":"backlog growth, lower end","observed":0.012,"limit":0.01,"backlog_growth":[{"group":0,"growth":0.015,"low":0.012,"high":0.018}]}`.
Figures are counts or ratios, with `null` for unavailable or inapplicable
values. `backlog_growth` gives the [growth in unanswered requests](./thresholds.md#run-outcome)
and its 95% interval as fractions of the group’s actual offered rate. It includes
all open-loop groups where growth was measured, whatever the outcome. The HTML
report shows these fractions as percentages.

## Run phases

Every thread first opens its connections. Once all threads have, the run
starts at one time they share, shortly after the last one is ready; every
rate-driven schedule counts from it (see
[traffic policy](../reference/schema.md#traffic-policy)). Then a run has three
phases:

1. **Warmup**: connection setup (such as Redis AUTH or the Masstree
   handshake) and requests a protocol marks as warmup, such as an insert
   phase. They are excluded from every statistic and count. A connection the
   server closes during setup, or whose setup has not finished
   `experiment.setup_timeout` (default 10 s) after its connect started or
   when the run ends, fails the run at once (exit status 1, no result files,
   only a [failure report](./thresholds.md#failed-runs))
   with an error naming its traffic group, connection and protocol, such as
   `Traffic group 0, connection 0 (clickhouse): connection closed during
   setup: Connection closed by peer` or `Traffic group 0, connection 0
   (redis): connection setup did not finish within the setup timeout (10s)`.

   **Preload** (an `insert_phase`, NVMe/TCP `verify`) is warmup that must
   be done before anything is measured. If any traffic group has some, every
   thread first sends its setup and preload requests off every schedule, with
   at most one open per connection whatever `max_pending_per_connection` is,
   and holds every other request. Once a thread has no setup or preload left
   and every reply has arrived, it waits for the others; the measurement
   phase starts shortly after the last thread finished, at one time all
   threads share, so no measured request reaches the server before the data
   the preload wrote. The connections of a thread
   share its insert phase: one connection's measured requests wait for the
   replies to the others' inserts. An error reply to a preload request
   (whatever `on_error` says), a connection the server closes, or a request
   that times out during preload fails the run like a setup failure, such as
   `Traffic group 0, connection 1 (redis): connection closed during preload:
   Connection closed by peer` or `Traffic group 0, connection 1
   (memcached-ascii): error reply SERVER_ERROR during preload: ...`. Preload
   takes as long as its data takes to write, so it has no time limit of its
   own; but a thread that receives nothing for `experiment.setup_timeout`
   while it preloads fails the run (`preload received nothing within the
   setup timeout (10s)`).
2. **Measurement**: from the first measured request to `experiment.duration`
   after the start, or after the end of preload if there is one. Every
   rate-driven schedule and the stats' time buckets count from that start
   too. Only responses that arrive in this window count toward throughput.
3. **Drain**: no new request is sent, and the run waits up to
   `experiment.drain_timeout` (default 1 s) until no request is pending.
   Requests completed during the drain contribute their latency to the
   percentiles and statistics, but not to throughput. Requests still pending
   when the drain ends count as `timed_out` and have no latency; a closed
   loop's request that is still not written in full then counts as `unsent`.

An error that fails a thread, in any phase, stops every other thread within
a pass of its loop (at most 100 ms in a poll) and fails the run with that
error: exit status 1, no result files, only a
[failure report](./thresholds.md#failed-runs). A connection that the client's
own transport ends after setup is such an error, while one its peer ends is
lost and makes the run invalid (see
[lost connections](./thresholds.md#lost-connections)). A response stream that fails to parse
(a parser error, or a response for no request sent) first logs one `ERROR`
line, `Response stream failed at stream offset N: ...`, with the thread
(`thread_id`) and, on ntcp, its NIC queue (`endpoint`), the connection's
`local` and `peer` addresses, `stream_offset` (the bytes of the connection's
response stream parsed before the failing response), `unparsed`,
`last_matched`, `oldest_outstanding` and `outstanding`, the request IDs of
the last response matched and of the requests sent longest ago and still
awaiting a response, `pool_last_matched`, the last request ID each connection
of the thread matched on its current socket
(`[connection_id@local_port=ID; ...]`, `none` for one that matched nothing),
and last the bytes around the cursor in hex (`window`, `|` marking the
cursor: before it, up to 512 bytes of the read it is in, with any partial
response carried into that read, so none when the read starts at the cursor;
after it, every unparsed byte, of a read of up to 64 KiB and any partial
response carried into it, so the line can be long; their counts in
`before_bytes` and `after_bytes`, which equals `unparsed`). A failing thread
closes none of its connections, so on ntcp it logs the counters a thread logs
when it closes them (`ntcp (<ip>): rx=...` and the warnings that follow), and
a `ntcp_counters` line with the fast path's exits and RX and TX fallbacks.

## Throughput and the measured window

The HTML report labels `experiment.measured_duration_secs` **Measured duration**
and `experiment.duration_secs` **Reported duration**. The reported duration is
the configured duration in seconds. If a byte-limited `stream` run omits
`experiment.duration`, Xylem uses the measured duration for `duration_secs`.
The report shows `n/a` for either duration if it is zero, negative or non-finite.

Throughput (`throughput_rps`, `throughput_mbps`) uses the measured duration,
from the first measured request, after connection setup and any protocol warmup
(such as the Masstree insert phase), to the end of the measurement phase.
`total_requests` counts the requests completed inside that window, error replies
included. Xylem divides this count by the measured duration for `throughput_rps`.
Requests completed during the drain are excluded from the count and from the bytes
behind `throughput_mbps`. Their latencies are recorded in the window's last time
bucket. With `stats.include_records = true`, every record's rate divides by
the part of its time bucket inside the measured window, so the first and last
buckets are not understated. All threads' time buckets count from the
shared start.

The JSON `experiment` object may also contain
`actual_load_loop_start_unix_us` and `actual_load_loop_end_unix_us`: wall-clock
microseconds since the Unix epoch on the machine running xylem. They give the
earliest worker load-loop start and latest end, including gaps between worker
loops. Each worker's sampling starts after the shared start wait, or after
preload when there is one, and ends before the drain; connection setup
inside the loop may be included when nothing preloads.
These readings do not imply synchronization between guest and host clocks.
Both fields are omitted if no interval was recorded or any worker's samples
are missing, reversed, or above `2^53 - 1`.

`experiment.warmup_secs` is the profile's `experiment.warmup` in seconds, `0.0`
without one.

`experiment.busy_poll_us` is the profile's busy-poll budget in microseconds,
or `null` when the worker threads did not busy-poll (see
[busy polling](../reference/schema.md#busy-polling)).

`experiment.ntcp_rto_min_ms` is the profile's
[`ntcp.rto_min_ms`](transports/ntcp.md#minimum-resend-timer), the minimum
resend timer of the run's ntcp connections in milliseconds. It is absent when
the profile does not set the key, which leaves ntcp's 200 ms, or when no
traffic group runs on ntcp.

## Request accounting

Each `requests` object in JSON (global and per group) counts measurement
requests; warmup requests are excluded:

- `sent`: requests sent that expect a reply.
- `completed`: requests whose response arrived, in the window or the drain,
  successful or an [error reply](#error-replies). `completed - errors` equals
  the latency `sample_count` unless the sampling policy is `none` or a
  `limited` rate drops latencies.
- `misses` counts measured memcached and Masstree GETs that found nothing, including replies in the drain.
  These successes contribute to latency and throughput like hits. Other protocols report zero.
- `errors`: completed requests whose response was an error reply. The console
  prints a warning when this is nonzero.
- `errors_by_kind`: `errors` by kind, such as `{"WRONGTYPE": 12, "OOM": 3}`.
- `timed_out`: no response within the group's `request_timeout` (UDP groups,
  default 1 s; see [UDP](configuration/transport.md#udp-ipport)), or still pending
  when the drain timeout passed. Latency statistics exclude these requests
  because their latency is unknown. A positive count raises a console warning
  and fails the default `requests.timed_out` threshold.
- `late_responses`: responses that arrived after their request timed out.
  They are dropped, identified by request ID, and add no latency; their
  requests stay in `timed_out`. Only UDP groups time out requests, so this is
  zero for the other transports.
- `failed`: pending on a connection that closed or failed. A connection its
  peer ended is also counted in the group's `lost_connections`, which makes
  the run invalid. A request whose response was cut short by the close, and
  whose protocol reports that as an error reply (HTTP's
  [`ShortBody`](protocols/http.md#verification-errors-and-run-verdict)), counts
  in `completed` and `errors` instead.
- `late_sends` counts requests in `sent` whose send lag exceeded 100 µs.
- `unblocked_late_sends` counts all late sends whose own write never blocked.
- `pdu_wait_upper_estimate` counts those unblocked late sends accepted within
  100 µs of the connection releasing its last open PDU after the intended
  send time. This upper estimate can include other stalls and gaps between PDUs.
- `one_way_sent` counts open-loop one-way messages, such as `stream` chunks,
  written in full during the measurement window. They add no `send_lag`
  samples.
- `one_way_blocked_late` counts those `one_way_sent` messages whose write
  blocked and whose send lag exceeded 100 µs.
- `unsent`: sends a rate-driven schedule intended before the end of the
  measurement window that never went out, because the sender could not keep
  up. Counting walks each schedule from its next intended time to window
  end, at most 10,000,000 arrivals per connection or shared schedule. Poisson
  schedules are sampled forward with the policy's own generator. Connections
  that failed keep counting their schedule. A connection's schedule starts
  once it can send after setup, so a connection still setting up at the end
  counts none, and the slots before a connection's start are not unsent.
  Requests already queued but not yet written in full, behind a socket that
  took no more bytes, count as unsent too when the window ends or their
  connection fails. They stay unsent if they go out during the drain, and
  their responses are not counted.

  A closed loop has no schedule, so its `unsent` is normally 0. It counts the
  requests that were queued but not yet written in full when the drain ended
  or their connection failed: the socket took no more bytes, or took them too
  slowly. One that is written in full during the drain counts as sent, like
  any request under way at the end of the window.

  A one-way message due but not written in full by window end counts in
  `unsent`. Closed-loop one-way messages are excluded from request counts.
- `write_blocked_unsent` counts the `unsent` requests held back by transport
  writes. It includes queued requests marked write-blocked and abandoned on
  connection close, at window end (open loop) or at drain end (closed loop).

  A blocked one-way write or the last write before reconnect
  (`max_requests_per_connection`) can prevent the next send even below
  `max_pending_per_connection`. If it still does at window end, arrivals
  left on the schedule count from the time the write began holding it up.
  If the pipeline was full, that interval starts when a reply or timeout
  frees a slot. An arrival that waited for a slot stays in `cap_blocked_sends`
  even if its write later blocks. That write can still appear in the thread's
  `write_blocked_sends`, but the arrival is excluded from `write_blocked_unsent`.

  With [group dispatch](../reference/schema.md#group-dispatch), the interval
  starts when the last connection sharing the schedule becomes blocked this
  way below its cap. If a write from timed `experiment.warmup` holds the
  schedule into measurement, arrivals still unsent at cutoff count if they
  fell due during that wait, even if the write later finished. The wait
  excludes the instant of release. The warmup write itself, protocol warmup,
  arrivals already overdue when blocking began, recovered measured writes
  and reply waits are excluded.
- `unsent_capped` means the walk stopped at its cap on a connection or shared
  schedule. Both `unsent` and `write_blocked_unsent` are then lower bounds.

The console and HTML show the PDU wait estimate and the number of client
late sends used for the [outcome](../reference/schema.md#run-outcome).
That count is `unblocked_late_sends - pdu_wait_upper_estimate`, or
`no_pdu_overlap + late_after_pdu_release` in the [worker split](#worker-threads).
Those sends were more than 100 µs past both the intended send time and the
last PDU release, if any. Send lag and total latency to the response still
start at the intended send time.

Older JSON omits `one_way_sent`, `one_way_blocked_late` and
`write_blocked_unsent`. Missing counts read back as zero.

With group dispatch, a group's connections on each thread share one schedule.
`unsent` counts that schedule once. Send lag includes the wait for an idle
connection. Each entry of `traffic_groups` reports `"connection"` or `"group"`
in `dispatch`.

A group with a [warm-up ramp](../reference/schema.md#warm-up-ramp) also has
`warmup_ramp`, with the ramp's `start_rate` in requests per second and its
`duration_secs`. The field is absent without one. `policy` names the full rate,
which the whole measurement window runs at.

After a run, `sent = completed + timed_out + failed`. On a valid run, a timeout
threshold failure yields `thresholds_failed` and exit 2 after xylem writes the
configured result files. If a validity check also fails, the verdict is
`invalid_run` and the exit status is 3. See [default timeout limits](./thresholds.md#default-timeout-limits).

## Error replies

An error reply is a complete response that says its request failed: a Redis
error such as `-WRONGTYPE`, an HTTP status of 400 or above, a memcached
`SERVER_ERROR` line or non-zero binary status, a Masstree `Retry` result.
Each protocol page lists what it counts and how it names the kind. Nil
replies and misses are successful replies.

By default (`on_error = "count"` on the traffic group), an error reply
completes its request:

- It counts in `completed`, `errors` and `errors_by_kind`, and toward
  `total_requests`, throughput and received bytes like any response.
- Its latency goes to `error_latency`, which has the same fields as
  `latency`: the global summary uses the global sampling policy, and each
  group summary uses that group's policy. It is not included in `latency` or
  the [latency breakdown](#latency-breakdown). Fast rejections would otherwise
  pull the percentiles down, so `latency` and its `sample_count` cover
  successful responses only. Two kinds of error have no latency: a response
  that the connection's end cut short (HTTP's
  [`ShortBody`](protocols/http.md#verification-errors-and-run-verdict)), and
  a mismatch in [received stream data](protocols/stream.md#configuration),
  which answers no request. They count in `errors` but add nothing to
  `error_latency`, whose `sample_count` is then below `errors`.
- It is not fed back to an adaptive traffic policy, which would otherwise
  speed up on fast rejections.
- Warmup requests and connection setup are excluded, as from every count.

`errors_by_kind` names at most 32 kinds; error replies of later kinds count
under `"other"`, and a kind is cut to 64 bytes. The bound holds per thread and
after merging threads, so with more than 32 kinds in a run a kind may be split
between its own entry and `other`.

```json
"latency": { "mean_us": 52.7, "p50_us": 50.1, "p99_us": 96.3, "sample_count": 39000, ... },
"error_latency": { "mean_us": 41.2, "p50_us": 39.1, "p99_us": 88.0, "sample_count": 13000, ... },
"requests": {
  "sent": 52000,
  "completed": 52000,
  "misses": 0,
  "errors": 13000,
  "errors_by_kind": { "WRONGTYPE": 13000 },
  "timed_out": 0,
  ...
}
```

With `on_error = "abort"`, the first error reply fails the run, warmup
included, with an error naming the traffic group, the connection and the
reply, and no results are written. Malformed responses and failed connection
setup (a rejected Redis AUTH, a failed Masstree handshake) fail the run
either way.

## Operations

A protocol whose requests are of a few kinds with different data paths
reports each kind, its operation, apart from the others, as fio reports the
reads and writes of a mixed job. NVMe/TCP declares `read` and `write`, and
each command counts in the one the read/write mix drew for it. Each entry of
`traffic_groups` lists its protocol's operations in `operations`, in the
protocol's order; the list is empty for a protocol without operations (every
other protocol today).

```json
"operations": [
  {
    "name": "read",
    "completed": 50112,
    "total_requests": 50104,
    "throughput_rps": 5010.4,
    "latency": { "mean_us": 198.3, "p50_us": 191.0, "p99_us": 402.0, "sample_count": 50112, ... }
  },
  {
    "name": "write",
    "completed": 49876,
    "total_requests": 49868,
    "throughput_rps": 4986.8,
    "latency": { "mean_us": 241.7, "p50_us": 233.0, "p99_us": 517.0, "sample_count": 49876, ... }
  }
]
```

- `completed`: like the group's `requests.completed`, the operation's
  requests completed in the window or the drain, successful or an error
  reply. The operations' add up to the group's.
- `total_requests`, `throughput_rps`: its requests completed inside the
  measurement window, and their rate over it, like the group's
  `total_requests` and `throughput_rps`; the operations' add up to the
  group's.
- `latency`: the latencies of its successful responses, the drain's
  included, with the fields of the group's `latency` (see
  [latency fields](#latency-fields)), under the group's sampling policy. Each
  latency is recorded once, in its operation's distribution, so the
  operations' latencies are exactly the group's: their `sample_count`s add
  up to the group's. Error replies stay in the group's `error_latency`.

Warmup and setup requests are excluded, as from every count. Bytes are not
split by operation: a read's data comes in and a write's goes out, so the
group's `tx_mbps` and `rx_mbps` already tell them apart.

`global.operations` holds every group's operations together, latencies under
the global sampling policy, when every group whose protocol declares
operations declares the same ones. Otherwise it is empty. The console prints
one row per operation under each latency summary.

The HTML report shows global and per-group **Operations** tables for nonempty
operation lists. **Completed (including drain)** counts requests completed
in the measurement window or the drain (`completed`). **In window** counts
only those completed in the window (`total_requests`). **Req/s** gives
their rate over that window (`throughput_rps`).

**Samples** shows `latency.sample_count`, the number of recorded latencies
of successful responses, including those received during the drain. **Mean**
and **Max** use all these samples. **Percentile samples** shows
`latency.percentile_sample_count`, the number of observations used for
p50, p99 and p99.9.

## Send lag

With a rate-driven traffic policy, every request has an intended send time
(see [traffic policies](../reference/schema.md#traffic-policy)), and its
latency is measured from it: the send lag (actual minus intended send time,
measured on xylem's cycle clock when the send completes) plus the service
latency (from the send, or its kernel TX timestamp, to the response). Each
`send_lag` object reports, in microseconds:

- `sample_count`: open-loop requests sent.
- `mean_us`, `max_us`: exact.
- `p99_us`: from an HDR histogram with three significant digits.
- `late_threshold_us`: the threshold of `late_sends`, 100 µs. An on-time send
  lags by a loop iteration and a send call, a few microseconds; a lag above
  100 µs means the generator could not keep its schedule.

Closed-loop requests have no intended time: their values are `null` and their
latency is the service latency alone.

Either way a request counts as sent when the transport takes its last byte.
The requests a worker's send round queues on one connection go out together,
in one write when the round ends (the round's first connection's as soon as
the round moves on to another connection), and share that write's timestamp.
A connection whose socket takes only part of its bytes sends the rest once it
becomes writable, and its later requests wait behind them.

## Latency breakdown

Each `latency_breakdown` object in JSON (global and per group) says where the
latency of the completed measurement requests went. The send lag is not
repeated there; it stays in `send_lag`. It covers exactly the requests in
`latency`: successful responses, including those completed during the drain.
Warmup and setup requests are excluded, and so are
[error replies](#error-replies), whose latency goes to `error_latency` alone,
so `service_us.sample_count` equals the latency `sample_count` when the
sampling policy records every latency.

```json
"latency_breakdown": {
  "clock": "kernel_software",
  "kernel_split_count": 41230,
  "kernel_split_missing": { "tx": 0, "rx": 0, "clock_mismatch": 0, "reversed": 0 },
  "host_stack_clamped": 0,
  "service_us": {
    "sample_count": 41230, "mean_us": 14.1, "p50_us": 13.9,
    "p99_us": 19.8, "p999_us": 31.2, "max_us": 212.4
  },
  "host_stack_us": {
    "sample_count": 41230, "mean_us": 9.8, "p50_us": 9.6,
    "p99_us": 14.3, "p999_us": 22.0, "max_us": 190.2
  },
  "network_server_us": {
    "sample_count": 41230, "mean_us": 14.1, "p50_us": 13.9,
    "p99_us": 19.8, "p999_us": 31.2, "max_us": 212.4
  },
  "user_round_trip_us": {
    "sample_count": 41230, "mean_us": 23.9, "p50_us": 23.4,
    "p99_us": 31.6, "p999_us": 47.9, "max_us": 398.1
  }
}
```

A kernel split requires [kernel or NIC timestamps](configuration/transport.md#timestamps)
for both TX and RX. Xylem checks that they use the same clock before
comparing their values. RX must be at or after TX. Equal timestamps give a
valid split with zero service time. If either timestamp is missing, the
clocks differ or RX precedes TX, xylem measures service from the two
user-space cycle readings and skips the split. In all cases, the request's
latency is its service time plus its send lag.

- `service_us` records the service latency of every successful request.
  For a split request it equals `network_server_us`.
- `network_server_us` measures RX minus TX. With kernel software timestamps,
  the interval starts when the request leaves the kernel's stack for the
  driver and ends when the response enters the stack. With `nic_hardware`,
  the NIC supplies both timestamps. With `nic_calibrated`, the interval
  starts at scheduling on the host and can include transmit queueing time.
- `host_stack_us` is the user-space round trip minus `network_server_us`,
  with a minimum of zero. When TX falls inside the send call, the residual
  subtracts the tail of that call from the time between RX and the user-space
  receive sample. When TX follows the send call's return, the residual
  includes that send delay.
- `user_round_trip_us` measures the interval from send completion to the
  [user-space receive sample](../architecture/transports.md#timestamps),
  normally taken once when the poll returns a ready batch.
  It equals `network_server_us` plus
  `host_stack_us` unless the host residual was clamped. In that case the
  measured user-space round trip is shorter than `network_server_us`.

Only split requests contribute to `host_stack_us`, `network_server_us` and
`user_round_trip_us`. All three are `null` when the scope has no splits.

- `clock` identifies the clock used for service latency. It is `user_space`
  for requests without a split, `kernel_software`, `nic_hardware` or
  `nic_calibrated` for split requests, `mixed` for a combination of clocks
  and `null` when there are no service samples.
  With [ntcp NIC timestamps](transports/ntcp.md#nic-timestamps-dpdk),
  `nic_calibrated` pairs a host-side pre-DMA TX scheduling timestamp for
  the request's last byte with the NIC's hardware RX timestamp converted to
  xylem's clock using the worker's clock fit. TX does not confirm successful
  submission to the NIC or measure hardware TX completion or wire departure.
- `kernel_split_count` counts the requests with a valid split.
- `kernel_split_missing` counts requests without a split by cause. A missing
  TX timestamp counts in `tx`, including when the wait for it expires
  (`experiment.tx_timestamp_timeout`). A missing RX timestamp counts in `rx`.
  A request with neither timestamp increments both counts. Timestamps from
  different clocks count only in `clock_mismatch`. If RX is strictly earlier
  than TX on the same clock, only `reversed` increases, by one.
- `host_stack_clamped` counts split requests where `network_server_us`
  exceeded `user_round_trip_us`. Each keeps its split and contributes zero
  to `host_stack_us`. Equal durations give zero host time without a clamp.
  JSON includes the numeric count, even `0`, in every scope with at least
  one split and omits it elsewhere.

Groups with `timestamps = "kernel"` or `{ hardware = ... }` always report
`kernel_split_missing`. Groups with `timestamps = "nic"` report it only
when at least one request lacked a split. Groups with `timestamps = "user"`
omit it. The global breakdown includes the object when any group reports it.
Whenever present, the object includes a numeric `reversed` count even if it
is `0`.

Xylem sums these counts across workers for each group and across groups for
the run. The counts use existing readings and require no extra device reads
or per-request fields. Older JSON files remain readable when `reversed` or
`host_stack_clamped` is absent.

By default, a group that requested kernel, hardware or ntcp NIC timestamps
and recorded service samples fails the
[`kernel_split` validity check](./thresholds.md#validity) if it split none
of them. A group that split only some samples passes the check and logs a
warning with the counts.

Every part reports `sample_count`, an exact `mean_us` and `max_us`, and
`p50_us`, `p99_us` and `p999_us` from an HDR histogram with three significant
digits; the values are `null` without samples. Each part's percentiles are
taken over that part alone, so they do not add up: the p99 of
`host_stack_us` plus the p99 of `network_server_us` is not the p99 of the
latency, and the slowest requests of one part need not be the slowest of
another. For percentiles of the measured user-space round trip across split
requests, read `user_round_trip_us`.

The console prints the same parts in one row each, and the HTML report in a
table per scope. Both show the causes of missing splits and report reversed
pairs when the count is positive. They show `host_stack_clamped` whenever
it was measured, including zero.

### NIC clock calibration

Runs with `timestamps = "nic"` add a top-level `nic_clock_calibration` list,
one entry per worker thread with such groups, saying how well the thread's
NIC clock was converted to xylem's clock:

```json
"nic_clock_calibration": [
  {
    "thread_id": 2,
    "ns_per_tick": 12.800118,
    "residual_rms_ns": 131.2,
    "max_residual_ns": 402.7,
    "inliers": 31,
    "outliers": 1,
    "rejected_samples": 0,
    "converted_rx_stamps": 351204,
    "unconverted_rx_stamps": 0
  }
]
```

- `ns_per_tick`, `residual_rms_ns`, `inliers`, `outliers`: the last fit, over
  a sliding window of 32 paired clock readings. At one reading per second,
  a full window spans about 31 s. `residual_rms_ns` is the typical error of
  a converted RX timestamp; null fields mean no fit existed.
- `max_residual_ns`: the largest residual of any fit during the run.
- `rejected_samples`: readings refused because a clock did not move forward.
- `converted_rx_stamps`, `unconverted_rx_stamps`: receives whose RX hardware
  timestamp was converted, and receives without one (or before the first
  fit). These counts use the last byte of each read. A request's split
  depends on the last byte of its own reply, which can come earlier in the
  same read. Long responses read late can lose their timestamps. See
  [NIC timestamps](transports/ntcp.md#nic-timestamps-dpdk).

### Worker threads

The top-level `worker_threads` list has one entry per worker thread, by
thread ID, with the NUMA memory policy the thread had before it built its
worker:

```json
"worker_threads": [
  {
    "thread_id": 15,
    "memory_policy": "bind",
    "memory_nodes": [1],
    "completed": 7421930,
    "cap_blocked_sends": 0,
    "write_blocked_sends": 0,
    "max_pending_depth": 4,
    "nic_rx_drops": {
      "scope": "DPDK port 0",
      "rx_missed": 0,
      "rx_nombuf": 0
    },
    "window_run_ns": 9871234567,
    "window_wait_ns": 1234567
  }
]
```

On a NIC that does not measure `rx_missed`, `nic_rx_drops` reads:

```json
"nic_rx_drops": {
  "scope": "DPDK port 0",
  "rx_missed": null,
  "rx_missed_unmeasured": "<the reason ntcp gives>",
  "rx_nombuf": 0
}
```

- `memory_policy`: `"bind"` with
  [NUMA memory binding](../reference/schema.md#numa-memory-binding);
  `"none"` for the kernel's default, which places memory on the node of the
  CPU that first touches it; otherwise the policy the process was started
  with, such as numactl's (`"preferred"`, `"interleave"`, `"local"`,
  `"preferred_many"` or `"weighted_interleave"`).
- `memory_nodes`: the nodes the policy allocates from, ascending; empty for
  `"none"` and `"local"`.
- `completed`: the thread's requests completed inside the measurement window,
  error replies included. Unlike `requests.completed` it excludes the drain's,
  so the threads' counts add up to `global.total_requests`. Absent from
  results of earlier releases.
- `send_lag` (optional): present when the thread sent at least one open-loop
  measurement request (omitted for closed-loop threads), with:
  - `max_us`: maximum send lag observed on this thread, in microseconds.
  - `max_at_unix_us` (optional): Unix timestamp in microseconds when `max_us`
    occurred; omitted if the wall clock was unavailable or invalid.
  - `late_sends_per_sec`: count of late sends (`lag > 100 µs`) in each
    1-second bucket from the start of the measurement window.
  - The three `unblocked_late` counts sum to the thread's contribution to
    `requests.unblocked_late_sends` (measured two-way sends more than 100 µs
    late without transport write backpressure). Older reports omit this object.
    - `no_pdu_overlap` counts sends whose connection released its last open
      PDU by the intended send time or had no open PDU to release.
    - `pdu_wait_upper_estimate` counts sends where that release came after
      the intended send time and the transport accepted the request within
      100 µs of release.
    - `late_after_pdu_release` counts sends where that release came after
      the intended send time and acceptance came more than 100 µs later.
- `cap_blocked_sends` counts open-loop arrivals, including unsent ones, that
  waited for a slot at `max_pending_per_connection`. With group dispatch,
  no connection on the shared schedule could take the arrival and at least
  one was at its cap. The wait ends when a connection can take an arrival
  or the last full pipeline frees a slot. Closed-loop threads report `0`.
- `write_blocked_sends`: count of measured requests during the measurement
  window (including unsent queued requests abandoned at window end, or for a
  closed loop at the end of the drain) that hit transport write backpressure
  (`WouldBlock` or a partial write leaving bytes queued waiting for the
  connection to become writable). This diagnostic spans the thread's groups
  and includes blocked requests and one-way messages successfully sent.
  It excludes arrivals never queued and requests abandoned on peer close,
  so it cannot supply a group's `requests.write_blocked_unsent`.
- `max_pending_depth`: highest `pending_count` observed on any connection of
  this thread during the measurement window.
- `nic_rx_drops` (optional): the client NIC's receive drops over the
  measurement window, for each thread that reads them: on ntcp's DPDK
  backend the first thread (queue 0), which reads the port's totals; on
  AF_XDP every thread, each reading its own socket's. Omitted for the other
  threads and for transports that read none (kernel TCP, TUN). A run whose
  drops rose in the window fails and writes no results, so a reported rise is
  0. With:
  - `scope`: what the counters count over (`"DPDK port 0"`,
    `"AF_XDP ifindex 3 queue 1"`).
  - `rx_missed`: received frames the NIC dropped for want of a posted
    buffer (DPDK `imissed`, AF_XDP `rx_dropped` plus `rx_ring_full`); `null`
    when the NIC does not measure them, never `0`. Such a run checked
    `rx_nombuf` alone and does not show that the NIC dropped no frames.
  - `rx_missed_unmeasured`: why `rx_missed` is not measured; present only
    when it is `null`.
  - `rx_nombuf`: times the driver found no receive buffer to post (DPDK
    `rx_nombuf`, AF_XDP `rx_fill_ring_empty_descs`).
- `window_run_ns`, `window_wait_ns` (Linux only): nanoseconds this thread
  ran on a CPU and waited on a run queue during the measurement window,
  from fields 1 and 2 of `/proc/thread-self/schedstat`, read just before
  the window opens and just after it closes. Unlike a CPU's run-queue
  delay, which counts every task queued there, they show whether this
  load thread was starved. Omitted on other operating systems.
- `close_linger_timeouts` counts connections still closing when the linger
  deadline expired during worker teardown. Each ntcp and RDMA worker reports this
  count, including zero. For RDMA these are the closes that were given up because
  the server didn't end its stream within 2 s, or that broke before it had.
  Other transports omit the field. The global threshold of
  the same name compares the sum across workers and defaults to zero.
- `rdma` (optional): for each worker on the
  [RDMA transport](./transports/rdma.md), the settings in effect, its writes
  over the measurement window, and how its connections ended. With:
  - `slots`: messages each connection could hold for the server.
  - `peer_slots`: messages the server could hold for a connection, the fewest
    of any connection.
  - `max_message`: bytes of the largest message xylem received and sent, its
    8-byte header included.
  - `peer_max_message`: bytes of the largest message the server received, the
    smallest value of any connection. xylem's messages kept to it too.
  - `wait_limit`: bytes of each connection's writes that could wait in the
    transport for a free slot of the server.
  - `joined_writes`: writes that waited in the transport for a free slot of
    the server and went out joined with others. xylem takes such a request
    for sent before it goes out, so its latency includes the wait, but
    `late_sends`, `unsent` and `write_blocked_sends` don't show it.
  - `refused_writes`: writes the transport took only a part of, or nothing.
    One request can be refused several times, or share a write with others,
    so this differs from `write_blocked_sends`, which counts requests.
  - `ended_data_unconfirmed`, `ended_control_unconfirmed`: connections that
    ended in order, but whose last messages the server's device never
    confirmed. With `data`, requests were among them, which may not have
    arrived. With `control` there were none, so nothing can be missing. Unlike
    the writes, they cover the whole run up to its last close.

Each ntcp worker records TCP fast-path measurements under `worker_threads[].ntcp_counters`. The `_start` and `_end` fields sample the load-loop boundaries. `fast_path_supported` reports network support, and `fast_path_active` is true when at least one flow is eligible for the fast path. `active_flows` and `sync_pending_flows` give the flow counts at each boundary. `graduations` counts entries into the fast path during the window. `exits` and `graduate_rejects` count exits and rejected entry attempts by reason during that window, including zero for each unused reason. `tx_fast_write_fraction` is the fraction of successful native writes admitted by the fast path. `drops` counts the packets the network discarded during the window, by ntcp drop reason, and lists only the reasons that counted any. `tcp` counts the stack's TCP segments, retransmits, timeouts, loss probes and recoveries during the window, under their [log names](transports/ntcp.md#tcp-recovery-counters) (`out_segments`, `retransmitted_segments`, `timeout_retransmitted_segments`, `timeouts`, `reno_failures`, `sack_failures`, `reno_recovery_failures`, `sack_recovery_failures`, `loss_failures`, `loss_probes`, `loss_probe_recoveries`, `sack_recoveries`, `reno_recoveries`, `dsack_received`), including zero for each that did not move. `tcp_segmentation` is there only if the profile turned on [TCP segmentation offload](transports/ntcp.md#tcp-segmentation-offload): `aggregates` counts the TCP segments longer than one frame that the device took to split during the window, and `refused` those it refused, whose data went out in single frames, for example `"tcp_segmentation": { "aggregates": 390, "refused": 0 }`. Other transports omit the object. See [TCP fast-path counters](transports/ntcp.md#tcp-fast-path-counters).

Two fields of `ntcp_counters` are no counts but settings in effect, for seeing later what a run used:

- `rx_desc` (optional): RX descriptors of the thread's queue, as the device granted them. That can be another number than the profile's [`dpdk.rx_desc`](transports/ntcp.md#configuration), which the log names as requested. On the mlx5 backend the two are always equal. Absent on TUN and AF_XDP, where the queue is the kernel's, and on a DPDK device whose driver does not tell the number (memif, TAP), which the log says.
- `retained_receive_packets`: [places for received packets that wait](transports/ntcp.md#places-for-waiting-packets) in the thread's stack, whether the profile set them or ntcp took its own number.

Both are absent from results of earlier releases.

Three more fields of `ntcp_counters` tell whether the thread was saturated. A worker on a backend that spins (every one but TUN) uses 100% of its CPU whatever its load, so `window_run_ns` cannot:

```json
"ntcp_counters": {
  "polls": 5120334,
  "empty_polls": 3987120,
  "empty_poll_ns": 6120458771
}
```

- `polls`: the times the worker's poll loop serviced the stack during the window: one drive (receive, transmit, timers, reclaim) and one drain of its events. One call of the poll loop services it one or more times. Servicing the stack to open the configured connections at setup does not count. With a request limit (`max_requests_per_connection`), the handshakes of later connections and the closes of earlier ones go through the poll loop like the requests, so their polls count.
- `empty_polls`: the `polls` that found nothing to do. The drive received, transmitted, discarded and reclaimed no packet and left no work or events pending, and no connection was ready to read or write. Requests are sent between polls, so a poll that only follows a send can be empty. So can one while a closed connection waits for the server's FIN; the poll that receives the FIN is not.
- `empty_poll_ns`: nanoseconds spent in the `empty_polls`, on the worker's clock. The time of an empty poll starts at the last clock reading before it in the same call of the poll loop (the call's start, or the end of the previous poll) and ends after the poll. It excludes xylem's own work between calls: building and sending requests, reading and parsing responses, starting reconnects, recording statistics.

On a spinning backend, divide `empty_poll_ns` by the window's length for the share of the window the thread idled in the stack. Near 0, the thread always had work, so the client may limit the result. The share is a lower bound on the idle time: when a paced send is due within a millisecond, the poll loop returns after each poll, and the time between those calls is in neither the empty nor the busy polls. On TUN the worker sleeps until a packet arrives. The sleep is part of `empty_poll_ns` only if the poll after it is empty, so the share says nothing about saturation there; use `window_run_ns`. All three are absent from results of earlier releases.

Five more fields of `ntcp_counters` tell whether the thread fell behind its receive queue, for example after the NIC dropped frames because the queue was full:

```json
"ntcp_counters": {
  "max_drive_gap_ns": 4812345,
  "max_drive_gap_time_secs": 12.481302775,
  "max_rx_backlog": 1087,
  "max_rx_backlog_time_secs": 12.48611512,
  "max_rx_backlog_ns": 41250
}
```

- `max_drive_gap_ns`: the longest time in nanoseconds between two looks at the queue: from the start of one drive of the stack to the start of the next, on the worker's clock. Drives by a send that waits for buffer space count too. The time from the window's start to the first drive counts as a gap, so a thread that enters its window late shows. The time from the last drive to the window's end does not.
- `max_drive_gap_time_secs`: when that gap began, in seconds since the window's start like the `time_secs` of the `records`.
- `max_rx_backlog`: the most frames received in an unbroken row of full drives, with the drive that ended the row. A drive is full if it received as many frames as `receive_burst` allows, so more may have been waiting. If no drive was full, the most frames that one drive received. On DPDK a `receive_burst` that is not a multiple of 8 can end a fast-path drive below it, which then does not count as full.
- `max_rx_backlog_time_secs`: when the first drive of that row began, in the same seconds. Absent if the thread received no frame.
- `max_rx_backlog_ns`: nanoseconds from the start of the row's first drive to the start of the last one that received a frame. Frames that arrive while a slow thread works make a row longer too, so in a long row not all of them waited at its start. Absent if one drive received them all.

A large backlog right after a long gap means that the thread came late. One without such a gap means that the frames came in a burst. On TUN the worker sleeps until a packet arrives, and the gap includes the sleep. Each load of a scan has its own maxima. All five are absent for a thread that never drove the stack in its window, and from results of earlier releases.

Older worker records remain readable, including those without `ntcp_counters`. When reading historical flags, xylem accepts `rpc_fast_enabled_start` and `rpc_fast_enabled_end` as aliases for the support samples and `rpc_fast_active_start` and `rpc_fast_active_end` for the activity samples. A historical `enabled` value of `false` could mean that the fast path was unsupported or that it was disabled. Before flow counts were recorded, activity flags described the network's burst mode. Historical flow counts and lifecycle metrics remain absent when those reports are re-emitted.

Results written before `worker_threads` existed read as an empty list.

## Latency fields

Each `latency` object in JSON (global and per group) holds these fields;
durations are in microseconds:

- `p50_us` ... `p99999_us`: percentiles from the applicable sampling policy.
- `mean_us`, `min_us`, `max_us`: exact, from every recorded latency.
- `std_dev_us`: sample standard deviation.
- `confidence_interval_us`: half-width of the 95% confidence interval of the
  mean, `1.96 * std_dev / sqrt(sample_count)`.
- `sample_count`: number of latencies recorded, after any `limited` rate.
  `latency` records successful responses only; `error_latency`, with the same
  fields, records [error replies](#error-replies).
- `percentile_sample_count`: samples retained for percentiles by a reservoir,
  or observations represented by a histogram or sketch, after aggregation.
  Absent in legacy JSON, where the count is unknown.
- `clamped_samples`: present only for an HDR histogram with `max_value_us`;
  the number of latencies above that bound, recorded as the bound.

Only `hdr-histogram` and `unlimited` add `latency_histogram` beside a traffic
group's `latency` in JSON. Its `[upper_bound_us, count]` pairs list nonempty
steps in ascending order. Each upper bound `u` is a power of 1.01 in µs and
covers `(u / 1.01, u]`. Zero shares the 1 ns step. For percentile `p`, add
counts in order and take the first bound where the sum reaches
`p / 100 * latency.sample_count`. With `include_records = true`, the same
policies also give `latency_histogram_by_bucket` in time order. Each nonempty
bucket has the `time_secs` of its records and a `latency_histogram` across all
threads and connections of the group. Drain latencies stay in the last bucket.

Console and HTML latency and error-latency summaries show both the recorded
sample count and the percentile sample count. A zero percentile count means no
observations were retained or represented; `n/a` means the count is unknown in
legacy data. A zero-capacity reservoir can therefore show a mean and recorded
samples while its percentile count is zero and its percentiles are `n/a`.

Without recorded latencies (for example with `type = "none"`), newly generated
JSON has `null` for `min_us` and `max_us`; `std_dev_us` and
`confidence_interval_us` are `null` with fewer than two latencies. Legacy JSON
can contain numeric placeholders in those fields. Some older files report a
zero `sample_count` even when observations existed, so that count is not always
trustworthy. Console and HTML conservatively display values as `n/a` when the
count does not establish availability; the stored JSON values remain unchanged.
JSON uses numeric zero placeholders for `mean_us` without recorded latencies
and for percentiles when their estimator has no samples. See
[threshold availability](./thresholds.md#values-the-run-lacks) for how these
values are checked.

For raw per-time-bucket, per-connection records in JSON, use:

```toml
[stats]
include_records = true
bucket_duration = "1s"
```

Records cost memory for every bucket of every connection for the whole run;
with the default HDR histogram an entry keeps only the histogram bins it
recorded (60 s at 1000 connections and 4000 req/s: about 90 MB). Without
records, a group whose `sampling_policy` is `hdr-histogram`, `unlimited` or
`none` keeps one total per worker thread instead, so its memory does not grow
with the number of buckets or connections (`unlimited` still keeps every
latency). Other policies keep an entry per bucket
and connection either way: their merged estimate depends on how the latencies
were split.

Each record names its connection by `group_id`, `thread_id` and
`connection_id`. Connection IDs restart at 0 on every worker thread, so
`thread_id` (the thread's entry in `threads`) is needed to tell connections
apart.

Whatever `include_records` is, each entry of `traffic_groups` lists its
connections in `connection_addrs`, by the same `thread_id` and
`connection_id`, with the local socket address each had once open, the
application bytes it moved and its request counts.

```json
"connection_addrs": [
  {
    "thread_id": 0,
    "connection_id": 0,
    "local_addr": "10.0.0.2:40112",
    "window_bytes_sent": 1048576,
    "window_bytes_received": 268435456,
    "window_requests_completed": 16384,
    "bytes_sent": 1101824,
    "bytes_received": 270532608,
    "requests_sent": 17216
  }
]
```

`local_addr` is `null` on Unix sockets. A UDP socket is not connected, so its
IP is the unspecified address it is bound to, `0.0.0.0` or `::`; its port is
the source port the server sees.

`"stalled": true` marks a connection that stood still when the drain ended. A
request was under way on it, but for a second or longer no byte had moved in
either direction:

- since the start of the measurement window, for a request sent during the
  warmup. The connection carried none of the measured load.
- since the end of the window, for a closed loop's request that was not yet
  written in full, which counts in `unsent`.

The field is absent for every other connection, also for one whose measured
request got no response, which counts in `timed_out`. A stalled connection
makes the run invalid (see
[stalled connections](./thresholds.md#stalled-connections)). A request from the
warmup that is answered only during the drain does not mark its connection; its
`window_bytes_received` of 0 tells.

`bytes_sent` sums the bytes the transport accepted from the connection's
writes (not the bytes offered to it), and `bytes_received` the bytes its reads
returned, from connect to close: setup, warmup, the drain and the idle hold
included. The `window_bytes_` fields count the same from the thread's
measurement window start, once warmup is over, to its end, before the drain.
They count every byte that moved then, including replies to warmup requests
that arrived in the window. A connection that reconnected counts all its
sockets. These are byte counts at the application, not TCP sequence numbers
or wire bytes: they leave out headers, retransmissions and the SYN and FIN.

`requests_sent` counts each request when the transport accepts its last
byte, including during setup, preload, warmup and the drain.

`window_requests_completed` counts replies, including error replies, that
match measured requests and arrive in the measurement window. Xylem counts
each reply on receipt, even if the latency sample must wait for the
request's TX timestamp. Replies to setup, preload and warmup requests,
unsolicited frames and replies received during the drain do not count.
`0` means no measured request completed in the window. If older JSON omits
the field, the count is unknown.

An entry of `traffic_groups` whose peer ended any of its connections after
setup has `lost_connections`: how many, and their distinct errors, the first 8,
each with the connections it ended (see
[lost connections](./thresholds.md#lost-connections)). The field is absent
when the group lost none. A group with `unsent` arrivals appears in
`traffic_groups` even if no write finished in the window. A group with no
recorded activity still appears if it lost connections or has stalled ones,
even if every connection ended during the warmup.

```json
"lost_connections": {
  "count": 1,
  "errors": [{ "error": "recv: Connection reset by peer (os error 104)", "count": 1 }]
}
```

Each record covers one `(bucket, group_id, thread_id, connection_id)` and has
its own `latency_sample_count`: the number of successful latencies recorded for
that tuple after any `limited` rate. Its `percentile_sample_count` is the number
retained by that record's reservoir, or represented by its histogram or sketch.
A group or global reservoir aggregates separately and has its own capacity, so
its retained count need not equal the sum of record counts. The global policy
can also differ from group policies. These counts can differ from `request_count`,
which includes error replies and excludes drain completions. A zero-capacity
reservoir, for example, can record latencies for its mean while retaining none
for percentiles. The numeric `latency_mean_us` and
`latency_p50_us`/`latency_p99_us`/`latency_p999_us` fields use zero placeholders
when their values are unavailable; use the corresponding count to distinguish a
placeholder from an observed zero. The console sample-record preview shows
`p99=n/a` when either count is zero or unknown. Both count fields are absent in
legacy JSON, where their values are unknown and the preview also shows `n/a`.

HTML uses Chart.js (loaded from a CDN) and the light theme. Only
`output.html.library = "chartjs"` and `output.html.theme = "light"` are supported.
`output.real_time` must remain false; the feature is not implemented by the CLI
and validation rejects it.
The obsolete `detailed-json` format has been replaced by `json`.

Request CSV dumps are configured separately through `[request_dump]`; see the
[configuration schema reference](../reference/schema.md#request-dump).
