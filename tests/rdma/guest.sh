# The RDMA test's cases, run as root in the VM by tests/rdma/init.
#
# usage: guest.sh [CASE...]   (a to k; default: all)
#
# Two software RDMA devices on the ends of a veth pair, in one network
# namespace. Routing rules hide each address from the other side, so that
# packets cross the veth instead of staying in the kernel.
#
# xylem runs with 2 threads of 16 connections, or $connections. An emulated CPU is late for
# nearly every send, so cases a and b accept late sends, and sends left over at
# the window's end: as many as came due within the longest lateness of the run,
# and only if nothing but the CPU held a send back. How late that is depends on
# the host: with both threads of one core, a worker waited for a CPU for 3.4 s
# of the 5 s. That no call of the engine sleeps, which would be lateness too, is
# checked in xylem-rdma/tests/vm (never-sleeps). Every other threshold and
# validity check keeps its default there.
#
# A connection's writes wait in the transport while the server has no slot
# free, 64 KiB of them by default. The cases that need writes refused set a
# small limit, SMALL_WAIT.

CASES="${*:-a b c d e f g h i j k}"
CLIENT=10.0.0.1
SERVER=10.0.0.2
failures=0
# Of each thread, and experiment.setup_timeout: xylem's default
connections=16
setup_timeout=10s

die() { echo "FAIL setup: $*"; exit 1; }
pass() { echo "PASS $name: $*"; }
fail() { echo "FAIL $name: $*"; failures=$((failures + 1)); }

ip link set lo up || die lo
ip link add veth0 type veth peer name veth1 || die veth
for i in all veth0 veth1; do
    echo 0 >/proc/sys/net/ipv4/conf/$i/rp_filter
    echo 1 >/proc/sys/net/ipv4/conf/$i/accept_local
done
ip addr add $CLIENT/24 dev veth0 && ip addr add $SERVER/24 dev veth1 || die addresses
ip link set veth0 up && ip link set veth1 up || die links
ip route add local $CLIENT dev veth0 table 11 && ip route add local $SERVER dev veth1 table 12 &&
    ip route add $SERVER dev veth0 src $CLIENT table 100 &&
    ip route add $CLIENT dev veth1 src $SERVER table 100 &&
    ip rule add pref 10 iif veth0 lookup 11 && ip rule add pref 11 iif veth1 lookup 12 &&
    ip rule add pref 20 lookup 100 && ip rule add pref 1000 lookup local && ip rule del pref 0 ||
    die routes
rdma link add rxe0 type rxe netdev veth0 && rdma link add rxe1 type rxe netdev veth1 || die rxe
sleep 1

rxe_packets() { cat /sys/class/infiniband/rxe0/ports/1/hw_counters/sent_pkts; }
tcp_segments() { awk '/^Tcp: [0-9]/ { print $11 + $12 }' /proc/net/snmp; }
milliseconds() { awk '{ printf "%d", $1 * 1000 }' /proc/uptime; }

server_pid=
stop_server() {
    [ -n "$server_pid" ] && kill -9 $server_pid 2>/dev/null
    wait $server_pid 2>/dev/null
    server_pid=
}
# start_server PROTOCOL [OPTION...]: a new port each time, in $port
port=7000
start_server() {
    stop_server
    port=$((port + 1))
    server_log=/out/server-$port.log
    /server "$1" $SERVER $port $(shift; echo "$@") >$server_log 2>&1 &
    server_pid=$!
    for _ in $(seq 100); do
        grep -q listening $server_log && return
        sleep 0.1
    done
    cat $server_log
    die "the server does not listen"
}

# start_xylem PROTOCOL POLICY CAP DURATION DRAIN [SETTING...]: results in $json
start_xylem() {
    protocol=$1 policy=$2 cap=$3 duration=$4 drain=$5
    shift 5
    json=/out/$name.json
    rm -f "$json"
    if [ "$protocol" = http ]; then
        config='method = "GET"
path = "/obj/"
keys = { strategy = "round-robin", max = 64, value_size = 64, prefix = "k" }
verify = true
verify_seed = 42
verify_body_size = 200000'
    elif [ "$protocol" = nvme-tcp ]; then
        config='subnqn = "nqn.2016-06.io.spdk:test"'
    else
        config='keys = { strategy = "round-robin", max = 1000, value_size = 64 }'
    fi
    cat >/tmp/profile.toml <<PROFILE
[experiment]
name = "$name"
duration = "$duration"
drain_timeout = "$drain"
setup_timeout = "$setup_timeout"
seed = 1

[[traffic_groups]]
name = "main"
transport = "rdma"
protocol = "$protocol"
target = "$SERVER:$port"
threads = [0, 1]
connections_per_thread = $connections
max_pending_per_connection = $cap
traffic_policy = $policy

[traffic_groups.protocol_config]
$config

[output]
format = "json"
file = "$json"

$(printf '%s\n' "$@")
PROFILE
    packets=$(rxe_packets) segments=$(tcp_segments) started=$(milliseconds)
    NO_COLOR=1 timeout -s KILL 100 /xylem -P /tmp/profile.toml >/out/$name.log 2>&1 &
    xylem_pid=$!
}

# wait_xylem: its exit status in $status, its run time in $took (ms), and
# one line of its counts, summed over the workers, per worker after it
wait_xylem() {
    wait $xylem_pid
    status=$?
    took=$(($(milliseconds) - started)) ended=$(date +%s)
    packets=$(($(rxe_packets) - packets)) segments=$(($(tcp_segments) - segments))
    echo "== $name: exit $status after $took ms; $packets rxe packets sent, $segments TCP segments"
    if [ -e "$json" ]; then
        jq -r '"== \(input_filename | split("/")[-1]): " + ({verdict: (.verdict.status? // .verdict)}
            + (.global.requests | {sent, completed, errors, timed_out, failed, unsent, late_sends})
            + {write_blocked: [.worker_threads[].write_blocked_sends],
               cap_blocked: [.worker_threads[].cap_blocked_sends],
               refused: [.worker_threads[].rdma.refused_writes],
               joined: [.worker_threads[].rdma.joined_writes],
               unconfirmed: [.worker_threads[].rdma | [.ended_data_unconfirmed, .ended_control_unconfirmed]],
               close_timeouts: [.worker_threads[].close_linger_timeouts],
               lost: [.traffic_groups[].lost_connections // empty]} | tojson)' "$json" ||
            fail "unreadable results"
    fi
    [ $segments = 0 ] || fail "$segments TCP segments during an RDMA run"
    [ $status != 137 ] || fail "xylem hung and was killed"
}

# expect DESCRIPTION JQ_CONDITION, on the results
expect() {
    if [ -e "$json" ] && jq -e "$2" "$json" >/dev/null 2>&1; then
        pass "$1"
    else
        fail "$1"
    fi
}
expect_status() {
    [ $status = "$1" ] && pass "exit status $1" || { fail "exit status $status, not $1"; tail -n 5 /out/$name.log; }
}
expect_within() {
    [ $took -le "$1" ] && pass "ended after $took ms, limit $1" || fail "ended after $took ms, limit $1"
}
expect_log() {
    grep -q "$1" /out/$name.log && pass "says '$1'" || { fail "does not say '$1'"; tail -n 5 /out/$name.log; }
}
expect_no_log() {
    grep -q "$1" /out/$name.log && fail "says '$1'" || pass "does not say '$1'"
}

CLOSED='{ type = "closed-loop" }'
LATE_OK='[validity]
max_late_send_ratio = 1.0'
UNSENT_OK='max_unsent_ratio = 1.0'
SMALL_WAIT='[rdma]
wait_limit = 1024'
RECORDS='[stats]
include_records = true
bucket_duration = "250ms"'
poisson() { echo "{ type = \"poisson\", rate = $1 }"; }

# served_after SECOND: each connection got an answer from this second of the
# window on, or after the window to its last request. One that got stuck
# before has neither
served_after() {
    expect "every connection served after second $1" "
        [.records[] | select(.time_secs >= $1 and .request_count > 0) | [.thread_id, .connection_id]] as \$served
        | .traffic_groups[0].connection_addrs | length == 32 and all(.[];
            .bytes_received > .window_bytes_received or IN([.thread_id, .connection_id]; \$served[]))"
}

# closes_hung COUNT: this many closes, over both workers, were given up
closes_hung() {
    expect "$1 closes given up" "[.worker_threads[].close_linger_timeouts] | length == 2 and add == $1"
}

# answered RATE SECOND LIMIT: every connection was served until the end of the
# 5 s window, see served_after, and nothing held a request back. xylem ended
# within LIMIT s of the window; for a stuck request it would drain for 20 s
answered() {
    expect_status 0
    expect "ended within $3 s of the window" \
        "$ended - .experiment.actual_load_loop_end_unix_us / 1e6 <= $3"
    expect "no write refused, no send held back" 'all(.worker_threads[];
        .rdma.refused_writes == 0 and .write_blocked_sends == 0 and .cap_blocked_sends == 0)'
    served_after $2
    expect "no more sends left over than the CPU was late for" "
        ([.worker_threads[].send_lag.max_us // 0] | max) as \$late
        | .global.requests.unsent <= $1 * \$late / 1e6"
    expect "every request answered" '.global.requests | .sent >= 32 and .sent == .completed
        and .errors == 0 and .timed_out == 0 and .failed == 0'
    closes_hung 0
    expect "each worker names both sides' settings" 'all(.worker_threads[].rdma;
        [.slots, .peer_slots, .max_message, .peer_max_message, .wait_limit] == [64, 64, 4096, 4096, 65536])'
    [ $packets -gt 1000 ] && pass "$packets RDMA packets" || fail "only $packets RDMA packets"
    if [ "$protocol" = http ]; then
        expect "every body verified" '.global.requests.completed as $n
            | .traffic_groups[0].verification | .verified >= $n and .failures == 0'
    fi
}

# load_cases CASE LIMIT
load_cases() {
    for protocol in redis http; do
        start_server $protocol
        # A 200 kB answer takes an emulated device about a thousand times
        # as long as a 64-byte one. At 40/s a connection may have no request
        # due for seconds
        [ $protocol = redis ] && rate=1000 since=4 || rate=40 since=0
        name=$1-$protocol-closed
        start_xylem $protocol "$CLOSED" 1 5s 20s "$LATE_OK" "$RECORDS"
        wait_xylem
        answered 0 4.75 $2
        name=$1-$protocol-poisson
        # The cap leaves room for the requests of 8 s, longer than a lost
        # packet holds a connection up
        start_xylem $protocol "$(poisson $rate)" 256 5s 20s "$LATE_OK" "$UNSENT_OK" "$RECORDS"
        wait_xylem
        answered $rate $since $2
    done
}

# netem_lines add|change LOSS: for tc -batch, both sides
netem_lines() {
    printf 'qdisc %s dev %s root netem loss %s\n' $1 veth0 "$2" $1 veth1 "$2"
}
netem() { netem_lines add "$1" | tc -batch - || die "netem $1"; }
netem_off() {
    for i in veth0 veth1; do tc qdisc del dev $i root || die "netem off"; done
}

case_a() { load_cases a 5; }

case_b() {
    # Neither a lost end nor a lost confirmation of it may hang a close
    netem 1%
    load_cases b 12
    tc -s qdisc show dev veth0 | grep -o 'dropped [0-9]*' | head -n 1
    netem_off
}

# broken PATTERN: the run is invalid, and says so for all 32 connections
broken() {
    expect_status 3
    expect "all 32 connections lost, none of them at its end" '.traffic_groups[0].lost_connections
        | .count == 32 and all(.errors[]; .error | test("RDMA connection broke"))'
    expect_no_log "Connection closed by peer"
    closes_hung 0
}

case_c() {
    for policy in closed poisson; do
        name=c-killed-$policy
        start_server redis
        [ $policy = closed ] && load=$CLOSED cap=1 || { load=$(poisson 1000) cap=64; }
        start_xylem redis "$load" $cap 6s 3s "$LATE_OK"
        sleep 4
        kill -9 $server_pid
        wait_xylem
        broken
    done
    # While writes are refused, a send can be the first to find out
    name=c-killed-full
    start_server redis slots=16 delay_us=20000
    start_xylem redis "$(poisson 8000)" 1024 6s 3s "$LATE_OK" "$UNSENT_OK" "$SMALL_WAIT"
    sleep 4
    kill -9 $server_pid
    wait_xylem
    broken
    expect "each worker counts the writes refused" \
        'all(.worker_threads[]; .rdma.refused_writes > 0)'
}

# The run ended within its 1 s of start, 6 s of load, 3 s of drain, 2 s for
# closing and 4 s to spare. A stopped server never ends its streams, so each
# close is given up, but none blocks
gave_up_in_time() {
    expect_within 16000
    closes_hung 32
}

case_d() {
    # The stopped server's device still takes what its queues have room for
    name=d-stopped
    start_server redis
    start_xylem redis "$CLOSED" 1 6s 3s
    sleep 4
    kill -STOP $server_pid
    wait_xylem
    expect_status 2
    expect "open requests timed out" '.global.requests.timed_out == 32'
    expect_log "still has pending requests after drain timeout .*pending=1 .*readable_bytes=0"
    gave_up_in_time
    # It read nothing, so requests fill its queues
    name=d-stopped-full
    start_server redis slots=64 stop_after=32
    start_xylem redis "$(poisson 2000)" 1024 6s 3s "$LATE_OK" "$UNSENT_OK" "$SMALL_WAIT"
    wait_xylem
    expect_status 2
    expect "open requests timed out" '.global.requests.timed_out >= 32'
    expect "each worker counts the writes refused" \
        'all(.worker_threads[]; .rdma.refused_writes > 0)'
    gave_up_in_time
    # A host that vanished: not even its device answers. xylem's repeats a
    # message for about 6 s, and then the connection is broken
    name=d-unreachable
    start_server redis
    netem 0%
    # Under load the VM takes up to 3 s to start a program, and the outage
    # came after the load's end. So tc starts now, and waits for its lines
    rm -f /tmp/outage
    mkfifo /tmp/outage || die mkfifo
    tc -batch /tmp/outage &
    tc_pid=$!
    start_xylem redis "$(poisson 1000)" 64 6s 10s "$LATE_OK" "$UNSENT_OK"
    sleep 4
    before=$(milliseconds)
    netem_lines change 100% >/tmp/outage
    wait $tc_pid || die "the outage"
    vanished=$(milliseconds) vanished_unix=$(date +%s)
    echo "== $name: gone $((vanished - started)) ms after the start, set within $((vanished - before)) ms"
    wait_xylem
    netem_off
    expect "the outage began during the load" \
        ".experiment.actual_load_loop_end_unix_us / 1e6 >= $vanished_unix + 1"
    broken
    expect "every open request failed" '.global.requests | .failed >= 32 and .timed_out == 0
        and .sent == .completed + .failed'
    # From the outage on: 6 s to notice it, 2 s for closing and 4 s to spare
    took=$((started + took - vanished))
    expect_within 12000
}

case_e() {
    name=e-closed
    start_server redis close_after=20
    start_xylem redis "$CLOSED" 1 4s 3s
    wait_xylem
    expect_status 3
    expect "all 32 connections closed by the peer" '.traffic_groups[0].lost_connections
        | .count == 32 and [.errors[].error] == ["Connection closed by peer"]'
    expect_no_log "RDMA connection broke"
    # Closed without ending the stream first: an error, never its end
    name=e-dropped
    start_server redis drop_after=20
    start_xylem redis "$CLOSED" 1 4s 3s
    wait_xylem
    broken
}

case_f() {
    # The server reads nothing while it sleeps before its answers, so what
    # it read last time decides how long its queue fills: soon longer than
    # 16 messages take. A client that is late joins requests into one write,
    # which takes one slot; 64 slots were then enough for a slow VM. Each
    # connection gets about 500 requests, too few to reach the cap
    name=f-small-queue
    start_server redis slots=16 delay_us=20000
    start_xylem redis "$(poisson 8000)" 1024 2s 30s "$SMALL_WAIT" 'slots = 100' 'max_message = 2048'
    wait_xylem
    expect_status 3
    expect "each worker counts sends the peer's queue held back" \
        'all(.worker_threads[]; .write_blocked_sends > 0)'
    expect "none counts as held back by the cap" \
        'all(.worker_threads[]; .cap_blocked_sends == 0 and .max_pending_depth < 1024)'
    expect "each worker counts the writes joined and refused" \
        'all(.worker_threads[]; .rdma.joined_writes > 0 and .rdma.refused_writes > 0)'
    expect "each worker names both sides' settings" 'all(.worker_threads[].rdma;
        [.slots, .peer_slots, .max_message, .peer_max_message, .wait_limit] == [100, 16, 2048, 4096, 1024])'
    # In the run above an arriving answer retries a refused write too. Here a
    # connection has one request, larger than all of the server's queue, so no
    # answer comes until the transport says that it takes writes again
    name=f-large-request
    start_server redis slots=16
    start_xylem redis "$CLOSED" 1 5s 20s "$RECORDS" \
        '[traffic_groups.protocol_config.operations]' 'strategy = "fixed"' 'operation = "set"' \
        '[traffic_groups.protocol_config.value_size]' 'strategy = "fixed"' 'size = 600000'
    wait_xylem
    expect_status 0
    expect "every request answered" '.global.requests | .sent >= 32 and .sent == .completed
        and .errors == 0 and .timed_out == 0 and .failed == 0'
    served_after 3
    expect "each worker counts the writes refused" \
        'all(.worker_threads[]; .rdma.refused_writes > 0)'
}

case_g() {
    name=g-nobody
    stop_server
    port=$((port + 1))
    start_xylem redis "$CLOSED" 1 2s 1s
    wait_xylem
    expect_status 1
    expect_log "$SERVER:$port: Connection refused"
    expect_within 8000
}

# NVMe/TCP opens an admin connection on each thread beside the 16 for its
# commands. The server only knows Redis and dies of the first message, which
# xylem sends once all of them are open: that far it must get
case_h() {
    name=h-control-connection
    start_server redis
    start_xylem nvme-tcp "$CLOSED" 1 2s 1s
    wait_xylem
    expect_status 1
    expect_log "(nvme-tcp): connection closed during setup"
}

# A connect's request and its answer take 200 ms, so 64 of them one after
# another take 12.8 s, however fast the host is: more than the setup timeout,
# which runs from the first one's start and ends only with the AUTH of all. All
# at once would be too many for the server, whose backlog has room for the 8
# that each thread may have under way: the kernel drops the others, and xylem's
# repeats them only after more than 4 s
case_i() {
    name=i-slow-connects
    connections=64
    start_server redis connections=128 backlog=16
    netem "0% delay 100ms"
    start_xylem redis "$CLOSED" 1 5s 20s '[traffic_groups.protocol_config.auth]' 'password = "secret"'
    wait_xylem
    netem_off
    connections=16
    expect_status 0
    expect "every request answered, on 128 connections" '(.global.requests | .sent >= 128
        and .sent == .completed and .errors == 0) and (.traffic_groups[0].connection_addrs | length == 128)'
}

case_j() {
    # Room for 20 of the 32: the others are refused, whatever became of these
    name=j-refused-among-many
    start_server redis connections=20
    start_xylem redis "$CLOSED" 1 2s 1s
    wait_xylem
    expect_status 1
    expect_log "Traffic group 0: cannot open a connection to $SERVER:$port: .*no buffers for another"
    expect_within 10000
}

# The server stops when 20 of the 32 are open, so nothing answers the others:
# neither it nor its kernel, which knows only that it hasn't looked yet
case_k() {
    name=k-silent-among-many
    setup_timeout=5s
    start_server redis stop_after=20
    start_xylem redis "$CLOSED" 1 2s 1s
    wait_xylem
    setup_timeout=10s
    expect_status 1
    expect_log "Traffic group 0: cannot open a connection to $SERVER:$port: .*longer than 5s"
    # The 5 s, and time to start and to end on a busy host; less than the 15 s
    # that the engine allows by default
    expect_within 14000
}

for case in $CASES; do
    case $case in
    [a-k]) ;;
    *) die "no case '$case'" ;;
    esac
    case_$case
done
stop_server
echo "== $failures checks failed"
[ $failures = 0 ]
