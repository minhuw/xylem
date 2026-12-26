#!/usr/bin/env bash
# End-to-end test of the ntcp transport over a TUN device.
#
# Runs in a fresh unprivileged user + network namespace (`unshare -rn`), so it
# needs no root and never touches the host's network: the namespace, its TUN
# devices and every process vanish when the script exits.
#
# Inside the namespace:
#   ntcp0  10.73.0.1/24 (kernel)  <->  10.73.0.2 (ntcp, thread 0)
#   ntcp1  10.74.0.1/24 (kernel)  <->  10.74.0.2 (ntcp, thread 1)
# xylem-echo-server listens on 0.0.0.0:9999. Each scenario runs xylem with
# the xylem-echo protocol in closed loop, once over ntcp and once over kernel
# TCP, and prints throughput and p50/p99 from the JSON results. A run fails
# if it completes no requests, exits non-zero or logs a warning or error
# (xylem logs to stdout; both stdout and stderr are checked). Worker threads
# take the first two CPUs this script may run on, so pinning them never
# warns.
#
# nginx listens on 0.0.0.0:8080 and 8081 for the scenarios with one request per
# connection (`Connection: close`), in closed loop and with Poisson arrivals
# and group dispatch. They fail if a request fails or if ntcp closes more
# than 1% of its connections before the server, which would hold their ports
# in TIME-WAIT. They print how often the connections wrapped each thread's
# 28,232 ephemeral ports. How punctual the sends were and how many segments
# the server retransmitted depend on the host's load, so neither fails them.
#
# Usage: tests/ntcp/tun_netns.sh            (builds, then runs all scenarios)
# Environment: NTCP_PROFILE=release|dev (default release), NTCP_DURATION
# (default 3s), NTCP_CONNECTIONS (per thread, default 4), NTCP_CLOSE_RATE
# (Poisson requests per second over both threads, default 2000),
# CARGO_TARGET_DIR.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PROFILE="${NTCP_PROFILE:-release}"
DURATION="${NTCP_DURATION:-3s}"
CONNECTIONS="${NTCP_CONNECTIONS:-4}"
CLOSE_RATE="${NTCP_CLOSE_RATE:-2000}"
PORT=9999
# One per ntcp scenario: nginx closes first and so keeps each connection in
# TIME-WAIT for 60 s, in which the kernel refuses some SYNs that another
# ntcp run sends from the same port to the same server port
HTTP_PORTS=(8080 8081)
# Cargo takes a relative CARGO_TARGET_DIR from where it runs, $ROOT below
TARGET_ROOT="$(cd "$ROOT" && realpath -m "${CARGO_TARGET_DIR:-target}")"
case "$PROFILE" in
release) TARGET_DIR="$TARGET_ROOT/release" ;;
dev) TARGET_DIR="$TARGET_ROOT/debug" ;;
*)
    echo "NTCP_PROFILE must be release or dev" >&2
    exit 2
    ;;
esac

if [[ "${1:-}" != "--inside" ]]; then
    for tool in cargo unshare ip python3 nginx; do
        if ! command -v "$tool" >/dev/null; then
            echo "$tool not found: run this in the flake's devShell (nix develop)" >&2
            exit 1
        fi
    done
    if ! unshare --user --map-root-user --net true; then
        echo "cannot create an unprivileged user + network namespace;" \
            "the kernel must allow them (user.max_user_namespaces," \
            "kernel.unprivileged_userns_clone, AppArmor's" \
            "kernel.apparmor_restrict_unprivileged_userns)" >&2
        exit 1
    fi
    if [[ ! -c /dev/net/tun ]]; then
        echo "/dev/net/tun is missing: the kernel needs TUN support" >&2
        exit 1
    fi
    echo "Building xylem (--features ntcp) and xylem-echo-server ($PROFILE)..."
    (cd "$ROOT" && cargo build --quiet --profile "$PROFILE" --features ntcp \
        -p xylem-cli -p xylem-echo-server)
    export NTCP_PARENT_NETNS
    NTCP_PARENT_NETNS="$(readlink /proc/self/ns/net)"
    exec unshare --user --map-root-user --net "$0" --inside
fi

# ---- inside the namespace --------------------------------------------------

if [[ "$(readlink /proc/self/ns/net)" == "${NTCP_PARENT_NETNS:-}" ]]; then
    echo "refusing to run: not in a new network namespace" >&2
    exit 1
fi

XYLEM="$TARGET_DIR/xylem"
ECHO="$TARGET_DIR/xylem-echo-server"
WORK="$(mktemp -d /tmp/xylem-ntcp-e2e.XXXXXX)"
SERVER_PIDS=()
cleanup() {
    for pid in "${SERVER_PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    rm -rf "$WORK"
}
trap cleanup EXIT

ip link set lo up
for i in 0 1; do
    # `ip tuntap add` creates IFF_TUN | IFF_NO_PI, as Tun::open requires
    ip tuntap add dev "ntcp$i" mode tun
    # Else the kernel sends a router solicitation into the device when ntcp
    # opens it, which ntcp's IPv4-only endpoint discards
    if [[ -d /proc/sys/net/ipv6 ]]; then
        echo 1 >"/proc/sys/net/ipv6/conf/ntcp$i/disable_ipv6"
    fi
    ip addr add "10.7$((3 + i)).0.1/24" dev "ntcp$i"
    ip link set "ntcp$i" mtu 1500 up
done

"$ECHO" --bind 0.0.0.0 --port "$PORT" --threads 2 >"$WORK/echo.log" 2>&1 &
SERVER_PIDS+=($!)

mkdir "$WORK/www"
echo ok >"$WORK/www/index.html"
cat >"$WORK/nginx.conf" <<EOF
daemon off;
# The namespace maps no other user
user root root;
worker_processes 2;
pid $WORK/nginx.pid;
error_log $WORK/nginx.log;
events { worker_connections 1024; }
http {
    access_log off;
    client_body_temp_path $WORK/body;
    proxy_temp_path $WORK/proxy;
    fastcgi_temp_path $WORK/fastcgi;
    uwsgi_temp_path $WORK/uwsgi;
    scgi_temp_path $WORK/scgi;
    server {
        listen 0.0.0.0:${HTTP_PORTS[0]} reuseport;
        listen 0.0.0.0:${HTTP_PORTS[1]} reuseport;
        root $WORK/www;
    }
}
EOF
nginx -e "$WORK/nginx.log" -c "$WORK/nginx.conf" &
SERVER_PIDS+=($!)

for port in "$PORT" "${HTTP_PORTS[@]}"; do
    for _ in $(seq 50); do
        if (exec 3<>"/dev/tcp/10.73.0.1/$port") 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
done
kill -0 "${SERVER_PIDS[@]}"

# xylem pins thread N to CPU N: use CPUs this process may run on
read -r CPU0 CPU1 < <(python3 -c 'import os; print(*sorted(os.sched_getaffinity(0))[:2])')
if [[ -z "${CPU1:-}" ]]; then
    echo "need at least two CPUs in the affinity mask" >&2
    exit 1
fi

# profile NAME TRANSPORT THREADS TARGET_IP
profile() {
    local name=$1 transport=$2 threads=$3 target=$4
    cat <<EOF
[experiment]
name = "$name"
duration = "$DURATION"

[[traffic_groups]]
name = "echo"
protocol = "xylem-echo"
target = "$target:$PORT"
transport = "$transport"
threads = $threads
connections_per_thread = $CONNECTIONS
max_pending_per_connection = 1
traffic_policy = { type = "closed-loop" }

$(common_sections "$name")
EOF
}

# close_profile NAME TRANSPORT PORT POLICY: one request per connection
close_profile() {
    local name=$1 transport=$2 port=$3 policy=$4
    cat <<EOF
[experiment]
name = "$name"
duration = "$DURATION"

[validity]
enabled = false

[[traffic_groups]]
name = "http"
protocol = "http"
target = "10.73.0.1:$port"
transport = "$transport"
threads = [$CPU0, $CPU1]
connections_per_thread = $CONNECTIONS
max_pending_per_connection = 1
max_requests_per_connection = 1
traffic_policy = $policy
protocol_config = { method = "GET", path = "/index.html", host = "nginx", keep_alive = false }

$(common_sections "$name")
EOF
}

# common_sections NAME: the ntcp endpoints and the output file
common_sections() {
    cat <<EOF
[ntcp]
backend = "tun"
mtu = 1500
endpoints = [
    { ifname = "ntcp0", local_ip = "10.73.0.2" },
    { ifname = "ntcp1", local_ip = "10.74.0.2" },
]

[output]
format = "json"
file = "$WORK/$1.json"
EOF
}

FAILED=0
# run NAME TRANSPORT THREADS NTCP_ENDPOINTS [RTO_MIN_MS [RETAINED_RECEIVE_PACKETS]]
run() {
    local name=$1 transport=$2 threads=$3 endpoints=$4 rto_min_ms=${5:-} places=${6:-}
    profile "$name" "$transport" "$threads" 10.73.0.1 >"$WORK/$name.toml"
    # Keep only as many endpoints as threads run ntcp
    if [[ "$endpoints" == 1 ]]; then
        sed -i '/ntcp1/d' "$WORK/$name.toml"
    fi
    if [[ -n "$rto_min_ms" ]]; then
        sed -i "s/^backend = \"tun\"\$/&\nrto_min_ms = $rto_min_ms/" "$WORK/$name.toml"
    fi
    if [[ -n "$places" ]]; then
        sed -i "s/^backend = \"tun\"\$/&\nretained_receive_packets = $places/" "$WORK/$name.toml"
    fi
    local status=0
    "$XYLEM" -P "$WORK/$name.toml" >"$WORK/$name.out" 2>"$WORK/$name.err" || status=$?
    python3 - "$name" "$status" "$rto_min_ms" "$transport" "$places" "$CONNECTIONS" \
        "$WORK/$name.json" "$WORK/$name.out" "$WORK/$name.err" <<'EOF' || FAILED=1
import json, re, sys
name, status, rto_min_ms, transport, places, connections, result, logs = (
    sys.argv[1], int(sys.argv[2]), *sys.argv[3:8], sys.argv[8:])
problems = []
warnings = []
for log in logs:
    with open(log) as f:
        warnings += [l.rstrip() for l in f if re.search(r"\b(WARN|ERROR)\b", l)]
if status != 0:
    problems.append(f"exit status {status}")
if warnings:
    problems.append(f"{len(warnings)} warning/error log line(s)")
try:
    with open(result) as f:
        results = json.load(f)
    g = results["global"]
    # Named only when the profile sets it
    expected = {"ntcp_rto_min_ms": int(rto_min_ms)} if rto_min_ms else {}
    named = {k: v for k, v in results["experiment"].items() if k == "ntcp_rto_min_ms"}
    if named != expected:
        problems.append(f"results name {named}, not {expected}")
    # Each thread's places for waiting packets, the profile's or ntcp's own.
    # TUN has no RX descriptors, and kernel TCP neither
    expected = {"retained_receive_packets": int(places or int(connections) + 1)}
    for thread in results["worker_threads"]:
        counters = thread.get("ntcp_counters", {})
        named = {k: v for k, v in counters.items() if k in ("rx_desc", "retained_receive_packets")}
        if named != (expected if transport == "ntcp" else {}):
            problems.append(f"thread {thread['thread_id']} names {named}, not {expected}")
except Exception as e:
    g = None
    problems.append(f"no JSON results ({e})")
if g is not None and g["total_requests"] == 0:
    problems.append("no requests completed")
if g is not None:
    lat = g["latency"]
    print(f"{name:<14} {g['total_requests']:>10} req  {g['throughput_rps']:>11.0f} req/s  "
          f"p50 {lat['p50_us']:>8.1f} us  p99 {lat['p99_us']:>8.1f} us")
if problems:
    print(f"{name}: FAILED: {'; '.join(problems)}")
    for line in warnings[:10]:
        print("   ", line)
    if status != 0:
        for log in logs:
            with open(log) as f:
                print(f"    {log} tail:", *f.readlines()[-10:], sep="\n    ")
    sys.exit(1)
EOF
}

# run_close NAME TRANSPORT PORT POLICY
run_close() {
    local name=$1 transport=$2 port=$3 policy=$4 status=0
    close_profile "$name" "$transport" "$port" "$policy" >"$WORK/$name.toml"
    "$XYLEM" -P "$WORK/$name.toml" >"$WORK/$name.out" 2>&1 || status=$?
    python3 - "$name" "$transport" "$status" "$WORK/$name.json" "$WORK/$name.out" <<'EOF' || FAILED=1
import json, re, sys
name, transport, status, result, log = sys.argv[1:]
with open(log) as f:
    lines = f.read().splitlines()
problems = [] if status == "0" else [f"exit status {status}"]
problems += [l for l in lines if re.search(r"\bERROR\b", l)]
try:
    with open(result) as f:
        g = json.load(f)["global"]
except Exception as e:
    print(f"{name}: FAILED: no JSON results ({e})", *problems, *lines[-10:], sep="\n    ")
    sys.exit(1)
total, requests = g["total_requests"], g["requests"]
if total == 0:
    problems.append("no requests completed")
problems += [f"{requests[k]} requests {k}" for k in ("failed", "timed_out", "errors") if requests[k]]
connects = g["latency_breakdown"]["connect_us"]
print(f"{name:<14} {total:>10} req  {g['throughput_rps']:>11.0f} req/s  "
      f"connect p50 {connects['p50_us']:>6.1f} us  p99 {connects['p99_us']:>8.1f} us")
if transport == "ntcp":
    threads = re.findall(r"ntcp \(([\d.]+)\): .* time_wait=(\d+) opened=(\d+)", "\n".join(lines))
    if len(threads) != 2:
        problems.append(f"{len(threads)} ntcp summary lines, not 2")
    for ip, time_wait, opened in threads:
        time_wait, opened = int(time_wait), int(opened)
        print(f"    {ip}: {opened} connections, {opened / 28232:.1f} port wraps, "
              f"{time_wait} closed before the server")
        if time_wait * 100 > opened:
            problems.append(f"{ip} closed {time_wait} of {opened} connections before the server")
if problems:
    print(f"{name}: FAILED", *problems, sep="\n    ")
    sys.exit(1)
EOF
}

echo
echo "xylem-echo, closed loop, $CONNECTIONS connections per thread, $DURATION"
echo "-------------------------------------------------------------------------------"
run ntcp-1thread ntcp "[$CPU0]" 1
run ntcp-rto-20ms ntcp "[$CPU0]" 1 20
run ntcp-256places ntcp "[$CPU0]" 1 "" 256
run tcp-1thread tcp "[$CPU0]" 1
run ntcp-2threads ntcp "[$CPU0, $CPU1]" 2
run tcp-2threads tcp "[$CPU0, $CPU1]" 2

echo
echo "HTTP against nginx, one request per connection, $CONNECTIONS connections per thread, $DURATION"
echo "-------------------------------------------------------------------------------"
run_close ntcp-close ntcp "${HTTP_PORTS[0]}" '{ type = "closed-loop" }'
run_close tcp-close tcp "${HTTP_PORTS[0]}" '{ type = "closed-loop" }'
run_close ntcp-poisson ntcp "${HTTP_PORTS[1]}" "{ type = \"poisson\", rate = $CLOSE_RATE, dispatch = \"group\" }"

if [[ "$FAILED" != 0 ]]; then
    echo "FAILED" >&2
    exit 1
fi
echo "PASSED"
