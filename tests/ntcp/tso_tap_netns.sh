#!/usr/bin/env bash
# End-to-end test of ntcp.dpdk.tcp_segmentation (TSO) over a TAP device.
#
# Runs in a fresh unprivileged user + network namespace, as tun_netns.sh does.
# xylem drives the TAP device xtap0 through DPDK's net_tap and sends Redis SETs
# of 100,000 random bytes to a small server on the kernel's side, which hashes
# each value. Three runs:
#
#   refused  net_tap as it is, with the key: ntcp gets no TSO from it, so xylem
#            must fail at start and name the key.
#   off      without the key: no segment to split reaches the port, and the
#            result file has no tcp_segmentation.
#   on       with the key: segments longer than a frame reach the port, and the
#            result file counts them.
#
# The runs "on" and "off" use the same seed, so the server must have received
# the same value under each key.
#
# No virtual device of DPDK 26.03 passes ntcp's check for TSO. net_tap comes
# closest; tso_tap.c, linked into the xylem of this test alone, answers the one
# query it lacks and orders the setup of its queues. ntcp's segments are not
# touched: net_tap splits them in software (rte_gso). How a NIC splits them and
# how fast it does, this cannot show.
#
# Frames can get lost here through a fault of DPDK, not of xylem or ntcp, which
# leave the TCP checksum to the device. net_tap computes it with DPDK's
# rte_raw_cksum_mbuf (lib/net/rte_cksum.h, seen in 26.03), whose sum is wrong
# for nearly every frame with data split between two buffers at an odd byte: it
# cuts the 32-bit sum to 16 bits before the byte swap and loses the carries.
# The kernel drops such a frame and ntcp sends it again, so the test can still
# pass. It shows as retransmitted_segments in the result file's ntcp_counters
# and as InCsumErrors in the namespace's /proc/net/snmp; if the latter is 0,
# retransmissions have another cause, such as a loss probe.
#
# Usage: tests/ntcp/tso_tap_netns.sh   (in the flake's devShell; builds first)
# Environment: NTCP_DURATION (default 2s), CARGO_TARGET_DIR.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
DURATION="${NTCP_DURATION:-2s}"
# Cargo takes a relative CARGO_TARGET_DIR from where it runs, $ROOT below
TARGET_ROOT="$(cd "$ROOT" && realpath -m "${CARGO_TARGET_DIR:-target}")"
XYLEM="$TARGET_ROOT/tso-tap/xylem"

if [[ "${1:-}" != "--inside" ]]; then
    for tool in cargo cc pkg-config sha256sum unshare ip python3; do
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
    echo "Building xylem (--features ntcp-dpdk) with tso_tap.c..."
    mkdir -p "$TARGET_ROOT/tso-tap"
    rm -f "$TARGET_ROOT/tso-tap/"*
    # Cargo does not look into the object it links: name it after its source,
    # so that a changed one is linked again
    OBJECT="$TARGET_ROOT/tso-tap/tso_tap-$(sha256sum "$HERE/tso_tap.c" | cut -c1-16).o"
    # shellcheck disable=SC2046 # the flags are words
    cc -O1 -Wall -Wextra -Werror $(pkg-config --cflags libdpdk) -c "$HERE/tso_tap.c" -o "$OBJECT"
    (cd "$ROOT" && cargo rustc --quiet --locked -p xylem-cli --features ntcp-dpdk --bin xylem -- \
        -C "link-arg=$OBJECT" -C link-arg=-Wl,--wrap=rte_eth_tx_queue_info_get \
        -C link-arg=-Wl,--wrap=rte_eth_rx_queue_setup,--wrap=rte_eth_tx_queue_setup)
    # Not left where a build of xylem belongs; the next one links it again
    mv "$TARGET_ROOT/debug/xylem" "$XYLEM"
    NTCP_PARENT_NETNS="$(readlink /proc/self/ns/net)"
    export NTCP_PARENT_NETNS
    exec unshare --user --map-root-user --net "$0" --inside
fi

# ---- inside the namespace --------------------------------------------------

if [[ "$(readlink /proc/self/ns/net)" == "${NTCP_PARENT_NETNS:-}" ]]; then
    echo "refusing to run: not in a new network namespace" >&2
    exit 1
fi

WORK="$(mktemp -d /tmp/xylem-tso-tap.XXXXXX)"
SERVER=
cleanup() {
    if [[ -n "$SERVER" ]]; then
        kill "$SERVER" 2>/dev/null || true
        wait "$SERVER" 2>/dev/null || true
    fi
    rm -rf "$WORK"
}
trap cleanup EXIT

ip link set lo up
# net_tap opens the device with a queue of its own; made before, it already
# has the kernel's address when xylem connects
ip tuntap add dev xtap0 mode tap multi_queue
if [[ -d /proc/sys/net/ipv6 ]]; then
    echo 1 >/proc/sys/net/ipv6/conf/xtap0/disable_ipv6
fi
ip addr add 10.75.0.1/24 dev xtap0
ip link set xtap0 mtu 1500 up

cat >"$WORK/server.py" <<'EOF'
"""Answer Redis SETs, and write each key's value length and hash at SIGTERM"""
import hashlib, json, signal, socket, sys, threading

values = {}

def serve(conn):
    stream = conn.makefile("rb", buffering=1 << 20)
    def bulk():
        size = stream.readline()
        assert size[:1] == b"$" and size[-2:] == b"\r\n", size[:40]
        data = stream.read(int(size[1:]) + 2)
        # The client ends its run in the middle of a request
        if len(data) < int(size[1:]) + 2:
            raise EOFError
        assert data[-2:] == b"\r\n", data[-40:]
        return data[:-2]
    try:
        while line := stream.readline():
            assert line == b"*3\r\n", line[:40]
            command, key, value = bulk(), bulk(), bulk()
            assert command == b"SET", command
            entry = [len(value), hashlib.sha256(value).hexdigest()]
            assert values.setdefault(key.decode(), entry) == entry, key
            conn.sendall(b"+OK\r\n")
    except (EOFError, ConnectionError):
        pass
    except Exception as error:
        values["error"] = repr(error)

def stop(*_):
    with open(sys.argv[1], "w") as out:
        json.dump(values, out)
    sys.exit(0)

signal.signal(signal.SIGTERM, stop)
listener = socket.create_server(("10.75.0.1", 6379))
# net_tap counts the Ethernet header into the MTU when it splits a segment, and
# never takes one to split into frames of the full 1500 bytes: ask for shorter
listener.setsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1360)
print("ready", flush=True)
while True:
    threading.Thread(target=serve, args=(listener.accept()[0],), daemon=True).start()
EOF

CPU="$(python3 -c 'import os; print(max(os.sched_getaffinity(0)))')"

# run NAME KEY: KEY is a line for [ntcp.dpdk]; sets STATUS
run() {
    local name=$1 key=$2
    cat >"$WORK/$name.toml" <<EOF
[experiment]
name = "$name"
duration = "$DURATION"
seed = 7

[[traffic_groups]]
name = "set"
protocol = "redis"
target = "10.75.0.1:6379"
transport = "ntcp"
threads = [$CPU]
connections_per_thread = 4
max_pending_per_connection = 1
traffic_policy = { type = "closed-loop" }

[traffic_groups.protocol_config]
keys = { strategy = "sequential", start = 0, value_size = 100000 }
operations = { strategy = "fixed", operation = "set" }
random_data = true

[ntcp]
backend = "dpdk"
mtu = 1500

[ntcp.dpdk]
device = "net_tap0,iface=xtap0"
eal_args = ["--in-memory", "--no-huge", "-m", "512", "--file-prefix=tso-tap-$$"]
local_ips = ["10.75.0.2"]
prefix_len = 24
$key

[output]
format = "json"
file = "$WORK/$name.json"
EOF
    python3 "$WORK/server.py" "$WORK/$name.values" >"$WORK/$name.server" 2>&1 &
    SERVER=$!
    for _ in $(seq 50); do
        if grep -q ready "$WORK/$name.server"; then break; fi
        sleep 0.1
    done
    STATUS=0
    XYLEM_TSO_TAP_REPORT="$WORK/$name.port" XDG_RUNTIME_DIR="$WORK" \
        timeout -k 5 60 "$XYLEM" -P "$WORK/$name.toml" >"$WORK/$name.log" 2>&1 || STATUS=$?
    kill "$SERVER"
    wait "$SERVER" || true
    SERVER=
}

fail() {
    echo "FAILED: $1" >&2
    tail -n 25 "$WORK/$2.log" >&2
    exit 1
}

run refused "tcp_segmentation = true"
if [[ "$STATUS" == 0 || -e "$WORK/refused.json" ]]; then
    fail "xylem ran without the TSO it was asked for" refused
fi
grep -q 'ntcp.dpdk.tcp_segmentation is true, but DPDK port net_tap0,iface=xtap0 offers ntcp no' \
    "$WORK/refused.log" || fail "the refusal does not name the key" refused
echo "refused  exit $STATUS: $(grep -o 'ntcp.dpdk.tcp_segmentation is true.*' "$WORK/refused.log" | head -1)"

export XYLEM_TSO_TAP=1
run off ""
[[ "$STATUS" == 0 ]] || fail "exit status $STATUS without TSO" off
run on "tcp_segmentation = true"
[[ "$STATUS" == 0 ]] || fail "exit status $STATUS with TSO" on

python3 - "$WORK" <<'EOF' || exit 1
import json, sys
work = sys.argv[1]
def load(name):
    with open(f"{work}/{name}") as f:
        return json.load(f)
problems, values = [], {}
# An Ethernet frame of the MTU
FRAME = 1500 + 14
for name in ("off", "on"):
    result, port, values[name] = load(f"{name}.json"), load(f"{name}.port"), load(f"{name}.values")
    [worker] = result["worker_threads"]
    tso = worker["ntcp_counters"].get("tcp_segmentation")
    print(f"{name:<8} {result['global']['total_requests']} requests, result file: "
          f"tcp_segmentation {json.dumps(tso)}, port: {json.dumps(port)}")
    if result["global"]["total_requests"] == 0:
        problems.append(f"{name}: no requests completed")
    if port["longest_frame"] > FRAME:
        problems.append(f"{name}: a frame of {port['longest_frame']} bytes without TSO")
    if name == "off" and (tso is not None or port["segments"]):
        problems.append("off: TSO was on")
    if name == "on":
        if not tso or not tso["aggregates"] or tso["refused"]:
            problems.append("on: the result file does not show TSO")
        if port["longest_segment"] <= FRAME:
            problems.append("on: no segment longer than a frame reached the port")
        if tso and port["segments"] < tso["aggregates"]:
            problems.append("on: the port got fewer segments than the result file counts")
    if "error" in values[name]:
        problems.append(f"{name}: the server read {values[name].pop('error')}")
    if any(size != 100_000 for size, _ in values[name].values()):
        problems.append(f"{name}: a value of another length")
common = values["off"].keys() & values["on"].keys()
differ = [key for key in common if values["off"][key] != values["on"][key]]
print(f"values   {len(common)} keys in both runs, {len(differ)} differ")
if len(common) < 20:
    problems.append("too few keys to compare")
if differ:
    problems.append(f"values differ: {sorted(differ)[:5]}")
if len({digest for _, digest in values["on"].values()}) < len(values["on"]):
    problems.append("the values repeat, so they would not show a mix-up")
if problems:
    print("FAILED", *problems, sep="\n    ")
    sys.exit(1)
EOF
echo "passed"
