#!/usr/bin/env bash
# Compares the ntcp transport with Linux's own TCP while frames get lost.
#
# Run it before a new ntcp pin is merged: tests without loss, and tests that
# only ask whether all requests were answered, pass with a stack that waits for
# its resend timer (200 ms) where Linux resends at once. This one fails.
#
# Runs in a fresh unprivileged user + network namespace, as tun_netns.sh does,
# so it needs no root and never touches the host's network. loss_vs_linux.py
# says what runs there, which limits decide and what they tolerate.
#
# Usage: tests/ntcp/loss_vs_linux.sh [--short]   (in the flake's devShell;
# builds first). --short runs two of the six cells.
# Environment: NTCP_SEED (default 1; another one gives other losses),
# CARGO_TARGET_DIR.
# Exit status: 0 passed, 1 failed (or the test itself broke), 3 could not judge
# (no pass). After 1 and 3 the logs of the cells concerned stay in /tmp; the
# last line names the place.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
if [[ $# -gt 1 || "${1:---short}" != "--short" ]]; then
    echo "usage: $0 [--short]" >&2
    exit 2
fi
# Cargo takes a relative CARGO_TARGET_DIR from where it runs, $ROOT below
TARGET_ROOT="$(cd "$ROOT" && realpath -m "${CARGO_TARGET_DIR:-target}")"

for tool in cargo cc unshare nsenter taskset ip tc python3 redis-server redis-cli; do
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

echo "Building xylem (--release --features ntcp) and lossy_wire.c..."
(cd "$ROOT" && cargo build --quiet --locked --release --features ntcp -p xylem-cli)
WORK="$(mktemp -d /tmp/xylem-loss-vs-linux.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
cc -O2 -Wall -Wextra -Werror "$HERE/lossy_wire.c" -o "$WORK/lossy_wire"

STATUS=0
# --kill-child and the PID namespace: everything in it ends with unshare, and
# unshare with this script, which a signal wakes from `wait`. The mount
# namespace is for /run, where ip keeps its named network namespaces
unshare --user --map-root-user --net --mount --pid --fork --kill-child --mount-proc \
    bash -c 'mount -t tmpfs tmpfs /run && exec python3 -I "$@"' bash \
    "$HERE/loss_vs_linux.py" "$TARGET_ROOT/release/xylem" "$WORK" "${NTCP_SEED:-1}" "$@" &
RUNS=$!
trap 'kill -KILL "$RUNS"; rm -rf "$WORK"' EXIT
wait "$RUNS" || STATUS=$?
trap 'rm -rf "$WORK"' EXIT
CELLS=("$WORK"/cell*)
if [[ ("$STATUS" == 1 || "$STATUS" == 3) && -d "${CELLS[0]}" ]]; then
    trap - EXIT
    echo "logs: $WORK"
fi
exit "$STATUS"
