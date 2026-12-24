#!/usr/bin/env bash
# End-to-end test of the RDMA transport over software RDMA (rdma_rxe) in a VM.
#
# Builds xylem with `--features rdma` and this directory's server, an example
# of xylem-rdma, boots them in qemu and runs tests/rdma/guest.sh there as root. Exits 0 only if the guest
# reports that every case passed. Loads no module and changes no network
# setting on the host; without /dev/kvm the VM is emulated.
#
# Usage: tests/rdma/run.sh [CASE...]    (in the flake's devShell; default: all)
# Environment: RDMA_XYLEM (a built xylem to use instead, such as the flake's
# `rdma` package's), RDMA_PROFILE=release|dev (default release), RDMA_OUT (where
# the console log and the results go, default target/rdma-test),
# RDMA_TIMEOUT (seconds for the VM, default 900), CARGO_TARGET_DIR.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
PROFILE="${RDMA_PROFILE:-release}"
TARGET="$(realpath -m "${CARGO_TARGET_DIR:-target}")"
OUT="$(realpath -m "${RDMA_OUT:-$TARGET/rdma-test}")"
case "$PROFILE" in
release) BUILT="$TARGET/release" ;;
dev) BUILT="$TARGET/debug" ;;
*)
    echo "RDMA_PROFILE must be release or dev" >&2
    exit 2
    ;;
esac

for tool in cargo python3 cpio gzip qemu-system-x86_64 jq ip rdma tc; do
    if ! command -v "$tool" >/dev/null; then
        echo "$tool not found: run this in the flake's devShell (nix develop) on x86_64 Linux" >&2
        exit 1
    fi
done
for file in "${XYLEM_RDMA_KERNEL:-}" "${XYLEM_RDMA_MODULES:-}" "${XYLEM_RDMA_BUSYBOX:-}"; do
    if [[ ! -e "$file" ]]; then
        echo "XYLEM_RDMA_KERNEL, _MODULES or _BUSYBOX names no file ('$file'):" \
            "run this in the flake's devShell (nix develop) on x86_64 Linux" >&2
        exit 1
    fi
done

WORK="$(mktemp -d /tmp/xylem-rdma-e2e.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
rm -rf "$OUT"
mkdir -p "$OUT" "$WORK"/{bin,modules,proc,sys,dev,tmp,out,nix/store}

XYLEM="${RDMA_XYLEM:-}"
if [[ -z "$XYLEM" ]]; then
    echo "Building xylem (--features rdma, $PROFILE)..."
    cargo build --quiet --locked --profile "$PROFILE" --features rdma -p xylem-cli
    XYLEM="$BUILT/xylem"
fi
echo "Building the test server ($PROFILE)..."
cargo build --quiet --locked --profile "$PROFILE" --features verbs -p xylem-rdma --example server
echo "Testing $XYLEM"
cp "$XYLEM" "$WORK/xylem"
cp "$BUILT/examples/server" "$WORK/"

# crc32c_generic and crc32_generic: libcrc32c and rdma_rxe look them up by
# name when they load, which modules.dep doesn't say
python3 -I tests/rdma/modules.py "$XYLEM_RDMA_MODULES"/lib/modules/* "$WORK/modules" \
    virtio_pci 9pnet_virtio 9p crc32c_generic crc32_generic rdma_rxe ib_uverbs rdma_ucm veth \
    sch_netem
cp "$XYLEM_RDMA_BUSYBOX" "$WORK/bin/busybox"
cp tests/rdma/init "$WORK/init"
cp tests/rdma/guest.sh "$WORK/"
chmod +x "$WORK/init"
# The guest runs these from the host's /nix/store, which it mounts read-only
for tool in ip rdma tc jq; do
    ln -s "$(realpath "$(command -v "$tool")")" "$WORK/bin/$tool"
done
printf '%s\n' "$*" >"$WORK/cases"
(cd "$WORK" && find . | cpio -o -H newc --owner 0:0 --quiet | gzip -1) >"$WORK.initrd"
trap 'rm -rf "$WORK" "$WORK.initrd"' EXIT

if [[ -w /dev/kvm ]]; then
    ACCEL=(-accel kvm -cpu host)
else
    ACCEL=(-accel "tcg,thread=multi" -cpu max)
fi
echo "Booting the VM (${ACCEL[1]}); its console goes to $OUT/console.log"
STATUS=0
timeout -k 5 "${RDMA_TIMEOUT:-900}" qemu-system-x86_64 -M q35 "${ACCEL[@]}" -smp 4 -m 2048M \
    -nodefaults -no-user-config -nic none -display none -no-reboot \
    -kernel "$XYLEM_RDMA_KERNEL" -initrd "$WORK.initrd" \
    -append "console=ttyS0 quiet loglevel=4 panic=-1 mitigations=off" \
    -virtfs local,path=/nix/store,mount_tag=store,security_model=none,readonly=on,multidevs=remap \
    -virtfs "local,path=$OUT,mount_tag=out,security_model=none" \
    -serial "file:$OUT/console.log" || STATUS=$?
tr -d '\r' <"$OUT/console.log" | grep -aE '^(==|PASS|FAIL|GUEST)' || true
if [[ $STATUS != 0 ]]; then
    echo "FAILED: qemu exited with $STATUS (124: the VM ran out of time)" >&2
    exit 1
fi
if ! tr -d '\r' <"$OUT/console.log" | grep -aqx 'GUEST EXIT 0'; then
    echo "FAILED: the guest did not report success; see $OUT/console.log" >&2
    exit 1
fi
