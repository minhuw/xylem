#!/usr/bin/env bash
# Checks that libzmq takes every chunk of its command queues from
# posix_memalign, never from malloc.
#
# A chunk of yqueue_t<command_t, 16> holds 16 command_t, which are 64-byte
# aligned, and malloc returns 16-byte aligned memory: an aligned AVX store into
# a malloc'ed chunk faults. yqueue_t calls posix_memalign only with
# HAVE_POSIX_MEMALIGN, which .cargo/config.toml gives libzmq's compile. The
# check reads the disassembly of each function that allocates such a chunk
# (the 0x440-byte chunk allocation is inlined into each) and fails if one
# calls malloc or does not call posix_memalign.
#
# Usage: tests/zmq/command_chunks.sh BINARY...   (objdump from PATH)
set -euo pipefail

[ $# -gt 0 ] || { echo "usage: $0 BINARY..." >&2; exit 2; }

functions=(
    _ZN3zmq9mailbox_tC1Ev                            # mailbox_t::mailbox_t()
    _ZN3zmq9mailbox_t4sendERKNS_9command_tE          # mailbox_t::send
    _ZN3zmq14mailbox_safe_tC1EPNS_7mutex_tE          # mailbox_safe_t::mailbox_safe_t
    _ZN3zmq14mailbox_safe_t4sendERKNS_9command_tE    # mailbox_safe_t::send
    _ZN3zmq7ypipe_tINS_9command_tELi16EE5writeERKS1_b # ypipe_t<command_t, 16>::write
)

failed=0
for binary in "$@"; do
    for function in "${functions[@]}"; do
        asm=$(objdump -d --no-show-raw-insn --disassemble="$function" "$binary")
        if ! grep -qE '^[0-9a-f]+ <' <<<"$asm"; then
            echo "FAIL $binary: no function $function" >&2
            failed=1
            continue
        fi
        memalign=$(grep -cE 'call +[0-9a-f]+ <posix_memalign@plt>' <<<"$asm" || true)
        malloc=$(grep -cE 'call +[0-9a-f]+ <malloc@plt>' <<<"$asm" || true)
        if [ "$memalign" -gt 0 ] && [ "$malloc" -eq 0 ]; then
            result=ok
        else
            result=FAIL
            failed=1
        fi
        echo "$result $binary $function: posix_memalign@plt $memalign, malloc@plt $malloc"
    done
done
exit $failed
