# Agent rules for xylem

- Keep transport and application protocol separate: `xylem-protocols` never depends on `xylem-transport` or branches on the transport, and transports never parse protocol bytes; extend the `Protocol` trait (`xylem-common/src/protocol.rs`) or the worker generically instead.
- Dev and test tools come from the flake's devShell (`nix develop`); scripts and tests must not rely on host-installed tools, only on host features Nix can't provide (kernel features, sudo rights, the Docker daemon).
- Before merging a new ntcp pin, run `just test-ntcp-loss` on a quiet machine; only `PASSED` counts, `CAN'T JUDGE` does not.
