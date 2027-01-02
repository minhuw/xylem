{
  description = "Xylem - A simple, high-performance latency measurement tool for single-machine deployments";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    flake-utils.url = "github:numtide/flake-utils";
    # The DPDK SDK of the `ntcp-dpdk` feature, from the ntcp commit that
    # xylem-transport/Cargo.toml pins; built from this flake's nixpkgs
    ntcp = {
      url = "github:minhuw/ntcp/b1f8af2a44320e14ec55b73cb12886b1569bbedb";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    # Stackbench's build rule (deps/libs/native) and provenance gates
    # (tests/provenance), imported as files: xylem never evaluates its flake
    stackbench = {
      url = "github:rhea-io/stackbench/37dd39bad4e6367c0409f063e105ba16f127a45a";
      flake = false;
    };
  };

  outputs = { self, nixpkgs, rust-overlay, flake-utils, ntcp, stackbench }:
    # nixpkgs unstable no longer supports x86_64-darwin
    flake-utils.lib.eachSystem [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ] (system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs {
          inherit system overlays;
        };

        # Rust toolchain with specific components
        rustToolchain = pkgs.rust-bin.stable.latest.default.override {
          extensions = [ "rust-src" "rust-analyzer" "clippy" "rustfmt" "llvm-tools-preview" ];
        };

        # Build inputs for the project; on macOS the stdenv's default SDK
        # provides the system frameworks
        buildInputs = with pkgs; [
          openssl
          pkg-config
        ];

        nativeBuildInputs = with pkgs; [
          pkg-config
          protobuf # Required for evalsync's prost-build
        ];

        # The build rule of every measured binary, stackbench's: -O3, the CPU
        # march and no compiler hardening. Its stdenv appends -march=<march>
        # to every C compile, has hardeningDisable "all", and its compiler
        # wrapper's hook fails any compile whose command line still has a
        # hardening flag; its rustflags give rustc -C target-cpu=<march>.
        # Packages target the build host (march "native") unless they name
        # a CPU (a -march / rustc target-cpu name, as in lib.packagesFor).
        # Linux only: the macOS package keeps nixpkgs' stdenv, whatever march.
        buildRule = march: rec {
          native = import "${stackbench}/deps/libs/native" { inherit pkgs march; };
          releaseStdenv = if pkgs.stdenv.hostPlatform.isLinux then native.stdenv pkgs.stdenv else pkgs.stdenv;

          # nixpkgs' Cargo build and check hooks hand cc-rs (shim.c and
          # xylem-transport's C) and rustc's linker the C compilers of pkgs.rust's
          # stdenv and of pkgsBuildHost's, nixpkgs' own: cc-rs takes HOST_CC when
          # the target is the host. The release stdenv's instead: a copy of
          # stackbench's (stacks/ntcp/default.nix:26-43 at 68a80447), which the
          # hardening gate checks, as it fails a compiler outside the hook
          rustEnv = {
            inherit ((pkgs.callPackage "${pkgs.path}/pkgs/build-support/rust/lib" {
              stdenv = releaseStdenv;
              pkgsBuildHost = pkgs.pkgsBuildHost // { stdenv = releaseStdenv; };
            })) envVars;
          };
          rustPlatform = (pkgs.makeRustPlatform {
            cargo = rustPackageToolchain;
            rustc = rustPackageToolchain;
            stdenv = releaseStdenv;
          }).overrideScope (_: prev: {
            cargoBuildHook = prev.cargoBuildHook.override { rust = rustEnv; };
            cargoCheckHook = prev.cargoCheckHook.override { rust = rustEnv; };
          });

          # rustc's target CPU, with frame pointers kept for stack sampling
          # (setting RUSTFLAGS replaces cargoSetupHook's config)
          rustflags = pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
            RUSTFLAGS = "${native.rustflags} -Cforce-frame-pointers=yes";
          };
        };
        inherit (buildRule "native") rustPlatform;

        queryLib = import ./query.nix { inherit (pkgs) lib; };
        planPython = pkgs.python3.withPackages (ps: [ ps.tomli-w ]);
        installPlan = ''
          install -Dm755 ${./tools/xylem_plan.py} $out/bin/xylem-plan
          substituteInPlace $out/bin/xylem-plan \
            --replace-fail '#!/usr/bin/env python3' '#!${planPython}/bin/python3 -IB'
        '';

        # xylem built by the build rule at march
        packagesFor = march:
          let rule = buildRule march; in
          {
            default = rule.rustPlatform.buildRustPackage (commonPackage // rule.rustflags // {
              passthru = (commonPackage.passthru or { }) // {
                query = queryLib.makeQuery {
                  variant = "default";
                  features = [ "evalsync" ];
                };
              };
            });
          };

        # The DPDK and the libraries that `pkg-config --static libdpdk` names,
        # for the `ntcp-dpdk` feature; rdma-core also serves the `ntcp-mlx5`
        # feature (libmlx5, libibverbs). ntcp builds it for x86_64-linux only,
        # so `--all-features` builds need that system.
        dpdkInputsFor = dpdk: zlib: pkgs.lib.optionals (system == "x86_64-linux") [
          dpdk
          pkgs.rdma-core
          pkgs.elfutils
          pkgs.intel-ipsec-mb
          pkgs.jansson
          pkgs.libnl
          pkgs.libpcap
          pkgs.numactl
          pkgs.openssl
          # zlib.pc's libdir is the static output, so the link takes libz.a
          # into the binary (DPDK's compress_zlib and bnx2x refer to it)
          zlib
          pkgs.zstd
        ];

        # Both ConnectX paths in one binary. The profile's `ntcp.backend`
        # selects DPDK's mlx5 PMD or ntcp's own mlx5 driver.
        ntcpDpdkFor = march:
          let
            rule = buildRule march;
            stdenv = rule.releaseStdenv;
            zlib = pkgs.zlib.override { inherit stdenv; };
            sdk = ntcp.packages.${system};
            # libdpdk.pc passes -march to the shim. For a named CPU start
            # from the SDK without the native setup hook and update the
            # metadata that ntcp captures before the machine override.
            dpdk =
              if march == "native" then sdk.dpdk-mlx5.override { inherit stdenv; }
              else
                (sdk.dpdk-mlx5-nehalem.override {
                  inherit stdenv zlib;
                  machine = march;
                }).overrideAttrs (old: {
                  outputs = old.outputs ++ [ "bin" ];
                  propagatedBuildOutputs = [ ];
                  passthru = old.passthru // {
                    stackbenchDpdk = old.passthru.stackbenchDpdk // { machine = march; };
                  };
                });
            inputs = dpdkInputsFor dpdk zlib;
          in
          {
            inherit inputs;
            package = rule.rustPlatform.buildRustPackage (commonPackage // rule.rustflags // {
              buildFeatures = [ "xylem-cli/evalsync" "xylem-cli/ntcp-dpdk" "xylem-cli/ntcp-mlx5" ];
              buildInputs = buildInputs ++ inputs;
              passthru = (commonPackage.passthru or { }) // {
                query = queryLib.makeQuery {
                  variant = if march == "native" then "ntcp-dpdk" else "ntcp-dpdk-${march}";
                  features = [ "evalsync" "ntcp-dpdk" "ntcp-mlx5" ];
                };
              };
            });
          };

        # The VM of tests/rdma: software RDMA needs kernel modules and locked
        # memory that no test may ask of its host. The kernel is only booted
        # in the VM; its modules are a separate output.
        rdmaTestKernel = pkgs.linux_6_12;

        # The package is built with upstream Rust, whose prebuilt standard library has line tables
        # (nixpkgs' rustc builds it without), so profilers can resolve std code to source lines.
        rustVersion = "1.99.1";
        rustPackageToolchain = pkgs.rust-bin.stable.${rustVersion}.minimal;

        # Sources that standard library was compiled from: library/ and the crates its Cargo.lock
        # takes from vendor/, except the Windows-only ones, which no Unix build compiles. Its DWARF
        # paths are /rustc/<commit>/library/... and /rust/deps/<crate>-<version>/...
        rustSrcTop = "rustc-${rustVersion}-src";
        rustSrcTarball = pkgs.fetchurl {
          url = "https://static.rust-lang.org/dist/${rustSrcTop}.tar.xz";
          sha256 = "6451598a99e77f07571960f6b21d577399d3a30f33e80cbd2e3a4aae6535d265";
        };
        rustStdSrc = pkgs.runCommand "rust-std-src-${rustVersion}" { } ''
          tar -tJf ${rustSrcTarball} > members
          mkdir -p $out
          tar -xJf ${rustSrcTarball} -C $out ${rustSrcTop}/library
          # Registry packages of std's lockfile, as cargo vendor --versioned-dirs names them, without
          # windows-sys, windows-targets and the windows_<target> import libraries
          awk -F '"' '/^name = /{n=$2} /^version = /{v=$2} /^source = "registry/{print n "-" v}' \
            $out/${rustSrcTop}/library/Cargo.lock | grep -vE '^windows[-_]' | sort -u > crates
          grep -oE '^${rustSrcTop}/vendor/[^/]+/' members | sort -u > vendored
          grep -F -f <(sed 's|.*|${rustSrcTop}/vendor/&/|' crates) -x vendored > needed
          echo "$(wc -l < needed) of $(wc -l < crates) non-Windows crates of library/Cargo.lock are vendored"
          tar -xJf ${rustSrcTarball} -C $out $(sed 's|/$||' needed)
        '';

        # Shared package definition for xylem binaries
        commonPackage = {
          pname = "xylem";
          version = "0.1.0";

          src = ./.;

          cargoLock = {
            lockFile = ./Cargo.lock;
            # One hash covers every crate of a git repository at its pinned rev
            outputHashes = {
              "ntcp-native-0.0.1" = "sha256-QjjfXuPWzPd79lcqB6AYkG02ubUMVRRWKfdGobu5OcQ=";
            };
          };

          # Enable evalsync feature for coordinated benchmarking
          buildFeatures = [ "xylem-cli/evalsync" ];

          inherit buildInputs nativeBuildInputs;

          # Skip tests that require external services (nginx) not available in sandbox
          doCheck = false;

          # Move DWARF into a separate `debug` output for profile symbolization. separateDebugInfo
          # asks for it through NIX_RUSTFLAGS, which only nixpkgs' wrapped rustc reads, so the level
          # is set in the cargo profile (the cargo build hook already turns its stripping off).
          separateDebugInfo = true;
          CARGO_PROFILE_RELEASE_DEBUG = "limited";

          # Install Rhea v1 plan entrypoint beside bin/xylem inside the same package
          postInstall = installPlan;

          # Rhea's bench packaging contract: debug/share/rhea/sources has the source trees that DWARF
          # paths refer to, in a directory for each component; profilers then need nothing else.
          #   /build/<X>/a.c is share/rhea/sources/<component>/<X>/a.c
          #   any other name is share/rhea/sources/<component>/<the name without its leading slash>
          # Upstream remaps the standard library to /rustc/<commit> and its crates to /rust/deps.
          postFixup = ''
            sources=$debug/share/rhea/sources
            commit=$(rustc -vV | sed -n 's/^commit-hash: //p')
            [ -n "$commit" ] || { echo "rustc -vV gives no commit-hash" >&2; exit 1; }
            mkdir -p $sources/xylem $sources/rust/rustc $sources/rust/rust
            ln -s $src $sources/xylem/$(stripHash $src)
            ln -s $cargoDeps $sources/xylem/$(stripHash $cargoDeps)
            ln -s ${rustStdSrc}/${rustSrcTop} $sources/rust/rustc/$commit
            ln -s ${rustStdSrc}/${rustSrcTop}/vendor $sources/rust/rust/deps
          '';

          meta = with pkgs.lib; {
            description = "A simple, high-performance latency measurement tool for single-machine deployments";
            homepage = "https://github.com/minhuw/xylem";
            license = licenses.mit;
            maintainers = [ ];
            platforms = platforms.unix;
          };
        };

        shellEnv = {
          RUST_BACKTRACE = "1";
          RUST_LOG = "info";
        };

        cargoLlvmCov = pkgs.cargo-llvm-cov.overrideAttrs { doCheck = false; };

        mkDevShell = dpdkLibs: pkgs.mkShell (shellEnv // {
          buildInputs = buildInputs ++ [
            rustToolchain

            # Development tools
            pkgs.cargo-watch
            pkgs.cargo-edit
            pkgs.cargo-audit
            pkgs.cargo-flamegraph
            pkgs.cargo-deny
            pkgs.cargo-outdated
            pkgs.bacon

            # Testing tools
            pkgs.cargo-nextest
            # Its tests fail in the nixpkgs sandbox, where nixpkgs' rustc writes
            # newer raw profiles than the sandbox's llvm-profdata reads. Here it
            # uses the toolchain's own llvm-tools-preview, which match rustc.
            cargoLlvmCov

            # Pre-commit and formatting
            pkgs.pre-commit
            pkgs.git

            # Testing and benchmarking
            pkgs.hyperfine
            # The Docker CLI with its compose and buildx plugins, for the
            # test fixtures; the daemon is the host's
            pkgs.docker-client
            # redis-cli, which Redis tests read keys with, and the server of
            # tests/ntcp/loss_vs_linux.sh
            pkgs.redis
            pkgs.nodejs # Runs the HTML report's JavaScript in its test
            (pkgs.python3.withPackages (ps: [ ps.tomli-w ps.jsonschema ])) # tests/ntcp/tun_netns.sh, tools/xylem_plan.py, tests/query/test_query_plan.py

            # Additional utilities
            pkgs.tokei # Code statistics
            pkgs.just # Command runner
            pkgs.mdbook # The book under book/
          ] ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
            # Profiling, for flamegraph
            pkgs.perf
            # unshare, ip and tc, for the scripts in tests/ntcp
            pkgs.util-linux
            pkgs.iproute2
            pkgs.nginx # The HTTP server of tests/ntcp/tun_netns.sh
          ] ++ dpdkLibs ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
            # The `ntcp-af-xdp` feature links libbpf
            pkgs.libbpf
          ] ++ pkgs.lib.optionals (system == "x86_64-linux") [
            # tests/rdma/run.sh boots a VM and packs its initial filesystem
            pkgs.qemu_kvm
            pkgs.cpio
            pkgs.jq
          ];

          inherit nativeBuildInputs;

          # Shell hook for setup
          shellHook = ''
            echo "🌳 Xylem development environment"
            echo "Rust version: $(rustc --version)"
            echo "Cargo version: $(cargo --version)"
            echo ""
            echo "Available commands:"
            echo "  just test                      - Run all tests (nextest)"
            echo "  just test-unit                 - Run unit tests only (fast)"
            echo "  just test-integration          - Run integration tests (requires Docker)"
            echo "  cargo build                    - Build the project"
            echo "  cargo clippy                   - Run linter"
            echo "  cargo fmt                      - Format code"
            echo "  cargo llvm-cov                 - Generate code coverage"
            echo "  cargo flamegraph --profile profiling -- <args>  - Profile with flamegraph"
            echo "  pre-commit install             - Install git hooks"
            echo "  bacon                          - Watch and build"
            echo ""
            echo "⚠️  Integration tests need the host's Docker daemon running"
            echo ""

            # Setup pre-commit hooks if not already installed (a linked
            # worktree's .git is a file; its hooks are the main checkout's)
            if hook=$(git rev-parse --git-path hooks/pre-commit 2>/dev/null) && [ ! -f "$hook" ]; then
              echo "Installing pre-commit hooks..."
              pre-commit install
            fi
          '';
        } // pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          # The `ntcp-af-xdp` feature compiles its XDP program for the BPF
          # target, with a clang that adds no host-target flags (not
          # cc-wrapper's) and the Linux UAPI headers
          NTCP_BPF_CLANG = "${pkgs.llvmPackages.clang-unwrapped}/bin/clang";
          NTCP_BPF_CFLAGS = "-isystem ${pkgs.linuxHeaders}/include";
          # The SPDK target of the NVMe/TCP integration tests
          XYLEM_NVMF_TGT = "${pkgs.spdk}/bin/nvmf_tgt";
        } // pkgs.lib.optionalAttrs (system == "x86_64-linux") {
          # What tests/rdma/run.sh boots
          XYLEM_RDMA_KERNEL = "${rdmaTestKernel}/bzImage";
          XYLEM_RDMA_MODULES = "${rdmaTestKernel.modules}";
          XYLEM_RDMA_BUSYBOX = "${pkgs.pkgsStatic.busybox}/bin/busybox";
        });

        # GitHub runners with different CPUs share the Nix cache, so avoid -march=native in CI.
        ciDpdk = ntcp.packages.${system}.dpdk-mlx5-nehalem;
        ciDpdkInputs = dpdkInputsFor ciDpdk pkgs.zlib;
        ciRust = pkgs.rust-bin.stable.latest.minimal;
        ciTestTools = with pkgs; [ gitMinimal cargo-nextest docker-client nodejs ];

        mkCiAllFeaturesShell = packages: pkgs.mkShell (shellEnv // {
          inherit packages nativeBuildInputs;
          buildInputs = ciDpdkInputs ++ [ pkgs.libbpf ];
          NTCP_BPF_CLANG = "${pkgs.llvmPackages.clang-unwrapped}/bin/clang";
          NTCP_BPF_CFLAGS = "-isystem ${pkgs.linuxHeaders}/include";
        });
      in
      {
        devShells = {
          default = mkDevShell (ntcpDpdkFor "native").inputs;
          ci = mkDevShell ciDpdkInputs;
        } // pkgs.lib.optionalAttrs (system == "x86_64-linux") {
          ci-lint = pkgs.mkShellNoCC (shellEnv // {
            packages = with pkgs; [
              (ciRust.override { extensions = [ "rustfmt" ]; })
              gitMinimal
              mdbook
              cargo-audit
              cargo-deny
            ];
          });

          ci-test = pkgs.mkShell (shellEnv // {
            packages = ciTestTools ++ [ ciRust pkgs.redis pkgs.python3 pkgs.diffutils ];
            # The integration tests find spdk_trace next to nvmf_tgt.
            XYLEM_NVMF_TGT = "${pkgs.spdk}/bin/nvmf_tgt";
          });

          ci-clippy = mkCiAllFeaturesShell [
            (ciRust.override { extensions = [ "clippy" ]; })
            pkgs.gitMinimal
          ];

          ci-coverage = mkCiAllFeaturesShell (ciTestTools ++ [
            (ciRust.override { extensions = [ "llvm-tools-preview" ]; })
            cargoLlvmCov
          ]);
        };

        lib = { inherit packagesFor; };

        # Package definitions
        packages = {
          inherit (packagesFor "native") default;
        } // pkgs.lib.optionalAttrs (system == "x86_64-linux") {
          ci-dpdk = ciDpdk;
          ci-llvm-cov = cargoLlvmCov;
          ntcp-dpdk = (ntcpDpdkFor "native").package;
          ntcp-dpdk-broadwell = (ntcpDpdkFor "broadwell").package;
          # The RDMA transport. libibverbs loads the card's provider (mlx5, ...) at run time, from
          # rdma-core's own store path
          rdma = rustPlatform.buildRustPackage (commonPackage // (buildRule "native").rustflags // {
            buildFeatures = [ "xylem-cli/evalsync" "xylem-cli/rdma" ];
            buildInputs = buildInputs ++ [ pkgs.rdma-core ];
            passthru = (commonPackage.passthru or { }) // {
              query = queryLib.makeQuery {
                variant = "rdma";
                features = [ "evalsync" "rdma" ];
              };
            };
          });
        };

        # Stackbench's provenance gates over the release packages' build
        # closures; nothing of them is built. Each passes only if the failures
        # it finds are exactly expectedFailures.
        checks = pkgs.lib.optionalAttrs (system == "x86_64-linux") (
          let
            drvs = { inherit (self.packages.${system}) default ntcp-dpdk rdma; };
          in
          {
            # Every DPDK is patched (mlx5 stats fail loud), native and meson
            # buildtype release
            dpdk-gate = import "${stackbench}/tests/provenance/dpdk-gate.nix" {
              inherit pkgs drvs;
              nonDpdkNames = [
                "ntcp-io-dpdk-.*" # ntcp's Rust I/O crate source
                "dpdk-mlx5-native-setup-hook" # ntcp's DPDK's setup hook script
              ];
              expectedFailures = [ ];
            };
            # Every derivation of xylem's (a source of this tree, the release
            # stdenv's hook or rustflags) has hardening off and compiles
            # through the hooked wrapper alone
            hardening-gate = import "${stackbench}/tests/provenance/hardening-gate.nix" {
              inherit pkgs drvs;
              sourceRoots = [ ./. ];
              expectedFailures = [ ];
            };
            # The DPDK gate requires native. Check the named CPU separately,
            # including the SDK flags consumed by the shim and the linked zlib.
            broadwell-gate =
              let
                client = self.packages.${system}.ntcp-dpdk-broadwell;
                input = name: pkgs.lib.findFirst (p: p.pname == name) (throw "missing ${name}") client.buildInputs;
                dpdk = input "dpdk";
                zlib = input "zlib";
              in
              assert client.RUSTFLAGS == (buildRule "broadwell").rustflags.RUSTFLAGS;
              assert pkgs.lib.all (p: p.stdenv.cc.nixSupport.cc-cflags == [ "-march=broadwell" ]) [ client dpdk zlib ];
              assert dpdk.stackbenchDpdk.machine == "broadwell" && builtins.elem "-Dmachine=broadwell" dpdk.mesonFlags;
              assert dpdk.mesonBuildType == "release" && builtins.elem "-Ddefault_library=static" dpdk.mesonFlags;
              assert (dpdk.setupHook or null) == null;
              assert builtins.elem zlib.drvPath (map (p: p.drvPath) dpdk.buildInputs);
              import "${stackbench}/tests/provenance/hardening-gate.nix" {
                inherit pkgs;
                name = "broadwell-gate";
                drvs = { ntcp-dpdk-broadwell = client; };
                sourceRoots = [ ./. ];
              };
            # libzmq takes its 64-byte aligned command chunks from
            # posix_memalign, never from malloc (.cargo/config.toml)
            zmq-command-chunks = pkgs.runCommand "zmq-command-chunks"
              {
                nativeBuildInputs = [ pkgs.bash pkgs.binutils-unwrapped ];
              } ''
              bash ${./tests/zmq/command_chunks.sh} ${drvs.default}/bin/xylem ${drvs.ntcp-dpdk}/bin/xylem ${drvs.rdma}/bin/xylem
              touch $out
            '';
            # Rhea v1 query + plan contract tests (pkg.query + installed bin/xylem-plan + schema validation)
            query-plan =
              let
                cases = builtins.fromJSON (builtins.readFile ./tests/query/cases.json);
                evalSample = s:
                  let
                    pkg = drvs.${s.package};
                    q = pkg.query { role = s.role or "client"; options = s.options; };
                  in
                  {
                    query = q;
                    inherit (s) options;
                    expect_valid_options = s.expect_valid_options or true;
                  };
                samplesJson = pkgs.writeText "xylem-query-samples.json" (builtins.toJSON (builtins.mapAttrs (_: evalSample) cases.query_samples));
                planBin = pkgs.runCommand "xylem-plan-wrapper" { } installPlan;
                testPython = pkgs.python3.withPackages (ps: [ ps.tomli-w ps.jsonschema ]);
              in
              pkgs.runCommand "xylem-query-plan-test" { nativeBuildInputs = [ testPython ]; } ''
                QUERY_SAMPLES_JSON=${samplesJson} \
                XYLEM_PLAN_BIN=${planBin}/bin/xylem-plan \
                XYLEM_SCHEMA_PATH=${./schema/profile.schema.json} \
                XYLEM_CASES_PATH=${./tests/query/cases.json} \
                  python3 -IB ${./tests/query/test_query_plan.py}
                touch $out
              '';
          }
        );
      }
    );
}
