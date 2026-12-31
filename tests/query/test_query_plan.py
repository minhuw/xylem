#!/usr/bin/env python3
"""Concise tests for Xylem's Rhea v1 `query + plan` contract."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = Path(os.environ.get("XYLEM_SCHEMA_PATH", str(REPO_ROOT / "schema" / "profile.schema.json")))
PLAN_BIN = Path(os.environ["XYLEM_PLAN_BIN"]) if "XYLEM_PLAN_BIN" in os.environ else None
PLAN_SCRIPT = REPO_ROOT / "tools" / "xylem_plan.py"

REDIS_CFG = {"keys": {"strategy": "zipfian", "n": 100000, "theta": 0.99, "value_size": 64}}
HTTP_CFG = {"method": "GET", "path": "/"}
MASSTREE_CFG = {"keys": {"strategy": "random", "max": 100000, "value_size": 64}}


def run_plan_cli(req: dict[str, Any], extra_args: list[str] | None = None) -> subprocess.CompletedProcess[str]:
    cmd = [str(PLAN_BIN)] if PLAN_BIN is not None else [sys.executable, str(PLAN_SCRIPT)]
    return subprocess.run([*cmd, *(extra_args or [])], input=json.dumps(req), capture_output=True, text=True, check=False)


def valid_plan_cases(base_dir: Path) -> list[tuple[str, dict[str, Any], list[str]]]:
    wd = lambda n: str(base_dir / n)
    ep_mlx5 = {"address": "10.80.0.1", "nic": {"interface": "data0", "pci": "0000:3b:00.0", "driver": "mlx5_core", "prefix": 24, "gateway": "10.80.0.1"}}
    ep_mlx4 = {"address": "10.80.0.1", "nic": {"interface": "data0", "pci": "0000:3b:00.0", "driver": "mlx4_core", "prefix": 24}}
    ep_ixgbe = {"address": "10.90.0.1", "nic": {"interface": "eth2", "pci": "0000:05:00.0", "driver": "ixgbe", "subnet": "10.90.0.0/24", "gateway": "10.90.0.254"}}
    peer = {"server": {"address": "10.80.0.2", "port": 6379}}

    return [
        ("kernel_tcp_closed", {
            "version": 1, "role": "client", "cpus": [4, 5], "workdir": wd("kernel_tcp_closed"), "duration": 30.0,
            "endpoint": ep_ixgbe, "peers": peer,
            "options": {
                "port": 6379,
                "traffic_groups": [{"name": "redis", "protocol": "redis", "transport": "tcp", "threads": [2, 3], "connections_per_thread": 16, "max_pending_per_connection": 4, "traffic_policy": {"type": "closed-loop"}, "protocol_config": REDIS_CFG}],
                "thresholds": {"latency{group=redis}": ["p99 < 500us"]},
            },
        }, []),
        ("open_loop_hw_ts", {
            "version": 1, "role": "loadgen", "cpus": [1, 4], "workdir": wd("open_loop_hw_ts"), "duration": 15.5,
            "endpoint": ep_mlx5, "peers": {"backend": {"address": "10.80.0.2", "port": 6379}},
            "options": {
                "experiment": {"warmup": "2s", "seed": 42, "busy_poll_us": 50},
                "output": {"format": "both", "file": "out/run.json"},
                "traffic_groups": [
                    {"name": "lat", "protocol": "redis", "threads": [2], "connections_per_thread": 4, "max_pending_per_connection": 1, "timestamps": "hardware", "traffic_policy": {"type": "poisson", "rate": 5000.0, "dispatch": "group", "warmup_ramp": {"start_rate": 500.0, "duration": "2s"}}, "protocol_config": REDIS_CFG},
                    {"name": "tput", "protocol": "redis", "threads": [3], "connections_per_thread": 32, "timestamps": "kernel", "traffic_policy": {"type": "fixed-rate", "rate": 50000.0}, "protocol_config": REDIS_CFG},
                ],
            },
        }, []),
        ("dpdk_mlx5_bifurcated", {
            "version": 1, "role": "client", "cpus": [8, 9], "workdir": wd("dpdk_mlx5_bifurcated"), "duration": 20.0,
            "endpoint": ep_mlx5, "peers": {"server": {"address": "10.80.0.2", "port": 11211}},
            "options": {
                "port": 11211,
                "ntcp": {"backend": "dpdk", "mtu": 9000, "dpdk": {"local_ip_start": "10.80.0.100", "device_args": "dv_flow_en=1", "tcp_segmentation": True}},
                "traffic_groups": [{"name": "mc", "protocol": "memcached-binary", "transport": "ntcp", "threads": [2, 3], "connections_per_thread": 16, "traffic_policy": {"type": "closed-loop"}, "protocol_config": REDIS_CFG}],
            },
        }, ["--dpdk-queue-pages", "78"]),
        ("dpdk_mlx4_bifurcated", {
            "version": 1, "role": "client", "cpus": [6], "workdir": wd("dpdk_mlx4_bifurcated"), "duration": 10.0,
            "endpoint": ep_mlx4, "peers": peer,
            "options": {
                "ntcp": {"backend": "dpdk", "dpdk": {"local_ip_start": "10.80.0.110"}},
                "traffic_groups": [{"name": "mlx4", "protocol": "xylem-echo", "transport": "ntcp", "connections_per_thread": 4, "traffic_policy": {"type": "closed-loop"}}],
            },
        }, ["--dpdk-queue-pages", "22"]),
        ("dpdk_ixgbe_lcore_passthrough", {
            "version": 1, "role": "client", "cpus": [10, 11], "workdir": wd("dpdk_ixgbe_lcore_passthrough"), "duration": 10.0,
            "endpoint": ep_ixgbe, "peers": {"server": {"address": "10.90.0.2", "port": 8080}},
            "options": {
                "port": 8080, "threads": 2,
                "ntcp": {"backend": "dpdk", "dpdk": {"local_ip_start": "10.90.0.20", "eal_args": ["-l2", "-c0x4"]}},
                "traffic_groups": [{"name": "http", "protocol": "http", "transport": "ntcp", "connections_per_thread": 8, "traffic_policy": {"type": "fixed-rate", "rate": 10000.0}, "protocol_config": HTTP_CFG}],
            },
        }, ["--dpdk-queue-pages", "22"]),
        ("implicit_dpdk_1ip_on_2cpus", {
            "version": 1, "role": "client", "cpus": [4, 5], "workdir": wd("implicit_dpdk_1ip_on_2cpus"), "duration": 5.0,
            "endpoint": ep_mlx5, "peers": peer,
            "options": {
                "ntcp": {"backend": "dpdk", "dpdk": {"local_ips": ["10.80.0.120"], "prefix_len": 24}},
                "traffic_groups": [{"name": "dpdk1", "protocol": "xylem-echo", "transport": "ntcp", "connections_per_thread": 2, "traffic_policy": {"type": "closed-loop"}}],
            },
        }, ["--dpdk-queue-pages", "22"]),
        ("explicit_threads_ignores_options_threads", {
            "version": 1, "role": "client", "cpus": [4], "workdir": wd("explicit_threads_ignores_options_threads"), "duration": 5.0,
            "endpoint": None, "peers": peer,
            "options": {
                "threads": 2,
                "traffic_groups": [{"name": "g", "protocol": "xylem-echo", "threads": [0], "connections_per_thread": 2, "traffic_policy": {"type": "closed-loop"}}],
            },
        }, []),
        ("overlapping_logical_physical_ids", {
            "version": 1, "role": "client", "cpus": [3, 2], "workdir": wd("overlapping_logical_physical_ids"), "duration": 5.0,
            "endpoint": None, "peers": peer,
            "options": {
                "traffic_groups": [
                    {"name": "a", "protocol": "xylem-echo", "threads": [2], "connections_per_thread": 2, "traffic_policy": {"type": "closed-loop"}},
                    {"name": "b", "protocol": "xylem-echo", "threads": [3], "connections_per_thread": 2, "traffic_policy": {"type": "closed-loop"}},
                ],
            },
        }, []),
        ("dpdk_no_huge_vdev", {
            "version": 1, "role": "client", "cpus": [3], "workdir": wd("dpdk_no_huge_vdev"), "duration": 5.0,
            "endpoint": None, "peers": {},
            "options": {
                "ntcp": {"backend": "dpdk", "dpdk": {"device": "net_tap0", "eal_args": ["--no-huge"], "local_ips": ["10.70.0.10"], "prefix_len": 24}},
                "traffic_groups": [{"name": "vdev", "protocol": "xylem-echo", "transport": "ntcp", "target": "10.70.0.2:9000", "connections_per_thread": 2, "traffic_policy": {"type": "closed-loop"}}],
            },
        }, []),
        ("ntcp_mlx5_native", {
            "version": 1, "role": "client", "cpus": [6, 7], "workdir": wd("ntcp_mlx5_native"), "duration": 10.0,
            "endpoint": ep_mlx5, "peers": peer,
            "options": {
                "ntcp": {"backend": "mlx5", "mlx5": {"local_ip_start": "10.80.0.50"}},
                "traffic_groups": [{"name": "mlx5", "protocol": "xylem-echo", "transport": "ntcp", "connections_per_thread": 4, "traffic_policy": {"type": "closed-loop"}}],
            },
        }, []),
        ("rdma", {
            "version": 1, "role": "client", "cpus": [4], "workdir": wd("rdma"), "duration": 10.0,
            "endpoint": ep_mlx5, "peers": {"server": {"address": "10.80.0.2", "port": 2117}},
            "options": {
                "rdma": {"slots": 64, "max_message": 4096},
                "traffic_groups": [{"name": "mt", "protocol": "masstree", "transport": "rdma", "connections_per_thread": 8, "traffic_policy": {"type": "closed-loop"}, "protocol_config": MASSTREE_CFG}],
            },
        }, []),
        ("scan_rates", {
            "version": 1, "role": "client", "cpus": [0, 1], "workdir": wd("scan_rates"), "duration": 300.0,
            "endpoint": None, "peers": peer,
            "options": {
                "experiment": {"duration": "10s"}, "stats": {"bucket_duration": "1s", "include_records": True},
                "outcome": {"max_backlog_growth": 0.01}, "scan": {"rates": [10000.0, 20000.0], "pause": "2s"},
                "traffic_groups": [{"name": "scan", "protocol": "redis", "connections_per_thread": 8, "traffic_policy": {"type": "poisson", "rate": 10000.0}, "protocol_config": REDIS_CFG}],
            },
        }, []),
        ("scan_search", {
            "version": 1, "role": "client", "cpus": [2, 3], "workdir": wd("scan_search"), "duration": 900.0,
            "endpoint": None, "peers": peer,
            "options": {
                "experiment": {"duration": "60s"}, "stats": {"bucket_duration": "1s", "include_records": True},
                "outcome": {"max_backlog_growth": 0.01, "min_idle_ratio": 0.05},
                "scan": {"search_from": 50000.0, "peak_hint": 75000.0, "check_carryover": True, "accuracy": 0.05, "max_duration": "600s", "pause": "2s"},
                "traffic_groups": [{"name": "search", "protocol": "redis", "connections_per_thread": 16, "traffic_policy": {"type": "poisson", "rate": 50000.0}, "protocol_config": REDIS_CFG}],
            },
        }, []),
        ("stream_no_duration_and_unknown_v1", {
            "version": 1, "role": "client", "cpus": [0], "workdir": wd("stream_no_duration_and_unknown_v1"),
            "duration": None, "future_v1_field": {"ignored": True},
            "endpoint": {"address": "127.0.0.1", "port": None, "future_ep": 1, "nic": {"interface": "lo", "future_nic": 2}},
            "peers": {"server": {"address": "127.0.0.1", "port": 9999, "future_peer": 3}},
            "options": {
                "traffic_groups": [{"name": "sink", "protocol": "stream", "transport": "unix", "target": "/tmp/xylem.sock", "connections_per_thread": 2, "traffic_policy": {"type": "closed-loop"}, "protocol_config": {"direction": "send", "bytes": 1048576}}],
            },
        }, []),
    ]


class TestQueryPlanContract(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_valid_plan_cases_and_profile_schema(self) -> None:
        from jsonschema import validators as jv

        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        vcls = jv.validator_for(schema)
        vcls.check_schema(schema)
        validator = vcls(schema)

        results: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
        for name, req, extra in valid_plan_cases(self.tmp):
            proc = run_plan_cli(req, extra)
            self.assertEqual(proc.returncode, 0, f"{name} failed: {proc.stderr}")
            out = json.loads(proc.stdout)
            task = out["tasks"][0]
            self.assertEqual((out["version"], out["hooks"]), (1, {}))
            self.assertEqual((task["name"], task["completion"], task["ready"], task["sync_agents"]), ("xylem", "driver", None, ["xylem"]))
            self.assertEqual(task["allowed_exit_codes"], [0, 2, 3])
            self.assertEqual((task["cpus"], task["stop"]), (req["cpus"], {"signal": "SIGINT", "timeout_s": 30}))
            profile_path = Path(req["workdir"]) / "xylem_profile.toml"
            self.assertTrue(task["argv"][0].endswith("/xylem") and task["argv"][1:] == ["-P", str(profile_path)])
            profile = tomllib.loads(profile_path.read_text(encoding="utf-8"))
            self.assertEqual(list(validator.iter_errors(profile)), [], f"{name} schema errors")
            results[name] = (out, profile)

        # Unified logical CPU-slot rule assertions:
        # 1. Logical slots [2, 3] map onto arbitrary host CPUs; overlapping logical/physical IDs
        #    always map by sorted logical slot position (never physical-ID overlap branch).
        self.assertEqual(results["kernel_tcp_closed"][1]["traffic_groups"][0]["threads"], [4, 5])
        self.assertEqual([g["threads"] for g in results["open_loop_hw_ts"][1]["traffic_groups"]], [[1], [4]])
        self.assertEqual([g["threads"] for g in results["overlapping_logical_physical_ids"][1]["traffic_groups"]], [[3], [2]])
        self.assertEqual(results["open_loop_hw_ts"][1]["traffic_groups"][0]["timestamps"], {"hardware": "data0"})
        # 2. options.threads=2 with explicit threads=[0] works cleanly on 1 allocated CPU [4].
        self.assertEqual(results["explicit_threads_ignores_options_threads"][1]["traffic_groups"][0]["threads"], [4])
        # 3. Implicit 1-IP DPDK group on 2 allocated CPUs uses 1 thread & 1 queue matching query.
        self.assertEqual(results["implicit_dpdk_1ip_on_2cpus"][1]["traffic_groups"][0]["threads"], [4])
        self.assertEqual(results["implicit_dpdk_1ip_on_2cpus"][0]["host"]["hugepages"], {"1G": 0, "2M": 54})

        # Bug #3: Rust dpdk.rs owns lcore parsing; no duplicate --lcores injected
        eal = results["dpdk_ixgbe_lcore_passthrough"][1]["ntcp"]["dpdk"]["eal_args"]
        self.assertFalse(any(a.startswith("--lcores") for a in eal), eal)
        self.assertTrue({"-l2", "-c0x4"}.issubset(eal))

        # Bug #4: mlx5_core & mlx4_core skip VFIO; ixgbe binds VFIO
        self.assertFalse(results["dpdk_mlx5_bifurcated"][0]["host"]["vfio_bind"])
        self.assertFalse(results["dpdk_mlx4_bifurcated"][0]["host"]["vfio_bind"])
        self.assertTrue(results["dpdk_ixgbe_lcore_passthrough"][0]["host"]["vfio_bind"])
        self.assertEqual(results["dpdk_mlx5_bifurcated"][0]["host"]["hugepages"], {"1G": 0, "2M": 188})
        self.assertEqual(results["dpdk_no_huge_vdev"][0]["host"], {"vfio_bind": False, "hugepages": {}, "sysctls": {}})
        self.assertEqual((results["scan_rates"][1]["experiment"]["duration"], results["scan_search"][1]["experiment"]["duration"]), ("10s", "60s"))
        search = results["scan_search"][1]["scan"]
        self.assertEqual(search["peak_hint"], 75000.0)
        self.assertIs(search["check_carryover"], True)
        self.assertNotIn("duration", results["stream_no_duration_and_unknown_v1"][1]["experiment"])

    def test_error_cases(self) -> None:
        base = {
            "version": 1, "role": "client", "cpus": [4, 5], "workdir": str(self.tmp / "err"), "duration": 5.0,
            "endpoint": {"address": "10.80.0.1", "nic": {"pci": "0000:3b:00.0", "driver": "mlx5_core", "prefix": 24}},
            "peers": {"server": {"address": "10.80.0.2", "port": 6379}},
            "options": {"traffic_groups": [{"name": "g", "protocol": "redis", "connections_per_thread": 1, "traffic_policy": {"type": "closed-loop"}}]},
        }
        grp = base["options"]["traffic_groups"][0]
        for req, extra in [
            (dict(base, version=2), []),
            (dict(base, cpus=[4, 4]), []),
            (dict(base, options={"traffic_groups": [dict(grp, threads=[0, 1, 2])]}), []),
            (dict(base, options={"ntcp": {"backend": "dpdk", "dpdk": {}}, "traffic_groups": [dict(grp, transport="ntcp")]}), ["--dpdk-queue-pages", "23"]),
            (dict(base, options={"ntcp": {"backend": "dpdk", "dpdk": {"local_ip_start": "10.80.0.2"}}, "traffic_groups": [dict(grp, transport="ntcp")]}), ["--dpdk-queue-pages", "23"]),
            (dict(base, options={"ntcp": {"backend": "dpdk", "dpdk": {"local_ip_start": "10.80.0.10"}}, "traffic_groups": [dict(grp, transport="ntcp")]}), []),
        ]:
            self.assertNotEqual(run_plan_cli(req, extra).returncode, 0)

    def test_query_samples(self) -> None:
        samples_path = os.environ.get("QUERY_SAMPLES_JSON")
        if not samples_path:
            self.skipTest("QUERY_SAMPLES_JSON not set")
        from jsonschema import validators as jv

        samples = json.loads(Path(samples_path).read_text(encoding="utf-8"))
        for name, sample in samples.items():
            q = sample["query"]
            self.assertNotIn("/nix/store/", json.dumps(q), f"store path leaked in {name}")
            self.assertEqual((q["version"], q["planArgv"][0]), (1, "bin/xylem-plan"))
            vcls = jv.validator_for(q["optionsSchema"])
            vcls.check_schema(q["optionsSchema"])
            errors = list(vcls(q["optionsSchema"]).iter_errors(sample["options"]))
            self.assertEqual(errors == [], sample["expect_valid_options"], f"{name}: {errors}")

        # End-to-end query planArgv -> bin/xylem-plan hugepage parity
        dpdk_q = samples["ntcp_dpdk_mtu9000"]["query"]
        self.assertEqual(dpdk_q["needs"], {"cpus": 2, "hugepages": {"1G": 0, "2M": 188}, "device": {"kind": "nic", "driver": "dpdk"}})
        self.assertEqual(dpdk_q["planArgv"], ["bin/xylem-plan", "--dpdk-queue-pages", "78"])
        proc = run_plan_cli({
            "version": 1, "role": "client", "cpus": [8, 9], "workdir": str(self.tmp / "e2e"), "duration": 10.0,
            "endpoint": {"address": "10.80.0.1", "nic": {"pci": "0000:3b:00.0", "driver": "mlx5_core", "prefix": 24}},
            "peers": {"server": {"address": "10.80.0.2", "port": 11211}},
            "options": samples["ntcp_dpdk_mtu9000"]["options"],
        }, dpdk_q["planArgv"][1:])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["host"]["hugepages"], dpdk_q["needs"]["hugepages"])

        self.assertEqual(samples["sparse_logical_threads"]["query"]["needs"]["cpus"], 2)
        self.assertEqual(samples["explicit_overrides_default_threads"]["query"]["needs"]["cpus"], 1)
        self.assertEqual(samples["implicit_dpdk_single_ip"]["query"]["needs"], {"cpus": 1, "hugepages": {"1G": 0, "2M": 54}, "device": {"kind": "nic", "driver": "dpdk"}})
        self.assertEqual(samples["local_unix"]["query"]["needs"], {"cpus": 2, "hugepages": {}, "device": None})
        self.assertEqual(samples["ntcp_dpdk_no_huge"]["query"]["needs"], {"cpus": 1, "hugepages": {}, "device": None})
        self.assertEqual(samples["ntcp_mlx5"]["query"]["needs"], {"cpus": 2, "hugepages": {}, "device": {"kind": "nic", "driver": "rdma"}})
        self.assertEqual(samples["rdma"]["query"]["needs"], {"cpus": 1, "hugepages": {}, "device": {"kind": "nic", "driver": "rdma"}})


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--emit-profiles":
        out_dir = Path(sys.argv[2])
        out_dir.mkdir(parents=True, exist_ok=True)
        for case_name, case_req, case_extra in valid_plan_cases(out_dir):
            res = run_plan_cli(case_req, case_extra)
            if res.returncode != 0:
                sys.stderr.write(f"{case_name} failed: {res.stderr}\n")
                sys.exit(1)
        sys.exit(0)
    unittest.main(verbosity=2)
