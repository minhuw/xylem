#!/usr/bin/env python3
"""bin/xylem-plan: universal Rhea v1 workload plan interface for Xylem.

Reads one version-1 JSON plan request on stdin, renders `xylem_profile.toml`
inside `workdir`, and prints a version-1 plan JSON on stdout.
"""

from __future__ import annotations

import argparse
import copy
import ipaddress
import json
import math
from pathlib import Path
import sys
from typing import Any
import uuid

import tomli_w

DEFAULT_STOP_TIMEOUT_S = 30
DPDK_EAL_RESERVE_2M = 32
BIFURCATED_DRIVERS = frozenset({"mlx5_core", "mlx4_core"})


class PlanError(Exception):
    """Raised when a plan request or Xylem workload option is invalid."""


def _req(cond: bool, msg: str) -> None:
    if not cond:
        raise PlanError(msg)


def _is_int(v: Any) -> bool:
    return type(v) is int


def _format_duration(seconds: int | float) -> str:
    if type(seconds) is int or float(seconds).is_integer():
        return f"{int(seconds)}s"
    return f"{float(seconds):.9f}".rstrip("0").rstrip(".") + "s"


def _strip_nones(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _strip_nones(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        _req(all(x is not None for x in value), "TOML arrays cannot contain null values")
        return [_strip_nones(x) for x in value]
    return value


def _endpoint_ip_prefix(endpoint: dict[str, Any] | None) -> tuple[str | None, int | None]:
    if not isinstance(endpoint, dict):
        return None, None
    nic = endpoint.get("nic") if isinstance(endpoint.get("nic"), dict) else {}
    addr, addr_pfx = None, None
    raw = endpoint.get("address")
    if isinstance(raw, str) and raw.strip():
        addr, slash, cidr = raw.strip().partition("/")
        if slash:
            _req(cidr.isdigit(), f"invalid CIDR in endpoint.address: {raw!r}")
            addr_pfx = int(cidr)
    pfx = nic.get("prefix")
    if pfx is not None:
        _req(_is_int(pfx) and 0 <= pfx <= 32, f"invalid endpoint.nic.prefix: {pfx!r}")
        return addr, pfx
    subnet = nic.get("subnet")
    if isinstance(subnet, str) and "/" in subnet:
        _, _, cidr = subnet.partition("/")
        _req(cidr.isdigit(), f"invalid CIDR in endpoint.nic.subnet: {subnet!r}")
        return addr, int(cidr)
    return addr, addr_pfx


def _resolve_target(port: int | None, peer_name: str | None, peers: dict[str, dict[str, Any]], group: str) -> str:
    if peer_name is not None:
        _req(isinstance(peer_name, str) and bool(peer_name) and peer_name in peers, f"group {group!r}: peer {peer_name!r} not found")
        peer = peers[peer_name]
    elif "server" in peers:
        peer = peers["server"]
    elif len(peers) == 1:
        peer = next(iter(peers.values()))
    else:
        raise PlanError(f"group {group!r} omits target and cannot select a peer from {sorted(peers)}")
    raw = peer.get("address")
    _req(isinstance(raw, str) and bool(raw.strip()), "peer address must be a non-empty string")
    host = raw.strip().partition("/")[0]
    p = port if port is not None else peer.get("port")
    _req(_is_int(p) and 1 <= p <= 65535, f"group {group!r} omits target and has no valid port")
    return f"[{host}]:{p}" if ":" in host and not host.startswith("[") else f"{host}:{p}"


def _resolve_threads(groups: list[dict[str, Any]], cpus: list[int], default_threads: int | None) -> list[list[int]]:
    if default_threads is not None:
        _req(_is_int(default_threads) and default_threads >= 1, f"options.threads must be a positive integer, got {default_threads!r}")
    implicit_count = default_threads if default_threads is not None else 1
    has_implicit = any(g.get("threads") is None for g in groups)
    if has_implicit:
        _req(implicit_count <= len(cpus), f"implicit traffic group needs {implicit_count} CPU(s), only {len(cpus)} allocated")
    explicit: list[int] = []
    for i, g in enumerate(groups):
        raw = g.get("threads")
        if raw is not None:
            _req(isinstance(raw, list) and len(raw) > 0, f"traffic_groups[{i}].threads must be a non-empty list")
            for tid in raw:
                _req(_is_int(tid) and tid >= 0, f"traffic_groups[{i}].threads has invalid ID {tid!r}")
                explicit.append(tid)
    slots = sorted(set(explicit))
    _req(len(slots) <= len(cpus), f"traffic_groups needs {len(slots)} CPU(s) for slots {slots}, only {len(cpus)} allocated")
    slot_map = dict(zip(slots, cpus))
    out: list[list[int]] = []
    for i, g in enumerate(groups):
        raw = g.get("threads")
        mapped = list(cpus[:implicit_count]) if raw is None else [slot_map[t] for t in raw]
        _req(len(set(mapped)) == len(mapped), f"traffic_groups[{i}].threads has duplicate CPUs: {mapped}")
        out.append(mapped)
    return out


def _resolve_ntcp_addrs(sub: dict[str, Any], backend: str, threads: list[int], endpoint: dict[str, Any] | None, peers: dict[str, dict[str, Any]]) -> None:
    ip_start = sub.pop("local_ip_start", None)
    local_ips = sub.get("local_ips")
    _req((local_ips is not None) != (ip_start is not None), f"ntcp.{backend} requires exactly one of local_ips or local_ip_start")
    ep_ip, ep_pfx = _endpoint_ip_prefix(endpoint)
    nic = endpoint.get("nic") if isinstance(endpoint, dict) and isinstance(endpoint.get("nic"), dict) else {}

    pfx = sub.get("prefix_len") if sub.get("prefix_len") is not None else ep_pfx
    _req(_is_int(pfx) and 0 <= pfx <= 32, f"ntcp.{backend}.prefix_len is missing and unavailable from endpoint.nic")
    sub["prefix_len"] = pfx

    net: ipaddress.IPv4Network | None = None
    if ep_ip is not None:
        try:
            net = ipaddress.IPv4Interface(f"{ep_ip}/{pfx}").network
        except ValueError:
            pass

    gw = sub.get("gateway")
    if gw is None and isinstance(nic.get("gateway"), str):
        cand = nic["gateway"].strip()
        if cand and cand != ep_ip:
            try:
                gw_addr = ipaddress.IPv4Address(cand)
            except ValueError:
                gw_addr = None
            if gw_addr is not None and (net is None or gw_addr in net):
                gw = str(gw_addr)
                sub["gateway"] = gw

    if local_ips is not None:
        _req(isinstance(local_ips, list) and len(local_ips) == len(threads), f"ntcp.{backend}.local_ips needs {len(threads)} IP(s)")
        seen: set[str] = set()
        for ip in local_ips:
            _req(isinstance(ip, str), f"ntcp.{backend}.local_ips entries must be strings")
            try:
                parsed = str(ipaddress.IPv4Address(ip))
            except ValueError as err:
                raise PlanError(f"invalid IPv4 {ip!r}: {err}") from None
            _req(parsed not in seen, f"duplicate IPv4 {parsed!r} in ntcp.{backend}.local_ips")
            seen.add(parsed)
        return

    _req(isinstance(ip_start, str) and bool(ip_start.strip()), f"ntcp.{backend}.local_ip_start must be an IPv4 string")
    try:
        start = ipaddress.IPv4Address(ip_start.strip())
    except ValueError as err:
        raise PlanError(f"invalid ntcp.{backend}.local_ip_start: {err}") from None

    taken: set[ipaddress.IPv4Address] = set()
    for c in (ep_ip, gw, *(p.get("address", "").partition("/")[0] for p in peers.values())):
        if isinstance(c, str) and c:
            try:
                taken.add(ipaddress.IPv4Address(c))
            except ValueError:
                pass

    generated: list[str] = []
    for i in range(len(threads)):
        try:
            addr = start + i
        except ipaddress.AddressValueError as err:
            raise PlanError(f"ntcp.{backend}.local_ip_start overflowed IPv4 range: {err}") from None
        if net is not None and (addr not in net or addr in (net.network_address, net.broadcast_address)):
            raise PlanError(f"ntcp.{backend} address {addr} is outside usable host range of {net}")
        if addr in taken:
            raise PlanError(f"ntcp.{backend} address {addr} collides with endpoint/peer/gateway")
        generated.append(str(addr))
    sub["local_ips"] = generated


def plan(text: str, *, xylem_bin: Path | None = None, dpdk_queue_pages: int | None = None, file_prefix: str | None = None) -> dict[str, Any]:
    """Process one v1 JSON plan request, render xylem_profile.toml, and return the v1 plan dict."""
    try:
        req = json.loads(text)
    except ValueError as err:
        raise PlanError(f"stdin is not valid JSON: {err}") from None

    _req(isinstance(req, dict), "plan input must be a JSON object")
    _req(_is_int(req.get("version")) and req["version"] == 1, f"unsupported plan version {req.get('version')!r}")
    role = req.get("role")
    _req(isinstance(role, str) and bool(role.strip()), "role must be a non-empty string")
    role = role.strip()
    workdir_raw = req.get("workdir")
    _req(isinstance(workdir_raw, str) and bool(workdir_raw.strip()), "workdir must be a non-empty string")
    workdir = Path(workdir_raw)
    cpus = req.get("cpus")
    _req(isinstance(cpus, list) and len(cpus) > 0 and all(_is_int(c) and c >= 0 for c in cpus) and len(set(cpus)) == len(cpus), f"invalid cpus: {cpus!r}")
    duration = req.get("duration")
    if duration is not None:
        _req(type(duration) in (int, float) and math.isfinite(duration) and duration > 0, f"invalid duration: {duration!r}")
    endpoint = req.get("endpoint")
    if endpoint is not None:
        _req(isinstance(endpoint, dict) and (endpoint.get("nic") is None or isinstance(endpoint.get("nic"), dict)), "invalid endpoint")
    peers = {} if req.get("peers") is None else req["peers"]
    _req(isinstance(peers, dict) and all(isinstance(k, str) and k and isinstance(v, dict) for k, v in peers.items()), "invalid peers")
    raw_opts = {} if req.get("options") is None else req["options"]
    _req(isinstance(raw_opts, dict), "options must be an object")

    # Pop wrapper-only keys and pass the rest straight through as Xylem's profile.
    profile = copy.deepcopy(raw_opts)
    opt_port, opt_peer, opt_threads = profile.pop("port", None), profile.pop("peer", None), profile.pop("threads", None)
    if opt_port is not None:
        _req(_is_int(opt_port) and 1 <= opt_port <= 65535, f"invalid options.port: {opt_port!r}")

    groups = profile.get("traffic_groups")
    _req(isinstance(groups, list) and len(groups) > 0 and all(isinstance(g, dict) for g in groups), "options.traffic_groups must be a non-empty list of objects")
    nic = endpoint.get("nic") if isinstance(endpoint, dict) and isinstance(endpoint.get("nic"), dict) else {}

    for group, tids in zip(groups, _resolve_threads(groups, cpus, opt_threads)):
        gname = str(group.get("name", "group"))
        group["threads"] = tids
        if not group.get("target"):
            group["target"] = _resolve_target(opt_port, opt_peer, peers, gname)
        if group.get("timestamps") == "hardware":
            iface = nic.get("interface")
            _req(isinstance(iface, str) and bool(iface.strip()), f"group {gname!r}: timestamps='hardware' needs endpoint.nic.interface")
            group["timestamps"] = {"hardware": iface.strip()}

    exp = {} if profile.get("experiment") is None else profile["experiment"]
    _req(isinstance(exp, dict), "options.experiment must be an object")
    exp.setdefault("name", role)
    if exp.get("duration") is None and duration is not None:
        exp["duration"] = _format_duration(duration)
    profile["experiment"] = exp

    out_cfg = {} if profile.get("output") is None else profile["output"]
    _req(isinstance(out_cfg, dict), "options.output must be an object")
    out_cfg.setdefault("format", "json")
    out_cfg.setdefault("real_time", False)
    if not out_cfg.get("file"):
        out_cfg["file"] = str(workdir / "xylem_results.json")
    else:
        _req(isinstance(out_cfg["file"], str), "options.output.file must be a string")
        if not Path(out_cfg["file"]).is_absolute():
            out_cfg["file"] = str(workdir / out_cfg["file"])
    profile["output"] = out_cfg

    if isinstance(profile.get("request_dump"), dict) and isinstance(profile["request_dump"].get("directory"), str):
        if profile["request_dump"]["directory"] and not Path(profile["request_dump"]["directory"]).is_absolute():
            profile["request_dump"]["directory"] = str(workdir / profile["request_dump"]["directory"])

    vfio_bind = False
    hugepages: dict[str, int] = {}
    ntcp = profile.get("ntcp")
    uses_ntcp = any(g.get("transport") == "ntcp" for g in groups)
    _req(not (uses_ntcp and ntcp is None), "traffic group uses transport='ntcp' but options.ntcp is missing")

    if ntcp is not None:
        _req(isinstance(ntcp, dict), "options.ntcp must be an object")
        backend = ntcp.get("backend", "tun")
        _req(isinstance(backend, str), "options.ntcp.backend must be a string")
        ntcp_threads = sorted({t for g in groups if g.get("transport") == "ntcp" for t in g["threads"]})
        _req(len(ntcp_threads) > 0, "options.ntcp set, but no traffic group uses transport='ntcp'")

        if backend == "dpdk":
            dpdk = {} if ntcp.get("dpdk") is None else ntcp["dpdk"]
            _req(isinstance(dpdk, dict), "options.ntcp.dpdk must be an object")
            dev_args = dpdk.pop("device_args", None)
            if not dpdk.get("device"):
                pci = nic.get("pci")
                _req(isinstance(pci, str) and bool(pci.strip()), "ntcp.dpdk.device omitted and endpoint.nic.pci missing")
                _req(dev_args is None or isinstance(dev_args, str), "ntcp.dpdk.device_args must be a string")
                dpdk["device"] = f"{pci.strip()},{dev_args}" if dev_args else pci.strip()
            _resolve_ntcp_addrs(dpdk, "dpdk", ntcp_threads, endpoint, peers)

            eal = list(dpdk.get("eal_args") or [])
            _req(all(isinstance(a, str) for a in eal), "ntcp.dpdk.eal_args must be a list of strings")
            # Defer lcore parsing/defaulting to Rust (xylem-transport/src/ntcp/dpdk.rs).
            has_flag = lambda names: any(a == n or a.startswith(f"{n}=") for a in eal for n in names)
            prefix = []
            if not has_flag(("--in-memory", "--no-huge")):
                prefix.append("--in-memory")
            if not has_flag(("--file-prefix",)):
                prefix.append(f"--file-prefix={file_prefix or f'xylem-{uuid.uuid4().hex[:12]}'}")
            dpdk["eal_args"] = prefix + eal
            ntcp["dpdk"] = dpdk

            vfio_bind = (not dpdk["device"].startswith("net_")) and (str(nic.get("driver") or "").strip() not in BIFURCATED_DRIVERS)
            if "--no-huge" not in dpdk["eal_args"]:
                _req(_is_int(dpdk_queue_pages) and dpdk_queue_pages > 0, "ntcp.dpdk with hugepages requires --dpdk-queue-pages")
                hugepages = {"1G": 0, "2M": len(ntcp_threads) * dpdk_queue_pages + DPDK_EAL_RESERVE_2M}

        elif backend == "mlx5":
            mlx5 = {} if ntcp.get("mlx5") is None else ntcp["mlx5"]
            _req(isinstance(mlx5, dict), "options.ntcp.mlx5 must be an object")
            if not mlx5.get("device"):
                dev = nic.get("pci") or nic.get("interface")
                _req(isinstance(dev, str) and bool(dev.strip()), "ntcp.mlx5.device omitted and endpoint.nic.pci/interface missing")
                mlx5["device"] = dev.strip()
            _resolve_ntcp_addrs(mlx5, "mlx5", ntcp_threads, endpoint, peers)
            ntcp["mlx5"] = mlx5

        elif backend != "tun":
            raise PlanError(f"unsupported ntcp.backend {backend!r}")

    workdir.mkdir(parents=True, exist_ok=True)
    profile_path = workdir / "xylem_profile.toml"
    profile_path.write_text(tomli_w.dumps(_strip_nones(profile)), encoding="utf-8")

    bin_path = xylem_bin if xylem_bin is not None else Path(__file__).resolve().parent / "xylem"
    return {
        "version": 1,
        "tasks": [{
            "name": "xylem",
            "argv": [str(bin_path), "-P", str(profile_path)],
            "env": {},
            "cpus": list(cpus),
            "completion": "driver",
            "allowed_exit_codes": [0, 2, 3],
            "ready": None,
            "sync_agents": ["xylem"],
            "stop": {"signal": "SIGINT", "timeout_s": DEFAULT_STOP_TIMEOUT_S},
        }],
        "host": {"vfio_bind": vfio_bind, "hugepages": hugepages, "sysctls": {}},
        "hooks": {},
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Rhea v1 plan entrypoint for Xylem")
    parser.add_argument("--xylem-bin", type=Path, default=None, help="Override xylem binary path")
    parser.add_argument("--dpdk-queue-pages", type=int, default=None, help="Per-queue 2 MiB hugepages from pkg.query")
    args = parser.parse_args(argv)
    try:
        print(json.dumps(plan(sys.stdin.read(), xylem_bin=args.xylem_bin, dpdk_queue_pages=args.dpdk_queue_pages), indent=2))
    except (PlanError, OSError, ValueError, KeyError, TypeError) as err:
        print(f"xylem-plan: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
