"""The runs and the verdict of loss_vs_linux.sh, which starts this inside its namespaces.

    loss_vs_linux.py XYLEM WORKDIR SEED [--short]

The path, the same for both clients but for the first hop:

    network namespace "client"                                      network namespace "server"
    xylem, ntcp -- TUN ntcp0 --\\
                                kernel -- TUN wire0 -- lossy_wire -- TUN wire1 -- kernel -- redis-server
    xylem, Linux's TCP --------/

lossy_wire.c loses the frames, only from client to server, and counts them. Its line rate is below what the CPUs
manage, so without losses both clients are served alike. xylem keeps 4 or 64 requests open on each of 2 connections,
half SET and half GET with values of 64,000 bytes (xylem takes no Redis reply over 64 KiB). SACK is switched off at
the server, so neither direction uses it: then only duplicate ACKs tell of a loss.

Linux is the measure: a cell compares PAIRS pairs of runs, one with ntcp and one with Linux's TCP, with the same seed
and on the same CPUs. The seed fixes xylem's requests and the wire's draws, but not which segment is on the wire at
that moment. So the figures are per lost frame, over all pairs.

A cell FAILS if ntcp
  - ends a run with a request without an answer or a stuck connection;
  - has more timeouts per 1,000 lost frames than TIMEOUTS_RATIO times Linux's plus TIMEOUTS_MORE;
  - sends more than RESENDS_RATIO times Linux's resends per lost frame;
  - serves less than SERVED_RATIO of Linux's rate, by the median of the pairs;
  - without losses: has any timeout once its connections are open, or more than QUIET_RESENDS resends per frame;
  - in MIN_PAIRS of its runs or more has a timeout before its connections are open.

What it tolerates, knowingly:
  - ntcp gets back to speed more slowly than Linux after a timeout. That is within SERVED_RATIO as long as timeouts
    are as rare as Linux's.
  - With single losses both have a few timeouts per 1,000 lost frames, and by chance ntcp has several times Linux's in
    some runs. TIMEOUTS_MORE lets them pass. So a fault that adds fewer than that passes too.
  - With single losses and 64 requests open Linux itself resends 0.7 to 2.3 times per lost frame. So ntcp, at about
    0.7, could resend much more there and still pass.
  - Being better than Linux is never an error.

It CAN'T JUDGE a cell, and then doesn't pass, if too few frames were lost or too few pairs are left. A pair is
disturbed if a thread waited too long for its CPU, if the wire or ntcp's thread stood still for too long, if a frame was
dropped anywhere but in lossy_wire, or if Linux's run had a problem. It is made again once and then left out.
"""

import json
import os
import pathlib
import re
import shutil
import signal
import statistics
import subprocess
import sys
import time

# (name, SACK at the server, losses, requests open per connection)
CELLS = [
    ("no SACK, bursts, 4 open", 0, "burst", 4),
    ("no SACK, bursts, 64 open", 0, "burst", 64),
    ("no SACK, single losses, 4 open", 0, "single", 4),
    ("no SACK, single losses, 64 open", 0, "single", 64),
    ("SACK, bursts, 64 open", 1, "burst", 64),
    ("no SACK, no losses, 64 open", 0, "none", 64),
]
# --short runs only these, in which waiting for the timer shows most
SHORT = 2
PAIRS = 5
WARMUP_S, WINDOW_S = 1, 5
LINE_MBIT = 500
CONNECTIONS = 2
VALUE_BYTES = 64_000

TIMEOUTS_RATIO, TIMEOUTS_MORE = 2, 10
RESENDS_RATIO = 1.5
SERVED_RATIO = 0.90
QUIET_RESENDS = 1 / 10_000

MIN_PAIRS, MIN_LOST = 3, 500
# Part of a run that a thread may wait for its CPU, and the longest time the wire and ntcp's thread may stand still:
# ntcp's and Linux's resend timers are 200 ms, and ntcp looks at its timers before it reads the frames that wait
MAX_WAIT_PCT, MAX_STALL_MS, MAX_PAUSE_MS = 5, 100, 150

ALLOWED_CPUS = sorted(os.sched_getaffinity(0))


def cannot_judge(why):
    print(f"CAN'T JUDGE: {why}")
    sys.exit(3)


def sh(*command, namespace=None):
    enter = ["nsenter", f"--net=/run/netns/{namespace}"] if namespace else []
    return subprocess.run([*enter, *map(str, command)], check=True, stdout=subprocess.PIPE, text=True).stdout


def quiet_cpus():
    """One CPU for each of client, server and wire, on the three quietest cores, never two on one core"""
    cores = {}
    for cpu in ALLOWED_CPUS:
        text = pathlib.Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list").read_text()
        ranges = [part.split("-") for part in text.strip().split(",")]
        cores.setdefault(tuple(c for r in ranges for c in range(int(r[0]), int(r[-1]) + 1)), cpu)
    if len(cores) < 3:
        cannot_judge(f"three CPUs on different cores are needed, this process may run on {ALLOWED_CPUS}")

    def busy():
        lines = [line.split() for line in open("/proc/stat") if re.match(r"cpu\d", line)]
        # All but idle and iowait
        return {int(f[0][3:]): sum(map(int, f[1:9])) - int(f[4]) - int(f[5]) for f in lines}

    before = busy()
    time.sleep(0.5)
    after = busy()
    ranked = sorted(cores, key=lambda core: sum(after[c] - before[c] for c in core))
    chosen = [cores[core] for core in ranked[:3]]
    # This process does little during a run; keep it off the chosen cores if there is another one
    rest = set(ALLOWED_CPUS) - {c for core in ranked[:3] for c in core}
    os.sched_setaffinity(0, rest or ALLOWED_CPUS)
    return chosen


def tcp_counters(namespace):
    """The kernel's Tcp and TcpExt counters"""
    counters = {}
    for name in ("snmp", "netstat"):
        lines = sh("cat", f"/proc/self/net/{name}", namespace=namespace).splitlines()
        for names, values in zip(lines[::2], lines[1::2]):
            counters |= zip(names.split()[1:], map(int, values.split()[1:]))
    return counters


def cpu_wait_ns(pid):
    return int(pathlib.Path(f"/proc/{pid}/schedstat").read_text().split()[1])


def profile(out, transport, depth, seed, cpu):
    text = f"""
[experiment]
name = "loss-vs-linux"
seed = {seed}
warmup = "{WARMUP_S}s"
duration = "{WINDOW_S}s"
drain_timeout = "5s"

[[traffic_groups]]
name = "redis"
protocol = "redis"
transport = "{transport}"
target = "10.76.0.1:6379"
threads = [{cpu}]
connections_per_thread = {CONNECTIONS}
max_pending_per_connection = {depth}
traffic_policy = {{ type = "closed-loop" }}

[traffic_groups.protocol_config]
keys = {{ strategy = "random", max = 16, value_size = {VALUE_BYTES} }}

[traffic_groups.protocol_config.operations]
strategy = "weighted"
commands = [{{ name = "get", weight = 0.5 }}, {{ name = "set", weight = 0.5 }}]

[output]
format = "json"
file = "{out}/results.json"
"""
    if transport == "ntcp":
        # The timeouts and resends are read from the log's ntcp_counters lines
        text += """
[ntcp]
backend = "tun"
mtu = 1500
counters_interval_ms = 10
endpoints = [{ ifname = "ntcp0", local_ip = "10.77.0.2" }]
"""
    (out / "profile.toml").write_text(text)


def one_run(transport, sack, loss, depth, seed, cpus, out):
    """Runs xylem once, in network namespaces of its own, and returns the run's figures"""
    client_cpu, server_cpu, wire_cpu = cpus
    out.mkdir(parents=True)
    processes = []
    for namespace in ("client", "server"):
        sh("ip", "netns", "add", namespace)
        # Buffers and congestion control are Linux's defaults, whatever the host has set
        sh("sh", "-ec", f"""
            ip link set lo up
            cd /proc/sys/net
            if [ -d ipv6 ]; then echo 1 >ipv6/conf/all/disable_ipv6; echo 1 >ipv6/conf/default/disable_ipv6; fi
            cd ipv4
            echo 1 >ip_forward
            echo cubic >tcp_congestion_control
            echo 4096 131072 6291456 >tcp_rmem
            echo 4096 16384 4194304 >tcp_wmem
            echo {sack if namespace == "server" else 1} >tcp_sack""", namespace=namespace)
    try:
        # The losses end a little before the window, so that a request still open after the drain is a stuck one
        wire = subprocess.Popen(
            [out.parent.parent / "lossy_wire", str(wire_cpu),
             "/run/netns/client", "wire0", "/run/netns/server", "wire1",
             str(LINE_MBIT), loss, str(seed), str(WARMUP_S * 1000), str((WARMUP_S + WINDOW_S) * 1000 - 100)],
            stdout=subprocess.PIPE, text=True)
        processes.append(wire)
        if wire.stdout.readline() != "ready\n":
            raise RuntimeError("lossy_wire did not start")
        links = [("client", "wire0", "10.76.0.2/24"), ("server", "wire1", "10.76.0.1/24")]
        if transport == "ntcp":
            sh("ip", "-n", "client", "tuntap", "add", "dev", "ntcp0", "mode", "tun")
            links.append(("client", "ntcp0", "10.77.0.1/24"))
        for namespace, device, address in links:
            # Queues that no window fills: only the wire may lose a frame
            sh("ip", "-n", namespace, "addr", "add", address, "dev", device)
            sh("ip", "-n", namespace, "link", "set", device, "mtu", 1500, "txqueuelen", 20000, "up")
            sh("tc", "-n", namespace, "qdisc", "replace", "dev", device, "root", "pfifo", "limit", 20000)
        sh("ip", "-n", "server", "route", "add", "default", "via", "10.76.0.2")

        with open(out / "server.log", "w") as log:
            server = subprocess.Popen(
                ["nsenter", "--net=/run/netns/server", "taskset", "-c", str(server_cpu),
                 "redis-server", "--port", "6379", "--bind", "10.76.0.1", "127.0.0.1", "--protected-mode", "no",
                 "--save", "", "--dir", out, "--enable-debug-command", "local"],
                stdout=log, stderr=subprocess.STDOUT)
        processes.append(server)
        deadline = time.monotonic() + 10
        while "Ready to accept connections" not in (out / "server.log").read_text():
            if server.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"redis-server did not start: {(out / 'server.log').read_text()}")
            time.sleep(0.02)
        # The values that a GET finds before the first SET of its key
        sh("redis-cli", "debug", "populate", 16, "key", VALUE_BYTES, namespace="server")

        profile(out, transport, depth, seed, client_cpu)
        waited, began = {p: cpu_wait_ns(p.pid) for p in processes}, time.monotonic()
        if transport == "ntcp":
            # xylem attaches ntcp0 itself. Hold its first SYN in wire0 until the return path is up.
            wire.send_signal(signal.SIGSTOP)
            if not os.WIFSTOPPED(os.waitpid(wire.pid, os.WUNTRACED)[1]):
                raise RuntimeError("lossy_wire exited before the client started")
        with open(out / "xylem.log", "w") as log:
            client = subprocess.Popen(
                ["timeout", "-k", "5", str(WARMUP_S + WINDOW_S + 30), "nsenter", "--net=/run/netns/client",
                 "taskset", "-c", str(client_cpu), sys.argv[1], "-P", out / "profile.toml"],
                stdout=log, stderr=subprocess.STDOUT,
                env={**os.environ, "RUST_LOG": "info", "XDG_RUNTIME_DIR": str(out)})
            with client:
                if transport == "ntcp":
                    while client.poll() is None:
                        link = json.loads(sh("ip", "-j", "-n", "client", "link", "show", "dev", "ntcp0"))[0]
                        if link["operstate"] == "UP":
                            break
                    wire.send_signal(signal.SIGCONT)
                status = client.wait()
        lasted_ns = (time.monotonic() - began) * 1e9
        wait_pct = {name: 100 * (cpu_wait_ns(p.pid) - waited[p]) / lasted_ns
                    for name, p in zip(("wire", "server"), processes)}

        counters = tcp_counters("client")
        dropped = 0
        for namespace in ("client", "server"):
            for line in sh("cat", "/proc/self/net/dev", namespace=namespace).splitlines()[2:]:
                fields = line.split(":")[1].split()
                dropped += int(fields[3]) + int(fields[11])
        wire.terminate()
        wire_did = json.loads(wire.communicate(timeout=10)[0])
    finally:
        for process in processes:
            process.kill()
            process.wait()
        for namespace in ("client", "server"):
            sh("ip", "netns", "del", namespace)

    run = {"transport": transport, "seed": seed, "cpus": cpus, "status": status, "problems": [], "dropped": dropped,
           "lost": wire_did["lost"], "frames": wire_did["frames_a_to_b"], "stall_ms": wire_did["longest_gap_us"] / 1000}
    if transport == "ntcp":
        lines = [line for line in (out / "xylem.log").read_text().splitlines() if "ntcp_counters " in line]
        # The first poll counts handshake timeouts. Before we held the wire, the first SYN-ACK sometimes
        # reached wire0 before ntcp0 was up and never appeared on ntcp0. The SYN timed out after 1 s.
        for key, name in (("timeouts", "timeouts"), ("resends", "retransmitted_segments")):
            first, last = (int(re.search(rf" {name}=(\d+)", line)[1]) for line in (lines[0], lines[-1]))
            run[key] = last - first
        run["early_timeouts"] = int(re.search(r" timeouts=(\d+)", lines[0])[1])
        logged = [int(re.search(r" monotonic_ns=(\d+)", line)[1]) for line in lines]
        run["pause_ms"] = max((b - a for a, b in zip(logged, logged[1:])), default=0) / 1e6
    else:
        run["timeouts"], run["resends"] = counters["TCPTimeouts"], counters["RetransSegs"]
    if status != 0:
        run["problems"].append(f"xylem ended with status {status}")
    run["served"] = 0.0
    if (out / "results.json").exists():
        results = json.loads((out / "results.json").read_text())
        run["served"] = results["global"]["throughput_rps"]
        requests = results["global"]["requests"]
        run["problems"] += [f"{requests[k]} requests {k}"
                            for k in ("timed_out", "unsent", "failed", "errors") if requests[k]]
        for group in results["traffic_groups"]:
            stalled = sum(c.get("stalled", False) for c in group["connection_addrs"])
            if stalled or "lost_connections" in group:
                run["problems"].append(f"{stalled} connections stalled, lost: {group.get('lost_connections', 'none')}")
        [worker] = results["worker_threads"]
        wait_pct["client"] = 100 * worker["window_wait_ns"] / (WINDOW_S * 1e9)
    else:
        run["problems"].append("no results")
    run["wait_pct"] = {name: round(pct, 1) for name, pct in wait_pct.items()}
    (out / "run.json").write_text(json.dumps(run, indent=1) + "\n")
    return run


def disturbance(ntcp, linux):
    """Why a pair can't be used, or None"""
    for run in (ntcp, linux):
        who = "ntcp's" if run is ntcp else "Linux's"
        for thread, pct in run["wait_pct"].items():
            if pct >= MAX_WAIT_PCT:
                return f"in {who} run the {thread} waited {pct} % of the time for its CPU"
        if run["stall_ms"] >= MAX_STALL_MS:
            return f"in {who} run the wire stood still for {run['stall_ms']:.0f} ms"
        if run["dropped"]:
            return f"in {who} run {run['dropped']} frames were dropped outside the wire"
    if ntcp["pause_ms"] >= MAX_PAUSE_MS:
        return f"ntcp's thread stood still for {ntcp['pause_ms']:.0f} ms"
    if linux["problems"]:
        return f"Linux's own run had a problem: {'; '.join(linux['problems'])}"
    return None


def judge(loss, pairs, problems):
    """(verdict, reasons) of a cell, and prints its two rows"""
    figures = []
    for side in (0, 1):
        runs = [pair[side] for pair in pairs]
        lost, timeouts, resends, frames = (sum(r[k] for r in runs) for k in ("lost", "timeouts", "resends", "frames"))
        served = statistics.median(r["served"] for r in runs) if runs else 0
        figures.append((lost, timeouts, resends, frames))
        per_lost = f"{1000 * timeouts / lost:>9.1f} {resends / lost:>8.2f}" if lost else f"{'-':>9} {'-':>8}"
        print(f"  {('ntcp', 'Linux')[side]:<6} {len(runs):>4} {lost:>7} {timeouts:>9} {per_lost} {resends:>8}"
              f" {served:>8.0f}")
    (lost, timeouts, resends, frames), (linux_lost, linux_timeouts, linux_resends, _) = figures
    failed, unsure = list(problems), []
    early = sum(ntcp["early_timeouts"] > 0 for ntcp, _ in pairs)
    if early:
        print(f"  {early} of ntcp's runs had a timeout before the connections were open")
    if early >= MIN_PAIRS:
        failed.append(f"timeouts before the connections were open in {early} runs, the limit is {MIN_PAIRS - 1}")
    if len(pairs) < MIN_PAIRS:
        unsure.append(f"only {len(pairs)} of {PAIRS} pairs were undisturbed, {MIN_PAIRS} are needed")
    else:
        ratio = statistics.median(n["served"] / l["served"] for n, l in pairs)
        if ratio < SERVED_RATIO:
            failed.append(f"served {ratio:.2f} of Linux's rate, the limit is {SERVED_RATIO:.2f}")
        if loss == "none":
            if timeouts:
                failed.append(f"{timeouts} timeouts without a lost frame")
            if resends > QUIET_RESENDS * frames:
                failed.append(f"{resends} resends in {frames} frames without a lost one")
        elif min(lost, linux_lost) < MIN_LOST:
            unsure.append(f"only {lost} (ntcp) and {linux_lost} (Linux) frames were lost, {MIN_LOST} are needed")
        else:
            limit = TIMEOUTS_RATIO * 1000 * linux_timeouts / linux_lost + TIMEOUTS_MORE
            if 1000 * timeouts / lost > limit:
                failed.append(f"{1000 * timeouts / lost:.1f} timeouts per 1,000 lost frames, the limit is {limit:.1f}")
            limit = RESENDS_RATIO * linux_resends / linux_lost
            if resends / lost > limit:
                failed.append(f"{resends / lost:.2f} resends per lost frame, the limit is {limit:.2f}")
    return ("FAILED", failed) if failed else ("CAN'T JUDGE", unsure) if unsure else ("ok", [])


def main():
    work, seed = pathlib.Path(sys.argv[2]), int(sys.argv[3])
    cells = CELLS[:SHORT] if sys.argv[4:] == ["--short"] else CELLS
    began = time.monotonic()
    pairs, problems, notes = [[] for _ in cells], [[] for _ in cells], []
    # Every cell once, then every cell again: a busy spell of the host doesn't hit one cell alone
    for number in range(PAIRS):
        for index, (name, sack, loss, depth) in enumerate(cells):
            for attempt in (1, 2):
                cpus = quiet_cpus()
                order = ("ntcp", "tcp") if (number + index) % 2 else ("tcp", "ntcp")
                runs = {t: one_run(t, sack, loss, depth, 1000 * seed + number, cpus,
                                   work / f"cell{index + 1}" / f"pair{number + 1}-{attempt}-{t}") for t in order}
                # A stuck connection has no excuse, not even a disturbed run
                problems[index] += runs["ntcp"]["problems"]
                why = disturbance(runs["ntcp"], runs["tcp"])
                if why is None:
                    pairs[index].append((runs["ntcp"], runs["tcp"]))
                    break
                notes.append(f"{name}, pair {number + 1}: {why}; {'made again' if attempt == 1 else 'left out'}")
                print(notes[-1], flush=True)
        print(f"{number + 1} of {PAIRS} pairs of each cell after {time.monotonic() - began:.0f} s", flush=True)

    print(f"\n  {'client':<6} {'runs':>4} {'lost':>7} {'timeouts':>9} {'per 1,000':>9} {'resends/':>8} {'resends':>8}"
          f" {'served':>8}")
    print(f"  {'':<6} {'':>4} {'frames':>7} {'':>9} {'lost':>9} {'lost':>8} {'':>8} {'per s':>8}")
    verdicts = []
    for index, (name, _, loss, _) in enumerate(cells):
        print(name)
        verdict, reasons = judge(loss, pairs[index], problems[index])
        print(f"  {verdict}{': ' if reasons else ''}{'; '.join(reasons)}")
        verdicts.append(verdict)
        if verdict == "ok":
            shutil.rmtree(work / f"cell{index + 1}")
    print(f"\nseed {seed}, {time.monotonic() - began:.0f} s, {sum('made again' in n for n in notes)} pairs made again, "
          f"{sum('left out' in n for n in notes)} left out")
    if "FAILED" in verdicts:
        print("FAILED")
        return 1
    if "CAN'T JUDGE" in verdicts:
        print("CAN'T JUDGE, so not passed")
        return 3
    print("PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
