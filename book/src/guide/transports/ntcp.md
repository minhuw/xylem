# ntcp (User-Space TCP)

The `ntcp` transport runs TCP in user space with [ntcp](https://github.com/minhuw/ntcp), a caller-driven TCP/IP stack, instead of the kernel's TCP. Each worker thread runs its own ntcp stack, which sends and receives packets through a packet backend: a Linux TUN device (raw IP packets), a DPDK port, AF_XDP sockets on a network interface, or a ConnectX port driven by ntcp's own mlx5 driver (Ethernet frames, with ARP).

The target server sees an ordinary TCP client. Only the client side changes, so you can compare the kernel stack with a user-space stack against the same server.

## Building

ntcp is opt-in and Linux-only. Build xylem with the `ntcp` feature for the TUN backend:

```bash
cargo build --release --features ntcp
```

The DPDK backend needs the `ntcp-dpdk` feature, which links DPDK statically. Build it inside the nix dev shell, which provides the DPDK SDK (`pkg-config libdpdk`, with the mlx5 drivers) from ntcp's flake, on x86_64 Linux:

```bash
nix develop --command cargo build --release --features xylem-cli/ntcp-dpdk
```

Build and run DPDK binaries with nix's toolchain only: a binary linked against the host's glibc fails to load nix's rdma-core when EAL starts.

The AF_XDP backend needs the `ntcp-af-xdp` feature. It links libbpf and compiles an XDP program for the BPF target; the nix dev shell provides libbpf, a BPF-capable clang (`NTCP_BPF_CLANG`) and the Linux UAPI headers (`NTCP_BPF_CFLAGS`):

```bash
nix develop --command cargo build --release --features xylem-cli/ntcp-af-xdp
```

The mlx5 backend needs the `ntcp-mlx5` feature. It links rdma-core's libmlx5 and libibverbs, which the nix dev shell provides:

```bash
nix develop --command cargo build --release --features xylem-cli/ntcp-mlx5
```

The DPDK and mlx5 backends link into one binary: the flake's `ntcp-dpdk` package (`nix build .#ntcp-dpdk`) has both, and the profile's `backend` picks one.

A build without the feature rejects `transport = "ntcp"` (or `backend = "dpdk"`, `"af_xdp"` or `"mlx5"`) with an error saying that xylem was built without that support.

## TUN setup

Every worker thread that runs ntcp traffic needs its own TUN device and its own IP address. That address belongs to ntcp, not to the kernel: the kernel holds a different address on the same link and routes the replies to ntcp through the device.

```bash
# One device per ntcp thread; plain `ip tuntap add` creates IFF_NO_PI, which ntcp requires
sudo ip tuntap add dev ntcp0 mode tun user "$USER"
sudo ip addr add 10.73.0.1/24 dev ntcp0     # the kernel's side of the link
sudo ip link set ntcp0 mtu 1500 up
# ntcp then uses 10.73.0.2, which nothing else may use
```

The device must exist and be up before xylem starts; xylem attaches to it and never creates, configures or removes it. While its link is down ntcp keeps its packets and tries again every millisecond, so a run that starts with the link down fails with `Connection timeout`, and a link that goes down and comes back during a run costs latency and retransmissions, as with kernel TCP, but does not fail the run by itself. A device that is removed fails the run. The kernel side sees ntcp's packets arrive on `ntcp0`. To reach a server elsewhere, the kernel has to forward them (IP forwarding plus NAT, or routes back to `10.73.0.0/24` on the server's side). A server running on the same host can listen on `10.73.0.1` directly.

## DPDK setup

The DPDK backend drives one Ethernet port. Each worker thread that runs ntcp traffic gets one queue pair of the port and its own IPv4 address on the port's network; a flow rule steers that address to the thread's queue. The threads share one ARP table: ntcp resolves its next hops and answers ARP requests for its addresses itself.

- **The device.** EAL probes only the device you name (`-a`). With NVIDIA/Mellanox mlx5 NICs the port stays bound to `mlx5_core` (bifurcated driver) and needs `ib_uverbs` and `mlx5_ib` loaded; other NICs must be bound to `vfio-pci`. Name PMD arguments in the device string: `0000:05:00.0,dv_flow_en=1`.
- **Hugepages.** EAL needs hugepages, e.g. 1 GiB pages reserved at boot. `--in-memory` keeps EAL's files out of `/dev/hugepages` and `/var/run`. Besides EAL's own, each queue takes hugepage memory on the device's NUMA node, mostly for its mbuf pool, which grows about fourfold at MTU 9000: see [hugepage memory](#hugepage-memory). xylem refuses to start a port whose memory does not fit.
- **Received mbufs.** ntcp holds each received mbuf by reference until the data it carries is read, charging the connection the mbuf's 2368 bytes (9536 at MTU 9000), up to a frame budget per queue: F = `mbufs_per_queue` − RX descriptors − 32 (prefetched RX burst) − 2 × TX descriptors − 1.5 × the pool's cache (256), 12,895 mbufs with the defaults, whatever the number of threads: each queue has its own pool, which one thread uses. RX descriptors are `dpdk.rx_desc`, and a larger ring lowers F by as much: with 4096, F is 9,823 and ntcp copies past 7,367 held mbufs rather than 9,671. Past ¾ F mbufs out, ntcp collapses held mbufs into copies and copies arrivals instead of holding them, so readers that stop cannot empty the pool the NIC receives into. xylem logs each queue's F when its thread attaches the queue, and warns there if it is too small to hold any mbuf (for example `mbufs_per_queue = 3071`), in which case every received frame is copied; the run still starts. When a run ends, xylem warns for each thread whose stack copied arrivals or collapsed held mbufs (`rx_frames_copied`, `rx_frames_collapsed`).
- **Buffer shortage.** When a run ends, xylem logs a warning for each thread whose port ran short of mbufs: transmits that found the thread's pool empty and waited (`tx_nombuf`), and the port's receive buffer allocation failures (`rx_nombuf`) and packets the device dropped for want of a posted buffer (`rx_missed`). The two receive counts are the port's totals since it started, the same in every thread's warning; do not add them up. Where the NIC does not measure `imissed` (see below), the warning reads `rx_missed unmeasured (<reason>)`, never a count.
- **Receive drops in the window.** The first thread (queue 0) reads the port's `rx_nombuf` and `rx_missed` (`imissed`) just before the measurement window opens and again once its responses are drained, and fails the run if either rose, or if either cannot be read at both edges; it reports both rises as its `nic_rx_drops` in the [results](../output-formats.md#worker-threads). Where the NIC cannot measure `imissed` per port (mlx5 firmware that refuses the DevX q-counter, such as some ConnectX-4 Lx), `rx_missed` is unmeasured, never 0: xylem warns once at the window's start with the reason, checks `rx_nombuf` alone, logs at the window's end that `rx_nombuf` was unchanged and `rx_missed` unmeasured (with the reason), and reports `rx_missed` as null with the reason in `rx_missed_unmeasured`. Such a run does not show that the NIC dropped no received frames. An `rx_missed` measured at one edge and not at the other fails the run.
- **Privileges.** Run xylem as root (or with the capabilities DPDK needs for the device).
- **Addresses.** ntcp's addresses must be unused on the network, and must not be the kernel's address on that device.
- **The port takes the device's traffic.** The port is not isolated (on mlx5, an isolated port cannot read the NIC's clock, which NIC timestamps need), so while xylem runs, the kernel no longer receives the device's traffic. Keep management traffic on another interface.
- **TCP segmentation offload (TSO).** Off by default: ntcp hands the device every frame by itself. With `dpdk.tcp_segmentation = true` ntcp hands it TCP segments of up to 64 KiB, which the device splits into frames of the MTU, so the frames of one large write leave back to back instead of between other connections' frames. See [TCP segmentation offload](#tcp-segmentation-offload).
- **CPUs.** xylem pins worker thread N to CPU N, and attaches the thread's queue after pinning it. Unless `eal_args` name lcores, EAL's main lcore is the first CPU xylem may run on, and EAL starts no threads of its own. Busy-polling keeps each ntcp thread's CPU at 100%.

### Hugepage memory

Each mbuf holds a whole frame, so that ntcp never receives with RX scatter: its data room is the MTU and the port's L2 overhead (18 bytes, 22 on mlx5) rounded up to whole KiB, at least 2048 bytes. That is 2048 bytes at MTU 1500 and 9216 at MTU 9000. With DPDK's 128 bytes of headroom, 128-byte mbuf header and 64-byte pool object header, an mbuf takes 2368 bytes at MTU 1500 and 9536 at MTU 9000. Each queue (one per ntcp thread) takes:

- its mbuf pool, allocated whole when the port starts: `dpdk.mbufs_per_queue` mbufs, packed into pages so that none crosses one, plus 1.19 MB for the pool's header, its 128 lcore caches and its ring;
- an allowance of 4.2 MB for TX chunks. With zero-copy TX, ntcp can keep up to 64 chunks of 64 KiB each for reuse. It takes more from EAL as needed. If EAL runs short, ntcp can use 64 KiB chunks from the ordinary heap under the same [buffer memory limit](#buffer-memory). Without zero-copy TX, all chunks come from the ordinary heap. The driver copies heap data into mbufs on send.
- 1 MiB for the PMD's descriptor rings, an allowance (mlx5's take about 0.4 MB). A `dpdk.rx_desc` above 1024 adds 512 bytes a descriptor: 2.5 MiB in all at 4096.

With ntcp's default of 16383 mbufs on 2 MiB pages:

| `mtu` | Data room | Mbuf | Pool, a queue | A queue in all | 16 threads |
|-------|-----------|------|---------------|----------------|------------|
| 1500 | 2048 | 2368 | 40.0 MB | 45.3 MB | 724.3 MB (724,279,280 bytes) |
| 9000 | 9216 | 9536 | 158.1 MB | 163.3 MB | 2.61 GB (2,613,284,848 bytes) |

Reserve that much on the device's NUMA node beyond EAL's own use, e.g. 1,247 pages of 2 MiB (or three 1 GiB pages) for 16 threads at MTU 9000. Once EAL has probed the port, before it configures it or allocates a pool, xylem compares the need with what DPDK can still take there: the hugepages free on that node (`/sys/devices/system/node/nodeN/hugepages/*/free_hugepages` times the page size, every node for a device without one) and the free space in DPDK's heap. It refuses to start, naming both numbers, if the need does not fit. It also refuses an MTU whose frame is longer than the device receives (`max_rx_pktlen`; memif takes 1518 bytes at most, so no MTU above 1500) or than the longest mbuf (65407 bytes). With `--no-huge`, which maps no hugepages, an mbuf may not cross a 4 KiB page, so it takes 4096 bytes at MTU 1500 and 12288 at MTU 9000 (68.3 MB and 202.5 MB a pool) of the memory `-m` gives EAL. `dpdk.mbufs_per_queue` changes the pool size; xylem never lowers it.

### TCP segmentation offload

`dpdk.tcp_segmentation = true` (or `mlx5.tcp_segmentation = true` with the mlx5 backend) turns TSO on, for comparing runs with and without it. Without the key nothing changes. With it:

- **The device must offer it.** xylem fails at start, naming the key, if the port does not: ntcp needs the transmit offloads TCP_TSO, TCP_CKSUM and IPV4_CKSUM and a driver that tells how its transmit queues are set up; on mlx5, large sends and checksum offload. It fails too if the device cannot take two full segments at once, which rules out an `mtu` above about 32 KB, because ntcp would then send single frames without a word.
- **What ntcp sends.** A segment holds up to 64 frames and 64 KiB, and only one connection's data. The peer's window and the congestion window limit its length, and data of one frame or less still goes out as a single frame, so a run of small requests sees few long segments or none.
- **Small writes wait for more.** While a connection's previous write is still in the device, ntcp holds back a later one until it fills a segment or xylem polls again ([autocorking](#current-limitations), as Linux does). Without TSO that segment is one frame; with TSO it is up to 64 KiB or half the largest window the peer has offered. With several requests in flight on a connection, TSO thus also changes how requests are joined, not only who splits them.
- **Timestamps.** Unchanged for `timestamps = "user"`. With `"nic"`, the TX timestamp still marks scheduling on the host, now for the whole segment carrying the request's last byte. The measured interval can include time spent transmitting earlier frames of that segment.
- **Memory.** Each queue takes the same memory as without TSO, and xylem checks it the same way.
- **In the results.** Each worker's `ntcp_counters` has a `tcp_segmentation` object, which is absent without TSO: `aggregates`, the segments longer than a frame that the device took during the measured window, and `refused`, those it refused, whose data ntcp sent in single frames. xylem also warns at the end of a run if any was refused. `out_segments`, `retransmitted_segments` and `tx_fast_wire_packets` count frames with and without TSO.

## AF_XDP setup

The AF_XDP backend shares a network interface with the kernel. xylem attaches an XDP program to the interface; it hands IPv4 packets addressed to ntcp's addresses, and ARP for them, to an AF_XDP socket per worker thread, and passes all other traffic to the kernel, which keeps its own address and connections on the interface.

- **Privileges.** Run xylem as root (it needs `CAP_BPF`, `CAP_NET_ADMIN` and `CAP_NET_RAW`). Hosts with `kernel.unprivileged_bpf_disabled` still allow root.
- **UMEM.** Each thread's socket registers a 32 MiB UMEM (ntcp's default of 16384 frames of 2048 bytes), so a port of four threads takes 128 MiB. ntcp holds each received frame by reference until its data is read, up to 14,336 frames a socket (the rest fill the RX and TX rings), and copies arrivals past ¾ of that, with the same warning at the end of a run as DPDK's. Unless xylem has `CAP_IPC_LOCK` (root has it, a container's or user namespace's root does not), the kernel charges every UMEM to the user's locked memory and refuses one past `RLIMIT_MEMLOCK`, often 8 MiB. xylem then fails to start with an error naming the limit and the size the port needs: raise the memlock limit (`ulimit -l`, `LimitMEMLOCK=` of a systemd unit, `/etc/security/limits.conf`) to at least 32 MiB a thread, or grant `CAP_IPC_LOCK`. Other AF_XDP sockets of the same user count against the same limit.
- **Buffer shortage.** When a run ends, xylem warns for each thread whose socket the kernel found without a posted fill-ring frame (`rx_nombuf`) or dropped packets for want of one or with its RX ring full (`rx_missed`), the socket's own counts (`XDP_STATISTICS`).
- **Mode.** `mode = "native"` (default) runs the program in the driver and fails on a driver without native XDP; `"generic"` works on any interface, veth included, but is slower.
- **Queues.** With several threads, xylem installs ntuple rules (`ethtool -N`) that steer each thread's address to its queue, and ARP to one queue; the interface needs that many combined queues and ntuple filtering. One thread needs neither.
- **Addresses.** ntcp's addresses must be unused on the network and must not be the kernel's addresses.
- **veth.** A veth pair works in generic mode, with two requirements:
  - *One RX queue per end.* A veth has no ntuple filters, so xylem can steer nothing to a queue. With one enabled RX queue it needs no rules: every frame arrives on queue 0, which the only ntcp thread takes. A veth created with more (`numrxqueues 2`) fails at start with `steer 10.80.0.20 -> queue 0: ETHTOOL_GRXCLSRLCNT: Operation not supported`. `ip link add x0 type veth peer name x1` enables one queue per end; else create the pair with `numtxqueues 1 numrxqueues 1` on both ends, or set `ethtool -L <dev> rx 1 tx 1` on each end. Run one ntcp thread per veth.
  - *TX checksum offload off on the peer.* veth turns TX checksum offload on by default. The kernel on the peer end then sends its TCP segments with only a partial checksum, and generic XDP hands them to ntcp that way, so ntcp discards every SYN-ACK as a bad TCP checksum and no connection opens. Turn it off on the peer end (the kernel's side, where the server runs) with `ethtool -K x1 tx off`. When a connection does not open within the connect timeout, xylem's error names every reason the stack discarded packets for, and for TCP checksums adds this hint:

    ```text
    Error: Connection error: Traffic group 0: cannot open a connection to 10.80.0.1:9999: Connection timeout; ntcp (10.80.0.20) discarded 4 packets: TCP_CSUM 4; TCP checksums failed: likely TX checksum offload on the peer side of a veth or other virtual link, which leaves partial checksums; turn it off there with `ethtool -K <dev> tx off`
    ```
- **Cleanup.** xylem removes the program, its addresses and its rules when the run ends.
- **Timestamps.** Copy mode, user-space timestamps only: no NIC timestamps, so `timestamps` must be `"user"`.

## mlx5 setup

The mlx5 backend drives one NVIDIA/Mellanox ConnectX port (ConnectX-5, ConnectX-6 Dx, ConnectX-7) with ntcp's own driver, ntcp-io-mlx5, which programs the NIC through rdma-core's DevX interface without DPDK. Each worker thread that runs ntcp traffic gets one queue pair of the port and its own IPv4 address, which a flow rule steers to its queue. ARP goes to the first thread's queue, and the threads share one ARP table. The same ntcp TCP code runs over it as over DPDK, so a run on each backend against the same server compares the two I/O paths.

- **The device.** The port stays bound to `mlx5_core` and needs `ib_uverbs` and `mlx5_ib` loaded. Name it by its netdev (`data1`), PCI address (`0000:ca:00.0`) or RDMA device (`mlx5_0`). xylem fails at start, naming `ntcp.mlx5.device`, if no RDMA device or netdev answers to it, or if the netdev's link is not up.
- **Privileges.** Run xylem as root, or with `CAP_NET_RAW`, without which the NIC refuses to create the port's transmit objects.
- **MTU.** The driver reads the netdev's MTU and does not set it, so set it beforehand (`ip link set data1 mtu 9000`). xylem refuses to start, naming `ntcp.mtu` and the netdev's MTU, unless the two are equal.
- **The port is isolated.** Only the IPv4 traffic addressed to ntcp's addresses, and every ARP frame, reach xylem. The kernel keeps the rest of the device's traffic: its own addresses, IPv6, LLDP. But the kernel sees no ARP on the netdev while xylem runs, so its own address there stops answering ARP. Keep management traffic on another interface. Unlike the DPDK backend, frames addressed to nobody never reach ntcp, so they do not count in its `discarded` counters. xylem fails at start, naming the key, if the NIC refuses the flow rule of an address (`ntcp.mlx5.local_ips[i]`) or the ARP rule (`ntcp.mlx5.device`).
- **Received buffers.** The receive queue posts one buffer per frame and never scatters a frame over several, so each buffer holds a whole frame of the MTU: by default the MTU plus 18 bytes of Ethernet header and VLAN tag, rounded up to 64 bytes and at least 2048. That gives 2048 bytes at MTU 1500 and 9024 at MTU 9000. ntcp holds each received buffer by reference until its data is read, up to a frame budget per queue, F = `rx_buffers_per_queue` − `rx_desc` − 64, and copies arrivals past ¾ of it, as on DPDK: past 11,472 with the defaults, and past 9,168 with `rx_desc = 4096`. xylem logs each queue's budget when its thread attaches the queue.
- **Memory.** Each queue allocates its buffers when its thread attaches it, from 2 MiB hugepages where it can get them, else from ordinary memory with transparent huge pages. No hugepage reservation is needed. RX buffers take `rx_buffers_per_queue` × `rx_buf_size` bytes. That comes to 33.6 MB at MTU 1500 and 147.8 MB at MTU 9000 with the default 16384 buffers. To that add 4 MiB of TX chunks and the TX bounce buffers (256 of the MTU plus 64 bytes, rounded up to 64, at least 2048 bytes each). With 16 threads at MTU 9000 that is about 2.5 GB. At startup xylem logs the size of the RX buffers and TX chunks, excluding the TX bounce buffers.
- **TX chunks.** xylem gives each queue a fixed pool of 64 chunks of 64 KiB each, registered with the NIC. All connections on the queue share those 4 MiB. Even a short write can keep a whole chunk busy. The queue's single allocator stops giving writers new slots when 16 or fewer are free, so writers can hold at most 48 registered chunks. When registered chunks run short, ntcp can use 64 KiB heap chunks under the same [buffer memory limit](#buffer-memory). The driver copies heap data on send and can use any free slot in the pool. Writes can still wait for memory, and sends can wait for space to copy.
- **Counters.** As on DPDK, the first thread reads the netdev's vport TX packets (ethtool `tx_vport_unicast_packets`, `_multicast_` and `_broadcast_`) outside the measured window, and reports them as `dpdk_port_id` 0 and `dpdk_port_tx_packets` (see [TCP fast-path counters](#tcp-fast-path-counters)). xylem reads them once at start and refuses a netdev they cannot be read from. At the pinned ntcp revision the driver counts no receive drops. Its device counters are unsupported, so no thread reports `rx_missed` or `rx_nombuf`, the measurement window's check of the client NIC's receive drops has nothing to read, and no thread's results carry `nic_rx_drops`. xylem logs that once at start, and each thread's stack logs at close that its device counters are unread.
- **Timestamps.** User-space timestamps only, as with AF_XDP: `timestamps = "nic"` needs the DPDK backend.
- **CPUs.** xylem pins worker thread N to CPU N and attaches the thread's queue after pinning it, so its buffers come from the thread's NUMA node. Busy-polling keeps each ntcp thread's CPU at 100%.

## Configuration

Set `transport = "ntcp"` in the traffic groups and add a top-level `[ntcp]` section. With the TUN backend:

```toml
[[traffic_groups]]
name = "echo"
protocol = "xylem-echo"
target = "10.73.0.1:9999"      # an ordinary socket address
transport = "ntcp"
threads = [0, 1]
connections_per_thread = 4
traffic_policy = { type = "closed-loop" }

[ntcp]
backend = "tun"                # the default
mtu = 1500                     # IP MTU of the links (default 1500)
endpoints = [
    { ifname = "ntcp0", local_ip = "10.73.0.2" },   # thread 0
    { ifname = "ntcp1", local_ip = "10.74.0.2" },   # thread 1
]
```

With the DPDK backend:

```toml
[[traffic_groups]]
name = "echo"
protocol = "xylem-echo"
target = "10.80.0.1:9999"
transport = "ntcp"
threads = [2, 3]
connections_per_thread = 1
traffic_policy = { type = "closed-loop" }
timestamps = "nic"             # optional: NIC timestamps, see below

[ntcp]
backend = "dpdk"
mtu = 1500

[ntcp.dpdk]
device = "0000:05:00.0,dv_flow_en=1"
eal_args = ["--in-memory", "--file-prefix=xylem"]
local_ips = ["10.80.0.12", "10.80.0.13"]   # thread 2, thread 3
prefix_len = 24
# gateway = "10.80.0.254"      # for targets outside 10.80.0.0/24
# rx_desc = 1024               # ntcp's default when left out
# tcp_segmentation = true      # TSO; off when left out
```

With the AF_XDP backend, the `[ntcp]` section is:

```toml
[ntcp]
backend = "af_xdp"

[ntcp.af_xdp]
ifname = "enp5s0"
mode = "native"                # or "generic"
local_ips = ["10.80.0.20", "10.80.0.21"]
prefix_len = 24
```

With the mlx5 backend, the `[ntcp]` section is:

```toml
[ntcp]
backend = "mlx5"
mtu = 9000                     # the netdev's MTU

[ntcp.mlx5]
device = "0000:ca:00.0"        # or the netdev ("data1") or RDMA device ("mlx5_0")
local_ips = ["10.80.0.30", "10.80.0.31"]   # thread 2, thread 3
prefix_len = 24
# gateway = "10.80.0.254"
# rx_buffers_per_queue = 16384 # ntcp's default when left out
# rx_desc = 1024               # ntcp's default when left out
# rx_buf_size = 9024           # sized for the MTU when left out
# tcp_segmentation = true      # TSO; off when left out
```

| Field | Description |
|-------|-------------|
| `backend` | Packet backend: `"tun"` (default), an existing Linux TUN device without packet information headers per thread; `"dpdk"`, one DPDK port shared by the threads; `"af_xdp"`, AF_XDP sockets on one interface; or `"mlx5"`, one ConnectX port driven by ntcp's own mlx5 driver, shared by the threads. |
| `mtu` | Match the device's IP MTU. ntcp accepts 68 to 65535 on IPv4 and 1280 to 65535 on IPv6. ntcp advertises an MSS of the MTU less 40 bytes on IPv4 and 60 on IPv6. At MTU 9000 it advertises 8960 bytes on IPv4 and 8940 on IPv6. With TCP timestamps alone, an IPv4 segment can carry up to 8948 bytes of data at that MTU. xylem leaves path MTU discovery off, so outgoing IPv6 packets are limited to 1280 bytes. That leaves up to 1220 bytes of TCP data without options or 1208 with timestamps alone. A smaller MSS from the peer can reduce the data sent per segment on either IP version. On DPDK each mbuf holds a whole frame. At MTU 9000 the data room is 9216 bytes and each queue takes about 163 MB of hugepage memory with the default pool (45 MB at MTU 1500). See [hugepage memory](#hugepage-memory). |
| `counters_interval_ms` | Minimum time in milliseconds between `ntcp_counters` log lines per worker. Use `1000` for one second or `0` to disable. When omitted, `XYLEM_NTCP_COUNTERS=1` selects one second. Logging is off by default. |
| `rto_min_ms` | Minimum of every connection's resend timer in milliseconds, 1 to 1048 (optional integer; ntcp's default, 200 as Linux's, when left out). For diagnosis, with every backend. It must be longer than the server may hold back an ACK, see [minimum resend timer](#minimum-resend-timer). |
| `receive_burst` | A smaller limit on the packets ntcp receives per `Network::drive` call (1 to 64, default 64) leads to more ACKs and more calls on large downloads. |
| `retained_receive_packets` | Places of each thread's stack for received packets that wait (optional integer; ntcp's own number, one more than the thread's connection slots, when left out), with every backend. xylem refuses fewer than ntcp's own number, see [places for waiting packets](#places-for-waiting-packets). |
| `endpoints` | TUN: one `{ ifname, local_ip }` per worker thread that runs ntcp traffic groups. They map to those threads in ascending thread-ID order: with `threads = [4, 2]`, the first endpoint goes to thread 2 and the second to thread 4. |
| `endpoints[].ifname` | Name of that thread's TUN device. |
| `endpoints[].local_ip` | ntcp's own address on that device: unicast, not one of the kernel's addresses. |
| `dpdk.device` | DPDK: EAL devargs of the port, a PCI address (optionally with PMD arguments) or a virtual device. |
| `dpdk.eal_args` | More EAL arguments, after `-a DEVICE` (a virtual device: `--vdev DEVICE --no-pci`). |
| `dpdk.local_ips` | ntcp's IPv4 address for each worker thread that runs ntcp traffic groups, in ascending thread-ID order like `endpoints`. |
| `dpdk.prefix_len` | Prefix length of the on-link network of `local_ips`, 1 to 32. |
| `dpdk.gateway` | Router for targets outside that network (optional): another address on it. |
| `dpdk.mbufs_per_queue` | Mbufs in each queue's pool (optional; ntcp's default, 16383, when left out). It must be more than the queue's RX and TX descriptors together (1024 each by default): xylem refuses 0, and the port refuses to start with fewer. A power of two less one (4095, 16383) fills the pool's ring exactly. Each mbuf takes 2368 bytes of hugepage memory at MTU 1500 and 9536 at MTU 9000 (4096 and 12288 with `--no-huge`), see [hugepage memory](#hugepage-memory), and the pool sets how many received mbufs ntcp may hold, see [DPDK setup](#dpdk-setup). |
| `dpdk.rx_desc` | RX descriptors of each queue (optional; ntcp's default, 1024, when left out): how many frames the NIC can hand over while the thread does something else, before it drops them. xylem refuses 0, and a number that with the queue's 1024 TX descriptors is not below `dpdk.mbufs_per_queue`. A larger ring lowers the number of held mbufs past which ntcp copies received frames, see [DPDK setup](#dpdk-setup). The device may grant another number than requested, within its limits. The port's log line shows the requested one and each queue's line the granted one, which the [results](../output-formats.md#worker-threads) name too (`rx_desc`), unless the device's driver does not tell it. xylem warns if the frame budget shows that other rings were granted. Use a power of two: DPDK's mlx5 driver rounds other numbers up, which the frame budget does not show. |
| `dpdk.tcp_segmentation` | TCP segmentation offload (optional boolean; `false` when left out): ntcp hands the device TCP segments of up to 64 KiB, which it splits into frames. xylem refuses to start on a device that does not offer it, see [TCP segmentation offload](#tcp-segmentation-offload). |
| `af_xdp.ifname` | AF_XDP: the network interface. |
| `af_xdp.mode` | `"native"` (default) or `"generic"` XDP. |
| `af_xdp.local_ips`, `af_xdp.prefix_len`, `af_xdp.gateway` | As for DPDK: one address per ntcp thread, the on-link prefix and an optional router. |
| `mlx5.device` | mlx5 (required): the port's netdev name, PCI address or RDMA device name. |
| `mlx5.local_ips`, `mlx5.prefix_len`, `mlx5.gateway` | As for DPDK (`local_ips` and `prefix_len` required, `gateway` optional): one address per ntcp thread, the on-link prefix and an optional router. |
| `mlx5.rx_buffers_per_queue` | RX buffers of each queue (optional; ntcp's default, 16384, when left out), more than the queue's RX descriptors (`mlx5.rx_desc`). They set how many received frames ntcp may hold, and the queue's memory, see [mlx5 setup](#mlx5-setup). |
| `mlx5.rx_desc` | RX descriptors of each queue (optional; ntcp's default, 1024, when left out), as for DPDK: a power of two, at least 2 and below `mlx5.rx_buffers_per_queue`. The driver takes the number as it is, and the port's log line shows it. A larger ring lowers the number of held buffers past which ntcp copies received frames, see [mlx5 setup](#mlx5-setup). |
| `mlx5.rx_buf_size` | Bytes of each RX buffer (optional): a multiple of 64 that holds a frame of `mtu` plus 18 bytes. Left out, the frame rounded up to 64 bytes, at least 2048: 9024 at MTU 9000. |
| `mlx5.tcp_segmentation` | TCP segmentation offload, as for DPDK (optional boolean; `false` when left out). |

Validation requires the `[ntcp]` section whenever a group uses ntcp, and checks the selected backend's settings: exactly one endpoint (TUN) or address (DPDK) per ntcp thread, each address used once, and for TUN a different device per endpoint. The other backend's settings are ignored, so a profile can keep both and switch with `--set ntcp.backend=dpdk`. Groups sharing a thread share its endpoint or address. Groups on a thread must all use the same transport, as with every transport.

### Minimum resend timer

`rto_min_ms` sets the minimum of the resend timer (retransmission timeout, RTO) of every ntcp connection, for finding out what part the timer plays in a result:

```toml
[ntcp]
rto_min_ms = 20                # ntcp's default, 200, when left out
```

- **The timer.** ntcp resends data that has gone unacknowledged for SRTT + max(1 ms, 4 × RTTVAR), computed from the connection's round trips, but waits at least the minimum and at most 60 s. On a fast network the computed time is far below 200 ms, so the minimum is the timer. A minimum of 1 ms leaves ntcp's computed time as it is. Every expiry in a row doubles the wait, up to the 60 s. Until a connection has measured its first round trip the timer is 1 s, so the key does not change how soon a lost SYN is sent again.
- **Loss probes.** ntcp sends a tail loss probe before the timer expires. With several segments in flight it does so after 2 × SRTT + 2 ms, which the minimum only shortens if it is less. With a single segment in flight, such as a small request, ntcp would leave the server 500 ms more to acknowledge it, but never waits longer than the timer: the probe goes out when the timer would expire, and the timer starts again. The minimum therefore decides when a lost small request is sent again.
- **What a small value risks.** The minimum must be longer than the time the server may hold back an ACK, 10 to 200 ms depending on its stack (Linux: 40 ms, up to 200 ms). A server that acknowledges a request only with its response, and takes longer than the minimum, gets the request again although nothing was lost. That costs both sides frames, and if the second wait runs out too, it counts as a timeout and shrinks the congestion window. ntcp's allowance of 500 ms does not protect against this, since the timer cuts it short. Compare `loss_probes`, `timeouts`, `retransmitted_segments` and `dsack_received` in the [counters](#tcp-fast-path-counters) with those of a run without the key: D-SACKs report data that arrived twice.
- **Limits.** xylem refuses 0, which ntcp does not take, and more than 1048: ntcp's TCP fast path (DPDK and mlx5) cannot hold a longer timer, so ntcp would keep every connection off it.
- **In the results.** `experiment.ntcp_rto_min_ms` has the value. It is absent when the profile does not set the key or no group runs on ntcp.

### Places for waiting packets

A received packet waits in the stack while its connection's last frame does: the device refused that frame, or the address of its next hop isn't known yet. `retained_receive_packets` sets how many packets can wait at once on each thread:

```toml
[ntcp]
retained_receive_packets = 256 # ntcp's own number when left out
```

- **When all places are taken** by packets waiting for the device, ntcp pauses reception until a place opens or transmit attempts make no progress for 4 ms. The timer restarts whenever the device accepts a frame for transmission or the driver reclaims a TX buffer or descriptor. ntcp can drop a packet waiting for a neighbor's address sooner to free a place. When reception resumes, ntcp drops packets that need a place and find none (`SOCKET_BACKLOG` in the results' `drops`).
- **Frames taken at a time.** When no outgoing frame is waiting, the number of free places does not limit receive bursts. Use `receive_burst` to limit how many packets ntcp takes each time xylem drives the stack (64 by default). With `timestamps = "nic"` ntcp takes frames one at a time.
- **Limits.** The number holds for every thread. xylem refuses one below ntcp's own for any of them, naming the thread, and more than 4294967294. A thread has one connection slot for each connection it opens, control connections (such as NVMe/TCP's admin queues) included. With `max_requests_per_connection` it has [more](#connections-with-a-request-limit).
- **Memory.** At startup ntcp allocates room for one IP datagram per place and counts it against the thread's [buffer memory limit](#buffer-memory). It copies ordinary waiting packets into these places. Increasing `retained_receive_packets` increases the space each thread sets aside.
- **In the log and the results.** Each thread logs its number when it builds its stack, `ntcp (<ip>): retained_receive_packets=256 (requested) max_connections=5`, with `(default)` for ntcp's own. The results name it for each thread as `retained_receive_packets` in its [`ntcp_counters`](../output-formats.md#worker-threads), whether or not the profile sets it.

## TCP recovery counters

```bash
xylem -P profile.toml --set ntcp.counters_interval_ms=1000 >xylem.log 2>&1
```

At the default `info` log level, each worker's first serviced poll logs a baseline. Subsequent polls log `ntcp_counters` snapshots, including during a long poll when the stack runs again. A sleeping worker can leave a longer interval. For interval counts, subtract each cumulative counter's previous value on the same `thread` and `local_ip` in one run. Use `monotonic_ns` for elapsed time and `epoch_ms` (Unix milliseconds) to align with server logs. For the measured window, use intervals wholly inside `experiment.actual_load_loop_start_unix_us` and `experiment.actual_load_loop_end_unix_us` in the JSON results (Unix microseconds). Track startup, warmup and post-load drain separately. The JSON results also report each worker's increase in these counters, except `received` and `transmitted`, over the measured window itself, under `worker_threads[].ntcp_counters.tcp` (see [TCP fast-path counters](#tcp-fast-path-counters)).

| Counter | What it counts |
|---------|----------------|
| `received`, `transmitted` | Backend input and output frames, including control traffic. Output counts each segment of a transmit aggregate. |
| `out_segments` | TCP segments accepted for transmit carrying no retransmitted sequence space, including pure ACKs. |
| `timeouts` | Retransmission timer expirations, including handshakes and repeated backoffs. |
| `reno_failures` | On connections without SACK, timeouts outside recovery after a duplicate ACK for the oldest unacknowledged byte. |
| `sack_failures` | Timeouts outside recovery with a usable SACK block above the oldest unacknowledged byte. |
| `reno_recovery_failures`, `sack_recovery_failures` | Timeouts during NewReno fast recovery and SACK-based recovery (including RACK), respectively. |
| `loss_failures` | Timeouts while still recovering from an earlier timeout, even after a partial ACK. |
| `retransmitted_segments`, `timeout_retransmitted_segments` | TCP segments accepted for transmit that carry retransmitted sequence space, and the subset sent during timeout recovery. |
| `loss_probes`, `loss_probe_recoveries` | Tail loss probes sent, and ACKs showing that a retransmitting probe repaired a loss. |
| `sack_recoveries`, `reno_recoveries` | Entries into SACK-based recovery (RFC 6675 or RACK) and NewReno fast recovery, respectively. |
| `dsack_received` | ACKs carrying a D-SACK, including out-of-order D-SACKs. |

Each expiry in `timeouts` counts in at most one of the five `*_failures` counters, however many segments ntcp resends. Their sum can be less than `timeouts`. The difference is unclassified and includes first expiries outside recovery with no usable sign of loss.

While a connection is parked between the fast path and the stack, the first timeout in a row is unclassified and each further one counts in `loss_failures`. On handover the stack keeps the timer backoff and starts counting consecutive timeouts from zero.

For a per-frame retransmission ratio, sum each worker's interval increase in `retransmitted_segments` and divide by the sum of the corresponding increases in `transmitted`, when positive. For a per-request ratio, take the request denominator from the application results for the same window.

### TCP fast-path counters

Each `ntcp_counters` line also samples TCP fast-path state and cumulative events. Final JSON includes `worker_threads[].ntcp_counters` for every ntcp worker, even when periodic logging is off. The worker samples its network after warmup and before response drain. JSON preserves the flags and flow counts at both boundaries with `_start` and `_end` suffixes. For event counters and each entry in a reason map, JSON reports **end minus start** over the measured load loop. The worker owns one network across all its connections and traffic groups.

| Field | Meaning |
|-------|---------|
| `fast_path_supported`, `fast_path_active` | `fast_path_supported` reports whether the network supports the TCP fast path. Support requires a burst-capable IPv4 Ethernet backend with RX timestamp ranges off. `fast_path_active` is true when at least one flow is eligible for the fast path at the sample. Older releases reported the network's burst mode in this flag. |
| `active_flows`, `sync_pending_flows` | Read these gauges directly at each sample. They count flows eligible for the fast path and flows waiting for memory to synchronize state, respectively. Either can fall to zero. |
| `graduations`, `exits`, `graduate_rejects` | Entries into the fast path, exits by reason, and rejected entry attempts by reason. A flow can enter more than once. In periodic logs, difference `graduations` and each `exit_{reason}` and `graduate_reject_{reason}` counter separately. The JSON reason maps include zeroes. |
| `tx_accepted_writes` | Native scalar `Network::try_write` calls that accepted one or more bytes. A short positive receipt counts once. A retry counts only if it accepts bytes. Requests can share a write, and a single request can require several writes. |
| `tx_fast_writes` | Of those calls, writes accepted by ntcp's buffered fast entry. On xylem's scalar API each fast acceptance takes the whole slice and increments this count once. Later transmission can still fall back. |
| `tx_fast_write_fraction` | JSON fraction of accepted calls admitted by the fast entry, `tx_fast_writes / tx_accepted_writes`, or `null` for zero accepted writes. To combine workers, sum each count across their windows before dividing. |
| `tx_fast_wire_packets` | Fast DATA segments accepted for staging by the backend. This excludes pure ACKs and can precede a flush. For a coalescing diagnostic, divide `tx_fast_writes` by `tx_fast_wire_packets` when the latter is positive. Buffering across the window edges and later cold transmission can affect that ratio. |
| `rx_fallbacks`, `tx_fallbacks` | Core events keyed by upstream reason name in JSON. Log fields use `rx_fallback_` or `tx_fallback_` followed by that name. TX reasons can include attempts to emit a pure ACK. |
| `native_fallbacks` | The native counters `rx_native_non_fast`, `rx_slot_fallback`, `tx_payload_too_large`, `tx_egress_not_ready`, `tx_slow_queue_busy`, `tx_ring_would_block`, and `tx_retx_ring_full`. The log uses each name directly. `rx_native_non_fast` includes unclassified traffic sent to the slow path, such as ARP, failed packet validation and demux misses for cold connections or handshakes. The native `tx_retx_ring_full` and core `tx_fallbacks.retx_ring_full` count the same ring fallback event. Adding them counts it twice. Other writes can go directly to the ordinary path without recording a reason. |
| `drops` | Packets the worker's network discarded during the window, keyed by ntcp drop reason (`FAST_PATH_SYNC_PENDING`, `TCP_OLD_DATA`, ...). Only reasons that counted any are listed, so the field is absent when nothing was discarded. These are the stack's own counts, which the window edges read without querying the device. The `discarded N packets` warning at teardown names the same reasons, counted over the worker's whole run. |
| `tcp` | The window's increase in each [TCP recovery counter](#tcp-recovery-counters) except `received` and `transmitted`, keyed by its log name, including zeroes. The window edges read them with `drops`, from the stack's own counts. Older reports may omit the five `*_failures` counters or the whole object. |
| `tcp_segmentation` | JSON only, and only with [TSO](#tcp-segmentation-offload): the window's `aggregates`, the TCP segments longer than one frame that the device took to split, and `refused`, those it refused, whose data went out in single frames, including zeroes. |
| `polls`, `empty_polls`, `empty_poll_ns` | JSON only. Polls of the stack during the window, those that found nothing to do, and the time spent in those. They show whether a spinning worker was saturated; see [worker threads](../output-formats.md#worker-threads) for what each covers. The `polls=` and `empty_polls=` logged at teardown count the worker's whole run. |
| `max_drive_gap_ns`, `max_drive_gap_time_secs`, `max_rx_backlog`, `max_rx_backlog_time_secs`, `max_rx_backlog_ns` | JSON only. The longest time between two looks at the receive queue during the window, and the most frames received in a row of full drives, each with when it began. They tell a thread that came late from a burst of frames; see [worker threads](../output-formats.md#worker-threads) for what each covers. |
| `dpdk_port_id`, `dpdk_port_tx_packets` | On a supported mlx5 device, with the DPDK backend or the mlx5 backend (whose port is `dpdk_port_id` 0), the queue 0 worker publishes the sum of the hardware vport's TX unicast, multicast and broadcast packet counters. This includes all queues and any other traffic on that vport, counted before physical wire egress. A reading queries the NIC's firmware and takes milliseconds, so logs omit it and the worker reads it only twice, outside the measured window. JSON reports its increase from **queue 0's** first reading to its second. With timed warmup, queue 0 takes the first reading after all workers finish warmup and before the shared measurement start. Without timed warmup, the interval can start as soon as queue 0 finishes connecting or preloading, so it can include packets that other workers send to finish theirs. It ends once queue 0 has drained the window's responses and polled their TX timestamps, so it also counts that drain and the other workers' traffic until then. Neither reading delays a measured request: the window's shared start is set at least 10 ms after the first. Virtual memif ports and nonpublishing workers have no reading. The packet field is also omitted if a sample failed or the counter decreased. |

The RX counters describe individual fallback branches. They include events on control packets and omit traffic handled outside the burst path. ntcp exposes no cumulative count of fast RX data admissions for this API, so an RX hit fraction cannot be derived from these fields. Enabling NIC timestamp ranges prevents TCP fast-path admission. A measured worker with accepted writes can therefore have a genuine zero TX hit fraction.

## Connection ends

A connection's close reason tells xylem who ended it: `Reset`, `Normal` and `TimedOut` (R2, the SYN limit or keepalive giving up on a silent peer) are the peer's end, which makes the run invalid; `Aborted`, an abort of the client's own stack, fails the run (exit status 1), and so does a stopped network or a reason that names no side (`NetworkError`, none). ntcp's fast path aborts a connection whose sequence state contradicts itself and counts it as a discard: `FAST_PATH_RX_REWIND` for what it received, `FAST_PATH_FLIGHT_MISMATCH` for what it has in flight. A worker whose network counted any of either by the time it closed its connections also fails the run, naming the counts. See [lost connections](../thresholds.md#lost-connections).

## Connections with a request limit

`max_requests_per_connection` closes a connection after its last response and opens another for the next request. The side that closes first keeps the connection in TIME-WAIT for 60 s, and ntcp gives a port in TIME-WAIT to no other connection. Each thread has 28,232 ports (32768 to 60999) per destination, so who closes first decides how many connections a run can open:

- **The server closes first** (HTTP with `keep_alive = false`): no limit. The server's FIN may come after its response, so xylem closes a connection only once the FIN has arrived, while the next connection already opens. A server that has not closed a connection 5 s after its response fails the run, with an error that names the connection.
- **The client closes first** (HTTP with `keep_alive = true`): each thread can open 28,232 connections in 60 s, about 470 per second in a long run. The connect after that fails the run with `no ephemeral port is left for this destination (EADDRNOTAVAIL)` and the number of connections in TIME-WAIT.

A closing connection keeps its slot until the close handshake finishes. Each worker gets an extra slot for every connection that reconnects and 256 spare slots if any reconnect. These slots count towards the worker's [buffer memory limit](#buffer-memory). A run that still fills the stack fails with `all N connection slots of the stack are taken`.

Within a run, a Linux server accepts the SYN of a connection whose port it still holds in TIME-WAIT, since ntcp's TCP timestamps keep rising. Between runs they do not: see [No startup wait](#current-limitations).

## Buffer memory

At startup xylem sets a fixed buffer memory limit for each worker. The slot count in the startup log includes control connections and [reconnect slots](#connections-with-a-request-limit). xylem uses that count, the worker's IP version, MTU and TCP settings, and the attached backend's receive frame and transmit chunk sizes. By default the send buffer and receive window each start with a capacity of 64 KiB. The send capacity can grow to 4 MiB and the receive window capacity to 32 MiB. The receive queue's memory limit starts at 128 KiB and adjusts as ntcp measures frame overhead.

ntcp estimates how much buffer memory the stack would need with every slot in use and every send and receive buffer at its configured maximum. xylem sets the limit to twice that estimate. The estimate includes room for the first segment each way, [NIC timestamp records](#nic-timestamps-dpdk) when enabled and the full ICMP output queue including message data. Fixed charges include [places for waiting packets](#places-for-waiting-packets), IP reassembly, space for any reusable transmit chunks and the retransmit ring when the fast path is enabled.

Plan for all workers together. Host RAM does not enter the calculation, so the limits can add up to more memory than the host has. Workers allocate data buffers as needed. Allow separately for driver pools and rings, connection tables and xylem's own memory. To lower the limit, use fewer connections per worker. There is no profile setting for the limit. Startup fails if the MTU is invalid or the calculation overflows. The [DPDK hugepage check](#hugepage-memory) still applies.

ntcp counts the whole buffer of each received frame it holds, plus queue overhead. It counts whole transmit chunks until the peer acknowledges the data and the device releases the chunks. Short writes interleaved across connections can tie up many partly filled chunks.

The pressure threshold is fixed storage plus two thirds of the remaining limit. Pressure normally starts above that threshold and ends at or below fixed storage plus half the remaining limit. A refused allocation can trigger pressure earlier. Under pressure ntcp limits buffer growth.

When memory runs short, ntcp may accept only part of a write or make it wait. xylem retries the unsent bytes, with a timeout of 5 s by default for a blocking send. Opening a connection can fail with an out-of-memory error. A full receive queue or a shortage of buffer memory can make ntcp combine queued data, prune out-of-order data or drop segments. At shutdown xylem warns about memory pressure, writes that waited for memory and opens refused for lack of memory. It warns separately about receive queues that needed more space.

## NIC timestamps (DPDK)

With the DPDK backend, `timestamps = "nic"` pairs two timestamps on xylem's clock (`nic_calibrated`).

- **TX** marks ntcp's *Scheduled* stage for the request's last byte. This host-side pre-DMA timestamp does not confirm successful submission to the NIC or measure hardware TX completion or wire departure.
- **RX** comes from the hardware timestamp ntcp kept for the byte range containing each parsed reply's last byte in the TCP stream. Each worker converts it to xylem's clock with a fit over a sliding window of 32 paired clock readings. It takes 8 readings 15 ms apart at startup, then about one per second. Under load, the worker may take a reading later. One read can complete several replies with different RX timestamps, even when the first reply began in an earlier read.

When converted RX is at or after TX, `network_server_us` measures the interval from scheduling to reception, including any transmit delay. `user_round_trip_us` measures the whole user-space round trip. If `network_server_us` exceeds it, the split still counts, `host_stack_us` is zero and `host_stack_clamped` increases by one. Otherwise `host_stack_us` is the difference. If converted RX precedes TX, the request has no split and counts once in `kernel_split_missing.reversed`. The worker counts each read in `converted_rx_stamps` or `unconverted_rx_stamps` according to whether it could convert the timestamp of the read's last byte, regardless of TX.

The JSON results list each thread's calibration under `nic_clock_calibration`, with its residuals (the typical conversion error, about 0.1–0.2 µs on a ConnectX-5 VF) and the number of receives without a usable timestamp. See [Output Formats](../output-formats.md).

ntcp keeps the NIC's timestamps of up to 128 received segments per connection until xylem reads their data. A response of 128 KiB is 91 full segments at MTU 1500, so its last byte keeps its timestamp however late xylem reads it; at MTU 9000 that holds for about 1.1 MB. If more segments wait unread, because the response is longer and the thread was busy or its CPU was taken, ntcp drops the timestamps of those that arrive last.

If no timestamp covers a reply's last byte, that request has no split and counts in `kernel_split_missing.rx`. xylem never borrows a timestamp from a neighboring reply.

For each unsplit request, the [latency breakdown](../output-formats.md#latency-breakdown) uses the two user-space cycle readings for service latency. A group that splits only some service samples reports `clock = "mixed"` and logs a warning with the counts. If the group has service samples and no splits, it reports `clock = "user_space"` and fails the default [`kernel_split` validity check](../thresholds.md#validity). The group omits `kernel_split_missing` unless a sample lacked a split.

Earlier releases kept 4 segments' timestamps, so their latencies of responses longer than that can mix both kinds: compare them with newer ones only if `clock` is `nic_calibrated`.

## Testing without root

`just test-ntcp` runs an end-to-end test in an unprivileged user and network namespace (`unshare -rn`), with TUN devices that exist only inside it. It runs `xylem-echo-server` on the kernel side and compares ntcp with kernel TCP over the same devices, for one thread and for two. It then runs one request per connection against nginx, in closed loop and with Poisson arrivals. See `tests/ntcp/tun_netns.sh`. The DPDK backend needs a real NIC (or a virtual device) and root; its unit tests run the same code over a simulated NIC.

`just test-ntcp-tso` tests [TSO](#tcp-segmentation-offload) in such a namespace, over DPDK's `net_tap` and a TAP device. It checks that xylem refuses the device as it is, and then, with a small test-only addition to the driver, that ntcp hands it segments longer than a frame and that a server receives the same data with and without TSO. `net_tap` splits the segments in software, so this shows nothing about a NIC or its speed. See `tests/ntcp/tso_tap_netns.sh`.

`just test-ntcp-loss` compares ntcp with Linux's own TCP while frames get lost. Run it before a new ntcp commit is pinned: a stack that waits for its 200 ms resend timer where Linux resends at once still answers every request, so the other tests pass with it. Both clients send Redis SETs and GETs of 64,000 bytes to a `redis-server` over the same path of TUN devices, in which a small program loses frames on the way to the server: every frame for 200 µs, about every 50 ms (bursts), or each frame with a probability of 0.2 % (single losses). Most cells run without SACK, where only duplicate ACKs tell of a loss. The table at the end has two rows per cell:

```text
  client runs    lost  timeouts per 1,000 resends/  resends   served
               frames                lost     lost             per s
no SACK, bursts, 64 open
  ntcp      5    2564       182      71.0     0.93     2386      531
  Linux     5    4414        22       5.0     1.00     4425     1258
  FAILED: served 0.43 of Linux's rate, the limit is 0.90; 71.0 timeouts per 1,000 lost frames, the limit is 20.0
```

Read it against the Linux row, never against an earlier table: the losses are not the same from run to run, and the rates depend on the machine. A cell fails if ntcp leaves a request unanswered, serves less than 0.9 of Linux's rate, resends more than 1.5 times as much per lost frame, or has more timeouts per 1,000 lost frames than twice Linux's plus 10. That last allowance is deliberate: with single losses both have a few timeouts, and chance decides who has more, so a fault that adds only a few passes. The control without losses must have no timeouts once the connections are open.

The test needs three quiet cores for about 8 minutes. With `--short` it runs only the two cells with bursts and no SACK, in about 3 minutes. A pair of runs in which a thread had to wait for its CPU is made again once and then left out. If fewer than 3 of a cell's 5 pairs remain, or too few frames were lost, it says `CAN'T JUDGE` and ends with status 3; that is not a pass, so run it again on a quieter machine. It is not part of CI. See `tests/ntcp/loss_vs_linux.sh`.

## Current limitations

- **TCP only.** There is no user-space UDP.
- **Timestamps.** With TUN, AF_XDP and mlx5, only [user-space timestamps](../../architecture/transports.md#timestamps) are available. The worker samples cycles when ntcp accepts the send and normally once per ready batch when the poll returns. `poll_tx_timestamps` reports nothing. With DPDK, `timestamps = "nic"` adds the NIC timestamps above. There are no kernel timestamps.
- **One endpoint per thread.** Threads never share a stack.
- **Polling.** After ntcp accepts bytes, xylem takes the send's user-space cycle reading and calls `Network::push`. A group drives its stack whenever xylem polls. On DPDK, whose device completes transmits later, a push autocorks (as Linux's `tcp_autocorking`) a small write while the connection's previous one is still in the device. The next poll's first drive tries to send it, together with what later writes added, before the stack may wait. With TUN it sleeps on the device's file descriptor when the stack has nothing left to do; with DPDK, AF_XDP and mlx5 it busy-polls its queue. With [busy polling](../../reference/schema.md#busy-polling) on, xylem's polls do not wait, so TUN drives its stack on each one instead of sleeping; DPDK and AF_XDP spin as before. Each connection's stack work costs CPU time on the worker thread, and that time is part of the measured latency.
- **No startup wait.** Like Linux after a reboot, ntcp opens connections as soon as a run starts. It does not wait out the 2×MSL (240 s) TIME-WAIT state of a previous run. A run that reuses an ntcp address and port against the same server within 4 minutes of an earlier run could in principle meet that run's old segments; ntcp's per-run secret and TCP timestamps make this very unlikely. A server that closed that run's connections first (`keep_alive = false`) still holds their ports in TIME-WAIT for 60 s, though, and a Linux server refuses some of the new run's SYNs to them: the run may then fail with a connect timeout and `TCP_INVALID_ACK_SEQUENCE` discards. Wait 60 s between such runs, or restart the server's network namespace.

## See Also

- [Transports](../transports.md)
- [Transport Configuration](../configuration/transport.md)
