//! ntcp over a DPDK port (`ntcp-dpdk` feature)
//!
//! [`NtcpDpdkPort`] initializes DPDK's EAL, starts one Ethernet port with a
//! queue pair per member (worker thread), steers each member's IPv4 address
//! to its queue, and shares one ARP neighbour table among the members.
//! [`NtcpDpdkFactory`] then builds a member's group on its queue pair, on
//! the worker thread.
//!
//! The port is not isolated: traffic that no flow rule matches, ARP
//! included, lands on queue 0, whose member hands ARP to the shared table.
//! (On mlx5 an isolated port cannot read the device clock, so it would have
//! no NIC timestamps.) Queues are busy-polled.
//!
//! EAL pins the thread that initializes it to the main lcore's CPU; `start`
//! restores the calling thread's affinity afterwards. A worker thread must
//! be pinned before `create_group`: attaching a queue registers the thread
//! with EAL with its CPU set at that time.
//!
//! A queue hands its received mbufs to the stack by reference, up to its
//! frame budget F (`mbufs_per_queue` less the rings and the lcore cache of
//! the one thread that uses the pool), which is known once the queue is
//! attached: `create_group` logs it, and warns if it is too small to hold
//! any frame.
//!
//! Mbufs hold a whole frame of the MTU: `start` sizes their data room from
//! the MTU and the port's L2 overhead, as ntcp's own RX scatter test takes
//! them once EAL has probed the port, and refuses an MTU whose frame no
//! mbuf or the device can take, so that ntcp never turns RX scatter on. It
//! also refuses to start a port whose pools and buffers would not fit the
//! memory DPDK can still take on the port's NUMA socket (`PortMemory`):
//! hugepages free there and free space in DPDK's heap.
//!
//! At a counter snapshot, queue zero reads the hardware Ethernet TX total
//! for a supported mlx5 PCI vport. It uses the ethdev's netdev ifindex and
//! verifies its PCI address. The total includes unicast, multicast and
//! broadcast packets from all users and queues of that vport. Forwarding
//! and drops between the vport and physical egress affect the wire count.
//! Each sample opens a control socket, verifies the driver, reads ethtool
//! statistics once and checks the field layout before and after that read.
//! Errors and unsupported PMDs, representors or missing fields leave the
//! count unavailable. Other members skip the read entirely.
//!
//! Queue zero alone also reads the port's receive drops (rte_eth_stats
//! `imissed` and `rx_nombuf`) at the window's edges, through ntcp, which
//! serializes them with the other queues' reads. Where the mlx5 PMD
//! lacks the q-counter behind `imissed`, the same read takes the kernel's
//! `out_of_buffer` from sysfs.

use super::{
    check_port_segmentation, check_queue_segmentation, stack_config, NtcpBackend,
    NtcpConnectionGroup, NIC_RX_TIMESTAMP_RANGES, NIC_TX_TIMESTAMP_SPARE, UNITS_PER_SECOND,
};
use crate::drive_gaps::hooks as drive_gaps;
use crate::full_rows;
use crate::{Error, NicCount, NicRxDrops, Result, TransportFactory};
use ntcp_io::{ClockDescriptor, DeviceCounters, PacketIo};
use ntcp_io_dpdk::{Eal, Flow, HostedQueue, Port, PortConfig, QueueHandle};
use ntcp_native::{EthernetNextHop, Link, NetworkConfig, SharedNeighborLimits, SharedNeighbors};
use std::ffi::{c_char, c_void, CStr, CString};
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::os::fd::RawFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Dynamic ARP entries of the port's shared table
const NEIGHBOR_ENTRIES: usize = 64;

/// Minimum ARP replies the shared table queues for transmission
const NEIGHBOR_REPLIES: usize = 16;

/// The most packet bytes a DPDK mbuf holds: its 16-bit data room less
/// RTE_PKTMBUF_HEADROOM (128), which ntcp adds to `mbuf_data_size`
const MAX_MBUF_DATA_SIZE: u32 = u16::MAX as u32 - 128;

/// Mbuf data rooms are whole multiples of this, as DPDK's default (2048)
/// and the 9216 bytes jumbo-frame setups use for MTU 9000
const MBUF_DATA_ALIGN: u32 = 1024;

/// The profile's key for [`NtcpDpdkConfig::tcp_segmentation`], for errors
const TCP_SEGMENTATION: &str = "ntcp.dpdk.tcp_segmentation";

/// What sizes a port's mbufs and its pools' memory (`port_memory.c`)
#[repr(C)]
#[derive(Debug, Default)]
struct PortFacts {
    port: u16,
    socket: i32,
    l2_overhead: u32,
    max_frame: u32,
    hugepages: u8,
    page_size: u64,
    heap_free: u64,
}

/// DPDK's `rte_rx_callback_fn`: port, queue, packets, their number, the most
/// the poll took, and the callback's parameter; returns the number to keep
type RxCallback = extern "C" fn(u16, u16, *mut *mut c_void, u16, u16, *mut c_void) -> u16;

/// The RX descriptors a port's driver says a queue can have (`port_memory.c`)
#[repr(C)]
#[derive(Debug, Default)]
struct RxDescLimits {
    nb_min: u16,
    nb_max: u16,
    nb_align: u16,
}

unsafe extern "C" {
    fn xylem_mlx5_tx_packets(port: u16, packets: *mut u64) -> libc::c_int;
    fn xylem_mlx5_port_name(port: u16, name: *mut c_char, size: usize) -> libc::c_int;
    fn xylem_dpdk_port_facts(devargs: *const c_char, facts: *mut PortFacts) -> libc::c_int;
    fn xylem_dpdk_rx_scatter(port: u16, queues: u16) -> libc::c_int;
    fn xylem_dpdk_rx_desc(port: u16, queue: u16, rx_desc: *mut u16) -> libc::c_int;
    fn xylem_dpdk_on_rx_poll(port: u16, queue: u16, polled: RxCallback) -> libc::c_int;
    fn xylem_dpdk_rx_desc_lim(port: u16, limits: *mut RxDescLimits) -> libc::c_int;
    fn xylem_dpdk_rx_waiting(port: u16, queue: u16) -> libc::c_int;
}

/// Stamps the end of a receive poll for `drive_gaps`, and keeps every packet
extern "C" fn rx_polled(
    _port: u16,
    queue: u16,
    _packets: *mut *mut c_void,
    frames: u16,
    max: u16,
    _param: *mut c_void,
) -> u16 {
    drive_gaps::polled(queue, frames, max);
    frames
}

/// Have DPDK call [`rx_polled`] on every receive poll of `queue`
fn stamp_rx_polls(queue: &HostedQueue) -> Result<()> {
    // SAFETY: HostedQueue keeps this ethdev started and its queue set up, and
    // rx_polled has the type of an rte_rx_callback_fn and lives forever
    match unsafe { xylem_dpdk_on_rx_poll(queue.port_id(), queue.queue(), rx_polled) } {
        0 => Ok(()),
        rc => Err(io_error(
            &format!("add a receive callback to DPDK queue {}", queue.queue()),
            io::Error::from_raw_os_error(-rc),
        )),
    }
}

/// The frames that wait in the RX ring of `queue`, or a negative errno
fn rx_waiting(port: u16, queue: u16) -> i32 {
    // SAFETY: full_rows calls this only during a window, on the thread that
    // attached the queue and polls it, while the ethdev is started
    unsafe { xylem_dpdk_rx_waiting(port, queue) }
}

/// Log the RX descriptor limits that the driver of `queue`'s port reports
fn log_rx_desc_limits(queue: &HostedQueue) -> Result<()> {
    let port = queue.port_id();
    let mut limits = RxDescLimits::default();
    // SAFETY: HostedQueue keeps this ethdev started, and limits is writable
    // for the call
    match unsafe { xylem_dpdk_rx_desc_lim(port, &mut limits) } {
        0 => {}
        rc => {
            return Err(io_error(
                &format!("read the RX descriptor limits of DPDK port {port}"),
                io::Error::from_raw_os_error(-rc),
            ))
        }
    }
    let RxDescLimits { nb_min, nb_max, nb_align } = limits;
    tracing::info!(
        "drive_gaps port={port} rx_desc_lim.nb_min={nb_min} rx_desc_lim.nb_max={nb_max} \
         rx_desc_lim.nb_align={nb_align} (rte_eth_dev_info_get; ethdev's defaults, for what the \
         driver does not set, are 0, 65535 and 1)"
    );
    Ok(())
}

/// The facts of the one probed port that `devargs` names
fn port_facts(devargs: &str) -> Result<PortFacts> {
    let devargs = CString::new(devargs)
        .map_err(|_| Error::Config(format!("DPDK device {devargs:?} contains NUL")))?;
    let mut facts = PortFacts::default();
    // SAFETY: EAL is initialized; devargs is NUL-terminated and facts
    // writable for the call
    match unsafe { xylem_dpdk_port_facts(devargs.as_ptr(), &mut facts) } {
        0 => Ok(facts),
        rc => Err(io_error(
            &format!("read DPDK port {devargs:?} after EAL probed it"),
            io::Error::from_raw_os_error(-rc),
        )),
    }
}

/// The mbuf data room (`PortConfig::mbuf_data_size`) for frames of `mtu`
/// on a port with `l2_overhead`: the frame rounded up to whole KiB, 9216
/// at MTU 9000, and `default` (ntcp's 2048) at least
///
/// ntcp turns RX scatter on when `mtu + overhead > mbuf_data_size`, with
/// the overhead ethdev's MTU check takes, max_rx_pktlen - max_mtu or 18
/// (ntcp-io-dpdk `shim.c:1527-1529` at f51c6a52, `port_memory.c` reads the
/// same term); this fails exactly when that would hold for every room an
/// mbuf can have.
fn mbuf_data_size(mtu: u16, l2_overhead: u32, default: u16) -> Result<u16> {
    let frame = u32::from(mtu) + l2_overhead;
    let size = frame
        .next_multiple_of(MBUF_DATA_ALIGN)
        .max(u32::from(default))
        .min(MAX_MBUF_DATA_SIZE);
    if frame > size {
        return Err(Error::Config(format!(
            "ntcp.mtu {mtu} and the port's {l2_overhead}-byte L2 overhead make {frame}-byte \
             frames, longer than the {size}-byte data room of the longest DPDK mbuf, so ntcp \
             would receive them with RX scatter; xylem receives every frame into one mbuf, \
             lower ntcp.mtu"
        )));
    }
    Ok(u16::try_from(size).expect("at most MAX_MBUF_DATA_SIZE"))
}

/// The memory a started port's queues take from DPDK, hugepages unless
/// EAL runs with `--no-huge`, at DPDK 26.03's geometry
///
/// Each queue has an mbuf pool, allocated whole when the port starts, TX
/// chunks that hold written data until the peer acknowledges it, and the
/// PMD's descriptor rings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PortMemory {
    queues: u64,
    mbufs: u64,
    /// One mbuf in its pool: mempool object header, rte_mbuf, headroom and
    /// data, padded as rte_mempool_calc_obj_size pads it
    mbuf: u64,
    /// Each queue's pool: its mbufs packed into pages as
    /// rte_mempool_op_calc_mem_size_helper packs them, the pool's header
    /// with RTE_MAX_LCORE (128) lcore caches, and its ring
    pool: u64,
    /// Each queue's TX chunks: ntcp copies written data into 64 KiB
    /// rte_malloc chunks, freed or recycled once acknowledged, and keeps up
    /// to [`TX_CHUNKS`] of them
    chunks: u64,
    /// Each queue pair's descriptor rings, an allowance
    rings: u64,
}

/// Per-queue allowance for recycled 64 KiB TX chunks
/// (`CHUNK_RECYCLER_CAP`). With zero-copy TX, ntcp takes more from EAL as
/// needed. If EAL runs short, ntcp can use 64 KiB chunks from the ordinary
/// heap under the same buffer budget. Without zero-copy TX, all chunks come
/// from the ordinary heap. The driver copies heap data into mbufs on send.
const TX_CHUNKS: u64 = 64;

/// One TX chunk: 64 KiB of data, the chunk's header line and rte_malloc's
/// element header
const TX_CHUNK_BYTES: u64 = (64 << 10) + 64 + 128;

/// The PMD's RX and TX descriptor rings of a queue pair, an allowance:
/// mlx5's take about 0.4 MB with ntcp's 1024 descriptors each
const RING_BYTES: u64 = 1 << 20;

/// The same allowance for one descriptor, which larger rings take:
/// [`RING_BYTES`] over ntcp's 1024 RX and 1024 TX descriptors
const DESC_BYTES: u64 = RING_BYTES / 2048;

/// The allowance for rings of `rx_desc` and `tx_desc` descriptors
fn ring_bytes(rx_desc: u16, tx_desc: u16) -> u64 {
    ((u64::from(rx_desc) + u64::from(tx_desc)) * DESC_BYTES).max(RING_BYTES)
}

/// struct rte_mempool (192 bytes), RTE_MAX_LCORE (128) rte_mempool_cache
/// (8256 bytes each) and the pktmbuf pool's private area, a cache line
const MEMPOOL_HEADER_BYTES: u64 = 192 + 128 * 8256 + 64;

/// struct rte_ring, before its 8-byte slots
const RING_HEADER_BYTES: u64 = 384;

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

impl PortMemory {
    /// With ntcp's default rings; [`ring_bytes`] gives `rings` for others
    fn new(queues: u16, mbufs: u32, data_size: u16, page_size: u64) -> Self {
        let (queues, mbufs) = (u64::from(queues), u64::from(mbufs));
        // rte_mbuf (128) and RTE_PKTMBUF_HEADROOM (128) before the data,
        // 8-byte aligned, after the cache-aligned object header (64); then
        // whole cache lines, spread over the 4 memory channels DPDK assumes
        // without -n: a line count prime to 4
        let element = (256 + u64::from(data_size)).next_multiple_of(8);
        let mut lines = (64 + element).div_ceil(64);
        while gcd(lines, 4) != 1 {
            lines += 1;
        }
        let mbuf = lines * 64;
        // Objects never cross a page; the last page's share is all that is
        // added for it, and an object's length less one for an unaligned zone
        let objects = match page_size / mbuf {
            0 => mbuf.next_multiple_of(page_size) * mbufs,
            per_page => {
                let last = (mbufs.max(1) - 1) % per_page + 1;
                last * mbuf + (mbufs.max(1) - last) / per_page * page_size + mbuf - 1
            }
        };
        let ring = RING_HEADER_BYTES + (mbufs + 1).next_power_of_two() * 8;
        Self {
            queues,
            mbufs,
            mbuf,
            pool: objects + MEMPOOL_HEADER_BYTES + ring,
            chunks: TX_CHUNKS * TX_CHUNK_BYTES,
            rings: RING_BYTES,
        }
    }

    fn per_queue(&self) -> u64 {
        self.pool + self.chunks + self.rings
    }

    fn total(&self) -> u64 {
        self.queues * self.per_queue()
    }
}

/// Free hugepage bytes on NUMA node `node`, or on every node, from sysfs
/// under `root` (`/sys`): each page size's `free_hugepages` times the size
fn free_hugepage_bytes(root: &Path, node: Option<u32>) -> io::Result<u64> {
    let read_dir = |dir: &Path| {
        std::fs::read_dir(dir)
            .map_err(|e| io::Error::new(e.kind(), format!("read {}: {e}", dir.display())))
    };
    let nodes_dir = root.join("devices/system/node");
    let nodes: Vec<PathBuf> = match node {
        Some(node) => vec![nodes_dir.join(format!("node{node}"))],
        None => {
            let mut nodes = Vec::new();
            for entry in read_dir(&nodes_dir)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.strip_prefix("node").is_some_and(|n| n.parse::<u32>().is_ok()) {
                    nodes.push(entry.path());
                }
            }
            nodes
        }
    };
    let mut total = 0u64;
    for node in nodes {
        for entry in read_dir(&node.join("hugepages"))? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(kib) = name.to_str().and_then(|n| {
                n.strip_prefix("hugepages-")?.strip_suffix("kB")?.parse::<u64>().ok()
            }) else {
                continue;
            };
            let path = entry.path().join("free_hugepages");
            let free = std::fs::read_to_string(&path)
                .map_err(|e| io::Error::new(e.kind(), format!("read {}: {e}", path.display())))?;
            let free: u64 = free.trim().parse().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: not a page count: {free:?}", path.display()),
                )
            })?;
            total += free * kib * 1024;
        }
    }
    Ok(total)
}

/// Where the port's memory comes from, and how much of it is left
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MemoryAvailable {
    /// The NUMA node of the port's pools, None for any
    node: Option<u32>,
    /// Free hugepages DPDK may still map there, None when it maps none
    /// (`--no-huge`, `--legacy-mem`)
    hugepages: Option<u64>,
    /// Free bytes in DPDK's heaps there
    heap: u64,
}

impl MemoryAvailable {
    fn total(&self) -> u64 {
        self.hugepages.unwrap_or(0) + self.heap
    }
}

/// Refuse a port whose `need` the `available` memory cannot hold
fn check_memory(device: &str, need: &PortMemory, available: &MemoryAvailable) -> Result<()> {
    if need.total() <= available.total() {
        return Ok(());
    }
    let node = available.node.map_or("any NUMA node".to_string(), |n| format!("NUMA node {n}"));
    let (source, remedy) = match available.hugepages {
        Some(free) => (
            format!("{free} bytes of free hugepages on {node} and {} free in DPDK's heap", available.heap),
            format!(
                "reserve more hugepages on {node} (/sys/devices/system/node/nodeN/hugepages/*/nr_hugepages)"
            ),
        ),
        None => (
            format!("{} bytes free in DPDK's heap, which maps no more hugepages", available.heap),
            "give EAL more memory (-m or --socket-mem)".to_string(),
        ),
    };
    Err(Error::Config(format!(
        "DPDK port {device} needs {} bytes of memory on {node} but has only {} available ({source}): \
         {} queues of {} bytes each, a pool of {} mbufs of {} bytes ({} bytes with its \
         header and ring), {} bytes of TX chunks and {} bytes of descriptor rings; {remedy}, or \
         lower ntcp.dpdk.mbufs_per_queue",
        need.total(),
        available.total(),
        need.queues,
        need.per_queue(),
        need.mbufs,
        need.mbuf,
        need.pool,
        need.chunks,
        need.rings,
    )))
}

/// Refuse a started port that receives into mbuf chains
fn check_rx_scatter(port: &Port, device: &str) -> Result<()> {
    // SAFETY: the port is started and stays so for the call
    match unsafe { xylem_dpdk_rx_scatter(port.port_id(), port.queues()) } {
        0 => Ok(()),
        1 => Err(Error::Config(format!(
            "DPDK port {device} receives with RX scatter, though its mbufs were sized for \
             whole frames of the MTU"
        ))),
        rc => Err(io_error(
            &format!("read the RX offloads of DPDK port {device}"),
            io::Error::from_raw_os_error(-rc),
        )),
    }
}

/// The RX descriptors that the device granted `queue`; `None` if its driver
/// does not tell
fn granted_rx_desc(queue: &HostedQueue) -> Result<Option<u16>> {
    let mut rx_desc = 0;
    // SAFETY: HostedQueue keeps this ethdev started and its queue set up, and
    // rx_desc is writable for the call
    match unsafe { xylem_dpdk_rx_desc(queue.port_id(), queue.queue(), &mut rx_desc) } {
        0 => Ok(Some(rx_desc)),
        rc if rc == -libc::ENOTSUP => Ok(None),
        rc => Err(io_error(
            &format!("read the RX ring of DPDK queue {}", queue.queue()),
            io::Error::from_raw_os_error(-rc),
        )),
    }
}

/// Select the single publisher for a port. mlx5's generic ethdev `opackets`
/// comes from optional software TX queue counters.
fn vport_tx_sample(
    queue: u16,
    port: u16,
    read: impl FnOnce(&mut u64) -> libc::c_int,
) -> Option<(u16, io::Result<u64>)> {
    (queue == 0).then(|| {
        let mut packets = 0;
        let sample = match read(&mut packets) {
            0 => Ok(packets),
            rc => Err(io::Error::from_raw_os_error(-rc)),
        };
        (port, sample)
    })
}

/// The name of a live mlx5 PCI port, which is its PCI address
fn mlx5_port_name(port: u16) -> io::Result<String> {
    // RTE_ETH_NAME_MAX_LEN
    let mut name = [0u8; 64];
    // SAFETY: name is writable for the length given
    match unsafe { xylem_mlx5_port_name(port, name.as_mut_ptr().cast(), name.len()) } {
        0 => {
            let name = CStr::from_bytes_until_nul(&name).expect("ethdev names end in NUL");
            Ok(name.to_string_lossy().into_owned())
        }
        rc => {
            let e = io::Error::from_raw_os_error(-rc);
            Err(io::Error::new(e.kind(), format!("name of DPDK port {port}: {e}")))
        }
    }
}

/// The sysfs `out_of_buffer` file of the one RDMA device at `pci`, under `root` (`/sys`)
fn out_of_buffer_file(root: &Path, pci: &str) -> io::Result<PathBuf> {
    let dir = root.join("bus/pci/devices").join(pci).join("infiniband");
    let devices = std::fs::read_dir(&dir)
        .and_then(|devices| devices.collect::<io::Result<Vec<_>>>())
        .map_err(|e| io::Error::new(e.kind(), format!("read {}: {e}", dir.display())))?;
    let [device] = devices.as_slice() else {
        let (dir, count) = (dir.display(), devices.len());
        return Err(io::Error::other(format!("{dir} has {count} RDMA devices, not one")));
    };
    Ok(device.path().join("ports/1/hw_counters/out_of_buffer"))
}

/// The kernel's `out_of_buffer` of the one RDMA device at `pci`, and its
/// file, from sysfs under `root` (`/sys`)
fn sysfs_out_of_buffer(root: &Path, pci: &str) -> io::Result<(u64, String)> {
    let path = out_of_buffer_file(root, pci)?;
    let source = path.display().to_string();
    let count = std::fs::read_to_string(&path)
        .map_err(|e| io::Error::new(e.kind(), format!("read {source}: {e}")))?;
    let count = count
        .trim()
        .parse::<u64>()
        .map_err(|e| io::Error::other(format!("parse {source}: {e}")))?;
    Ok((count, source))
}

/// The port's receive drops, read by its queue 0 member alone, as
/// [`vport_tx_sample`] reads its TX packets: every queue reads the same
/// port totals, and mlx5 serves `imissed` with a system call
///
/// `fallback` gives the count and its file when the PMD does not measure
/// `imissed`, which ntcp reports only for mlx5 without a q-counter.
fn port_rx_drops_sample(
    queue: u16,
    port: u16,
    read: impl FnOnce() -> io::Result<DeviceCounters>,
    fallback: impl FnOnce() -> io::Result<(u64, String)>,
) -> Option<(String, io::Result<NicRxDrops>)> {
    (queue == 0).then(|| {
        let sample = read().map(|counters| {
            let mut drops = NicRxDrops::from(counters);
            if let NicCount::Unmeasured(reason) = &mut drops.rx_missed {
                match fallback() {
                    Ok((count, source)) => {
                        drops.rx_missed = NicCount::Measured(count);
                        drops.rx_missed_source = Some(source);
                    }
                    Err(e) => reason.push_str(&format!(", and sysfs gave no count ({e})")),
                }
            }
            drops
        });
        (format!("DPDK port {port}"), sample)
    })
}

impl NtcpBackend for HostedQueue {
    // rte_eth_stats' rx_nombuf and imissed count the whole port
    const RX_COUNTERS_PER_PORT: bool = true;

    // create_group has each queue call rx_polled
    const RX_POLLS_STAMPED: bool = true;

    fn wait_fd(&self) -> Option<RawFd> {
        None
    }

    fn queue_tx_nombuf(&self) -> Option<u64> {
        Some(HostedQueue::tx_nombuf(self))
    }

    fn nic_tx_packets(&self) -> Option<(u16, io::Result<u64>)> {
        let port = self.port_id();
        vport_tx_sample(self.queue(), port, |packets| {
            // SAFETY: HostedQueue keeps this ethdev started and packets is
            // writable for the call. Reads use the kernel's ethtool interface.
            unsafe { xylem_mlx5_tx_packets(port, packets) }
        })
    }

    fn nic_rx_drops(&self) -> Option<(String, io::Result<NicRxDrops>)> {
        // ntcp serializes the port's rte_eth_stats_get with the other
        // queues' reads, which close_all makes
        let port = self.port_id();
        port_rx_drops_sample(
            self.queue(),
            port,
            || self.device_counters(),
            || sysfs_out_of_buffer(Path::new("/sys"), &mlx5_port_name(port)?),
        )
    }

    fn endpoint(&self) -> Option<String> {
        Some(format!("DPDK port {} queue {}", self.port_id(), self.queue()))
    }

    fn device_clock(&self) -> Option<ClockDescriptor> {
        self.clock()
    }

    fn read_device_clock(&self) -> io::Result<u64> {
        self.read_clock()
    }
}

/// One member of the port: a worker thread with its own queue pair, IPv4
/// address and ntcp network
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NtcpDpdkMember {
    /// The member's own address, steered to its queue
    pub local_ip: Ipv4Addr,
    /// Total connections the member opens, including protocol control
    /// connections (such as NVMe/TCP admin queues): sizes its stack and its
    /// share of the neighbour table's held output
    pub max_connections: usize,
    /// Most requests in flight on one of its connections: sizes the TX
    /// timestamp records of NIC timestamps
    pub max_pending: usize,
    /// Timestamp sends and receives with the NIC's clock
    pub nic_timestamps: bool,
}

/// A DPDK port and the members that share it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NtcpDpdkConfig {
    /// EAL devargs of the port: a PCI address, optionally with PMD
    /// arguments (`0000:05:00.0,dv_flow_en=1`), or a virtual device
    pub device: String,
    /// More EAL arguments, after `-a DEVICE` (or `--vdev DEVICE --no-pci`);
    /// unless they name lcores, EAL gets `--lcores=0@CPU` for the first CPU the
    /// calling thread may run on, so it starts no lcore threads of its own
    pub eal_args: Vec<String>,
    /// IP MTU of the port
    pub mtu: u16,
    /// On-link prefix of the members' addresses: other destinations go
    /// through `gateway`
    pub prefix_len: u8,
    pub gateway: Option<Ipv4Addr>,
    /// Mbufs in each queue's pool, or ntcp's default
    /// ([`PortConfig::mbufs_per_queue`]); `Port::start` refuses a number not
    /// above the queue's RX and TX descriptors
    pub mbufs_per_queue: Option<u32>,
    /// RX descriptors asked for each queue, or ntcp's default
    /// ([`PortConfig::rx_desc`], 1024); the device may grant another number
    pub rx_desc: Option<u16>,
    /// Hand the device TCP segments longer than a frame, for it to split
    /// (TSO); [`NtcpDpdkPort::start`] fails if the device does not offer it
    pub tcp_segmentation: bool,
    /// Minimum of the connections' resend timer (RTO), or ntcp's default,
    /// 200 ms
    pub rto_min: Option<Duration>,
    /// Places of each member's stack for received packets that wait, or
    /// ntcp's own number, one more than its connections
    pub retained_receive_packets: Option<usize>,
    /// Queue `i` belongs to member `i`
    pub members: Vec<NtcpDpdkMember>,
}

/// A started DPDK port shared by the members' groups
///
/// Keep it until every group is dropped: it holds the flow rules that steer
/// the members' traffic to their queues.
pub struct NtcpDpdkPort {
    config: NtcpDpdkConfig,
    neighbors: SharedNeighbors,
    /// Queue pairs not yet taken by a member's group; they, the attached
    /// queues and the flows keep the port started
    queues: Vec<Mutex<Option<QueueHandle>>>,
    /// Mbufs in each queue's pool, the configured number or ntcp's default
    mbufs_per_queue: u32,
    /// Descriptors asked for each queue's rings, which the device may have
    /// adjusted
    rx_desc: u16,
    tx_desc: u16,
    /// Destroyed when the port is dropped, after the workers' groups
    _flows: Mutex<Vec<Flow>>,
}

fn io_error(context: &str, e: io::Error) -> Error {
    Error::Io(io::Error::new(e.kind(), format!("{context}: {e}")))
}

fn ntcp_error(context: &str, e: ntcp_native::Error) -> Error {
    Error::Config(format!("{context}: {e}"))
}

/// Whether devargs name a PCI device, `[DDDD:]BB:DD.F`, possibly followed
/// by `,key=value` PMD arguments, rather than a virtual device
fn is_pci(devargs: &str) -> bool {
    let name = devargs.split(',').next().unwrap_or("");
    let Some((head, function)) = name.rsplit_once('.') else {
        return false;
    };
    let fields: Vec<_> = head.split(':').collect();
    matches!(fields.len(), 2 | 3)
        && fields
            .iter()
            .chain([&function])
            .all(|f| !f.is_empty() && f.chars().all(|c| c.is_ascii_hexdigit()))
}

/// Whether EAL arguments choose the lcores themselves
fn names_lcores(args: &[String]) -> bool {
    args.iter().any(|arg| {
        ["-l", "-c", "--lcores", "-L"]
            .iter()
            .any(|flag| arg == flag || arg.starts_with(&format!("{flag}=")))
            || (arg.starts_with("-l") || arg.starts_with("-c")) && !arg.starts_with("--")
    })
}

fn affinity() -> io::Result<libc::cpu_set_t> {
    // SAFETY: an all-zero cpu_set_t is the empty set
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: writes at most size_of::<cpu_set_t>() bytes into `set`
    if unsafe { libc::sched_getaffinity(0, size_of::<libc::cpu_set_t>(), &mut set) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(set)
}

fn set_affinity(set: &libc::cpu_set_t) -> io::Result<()> {
    // SAFETY: reads size_of::<cpu_set_t>() bytes of `set`; 0 is this thread
    if unsafe { libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), set) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn first_cpu(set: &libc::cpu_set_t) -> Option<usize> {
    // SAFETY: every index is below CPU_SETSIZE
    (0..libc::CPU_SETSIZE as usize).find(|&cpu| unsafe { libc::CPU_ISSET(cpu, set) })
}

/// The EAL arguments for `config`; `cpu` is the main lcore's CPU unless the
/// configured arguments name lcores. A virtual device gets `--no-pci` unless
/// they have it: EAL would otherwise probe every PCI device, which ntcp's
/// `Eal::init` refuses.
fn eal_args(config: &NtcpDpdkConfig, cpu: usize) -> Vec<String> {
    let mut args = if is_pci(&config.device) {
        vec!["-a".to_string(), config.device.clone()]
    } else {
        let mut args = vec!["--vdev".to_string(), config.device.clone()];
        if !config.eal_args.iter().any(|arg| arg == "--no-pci") {
            args.push("--no-pci".to_string());
        }
        args
    };
    if !names_lcores(&config.eal_args) {
        args.push(format!("--lcores=0@{cpu}"));
    }
    args.extend(config.eal_args.iter().cloned());
    args
}

/// ntcp's settings of the port, but for the mbufs' size, which depends on
/// the device
pub fn port_config(config: &NtcpDpdkConfig) -> PortConfig {
    let mut port = PortConfig::new(config.device.clone());
    port.queues = config.members.len() as u16;
    port.mtu = config.mtu;
    port.isolate = false;
    port.rx_timestamps = config.members.iter().any(|m| m.nic_timestamps);
    if let Some(mbufs) = config.mbufs_per_queue {
        port.mbufs_per_queue = mbufs;
    }
    if let Some(rx_desc) = config.rx_desc {
        port.rx_desc = rx_desc;
    }
    port.tcp_segmentation = config.tcp_segmentation;
    port
}

/// The configuration of the network of `member`, one of `config`'s, on a port
/// with the MAC address `local_mac`
pub fn network_config(
    config: &NtcpDpdkConfig,
    member: &NtcpDpdkMember,
    local_mac: [u8; 6],
) -> NetworkConfig {
    let mut network = stack_config(
        IpAddr::V4(member.local_ip),
        u32::from(config.mtu),
        member.max_connections,
        config.rto_min,
        config.retained_receive_packets,
    );
    network.link = Link::Ethernet {
        local_mac,
        next_hop: EthernetNextHop::Arp {
            prefix_len: config.prefix_len,
            gateway: config.gateway,
        },
    };
    if member.nic_timestamps {
        network.rx_timestamp_ranges = NIC_RX_TIMESTAMP_RANGES;
        network.tx_timestamp_phases = member.max_pending.max(1) + NIC_TX_TIMESTAMP_SPARE;
    }
    network
}

/// The frame budget of a queue whose device grants the rings asked for, by
/// ntcp's formula (ntcp-io-dpdk's `rx_frame_budget`): its pool less the RX
/// ring, a prefetched RX burst (32), twice the TX ring, and what the lcore
/// cache of the thread keeps, 1.5 times its size (`ntcp_dpdk_pool_create`)
fn requested_frame_budget(mbufs: u32, rx_desc: u16, tx_desc: u16) -> usize {
    let cache = (mbufs / 2).min(256);
    let kept = u32::from(rx_desc) + 32 + 2 * u32::from(tx_desc) + cache * 3 / 2;
    mbufs.saturating_sub(kept) as usize
}

impl NtcpDpdkPort {
    /// Initialize EAL (once per process), start the port and install the
    /// members' flow rules, on the calling thread
    pub fn start(config: NtcpDpdkConfig) -> Result<Arc<Self>> {
        let members = config.members.len();
        if members == 0 || members > usize::from(u16::MAX) {
            return Err(Error::Config(format!(
                "a DPDK port needs 1 to {} members, got {members}",
                u16::MAX
            )));
        }
        let original = affinity().map_err(|e| io_error("sched_getaffinity", e))?;
        let cpu = first_cpu(&original)
            .ok_or_else(|| Error::Config("the calling thread may run on no CPU".to_string()))?;
        let args = eal_args(&config, cpu);
        tracing::info!("ntcp DPDK: EAL {}", args.join(" "));
        let eal = Eal::init(args);
        // rte_eal_init pinned this thread to the main lcore's CPU
        set_affinity(&original).map_err(|e| io_error("restore the CPU affinity after EAL", e))?;
        let eal = eal.map_err(|e| io_error("DPDK EAL initialization", e))?;

        let mut port_config = port_config(&config);
        let mbufs = port_config.mbufs_per_queue;
        let (rx_desc, tx_desc) = (port_config.rx_desc, port_config.tx_desc);
        let facts = port_facts(&config.device)?;
        port_config.mbuf_data_size =
            mbuf_data_size(config.mtu, facts.l2_overhead, port_config.mbuf_data_size)?;
        let frame = u32::from(config.mtu) + facts.l2_overhead;
        if frame > facts.max_frame {
            return Err(Error::Config(format!(
                "ntcp.mtu {} makes {frame}-byte frames, but DPDK port {} receives frames of at \
                 most {} bytes (max_rx_pktlen); lower ntcp.mtu",
                config.mtu, config.device, facts.max_frame
            )));
        }
        let need = PortMemory {
            rings: ring_bytes(rx_desc, tx_desc),
            ..PortMemory::new(
                port_config.queues,
                mbufs,
                port_config.mbuf_data_size,
                facts.page_size,
            )
        };
        let node = u32::try_from(facts.socket).ok();
        // Without hugepages, or with all of them mapped at init, DPDK has
        // only what is free in its heap
        let maps_hugepages =
            facts.hugepages != 0 && !config.eal_args.iter().any(|arg| arg == "--legacy-mem");
        let available = MemoryAvailable {
            node,
            hugepages: maps_hugepages
                .then(|| free_hugepage_bytes(Path::new("/sys"), node))
                .transpose()
                .map_err(|e| io_error("read the free hugepages", e))?,
            heap: facts.heap_free,
        };
        tracing::info!(
            "ntcp DPDK: port {} needs {} bytes of memory ({} queues of {}: {} mbufs of {} bytes \
             for {}-byte frames, {} bytes of TX chunks, {} bytes of rings) on {}; {} available \
             ({} bytes of free hugepages, {} free in DPDK's heap, {}-byte pages)",
            config.device,
            need.total(),
            need.queues,
            need.per_queue(),
            mbufs,
            need.mbuf,
            frame,
            need.chunks,
            need.rings,
            node.map_or("any NUMA node".to_string(), |n| format!("NUMA node {n}")),
            available.total(),
            available.hugepages.unwrap_or(0),
            available.heap,
            facts.page_size,
        );
        check_memory(&config.device, &need, &available)?;
        let mbuf_data_size = port_config.mbuf_data_size;
        let port = Port::start(eal, port_config)
            .map_err(|e| io_error(&format!("start DPDK port {}", config.device), e))?;
        check_rx_scatter(&port, &config.device)?;
        if config.tcp_segmentation {
            check_port_segmentation(
                port.tcp_segmentation(),
                TCP_SEGMENTATION,
                &format!("DPDK port {}", config.device),
                "it needs the transmit offloads TCP_TSO, TCP_CKSUM and IPV4_CKSUM, and a driver \
                 that tells how its transmit queues are set up (rte_eth_tx_queue_info_get)",
            )?;
        }
        let mac = port.mac_address().map_err(|e| io_error("read the port's MAC address", e))?;
        tracing::info!(
            "ntcp DPDK: port {} ({}) mac={} queues={} rx_desc={} (requested) mbufs_per_queue={} \
             mbuf_data_size={} rx_timestamps={} rx_checksum={} tx_checksum={} shim_build={}",
            port.port_id(),
            config.device,
            mac.map(|o| format!("{o:02x}")).join(":"),
            port.queues(),
            // What the device granted is logged once a queue is attached
            // (`create_group`)
            rx_desc,
            mbufs,
            mbuf_data_size,
            port.clock().is_some(),
            port.rx_checksum(),
            port.tx_checksum(),
            // What shim.c's compiler predefined (optimization, ISA), not the flags asked for
            ntcp_io_dpdk::shim_build_info().unwrap_or("unavailable")
        );

        let neighbors = SharedNeighbors::new(
            mac,
            UNITS_PER_SECOND,
            SharedNeighborLimits {
                members,
                entries: NEIGHBOR_ENTRIES,
                // Each member reserves max_connections + 1 output owners
                held: config.members.iter().map(|m| m.max_connections.max(1) + 1).sum(),
                replies: (members * 4).max(NEIGHBOR_REPLIES),
            },
        )
        .map_err(|e| ntcp_error("ntcp shared neighbour table", e))?;

        let mut flows = Vec::with_capacity(members);
        for (queue, member) in config.members.iter().enumerate() {
            match port.steer_ipv4(member.local_ip, queue as u16) {
                Ok(flow) => {
                    tracing::info!("ntcp DPDK: steered {} to queue {queue}", member.local_ip);
                    flows.push(flow);
                }
                // A single queue receives everything without isolation
                Err(e) if members == 1 => tracing::info!(
                    "ntcp DPDK: no flow for {} ({e}); queue 0 receives all traffic",
                    member.local_ip
                ),
                Err(e) => {
                    return Err(io_error(&format!("steer {} to queue {queue}", member.local_ip), e))
                }
            }
        }
        let queues = (0..members as u16)
            .map(|queue| {
                let handle =
                    port.take_queue(queue).map_err(|e| io_error("take a DPDK queue", e))?;
                Ok(Mutex::new(Some(handle)))
            })
            .collect::<Result<_>>()?;
        Ok(Arc::new(Self {
            config,
            neighbors,
            queues,
            mbufs_per_queue: mbufs,
            rx_desc,
            tx_desc,
            _flows: Mutex::new(flows),
        }))
    }

    /// The factory of member `member`'s group
    pub fn factory(self: &Arc<Self>, member: usize) -> NtcpDpdkFactory {
        assert!(member < self.config.members.len(), "no DPDK member {member}");
        NtcpDpdkFactory { port: Arc::clone(self), member }
    }
}

/// Builds one member's group on its queue pair of an [`NtcpDpdkPort`]
///
/// A member has one queue pair, so its factory creates one group.
#[derive(Clone)]
pub struct NtcpDpdkFactory {
    port: Arc<NtcpDpdkPort>,
    member: usize,
}

impl TransportFactory for NtcpDpdkFactory {
    type Group = NtcpConnectionGroup<HostedQueue>;

    /// Attach the member's queue on the calling thread, which must already
    /// run on the CPU set it keeps, and build its network
    fn create_group(&self) -> Result<Self::Group> {
        let port = &self.port.config;
        let member = &port.members[self.member];
        let handle = self.port.queues[self.member]
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| {
                Error::Config(format!("DPDK queue {} already has a group", self.member))
            })?;
        let queue = handle.attach().map_err(|e| io_error("attach a DPDK queue", e))?;
        stamp_rx_polls(&queue)?;
        full_rows::set_ring(rx_waiting, queue.port_id(), queue.queue());
        if queue.queue() == 0 {
            log_rx_desc_limits(&queue)?;
            full_rows::set_loss_file(
                mlx5_port_name(queue.port_id())
                    .and_then(|pci| out_of_buffer_file(Path::new("/sys"), &pci)),
            );
        }
        // Set by the attach, from the pool and the rings the PMD granted
        let budget = queue.rx_frame_budget().ok_or_else(|| {
            Error::Config(format!("DPDK queue {} reports no frame budget", self.member))
        })?;
        let requested =
            requested_frame_budget(self.port.mbufs_per_queue, self.port.rx_desc, self.port.tx_desc);
        // Every queue of the port has the same rings
        if self.member == 0 && budget != requested {
            tracing::warn!(
                "ntcp DPDK: the device granted other descriptor rings than requested \
                 (rx_desc={}, {} TX descriptors): each queue's frame budget is {budget}, not \
                 {requested}",
                self.port.rx_desc,
                self.port.tx_desc,
            );
        }
        // ntcp copies an arrival while more than 3/4 F frames are out, the
        // arrival included
        if budget * 3 / 4 == 0 {
            tracing::warn!(
                "ntcp DPDK: queue {} ({}) has a frame budget of {budget} mbufs \
                 (mbufs_per_queue={} less the RX and TX rings and the lcore cache): every \
                 received frame will be copied instead of held by reference; raise \
                 ntcp.dpdk.mbufs_per_queue or lower ntcp.dpdk.rx_desc to hold them",
                self.member,
                member.local_ip,
                self.port.mbufs_per_queue,
            );
        } else {
            tracing::info!(
                "ntcp DPDK: queue {} ({}) holds received mbufs by reference: frame budget \
                 {budget} of mbufs_per_queue={}, arrivals copied past {}",
                self.member,
                member.local_ip,
                self.port.mbufs_per_queue,
                budget * 3 / 4,
            );
        }

        let rx_desc = granted_rx_desc(&queue)?;
        match rx_desc {
            Some(granted) => tracing::info!(
                "ntcp DPDK: queue {} ({}) has rx_desc={granted} (granted), {} requested",
                self.member,
                member.local_ip,
                self.port.rx_desc,
            ),
            None => tracing::info!(
                "ntcp DPDK: queue {} ({}): the device's driver does not tell how many RX \
                 descriptors it granted, {} requested; the results name none",
                self.member,
                member.local_ip,
                self.port.rx_desc,
            ),
        }

        let config = network_config(port, member, self.port.neighbors.local_mac());
        if port.tcp_segmentation {
            check_queue_segmentation(&config, &queue, TCP_SEGMENTATION)?;
        }
        let mut group =
            NtcpConnectionGroup::with_shared_neighbors(config, queue, &self.port.neighbors)?;
        group.set_rx_desc(rx_desc);
        if member.nic_timestamps {
            group.enable_nic_timestamps()?;
        }
        Ok(group)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(device: &str, eal_args: &[&str]) -> NtcpDpdkConfig {
        NtcpDpdkConfig {
            device: device.to_string(),
            eal_args: eal_args.iter().map(|a| a.to_string()).collect(),
            mtu: 1500,
            prefix_len: 24,
            gateway: None,
            mbufs_per_queue: None,
            rx_desc: None,
            tcp_segmentation: false,
            rto_min: None,
            retained_receive_packets: None,
            members: Vec::new(),
        }
    }

    #[test]
    fn the_configured_rings_and_pools_reach_the_port() {
        let ntcp = PortConfig::new("net_ring0");
        let mut config = config("net_ring0", &[]);
        let port = port_config(&config);
        assert_eq!((port.rx_desc, port.mbufs_per_queue), (ntcp.rx_desc, ntcp.mbufs_per_queue));
        assert_eq!((port.rx_desc, port.tx_desc, port.mbufs_per_queue), (1024, 1024, 16383));
        (config.rx_desc, config.mbufs_per_queue) = (Some(4096), Some(32767));
        let port = port_config(&config);
        assert_eq!((port.rx_desc, port.tx_desc, port.mbufs_per_queue), (4096, 1024, 32767));
    }

    #[test]
    fn segmentation_is_asked_of_the_port_only_when_configured() {
        let mut config = config("net_ring0", &[]);
        let off = port_config(&config);
        assert!(!off.tcp_segmentation);
        config.tcp_segmentation = true;
        // Nothing else of the port changes
        assert_eq!(port_config(&config), PortConfig { tcp_segmentation: true, ..off });
    }

    #[test]
    fn the_requested_frame_budget_is_ntcp_s_for_granted_rings() {
        // Both seen on a net_af_packet port, which grants what it is asked
        assert_eq!(requested_frame_budget(16383, 1024, 1024), 12_895);
        assert_eq!(requested_frame_budget(16383, 4096, 1024), 9_823);
        assert_eq!(requested_frame_budget(3071, 1024, 1024), 0);
    }

    #[test]
    fn the_ring_allowance_grows_with_the_rings_and_never_shrinks() {
        assert_eq!(ring_bytes(1024, 1024), RING_BYTES);
        assert_eq!(ring_bytes(64, 1024), RING_BYTES);
        assert_eq!(ring_bytes(4096, 1024), 5 << 19);
        assert_eq!(ring_bytes(u16::MAX, u16::MAX), 2 * 65535 * 512);
    }

    #[test]
    fn the_port_log_line_reports_how_shim_c_was_compiled() {
        // ntcp-dpdk links ntcp-io-dpdk's `static` feature, which compiles shim.c
        let info = ntcp_io_dpdk::shim_build_info().expect("ntcp-dpdk compiles shim.c");
        assert!(info.starts_with("optimized=") && info.contains(" avx2="), "{info}");
    }

    #[test]
    fn only_the_port_owner_reads_and_preserves_errors_and_real_zeros() {
        assert!(vport_tx_sample(1, 7, |_| panic!("queue 1 queried the port")).is_none());
        for value in [0, 1 << 48] {
            let (port, sample) = vport_tx_sample(0, 7, |packets| {
                *packets = value;
                0
            })
            .unwrap();
            assert_eq!(port, 7);
            assert_eq!(sample.unwrap(), value);
        }
        for errno in [libc::EOPNOTSUPP, libc::ENODEV, libc::EIO] {
            let (port, sample) = vport_tx_sample(0, 7, |_| -errno).unwrap();
            assert_eq!(port, 7);
            assert_eq!(sample.unwrap_err().raw_os_error(), Some(errno));
        }
    }

    #[test]
    fn only_queue_zero_reads_the_port_s_receive_drops() {
        fn no_fallback() -> io::Result<(u64, String)> {
            panic!("read sysfs")
        }
        let unowned = || panic!("queue 1 queried the port");
        assert!(port_rx_drops_sample(1, 7, unowned, no_fallback).is_none());
        let measured = || {
            Ok(DeviceCounters {
                rx_nombuf: 2,
                rx_missed: ntcp_io::Measurement::Measured(1 << 40),
                tx_nombuf: 9,
            })
        };
        let (scope, drops) = port_rx_drops_sample(0, 7, measured, no_fallback).unwrap();
        assert_eq!(scope, "DPDK port 7");
        assert_eq!(
            drops.unwrap(),
            NicRxDrops {
                rx_missed: NicCount::Measured(1 << 40),
                rx_missed_source: None,
                rx_nombuf: 2
            }
        );
        // A failed read stays an error, never zeros
        let failed = || Err(io::Error::from_raw_os_error(libc::ENODEV));
        let (_, drops) = port_rx_drops_sample(0, 7, failed, no_fallback).unwrap();
        assert_eq!(drops.unwrap_err().raw_os_error(), Some(libc::ENODEV));
    }

    #[test]
    fn an_unmeasured_imissed_is_read_from_sysfs_or_keeps_both_reasons() {
        let root = tempfile::tempdir().unwrap();
        let pci = "0000:03:00.0";
        let dir = root.path().join("bus/pci/devices").join(pci);
        let dir = dir.join("infiniband/mlx5_0/ports/1/hw_counters");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("out_of_buffer");
        let reason = "mlx5 PMD has no DevX q-counter";
        let sample = || {
            let unmeasured = || {
                Ok(DeviceCounters {
                    rx_nombuf: 2,
                    rx_missed: ntcp_io::Measurement::Unmeasured(reason.into()),
                    tx_nombuf: 9,
                })
            };
            let sysfs = || sysfs_out_of_buffer(root.path(), pci);
            port_rx_drops_sample(0, 7, unmeasured, sysfs).unwrap().1.unwrap()
        };
        // Missing, then malformed
        for failure in ["read", "parse"] {
            let drops = sample();
            assert_eq!((drops.rx_missed_source, drops.rx_nombuf), (None, 2));
            let NicCount::Unmeasured(text) = drops.rx_missed else {
                panic!("measured without a count")
            };
            let failure =
                format!("{reason}, and sysfs gave no count ({failure} {}", file.display());
            assert!(text.starts_with(&failure), "{text}");
            std::fs::write(&file, "x\n").unwrap();
        }
        std::fs::write(&file, "41\n").unwrap();
        assert_eq!(
            sample(),
            NicRxDrops {
                rx_missed: NicCount::Measured(41),
                rx_missed_source: Some(file.display().to_string()),
                rx_nombuf: 2
            }
        );
    }

    /// ntcp's RX scatter test (`shim.c:1529` at f51c6a52)
    fn ntcp_scatters(mtu: u16, overhead: u32, data_size: u16) -> bool {
        u32::from(mtu) + overhead > u32::from(data_size)
    }

    #[test]
    fn mbufs_hold_a_whole_frame_of_the_mtu_or_the_port_refuses() {
        // ntcp's 2048 up to a 2048-byte frame, the frame in whole KiB above:
        // 9216 at MTU 9000 whether the overhead is ethdev's default (18,
        // memif), mlx5's VLAN tag (22) or virtio's header too (30)
        assert_eq!(mbuf_data_size(1500, 18, 2048).unwrap(), 2048);
        assert_eq!(mbuf_data_size(1500, 22, 2048).unwrap(), 2048);
        assert_eq!(mbuf_data_size(2026, 22, 2048).unwrap(), 2048);
        assert_eq!(mbuf_data_size(2027, 22, 2048).unwrap(), 3072);
        for overhead in [18, 22, 30] {
            assert_eq!(mbuf_data_size(9000, overhead, 2048).unwrap(), 9216, "{overhead}");
        }
        assert_eq!(mbuf_data_size(9195, 22, 2048).unwrap(), 10240);
        // The longest mbuf: a 16-bit data room less 128 bytes of headroom
        assert_eq!(mbuf_data_size(65000, 22, 2048).unwrap(), 65407);
        assert_eq!(mbuf_data_size(65385, 22, 2048).unwrap(), 65407);
        // Refused exactly where ntcp would scatter into every room an mbuf
        // can have, never for a room that holds the frame
        for mtu in (1000..=u16::MAX).step_by(7).chain([65384, 65385, 65386, 65389, 65390]) {
            for overhead in [14, 18, 22, 26, 30] {
                match mbuf_data_size(mtu, overhead, 2048) {
                    Ok(size) => assert!(!ntcp_scatters(mtu, overhead, size), "{mtu} {overhead}"),
                    Err(_) => assert!(
                        ntcp_scatters(mtu, overhead, MAX_MBUF_DATA_SIZE as u16),
                        "{mtu} {overhead}"
                    ),
                }
            }
        }
        for (mtu, overhead) in [(65386, 22), (65390, 18), (u16::MAX, 18)] {
            let error = mbuf_data_size(mtu, overhead, 2048).unwrap_err().to_string();
            let frame = u32::from(mtu) + overhead;
            assert!(error.contains(&format!("ntcp.mtu {mtu} and the port's {overhead}-byte")));
            assert!(error.contains(&format!("make {frame}-byte frames, longer than the 65407")));
            assert!(error.contains("RX scatter"), "{error}");
        }
    }

    #[test]
    fn port_memory_follows_dpdk_pool_geometry() {
        const MIB_2: u64 = 2 << 20;
        // ntcp's documented geometry: 2368-byte mbufs, 40.01 MB a queue of
        // 16383 on 2 MiB pages and 10.80 MB at 4095
        let mtu_1500 = PortMemory::new(16, 16383, 2048, MIB_2);
        assert_eq!(mtu_1500.mbuf, 2368);
        assert_eq!(mtu_1500.pool, 40_012_287);
        assert_eq!(PortMemory::new(1, 4095, 2048, MIB_2).pool, 10_795_391);
        assert_eq!(mtu_1500.chunks, 64 * 65_728);
        assert_eq!(mtu_1500.total(), 16 * (40_012_287 + 64 * 65_728 + (1 << 20)));
        assert_eq!(mtu_1500.total(), 724_279_280);
        // Padding to a line count prime to the 4 channels: 146 lines take
        // 147 (9018 to 9088 bytes of data), 148 take 149
        for data_size in [9018, 9022, 9088] {
            assert_eq!(PortMemory::new(16, 16383, data_size, MIB_2).mbuf, 9408, "{data_size}");
        }
        assert_eq!(PortMemory::new(1, 16383, 9089, MIB_2).mbuf, 9536);
        // MTU 9000's 9216-byte data room: 128 + 128 + 9216 after a 64-byte
        // header, 149 lines, 219 a 2 MiB page
        let mtu_9000 = PortMemory::new(16, 16383, 9216, MIB_2);
        assert_eq!(mtu_9000.mbuf, 9536);
        assert_eq!(mtu_9000.pool, 156_886_655 + 1_057_024 + 131_456);
        assert_eq!(mtu_9000.total(), 16 * (158_075_135 + 64 * 65_728 + (1 << 20)));
        assert_eq!(mtu_9000.total(), 2_613_284_848);
        // 4 KiB pages (--no-huge): no object crosses a page, so each
        // takes whole pages
        let no_huge = PortMemory::new(1, 16383, 9216, 4096);
        assert_eq!(no_huge.pool, 12_288 * 16383 + 1_057_024 + 131_456);
        // 1 GiB pages hold the objects in one
        let gib = PortMemory::new(1, 16383, 9216, 1 << 30);
        assert_eq!(gib.pool, 9536 * 16383 + 9535 + 1_057_024 + 131_456);
    }

    /// A sysfs tree with `free_hugepages` per node and page size in KiB
    fn sysfs(nodes: &[&[(u64, u64)]]) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        for (node, sizes) in nodes.iter().enumerate() {
            let dir = root.path().join(format!("devices/system/node/node{node}/hugepages"));
            std::fs::create_dir_all(&dir).unwrap();
            for (kib, free) in sizes.iter() {
                let size = dir.join(format!("hugepages-{kib}kB"));
                std::fs::create_dir(&size).unwrap();
                std::fs::write(size.join("free_hugepages"), format!("{free}\n")).unwrap();
                std::fs::write(size.join("nr_hugepages"), "9999\n").unwrap();
            }
        }
        // Not a node
        std::fs::create_dir_all(root.path().join("devices/system/node/power")).unwrap();
        root
    }

    #[test]
    fn free_hugepages_are_summed_over_page_sizes_of_the_node() {
        let root = sysfs(&[&[(2048, 100), (1_048_576, 1)], &[(2048, 4096), (1_048_576, 0)]]);
        let root = root.path();
        assert_eq!(free_hugepage_bytes(root, Some(0)).unwrap(), 100 * (2 << 20) + (1 << 30));
        assert_eq!(free_hugepage_bytes(root, Some(1)).unwrap(), 4096 * (2 << 20));
        assert_eq!(
            free_hugepage_bytes(root, None).unwrap(),
            4196 * (2 << 20) + (1 << 30),
            "a port without a NUMA node takes from any"
        );
        let error = free_hugepage_bytes(root, Some(2)).unwrap_err().to_string();
        assert!(error.contains("node2/hugepages"), "{error}");
        std::fs::write(
            root.join("devices/system/node/node1/hugepages/hugepages-2048kB/free_hugepages"),
            "x",
        )
        .unwrap();
        let error = free_hugepage_bytes(root, Some(1)).unwrap_err().to_string();
        assert!(error.contains("not a page count"), "{error}");
    }

    #[test]
    fn a_port_whose_memory_does_not_fit_is_refused_naming_both_sizes() {
        let root = sysfs(&[&[(2048, 4096)], &[(2048, 1000), (1_048_576, 2)]]);
        let need = PortMemory::new(16, 16383, 9216, 2 << 20);
        let on = |node| MemoryAvailable {
            node: Some(node),
            hugepages: Some(free_hugepage_bytes(root.path(), Some(node)).unwrap()),
            heap: 3 << 20,
        };
        // 8 GiB free on node 0 hold 2.61 GB
        check_memory("0000:05:00.0", &need, &on(0)).unwrap();
        // 2000 MiB and 2 GiB on node 1 hold it; the 1500-byte MTU's pools
        // fit 2000 MiB alone, the jumbo ones do not
        check_memory("0000:05:00.0", &need, &on(1)).unwrap();
        let small = MemoryAvailable {
            hugepages: Some(1000 * (2 << 20)),
            ..on(1)
        };
        check_memory("0000:05:00.0", &PortMemory::new(16, 16383, 2048, 2 << 20), &small).unwrap();
        let error = check_memory("0000:05:00.0", &need, &small).unwrap_err().to_string();
        for part in [
            "needs 2613284848 bytes of memory on NUMA node 1",
            &format!("only {} available", 1000 * (2 << 20) + (3 << 20)),
            "16 queues of 163330303 bytes each, a pool of 16383 mbufs of 9536 bytes",
            "reserve more hugepages on NUMA node 1",
        ] {
            assert!(error.contains(part), "{part:?} not in {error}");
        }
        // --no-huge: the heap EAL was given (-m) is all there is
        let heap = MemoryAvailable {
            node: None,
            hugepages: None,
            heap: 512 << 20,
        };
        check_memory("net_memif", &PortMemory::new(1, 16383, 9216, 4096), &heap).unwrap();
        let error = check_memory("net_memif", &PortMemory::new(4, 16383, 9216, 4096), &heap)
            .unwrap_err()
            .to_string();
        assert!(error.contains("on any NUMA node"), "{error}");
        assert!(error.contains("maps no more hugepages"), "{error}");
        assert!(error.contains("(-m or --socket-mem)"), "{error}");
    }

    #[test]
    fn devargs_name_pci_or_virtual_devices() {
        assert!(is_pci("0000:05:00.0"));
        assert!(is_pci("05:00.0,dv_flow_en=1"));
        assert!(!is_pci("net_ring0"));
        assert!(!is_pci("net_tap0,iface=x"));
    }

    #[test]
    fn eal_gets_the_device_and_one_lcore_unless_named() {
        let args = eal_args(&config("0000:05:00.0,dv_flow_en=1", &["--in-memory"]), 3);
        assert_eq!(args, ["-a", "0000:05:00.0,dv_flow_en=1", "--lcores=0@3", "--in-memory"]);
        let args = eal_args(&config("net_ring0", &["-l", "1"]), 3);
        assert_eq!(args, ["--vdev", "net_ring0", "--no-pci", "-l", "1"]);
        let args = eal_args(&config("net_tap0,iface=x", &["--no-pci", "-l", "1"]), 3);
        assert_eq!(args, ["--vdev", "net_tap0,iface=x", "--no-pci", "-l", "1"]);
        for named in ["--lcores=0@1", "-l1", "-c", "-c0x2"] {
            assert!(names_lcores(&[named.to_string()]), "{named}");
        }
        assert!(!names_lcores(&["--in-memory".to_string(), "--log-level=8".to_string()]));
    }
}
