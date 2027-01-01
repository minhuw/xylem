//! ntcp over ntcp's native mlx5 driver (`ntcp-mlx5` feature)
//!
//! [`NtcpMlx5Port`] opens one ConnectX port with ntcp-io-mlx5, which drives
//! it through DevX and rdma-core without DPDK, with a queue pair per member
//! (worker thread). It steers each member's IPv4 address to its queue and
//! ARP to queue 0, and shares one ARP neighbour table among the members.
//! [`NtcpMlx5Factory`] then builds a member's group on its queue pair, on
//! the worker thread.
//!
//! The port is isolated: only the members' IPv4 traffic and ARP reach
//! ntcp, and the kernel's mlx5e netdev keeps the rest (its own addresses,
//! IPv6, LLDP). Queue 0's member hands ARP to the shared table, so the
//! kernel sees no ARP on the netdev while xylem runs. The DPDK backend runs
//! its port unisolated only so that mlx5 can read the device clock; this
//! backend takes no NIC timestamps (profiles refuse `timestamps = "nic"`
//! with it), and ntcp-io-mlx5 reads the clock through the DevX context
//! anyway, not through steering. Queues are busy-polled.
//!
//! The port reads the netdev's MTU rather than setting it, and runs at the
//! smaller of that and the configured MTU: `start` refuses a netdev whose
//! MTU is not the configured one. Each RX descriptor takes one buffer, with
//! no scatter, so buffers hold a whole frame of the MTU: by default the MTU
//! plus 18 bytes of Ethernet header and VLAN tag, rounded up to 64 bytes
//! (9024 at MTU 9000), and ntcp's 2048 at least. A queue holds received
//! buffers by reference, up to its frame budget, which `create_group` logs.
//!
//! All connections on a queue share one 4 MiB pool of [`TX_CHUNKS`]
//! registered TX chunks of 64 KiB each. When registered chunks run short,
//! ntcp can use 64 KiB heap chunks under the same buffer budget. Writes
//! can still wait for memory, and sends can wait for space to copy.
//!
//! At a counter snapshot, queue zero reads the netdev's vport TX packets,
//! the ethtool counters the DPDK backend reads for an mlx5 port
//! (`mlx5_tx_packets.c`), keyed as port [`PORT_KEY`]; `start` reads them
//! once and refuses a netdev it cannot read them from. At this ntcp
//! revision ntcp-io-mlx5 counts no receive drops (its device counters are
//! unsupported), so no member reports any and the measurement window's
//! receive-drop check has nothing to read: `start` logs that once.

use super::{
    check_port_segmentation, check_queue_segmentation, stack_config, NicTxReader, NtcpBackend,
    NtcpConnectionGroup, UNITS_PER_SECOND,
};
use crate::{Error, NicRxDrops, Result, TransportFactory};
use ntcp_io::{DeviceCounters, PacketIo};
use ntcp_io_mlx5::{Flow, HostedQueue, Port, PortConfig, QueueHandle};
use ntcp_native::{EthernetNextHop, Link, SharedNeighborLimits, SharedNeighbors};
use std::ffi::{c_char, CString};
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::os::fd::RawFd;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The profile's key for [`NtcpMlx5Config::tcp_segmentation`], for errors
const TCP_SEGMENTATION: &str = "ntcp.mlx5.tcp_segmentation";

/// Dynamic ARP entries of the port's shared table
const NEIGHBOR_ENTRIES: usize = 64;

/// Minimum ARP replies the shared table queues for transmission
const NEIGHBOR_REPLIES: usize = 16;

/// Ethernet header and one VLAN tag: what ntcp-io-mlx5 requires an RX
/// buffer to hold beyond the MTU (`validate_regular_rx_buf_mtu`)
const FRAME_OVERHEAD: u32 = 18;

/// RX buffer sizes are whole multiples of this (`PortConfig::validate`)
const RX_BUF_ALIGN: u32 = 64;

/// Registered TX chunks per queue. The queue's single allocator stops
/// giving writers new slots when 16 or fewer are free, so writers can
/// hold at most 48. The driver can copy heap data into any free slot.
pub const TX_CHUNKS: usize = 64;

/// Bytes of one TX chunk, ntcp's default
const TX_CHUNK_SIZE: usize = 64 << 10;

/// The port of the TX packets queue zero reports: xylem starts one mlx5
/// port per process
pub const PORT_KEY: u16 = 0;

unsafe extern "C" {
    fn xylem_mlx5_netdev_tx_packets(
        ifindex: libc::c_uint,
        device: *const c_char,
        packets: *mut u64,
    ) -> libc::c_int;
}

/// The netdev of the port, whose vport counters count its TX packets
#[derive(Debug)]
struct Vport {
    netdev: String,
    ifindex: libc::c_uint,
    /// PCI address, as ethtool's bus_info names it
    pci: CString,
}

impl Vport {
    fn new(netdev: &str, pci: &str) -> io::Result<Self> {
        let name = CString::new(netdev).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("netdev {netdev:?} contains NUL"))
        })?;
        // SAFETY: name is NUL-terminated
        let ifindex = unsafe { libc::if_nametoindex(name.as_ptr()) };
        if ifindex == 0 {
            let e = io::Error::last_os_error();
            return Err(io::Error::new(e.kind(), format!("netdev {netdev}: {e}")));
        }
        let pci = CString::new(pci).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("PCI address {pci:?} contains NUL"))
        })?;
        Ok(Self { netdev: netdev.to_string(), ifindex, pci })
    }

    /// The vport's TX unicast, multicast and broadcast packets
    fn tx_packets(&self) -> io::Result<u64> {
        let mut packets = 0;
        // SAFETY: pci is NUL-terminated and packets writable for the call,
        // which uses the kernel's ethtool interface
        match unsafe { xylem_mlx5_netdev_tx_packets(self.ifindex, self.pci.as_ptr(), &mut packets) }
        {
            0 => Ok(packets),
            rc => {
                let e = io::Error::from_raw_os_error(-rc);
                Err(io::Error::new(
                    e.kind(),
                    format!(
                        "netdev {} ({}) tx_vport_* counters: {e}",
                        self.netdev,
                        self.pci.to_string_lossy()
                    ),
                ))
            }
        }
    }
}

/// The reader of the port's TX packets for the member on `queue`: queue
/// zero's alone, as the DPDK backend's (`vport_tx_sample`)
fn vport_tx_reader(
    queue: u16,
    read: impl Fn() -> io::Result<u64> + 'static,
) -> Option<NicTxReader> {
    (queue == 0).then(|| Box::new(move || (PORT_KEY, read())) as NicTxReader)
}

/// The receive drops a member reports, `None` while the device counts
/// none (ntcp-io-mlx5's device counters are unsupported): an unread count,
/// never a zero
///
/// Every member reads its own queue's: ntcp may count them per receive
/// queue once it does.
fn rx_drops_sample(
    scope: impl FnOnce() -> String,
    read: impl FnOnce() -> io::Result<DeviceCounters>,
) -> Option<(String, io::Result<NicRxDrops>)> {
    match read() {
        Err(e) if e.kind() == io::ErrorKind::Unsupported => None,
        sample => Some((scope(), sample.map(NicRxDrops::from))),
    }
}

/// What a queue is called in diagnostics
fn queue_scope(queue: &HostedQueue) -> String {
    let mac = queue
        .mac_address()
        .map_or_else(|_| "unknown".to_string(), |mac| mac.map(|o| format!("{o:02x}")).join(":"));
    format!("mlx5 port {mac} queue {}", queue.queue())
}

impl NtcpBackend for HostedQueue {
    fn wait_fd(&self) -> Option<RawFd> {
        None
    }

    fn queue_tx_nombuf(&self) -> Option<u64> {
        Some(HostedQueue::tx_nombuf(self))
    }

    fn nic_rx_drops(&self) -> Option<(String, io::Result<NicRxDrops>)> {
        rx_drops_sample(|| queue_scope(self), || PacketIo::device_counters(self))
    }

    fn endpoint(&self) -> Option<String> {
        Some(queue_scope(self))
    }
}

/// One member of the port: a worker thread with its own queue pair, IPv4
/// address and ntcp network
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NtcpMlx5Member {
    /// The member's own address, steered to its queue
    pub local_ip: Ipv4Addr,
    /// Total connections the member opens, including protocol control
    /// connections (such as NVMe/TCP admin queues): sizes its stack and its
    /// share of the neighbour table's held output
    pub max_connections: usize,
}

/// A ConnectX port and the members that share it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NtcpMlx5Config {
    /// The port, as ntcp-io-mlx5 resolves it: a netdev name (`data1`), a
    /// PCI address (`0000:3b:00.0`) or an RDMA device name (`mlx5_0`)
    pub device: String,
    /// IP MTU of the members' networks, which the netdev must have
    pub mtu: u16,
    /// On-link prefix of the members' addresses: other destinations go
    /// through `gateway`
    pub prefix_len: u8,
    pub gateway: Option<Ipv4Addr>,
    /// RX buffers of each queue, more than its RX descriptors, or ntcp's
    /// default ([`PortConfig::rx_buffers_per_queue`], 16384)
    pub rx_buffers_per_queue: Option<u32>,
    /// RX descriptors of each queue, a power of two, or ntcp's default
    /// ([`PortConfig::rx_desc`], 1024)
    pub rx_desc: Option<u16>,
    /// Bytes of each RX buffer, at least the MTU plus 18 and a multiple of
    /// 64, or [`rx_buf_size`]'s for the MTU
    pub rx_buf_size: Option<u16>,
    /// Hand the NIC TCP segments longer than a frame, for it to split (TSO);
    /// [`NtcpMlx5Port::start`] fails if the NIC does not offer it
    pub tcp_segmentation: bool,
    /// Minimum of the connections' resend timer (RTO), or ntcp's default,
    /// 200 ms
    pub rto_min: Option<Duration>,
    /// Places of each member's stack for received packets that wait, or
    /// ntcp's own number, one more than its connections
    pub retained_receive_packets: Option<usize>,
    /// Queue `i` belongs to member `i`
    pub members: Vec<NtcpMlx5Member>,
}

/// A started mlx5 port shared by the members' groups
///
/// Keep it until every group is dropped: it holds the flow rules that steer
/// the members' traffic to their queues.
pub struct NtcpMlx5Port {
    config: NtcpMlx5Config,
    neighbors: SharedNeighbors,
    /// Queue pairs not yet taken by a member's group; they, the attached
    /// queues and the flows keep the port open
    queues: Vec<Mutex<Option<QueueHandle>>>,
    /// Descriptors of each queue's RX ring
    rx_desc: u16,
    vport: Arc<Vport>,
    /// Destroyed when the port is dropped, after the workers' groups
    _flows: Mutex<Vec<Flow>>,
}

fn io_error(context: &str, e: io::Error) -> Error {
    Error::Io(io::Error::new(e.kind(), format!("{context}: {e}")))
}

fn ntcp_error(context: &str, e: ntcp_native::Error) -> Error {
    Error::Config(format!("{context}: {e}"))
}

/// The RX buffer size for frames of `mtu`: `configured` if it holds one,
/// else the frame rounded up to 64 bytes, and `default` (ntcp's 2048) at
/// least
///
/// ntcp-io-mlx5's regular RQ posts one buffer per descriptor and never
/// scatters a frame over several; `Port::start` refuses a buffer shorter
/// than the MTU plus 18 bytes.
pub fn rx_buf_size(mtu: u16, configured: Option<u16>, default: u16) -> Result<u16> {
    let frame = u32::from(mtu) + FRAME_OVERHEAD;
    if let Some(size) = configured {
        if u32::from(size) < frame || u32::from(size) % RX_BUF_ALIGN != 0 {
            return Err(Error::Config(format!(
                "ntcp.mlx5.rx_buf_size {size} must be a multiple of {RX_BUF_ALIGN} and hold a \
                 {frame}-byte frame of ntcp.mtu {mtu}: ntcp's mlx5 driver receives each frame \
                 into one buffer"
            )));
        }
        return Ok(size);
    }
    let size = frame.next_multiple_of(RX_BUF_ALIGN).max(u32::from(default));
    u16::try_from(size).map_err(|_| {
        Error::Config(format!(
            "ntcp.mtu {mtu} makes {frame}-byte frames, longer than the longest RX buffer of \
             ntcp's mlx5 driver ({} bytes); lower ntcp.mtu",
            u16::MAX as u32 / RX_BUF_ALIGN * RX_BUF_ALIGN
        ))
    })
}

/// Refuse a port whose MTU is not `mtu`
///
/// ntcp-io-mlx5 reads the netdev's MTU (`netdev_mtu`, from sysfs) without
/// setting it, and runs the port at the smaller of that and the configured
/// one (`port_mtu`, `Port::mtu`); the DPDK backend sets the port's MTU to
/// the configured one, which an mlx5 PMD applies to the netdev.
fn check_mtu(device: &str, netdev: &str, mtu: u16, port_mtu: u32, netdev_mtu: u32) -> Result<()> {
    if port_mtu == u32::from(mtu) && netdev_mtu == u32::from(mtu) {
        return Ok(());
    }
    Err(Error::Config(format!(
        "ntcp.mtu is {mtu}, but netdev {netdev} of ntcp.mlx5.device {device:?} has MTU \
         {netdev_mtu}, so the port runs at {port_mtu}: ntcp's mlx5 driver reads the netdev's MTU \
         and does not set it; set it (ip link set {netdev} mtu {mtu}) or set ntcp.mtu to \
         {netdev_mtu}"
    )))
}

/// The operational state of `netdev`, from sysfs under `root` (`/sys`)
fn netdev_state(root: &Path, netdev: &str) -> io::Result<String> {
    let path = root.join("class/net").join(netdev).join("operstate");
    std::fs::read_to_string(&path)
        .map(|state| state.trim().to_string())
        .map_err(|e| io::Error::new(e.kind(), format!("read {}: {e}", path.display())))
}

/// Refuse a netdev whose link is not up: the port sends and receives
/// through it
fn check_netdev_up(device: &str, netdev: &str, state: &str) -> Result<()> {
    if state == "up" {
        return Ok(());
    }
    Err(Error::Config(format!(
        "netdev {netdev} of ntcp.mlx5.device {device:?} is {state}, not up: bring it up (ip \
         link set {netdev} up) and check its link"
    )))
}

/// Members need distinct addresses: one is steered to one queue
fn check_members(members: &[NtcpMlx5Member]) -> Result<()> {
    if members.is_empty() || members.len() > usize::from(u16::MAX) {
        return Err(Error::Config(format!(
            "an mlx5 port needs 1 to {} members, got {}",
            u16::MAX,
            members.len()
        )));
    }
    for (i, member) in members.iter().enumerate() {
        if members[..i].iter().any(|m| m.local_ip == member.local_ip) {
            return Err(Error::Config(format!(
                "ntcp.mlx5.local_ips[{i}] {} is used by another member",
                member.local_ip
            )));
        }
    }
    Ok(())
}

/// ntcp's settings of the port
fn port_config(config: &NtcpMlx5Config) -> Result<PortConfig> {
    let mut port = PortConfig::new(config.device.clone());
    port.queues = config.members.len() as u16;
    port.mtu = config.mtu;
    // Only the members' IPv4 traffic and ARP; the kernel keeps the rest
    port.isolate = true;
    // As the DPDK backend's port: one queue per member with its address
    // steered to it, checksum offload, TSO only if asked for, and no LRO
    port.rss = false;
    port.tcp_segmentation = config.tcp_segmentation;
    port.tcp_lro = false;
    port.checksum_offload = true;
    port.rx_timestamps = false;
    port.tx_timestamps = false;
    port.tx_scheduling = false;
    port.tx_chunk_size = TX_CHUNK_SIZE;
    port.tx_chunks_per_queue = TX_CHUNKS;
    if let Some(buffers) = config.rx_buffers_per_queue {
        port.rx_buffers_per_queue = buffers;
    }
    if let Some(rx_desc) = config.rx_desc {
        port.rx_desc = rx_desc;
    }
    port.rx_buf_size = rx_buf_size(config.mtu, config.rx_buf_size, port.rx_buf_size)?;
    Ok(port)
}

impl NtcpMlx5Port {
    /// Open the port and install the members' flow rules, on the calling
    /// thread
    pub fn start(config: NtcpMlx5Config) -> Result<Arc<Self>> {
        check_members(&config.members)?;
        let members = config.members.len();
        let device = &config.device;
        let port_config = port_config(&config)?;
        // The driver makes the ring this size or fails: nothing adjusts it
        let rx_desc = port_config.rx_desc;
        let (buffers, buf_size) = (port_config.rx_buffers_per_queue, port_config.rx_buf_size);
        let rx_bytes = u64::from(buffers) * u64::from(buf_size);
        let tx_bytes = (TX_CHUNKS * TX_CHUNK_SIZE) as u64;
        tracing::info!(
            "ntcp mlx5: port {device} takes {} bytes of RX buffers and TX chunks ({members} \
             queues of {} RX buffers of {buf_size} bytes and {tx_bytes} bytes of TX chunks)",
            members as u64 * (rx_bytes + tx_bytes),
            buffers,
        );
        let port = Port::start(port_config)
            .map_err(|e| io_error(&format!("start mlx5 port ntcp.mlx5.device {device:?}"), e))?;
        if config.tcp_segmentation {
            check_port_segmentation(
                port.tcp_segmentation(),
                TCP_SEGMENTATION,
                &format!("mlx5 port {device}"),
                "the NIC must support large sends (max_lso_cap) and checksum offload",
            )?;
        }
        let resolved = port.resolved_device();
        let netdev = &resolved.netdev_name;
        check_mtu(device, netdev, config.mtu, port.mtu(), resolved.mtu)?;
        let state = netdev_state(Path::new("/sys"), netdev)
            .map_err(|e| io_error(&format!("ntcp.mlx5.device {device:?}"), e))?;
        check_netdev_up(device, netdev, &state)?;
        let vport = Vport::new(netdev, &resolved.pci_addr)
            .map_err(|e| io_error(&format!("ntcp.mlx5.device {device:?}"), e))?;
        let tx_packets = vport.tx_packets().map_err(|e| {
            io_error(
                &format!(
                    "ntcp.mlx5.device {device:?}: queue 0 reports the TX packets of the netdev's \
                     vport, which cannot be read"
                ),
                e,
            )
        })?;
        let mac = port.mac_address().map_err(|e| io_error("read the port's MAC address", e))?;
        tracing::info!(
            "ntcp mlx5: port {device} (netdev {netdev}, ifindex {}, {}, {}) mac={} queues={} \
             mtu={} rx_mode={:?} rx_desc={rx_desc} rx_buffers_per_queue={buffers} \
             rx_buf_size={buf_size} \
             tx_chunks={TX_CHUNKS}x{TX_CHUNK_SIZE} isolated={} rx_checksum={} tx_checksum={} \
             empw={} vport_tx_packets={tx_packets}",
            vport.ifindex,
            resolved.pci_addr,
            resolved.ibdev_name,
            mac.map(|o| format!("{o:02x}")).join(":"),
            port.queues(),
            port.mtu(),
            port.rx_mode(),
            port.is_isolated(),
            port.rx_checksum(),
            port.tx_checksum(),
            port.empw(),
        );
        match port.device_counters() {
            Err(e) if e.kind() == io::ErrorKind::Unsupported => tracing::info!(
                "ntcp mlx5: port {device} counts no receive drops ({e}): no member reports \
                 them, and the measurement window's check of the client NIC's receive drops \
                 has nothing to read"
            ),
            Ok(_) | Err(_) => {}
        }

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

        tracing::info!("ntcp mlx5: port {device} steers in the {}", port.steering_table());
        let mut flows = Vec::with_capacity(members + 1);
        for (queue, member) in config.members.iter().enumerate() {
            let flow = port.steer_ipv4(member.local_ip, queue as u16).map_err(|e| {
                io_error(
                    &format!(
                        "steer ntcp.mlx5.local_ips[{queue}] {} to queue {queue} of \
                         ntcp.mlx5.device {device:?}",
                        member.local_ip
                    ),
                    e,
                )
            })?;
            tracing::info!("ntcp mlx5: steered {} to queue {queue}", member.local_ip);
            flows.push(flow);
        }
        // The isolated port leaves unmatched traffic to the kernel: without
        // this rule no ARP reaches the shared table, and no member resolves
        // its peers or answers for its address
        let arp = port.steer_arp(0).map_err(|e| {
            io_error(
                &format!(
                    "steer ARP to queue 0 of ntcp.mlx5.device {device:?}, through which the \
                     members resolve their peers"
                ),
                e,
            )
        })?;
        tracing::info!("ntcp mlx5: steered ARP to queue 0");
        flows.push(arp);
        let queues = (0..members as u16)
            .map(|queue| {
                let handle =
                    port.take_queue(queue).map_err(|e| io_error("take an mlx5 queue", e))?;
                Ok(Mutex::new(Some(handle)))
            })
            .collect::<Result<_>>()?;
        Ok(Arc::new(Self {
            config,
            neighbors,
            queues,
            rx_desc,
            vport: Arc::new(vport),
            _flows: Mutex::new(flows),
        }))
    }

    /// The factory of member `member`'s group
    pub fn factory(self: &Arc<Self>, member: usize) -> NtcpMlx5Factory {
        assert!(member < self.config.members.len(), "no mlx5 member {member}");
        NtcpMlx5Factory { port: Arc::clone(self), member }
    }
}

/// Builds one member's group on its queue pair of an [`NtcpMlx5Port`]
///
/// A member has one queue pair, so its factory creates one group.
#[derive(Clone)]
pub struct NtcpMlx5Factory {
    port: Arc<NtcpMlx5Port>,
    member: usize,
}

impl TransportFactory for NtcpMlx5Factory {
    type Group = NtcpConnectionGroup<HostedQueue>;

    /// Attach the member's queue on the calling thread, which allocates its
    /// buffers there, and build its network
    fn create_group(&self) -> Result<Self::Group> {
        let port = &self.port.config;
        let member = &port.members[self.member];
        let handle = self.port.queues[self.member]
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| {
                Error::Config(format!("mlx5 queue {} already has a group", self.member))
            })?;
        let queue = handle.attach().map_err(|e| {
            io_error(
                &format!("attach queue {} of ntcp.mlx5.device {:?}", self.member, port.device),
                e,
            )
        })?;
        let budget = queue.rx_frame_budget().ok_or_else(|| {
            Error::Config(format!("mlx5 queue {} reports no frame budget", self.member))
        })?;
        // ntcp copies an arrival while more than 3/4 F frames are out, the
        // arrival included
        if budget * 3 / 4 == 0 {
            tracing::warn!(
                "ntcp mlx5: queue {} ({}) has a frame budget of {budget} RX buffers: every \
                 received frame will be copied instead of held by reference; raise \
                 ntcp.mlx5.rx_buffers_per_queue or lower ntcp.mlx5.rx_desc to hold them",
                self.member,
                member.local_ip,
            );
        } else {
            tracing::info!(
                "ntcp mlx5: queue {} ({}) holds received buffers by reference: frame budget \
                 {budget}, arrivals copied past {}",
                self.member,
                member.local_ip,
                budget * 3 / 4,
            );
        }

        let mut config = stack_config(
            IpAddr::V4(member.local_ip),
            u32::from(port.mtu),
            member.max_connections,
            port.rto_min,
            port.retained_receive_packets,
        );
        config.link = Link::Ethernet {
            local_mac: self.port.neighbors.local_mac(),
            next_hop: EthernetNextHop::Arp {
                prefix_len: port.prefix_len,
                gateway: port.gateway,
            },
        };
        if port.tcp_segmentation {
            check_queue_segmentation(&config, &queue, TCP_SEGMENTATION)?;
        }
        let queue_id = queue.queue();
        let mut group =
            NtcpConnectionGroup::with_shared_neighbors(config, queue, &self.port.neighbors)?;
        group.set_rx_desc(Some(self.port.rx_desc));
        let vport = Arc::clone(&self.port.vport);
        if let Some(read) = vport_tx_reader(queue_id, move || vport.tx_packets()) {
            group.set_nic_tx_reader(read);
        }
        Ok(group)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rx_buffers_hold_a_whole_frame_of_the_mtu() {
        // ntcp's 2048 up to a 2048-byte frame, the frame in whole 64 bytes
        // above: 9024 at MTU 9000
        assert_eq!(rx_buf_size(1500, None, 2048).unwrap(), 2048);
        assert_eq!(rx_buf_size(2030, None, 2048).unwrap(), 2048);
        assert_eq!(rx_buf_size(2031, None, 2048).unwrap(), 2112);
        assert_eq!(rx_buf_size(9000, None, 2048).unwrap(), 9024);
        assert_eq!(rx_buf_size(9006, None, 2048).unwrap(), 9024);
        assert_eq!(rx_buf_size(9007, None, 2048).unwrap(), 9088);
        // The longest buffer a u16 holds, 65472
        assert_eq!(rx_buf_size(65454, None, 2048).unwrap(), 65472);
        let error = rx_buf_size(65455, None, 2048).unwrap_err().to_string();
        assert!(error.contains("ntcp.mtu 65455 makes 65473-byte frames"), "{error}");
        assert!(error.contains("(65472 bytes)"), "{error}");
        for mtu in (68..=65454).step_by(13) {
            let size = rx_buf_size(mtu, None, 2048).unwrap();
            assert!(u32::from(size) >= u32::from(mtu) + 18, "{mtu}");
            assert_eq!(size % 64, 0, "{mtu}");
            // What ntcp's PortConfig::validate requires of it (Port::start
            // checks it against the device's MTU, as ntcp's own tests do)
            let mut config = PortConfig::new("test");
            config.rx_buf_size = size;
            assert!(config.validate().is_ok(), "{mtu}");
        }
        // ... which refuses a size off the 64-byte grid
        let mut config = PortConfig::new("test");
        config.rx_buf_size = 9024 + 32;
        assert!(config.validate().is_err());
        // A configured size holds the frame and is 64-byte aligned
        assert_eq!(rx_buf_size(9000, Some(9024), 2048).unwrap(), 9024);
        assert_eq!(rx_buf_size(9000, Some(16384), 2048).unwrap(), 16384);
        assert_eq!(rx_buf_size(1500, Some(1536), 2048).unwrap(), 1536);
        for size in [9018, 8960, 2048, 9030] {
            let error = rx_buf_size(9000, Some(size), 2048).unwrap_err().to_string();
            assert!(error.contains(&format!("ntcp.mlx5.rx_buf_size {size} must be")), "{error}");
            assert!(error.contains("9018-byte frame of ntcp.mtu 9000"), "{error}");
        }
    }

    #[test]
    fn the_configured_ring_and_buffers_reach_the_port() {
        let mut config = NtcpMlx5Config {
            device: "data1".to_string(),
            mtu: 9000,
            prefix_len: 24,
            gateway: None,
            rx_buffers_per_queue: None,
            rx_desc: None,
            rx_buf_size: None,
            tcp_segmentation: false,
            rto_min: None,
            retained_receive_packets: None,
            members: vec![NtcpMlx5Member {
                local_ip: [10, 0, 0, 2].into(),
                max_connections: 4,
            }],
        };
        // ntcp's defaults, which xylem-cli's profile check repeats
        // (MLX5_DEFAULT_RX_DESC, MLX5_DEFAULT_RX_BUFFERS)
        let port = port_config(&config).unwrap();
        assert_eq!((port.rx_desc, port.rx_buffers_per_queue), (1024, 16384));
        port.validate().unwrap();
        (config.rx_desc, config.rx_buffers_per_queue) = (Some(4096), Some(8192));
        let port = port_config(&config).unwrap();
        assert_eq!((port.rx_desc, port.rx_buffers_per_queue), (4096, 8192));
        port.validate().unwrap();
        // What the profile check refuses, ntcp would too
        for (rx_desc, buffers) in [(1, 16384), (1000, 16384), (4096, 4096)] {
            (config.rx_desc, config.rx_buffers_per_queue) = (Some(rx_desc), Some(buffers));
            assert!(port_config(&config).unwrap().validate().is_err(), "{rx_desc} {buffers}");
        }
        // TSO only when asked for
        (config.rx_desc, config.rx_buffers_per_queue) = (None, None);
        assert!(!port_config(&config).unwrap().tcp_segmentation);
        config.tcp_segmentation = true;
        let port = port_config(&config).unwrap();
        assert!(port.tcp_segmentation && !port.tcp_lro);
        port.validate().unwrap();
    }

    #[test]
    fn a_port_whose_mtu_is_not_the_configured_one_is_refused() {
        check_mtu("data1", "data1", 9000, 9000, 9000).unwrap();
        check_mtu("0000:3b:00.0", "ens1f0np0", 1500, 1500, 1500).unwrap();
        // The netdev's MTU is smaller: the port runs at it
        let error = check_mtu("0000:3b:00.0", "data1", 9000, 1500, 1500).unwrap_err().to_string();
        assert_eq!(
            error,
            "Configuration error: ntcp.mtu is 9000, but netdev data1 of ntcp.mlx5.device \
             \"0000:3b:00.0\" has MTU 1500, so the port runs at 1500: ntcp's mlx5 driver \
             reads the netdev's MTU and does not set it; set it (ip link set data1 mtu 9000) \
             or set ntcp.mtu to 1500"
        );
        // Larger: the port runs at the configured MTU, but the netdev
        // accepts longer frames than the RX buffers were sized for
        let error = check_mtu("data1", "data1", 1500, 1500, 9000).unwrap_err().to_string();
        assert!(error.contains("ntcp.mtu is 1500, but netdev data1"), "{error}");
        assert!(error.contains("has MTU 9000"), "{error}");
        // Port::mtu disagreeing with both
        assert!(check_mtu("data1", "data1", 9000, 8000, 9000).is_err());
    }

    #[test]
    fn a_netdev_must_be_up() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("class/net/data1");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("operstate"), "up\n").unwrap();
        let state = netdev_state(root.path(), "data1").unwrap();
        check_netdev_up("data1", "data1", &state).unwrap();
        std::fs::write(dir.join("operstate"), "down\n").unwrap();
        let state = netdev_state(root.path(), "data1").unwrap();
        let error = check_netdev_up("mlx5_0", "data1", &state).unwrap_err().to_string();
        assert!(error.contains("netdev data1 of ntcp.mlx5.device \"mlx5_0\" is down"), "{error}");
        let error = netdev_state(root.path(), "data2").unwrap_err().to_string();
        assert!(error.contains("class/net/data2/operstate"), "{error}");
    }

    #[test]
    fn members_need_distinct_addresses() {
        let member = |ip: [u8; 4]| NtcpMlx5Member { local_ip: ip.into(), max_connections: 4 };
        check_members(&[member([10, 0, 0, 2]), member([10, 0, 0, 3])]).unwrap();
        let error = check_members(&[]).unwrap_err().to_string();
        assert!(error.contains("needs 1 to 65535 members, got 0"), "{error}");
        let error = check_members(&[member([10, 0, 0, 2]), member([10, 0, 0, 2])])
            .unwrap_err()
            .to_string();
        assert!(error.contains("ntcp.mlx5.local_ips[1] 10.0.0.2"), "{error}");
    }

    #[test]
    fn unsupported_device_counters_are_unread_receive_drops_not_zeros() {
        let scope = || "mlx5 port 02:00:00:00:00:01 queue 3".to_string();
        // ntcp-io-mlx5 at this revision (lib.rs, unsupported_device_counters)
        let unsupported = || {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "mlx5 DevX RQ hardware drop counters (q_counter) are not wired yet",
            ))
        };
        assert!(rx_drops_sample(|| panic!("scope of an unread count"), unsupported).is_none());
        // Counts, once ntcp has them, including real zeros
        for missed in [0, 1 << 40] {
            let (name, drops) = rx_drops_sample(scope, || {
                Ok(DeviceCounters {
                    rx_nombuf: 2,
                    rx_missed: ntcp_io::Measurement::Measured(missed),
                    tx_nombuf: 9,
                })
            })
            .unwrap();
            assert_eq!(name, scope());
            assert_eq!(
                drops.unwrap(),
                NicRxDrops {
                    rx_missed: crate::NicCount::Measured(missed),
                    rx_missed_source: None,
                    rx_nombuf: 2
                }
            );
        }
        // Another failure stays an error, which fails the window's check
        let (_, drops) =
            rx_drops_sample(scope, || Err(io::Error::from_raw_os_error(libc::EIO))).unwrap();
        assert_eq!(drops.unwrap_err().raw_os_error(), Some(libc::EIO));
    }

    #[test]
    fn only_queue_zero_reads_the_vport_and_keeps_errors_and_real_zeros() {
        assert!(vport_tx_reader(1, || panic!("queue 1 read the vport")).is_none());
        assert!(vport_tx_reader(15, || panic!("queue 15 read the vport")).is_none());
        for value in [0, 1 << 48] {
            let read = vport_tx_reader(0, move || Ok(value)).unwrap();
            let (port, packets) = read();
            assert_eq!(port, PORT_KEY);
            assert_eq!(packets.unwrap(), value);
        }
        let read = vport_tx_reader(0, || Err(io::Error::from_raw_os_error(libc::ENODEV))).unwrap();
        let (port, packets) = read();
        assert_eq!(port, PORT_KEY);
        assert_eq!(packets.unwrap_err().raw_os_error(), Some(libc::ENODEV));
    }

    #[test]
    fn a_netdev_that_does_not_exist_has_no_vport() {
        let error = Vport::new("xylem-no-such0", "0000:00:00.0").unwrap_err().to_string();
        // if_nametoindex's ENODEV
        assert!(error.starts_with("netdev xylem-no-such0: "), "{error}");
        assert!(error.contains("(os error 19)"), "{error}");
    }

    #[test]
    fn the_vport_of_a_netdev_that_is_not_mlx5_cannot_be_read() {
        // Loopback is no mlx5_core netdev: the C helper refuses it
        let vport = Vport::new("lo", "0000:00:00.0").unwrap();
        let error = vport.tx_packets().unwrap_err();
        assert_eq!(error.raw_os_error(), None, "context is kept: {error}");
        assert!(error.to_string().starts_with("netdev lo (0000:00:00.0) tx_vport_* counters"));
    }

    /// Bring-up on a live ConnectX port. It takes the netdev's ARP from the
    /// kernel while it runs: run it only on a port you may take, as root
    /// (or with CAP_NET_RAW), with XYLEM_MLX5_DEVICE (netdev, PCI address or
    /// RDMA device), XYLEM_MLX5_LOCAL_IPS (comma-separated, one per queue),
    /// XYLEM_MLX5_PREFIX_LEN and XYLEM_MLX5_MTU (the netdev's MTU)
    #[test]
    #[ignore = "needs a live ConnectX port and CAP_NET_RAW"]
    fn hardware_port_starts_and_every_queue_attaches() {
        let env = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("set {name}"));
        let members = env("XYLEM_MLX5_LOCAL_IPS")
            .split(',')
            .map(|ip| NtcpMlx5Member {
                local_ip: ip.parse().unwrap(),
                max_connections: 4,
            })
            .collect::<Vec<_>>();
        let port = NtcpMlx5Port::start(NtcpMlx5Config {
            device: env("XYLEM_MLX5_DEVICE"),
            mtu: env("XYLEM_MLX5_MTU").parse().unwrap(),
            prefix_len: env("XYLEM_MLX5_PREFIX_LEN").parse().unwrap(),
            gateway: None,
            rx_buffers_per_queue: Some(4096),
            rx_desc: None,
            rx_buf_size: None,
            tcp_segmentation: false,
            rto_min: None,
            retained_receive_packets: None,
            members: members.clone(),
        })
        .unwrap();
        let handles = (0..members.len())
            .map(|member| {
                let factory = port.factory(member);
                std::thread::spawn(move || {
                    let group = factory.create_group().unwrap();
                    use crate::ConnectionGroup;
                    let tx = group.nic_tx_packets();
                    assert_eq!(tx.is_some(), member == 0);
                    if let Some((port, packets)) = tx {
                        assert_eq!(port, PORT_KEY);
                        packets.expect("queue 0 reads the vport's TX packets");
                    }
                    assert_eq!(group.nic_rx_drops(), None);
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            handle.join().unwrap();
        }
    }
}
