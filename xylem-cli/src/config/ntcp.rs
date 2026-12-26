//! The `[ntcp]` profile section: user-space TCP transport settings
//!
//! The section is part of the profile format whether or not xylem was built
//! with the `ntcp` feature; only running a group with `transport = "ntcp"`
//! needs the feature.

use anyhow::{bail, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;
use xylem_core::traffic_group::{ThreadGroupAssignment, TimestampSourceConfig, TrafficGroupConfig};

/// Name of the transport in `traffic_groups[].transport`
pub const TRANSPORT: &str = "ntcp";

/// Whether this build can run the ntcp transport
pub const SUPPORTED: bool = cfg!(all(target_os = "linux", feature = "ntcp"));

/// Whether this build can run the ntcp transport's DPDK backend
pub const SUPPORTED_DPDK: bool = cfg!(all(target_os = "linux", feature = "ntcp-dpdk"));

/// Whether this build can run the ntcp transport's AF_XDP backend
pub const SUPPORTED_AF_XDP: bool = cfg!(all(target_os = "linux", feature = "ntcp-af-xdp"));

/// Whether this build can run the ntcp transport's mlx5 backend
pub const SUPPORTED_MLX5: bool = cfg!(all(target_os = "linux", feature = "ntcp-mlx5"));

/// ntcp's mbufs in each DPDK queue's pool unless `mbufs_per_queue` is set
pub const DPDK_DEFAULT_MBUFS: u32 = 16383;

/// The TX descriptors of each DPDK queue, which xylem leaves at ntcp's
/// default
pub const DPDK_TX_DESC: u16 = 1024;

/// ntcp's mlx5 RX descriptors of each queue unless `rx_desc` is set
pub const MLX5_DEFAULT_RX_DESC: u16 = 1024;

/// ntcp's mlx5 RX buffers of each queue unless `rx_buffers_per_queue` is set
pub const MLX5_DEFAULT_RX_BUFFERS: u32 = 16384;

/// What an mlx5 RX buffer holds beyond the MTU: the Ethernet header and one
/// VLAN tag
pub const MLX5_FRAME_OVERHEAD: u32 = 18;

/// Longest `ntcp.rto_min_ms`: ntcp's TCP fast path holds a resend timer of
/// at most 65535 x 16 us (1048.56 ms), so with a longer minimum ntcp keeps
/// every connection off it
pub const MAX_RTO_MIN_MS: u64 = 1048;

/// Most `ntcp.retained_receive_packets`: ntcp keeps `u32::MAX` as its mark for
/// no place
pub const MAX_RETAINED_RECEIVE_PACKETS: u32 = u32::MAX - 1;

/// User-space TCP (ntcp) settings, required when a traffic group uses
/// `transport = "ntcp"`
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NtcpConfig {
    /// Packet backend: "tun" (an existing Linux TUN device per thread, in
    /// `endpoints`), "dpdk" (one DPDK port shared by the threads, in
    /// `[ntcp.dpdk]`), "af_xdp" (AF_XDP sockets on one network interface,
    /// in `[ntcp.af_xdp]`) or "mlx5" (one ConnectX port driven by ntcp's own
    /// mlx5 driver, shared by the threads, in `[ntcp.mlx5]`)
    #[serde(default)]
    pub backend: NtcpBackend,
    /// IP MTU of every endpoint's link. ntcp sends and offers TCP segments of
    /// the MTU less 40 bytes (8960 at MTU 9000). With backend "dpdk" an
    /// mbuf holds a whole frame, never with RX scatter: its data room is the
    /// MTU and the port's L2 overhead in whole KiB (9216 bytes at MTU 9000),
    /// and each queue then takes about 163 MB of hugepage memory at 16383
    /// mbufs (45 MB at MTU 1500); xylem refuses to start a port whose memory
    /// the hugepages free on its NUMA node cannot hold. With backend "mlx5"
    /// the netdev must have this MTU, and each RX buffer holds a whole frame
    /// (9024 bytes at MTU 9000)
    #[serde(default = "default_mtu")]
    pub mtu: u32,
    /// Interval in milliseconds for logging cumulative network counters during polling.
    /// Zero disables logging. When omitted, XYLEM_NTCP_COUNTERS=1 selects 1000 ms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub counters_interval_ms: Option<u64>,
    /// Minimum of the resend timer (retransmission timeout) of every ntcp
    /// connection, in milliseconds, 1 to 1048; for diagnosis. When omitted,
    /// ntcp's own minimum of 200 ms, as Linux's. It must be longer than the
    /// peer may hold back an ACK (10 to 200 ms, depending on its stack):
    /// below that, ntcp resends data that was not lost
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 1048))]
    pub rto_min_ms: Option<u64>,
    /// Maximum packets ntcp receives per `Network::drive` call (default 64)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 64))]
    pub receive_burst: Option<usize>,
    /// Places that each thread's stack has for received packets that wait:
    /// those of a connection whose last frame the device refused, or whose
    /// next hop's address isn't known yet. With backends "dpdk" and "mlx5" the
    /// stack also takes at most as many frames from the device at a time as
    /// it has places free, 64 at most. When omitted, ntcp's own number: one
    /// more than the thread's connection slots, below which xylem takes no
    /// value. Each place takes the MTU in ordinary memory
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 2, max = 4294967294u32))]
    pub retained_receive_packets: Option<u32>,
    /// Backend "tun": one endpoint per worker thread that runs ntcp traffic
    /// groups, in ascending thread-id order (ignored by the other backends)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub endpoints: Vec<NtcpEndpoint>,
    /// Backend "dpdk": the port and the threads' addresses (ignored by the
    /// other backends)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dpdk: Option<NtcpDpdk>,
    /// Backend "af_xdp": the interface and the threads' addresses (ignored by
    /// the other backends)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub af_xdp: Option<NtcpAfXdp>,
    /// Backend "mlx5": the port and the threads' addresses (ignored by the
    /// other backends)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mlx5: Option<NtcpMlx5>,
}

/// Packet backend of the ntcp transport
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum NtcpBackend {
    /// An existing Linux TUN device (IFF_TUN | IFF_NO_PI)
    #[default]
    Tun,
    /// A DPDK port (needs a build with the `ntcp-dpdk` feature)
    Dpdk,
    /// AF_XDP sockets on a network interface (needs a build with the
    /// `ntcp-af-xdp` feature)
    #[serde(rename = "af_xdp")]
    AfXdp,
    /// A ConnectX port driven by ntcp's own mlx5 driver, without DPDK
    /// (needs a build with the `ntcp-mlx5` feature)
    Mlx5,
}

/// The device and address one worker thread's ntcp stack uses
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NtcpEndpoint {
    /// Name of the TUN interface (e.g. "ntcp0")
    pub ifname: String,
    /// ntcp's own IP address on that link, not one of the kernel's
    pub local_ip: IpAddr,
}

/// The DPDK port of backend "dpdk"
///
/// Each worker thread that runs ntcp traffic groups gets one queue pair of
/// the port and its own IPv4 address, steered to its queue by a flow rule.
/// The threads share one ARP table. The port is not isolated: it receives
/// all of the device's traffic, so the kernel no longer sees the device's
/// traffic for other addresses while xylem runs (mlx5 VFs: bifurcated).
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NtcpDpdk {
    /// EAL devargs of the port: a PCI address, optionally with PMD arguments
    /// (e.g. "0000:05:00.0,dv_flow_en=1"), or a virtual device
    pub device: String,
    /// More EAL arguments (e.g. ["--in-memory", "--file-prefix=xylem"]);
    /// unless they name lcores, EAL's main lcore is the first CPU xylem may
    /// run on
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub eal_args: Vec<String>,
    /// ntcp's own IPv4 address for each worker thread that runs ntcp traffic
    /// groups, in ascending thread-id order
    pub local_ips: Vec<Ipv4Addr>,
    /// Prefix length of the on-link network of `local_ips`
    pub prefix_len: u8,
    /// Router for destinations outside that network
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway: Option<Ipv4Addr>,
    /// Mbufs in each queue's pool (ntcp's default when unset: 16383), more
    /// than the queue's RX and TX descriptors together. Each pool is
    /// hugepage memory on the device's NUMA socket, allocated whole at
    /// start: 2368 bytes an mbuf at MTU 1500 (9536 at MTU 9000) plus about
    /// 1.2 MB, so 40 MB a queue at 16383 on 2 MiB pages (158 MB at MTU
    /// 9000; 68.3 MB and 202.5 MB with --no-huge)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub mbufs_per_queue: Option<u32>,
    /// RX descriptors asked for each queue (ntcp's default when unset:
    /// 1024): how many frames the NIC can hand over while the thread does
    /// something else. With the queue's 1024 TX descriptors they must stay
    /// below `mbufs_per_queue`. The device may grant another number within
    /// its limits; use a power of two, to which mlx5 rounds up. A larger
    /// ring lowers the number of held frames past which ntcp copies
    /// received frames: 9671 at 1024 and 7367 at 4096 with the default pool
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub rx_desc: Option<u16>,
    /// TCP segmentation offload (TSO): ntcp hands the device TCP segments of
    /// up to 64 KiB, which the device splits into frames of the MTU, so the
    /// frames of one large write leave back to back. Off by default: ntcp
    /// then hands over every frame by itself. xylem refuses to start on a
    /// device that does not offer it
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tcp_segmentation: bool,
}

/// The network interface of backend "af_xdp"
///
/// Each worker thread that runs ntcp traffic groups gets one AF_XDP socket on
/// one queue of the interface and its own IPv4 address. An XDP program hands
/// the threads' addresses (and ARP for them) to their sockets and passes the
/// rest of the traffic to the kernel, which keeps its own address on the
/// interface. The threads share one ARP table.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NtcpAfXdp {
    /// Network interface (e.g. "enp5s0")
    pub ifname: String,
    /// XDP attach mode: "native" (in the driver) or "generic" (any
    /// interface, slower)
    #[serde(default)]
    pub mode: NtcpXdpMode,
    /// ntcp's own IPv4 address for each worker thread that runs ntcp traffic
    /// groups, in ascending thread-id order; not the kernel's addresses
    pub local_ips: Vec<Ipv4Addr>,
    /// Prefix length of the on-link network of `local_ips`
    pub prefix_len: u8,
    /// Router for destinations outside that network
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway: Option<Ipv4Addr>,
}

/// The ConnectX port of backend "mlx5"
///
/// ntcp's own mlx5 driver opens the port through rdma-core (DevX), without
/// DPDK. Each worker thread that runs ntcp traffic groups gets one queue
/// pair of the port and its own IPv4 address, steered to its queue by a
/// flow rule. The threads share one ARP table. The port is isolated: only
/// the threads' IPv4 traffic and all ARP frames reach xylem, and the
/// kernel keeps the rest of the device's traffic (its own addresses keep
/// working, though the kernel sees no ARP while xylem runs). The port reads
/// the netdev's MTU, which must be `ntcp.mtu`, and its link must be up.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NtcpMlx5 {
    /// The port: its netdev name (e.g. "data1"), PCI address (e.g.
    /// "0000:3b:00.0") or RDMA device name (e.g. "mlx5_0")
    pub device: String,
    /// ntcp's own IPv4 address for each worker thread that runs ntcp traffic
    /// groups, in ascending thread-id order; not the kernel's addresses
    pub local_ips: Vec<Ipv4Addr>,
    /// Prefix length of the on-link network of `local_ips`
    pub prefix_len: u8,
    /// Router for destinations outside that network
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway: Option<Ipv4Addr>,
    /// RX buffers of each queue, more than its RX descriptors, `rx_desc`
    /// (ntcp's default when unset: 16384), allocated whole when the queue
    /// attaches: 148 MB a queue at 16384 buffers of 9024 bytes (MTU 9000)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 3))]
    pub rx_buffers_per_queue: Option<u32>,
    /// RX descriptors of each queue, a power of two below
    /// `rx_buffers_per_queue` (ntcp's default when unset: 1024): how many
    /// frames the NIC can hand over while the thread does something else. A
    /// larger ring lowers the number of held frames past which ntcp copies
    /// received frames: 11472 at 1024 and 9168 at 4096 with the default
    /// buffers
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 2))]
    pub rx_desc: Option<u16>,
    /// Bytes of each RX buffer, a multiple of 64 that holds a frame of
    /// `ntcp.mtu` plus 18 bytes (when unset: that frame rounded up to 64
    /// bytes, 9024 at MTU 9000, and 2048 at least). ntcp receives each frame
    /// into one buffer
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 64))]
    pub rx_buf_size: Option<u16>,
    /// TCP segmentation offload (TSO), as for backend "dpdk": off by default,
    /// and xylem refuses to start on a NIC that does not offer it
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tcp_segmentation: bool,
}

/// How the AF_XDP backend attaches its XDP program
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum NtcpXdpMode {
    /// In the driver (XDP_FLAGS_DRV_MODE)
    #[default]
    Native,
    /// In the kernel's generic path, for any interface (XDP_FLAGS_SKB_MODE)
    Generic,
}

fn default_mtu() -> u32 {
    1500
}

impl NtcpConfig {
    /// The endpoint of worker thread `thread_id`, if it runs ntcp groups
    pub fn endpoint_for_thread(
        &self,
        groups: &[TrafficGroupConfig],
        thread_id: usize,
    ) -> Option<&NtcpEndpoint> {
        self.endpoints.get(thread_index(groups, thread_id)?)
    }

    /// The minimum resend timer to give ntcp, if the profile sets one
    #[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
    pub fn rto_min(&self) -> Option<Duration> {
        self.rto_min_ms.map(Duration::from_millis)
    }

    /// Packet limit for each call to `Network::drive` on every backend
    pub fn receive_burst(&self) -> usize {
        self.receive_burst.unwrap_or(64)
    }

    /// The places for received packets that wait to give each stack, if the
    /// profile sets them
    #[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
    pub fn retained_receive_packets(&self) -> Option<usize> {
        self.retained_receive_packets.map(|places| places as usize)
    }
}

/// The `rto_min_ms` that a run's connections had, for its results: none
/// without an ntcp group, since a profile may keep an `[ntcp]` section that
/// it does not use
pub fn applied_rto_min_ms(
    config: Option<&NtcpConfig>,
    groups: &[TrafficGroupConfig],
) -> Option<u64> {
    config?.rto_min_ms.filter(|_| !thread_ids(groups).is_empty())
}

/// Worker threads that run ntcp traffic groups, ascending
pub fn thread_ids(groups: &[TrafficGroupConfig]) -> Vec<usize> {
    let mut ids: Vec<usize> = groups
        .iter()
        .filter(|g| g.transport == TRANSPORT)
        .flat_map(|g| g.threads.iter().copied())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Position of worker thread `thread_id` among the ntcp threads: the index
/// of its endpoint, DPDK address and queue
pub fn thread_index(groups: &[TrafficGroupConfig], thread_id: usize) -> Option<usize> {
    thread_ids(groups).iter().position(|&id| id == thread_id)
}

/// Reject `transport = "ntcp"` when this build cannot run it
pub fn check_supported(group: &TrafficGroupConfig, index: usize) -> Result<()> {
    if group.transport == TRANSPORT && !SUPPORTED {
        bail!(
            "Traffic group {} '{}' uses transport 'ntcp', but xylem was built without ntcp \
             support; rebuild on Linux with `--features ntcp`",
            index,
            group.name
        );
    }
    Ok(())
}

/// Check the `[ntcp]` section against the traffic groups
///
/// Only the selected backend's settings are checked: a profile may keep
/// both backends' settings and switch with `--set ntcp.backend=...`.
pub fn validate(config: Option<&NtcpConfig>, groups: &[TrafficGroupConfig]) -> Result<()> {
    let threads = thread_ids(groups);
    let Some(config) = config else {
        if !threads.is_empty() {
            bail!(
                "Traffic groups use transport 'ntcp' but the profile has no [ntcp] section; \
                 add one with an endpoint for each of the threads {:?}",
                threads
            );
        }
        return Ok(());
    };

    if !(68..=65535).contains(&config.mtu) {
        bail!("ntcp.mtu must be between 68 and 65535, got {}", config.mtu);
    }
    if let Some(ms) = config.rto_min_ms.filter(|ms| !(1..=MAX_RTO_MIN_MS).contains(ms)) {
        bail!(
            "ntcp.rto_min_ms must be between 1 and {MAX_RTO_MIN_MS}, got {ms}; ntcp takes no 0, \
             and a longer minimum would turn its TCP fast path off; leave it out for ntcp's \
             default of 200 ms"
        );
    }
    let burst = config.receive_burst();
    if !(1..=64).contains(&burst) {
        bail!("ntcp.receive_burst must be between 1 and 64, got {burst}");
    }
    if let Some(places) = config
        .retained_receive_packets
        .filter(|places| !(2..=MAX_RETAINED_RECEIVE_PACKETS).contains(places))
    {
        bail!(
            "ntcp.retained_receive_packets must be between 2 and {MAX_RETAINED_RECEIVE_PACKETS}, \
             got {places}; leave it out for ntcp's own number, one more than a thread's \
             connection slots"
        );
    }
    match config.backend {
        NtcpBackend::Tun => validate_tun(config, &threads)?,
        NtcpBackend::Dpdk => validate_dpdk(config, &threads)?,
        NtcpBackend::AfXdp => validate_af_xdp(config, &threads)?,
        NtcpBackend::Mlx5 => validate_mlx5(config, &threads)?,
    }
    for (i, group) in groups.iter().enumerate() {
        if group.transport == TRANSPORT
            && group.timestamps == TimestampSourceConfig::Nic
            && config.backend != NtcpBackend::Dpdk
        {
            bail!(
                "Traffic group {} '{}' sets timestamps = \"nic\", which needs ntcp.backend = \
                 \"dpdk\"",
                i,
                group.name
            );
        }
    }
    Ok(())
}

/// Refuse an `ntcp.retained_receive_packets` below the number ntcp itself
/// takes for the stack of one of the threads
///
/// For a profile that is valid otherwise: how many connections a thread opens
/// depends on its groups' protocols.
pub fn check_retained_receive_packets(profile: &super::ProfileConfig) -> Result<()> {
    let Some(places) = profile.ntcp.as_ref().and_then(NtcpConfig::retained_receive_packets) else {
        return Ok(());
    };
    let assignment = ThreadGroupAssignment::from_configs(&profile.traffic_groups);
    for thread in thread_ids(&profile.traffic_groups) {
        let groups = assignment.get_groups_for_thread(thread).expect("ntcp threads run groups");
        let slots = super::member_max_connections(profile, groups)?;
        let default = slots + 1;
        if places < default {
            bail!(
                "ntcp.retained_receive_packets {places} is below ntcp's own number for thread \
                 {thread}, {default}: one for each of its {slots} connection slots and one more; \
                 set {default} or more, or leave it out for ntcp's own number"
            );
        }
    }
    Ok(())
}

fn validate_tun(config: &NtcpConfig, threads: &[usize]) -> Result<()> {
    let mut ips = HashSet::new();
    let mut ifnames = HashSet::new();
    for (i, endpoint) in config.endpoints.iter().enumerate() {
        if endpoint.ifname.is_empty() {
            bail!("ntcp.endpoints[{}].ifname cannot be empty", i);
        }
        let ip = endpoint.local_ip;
        if ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() {
            bail!("ntcp.endpoints[{}].local_ip must be a unicast address, got {}", i, ip);
        }
        if !ips.insert(ip) {
            bail!("ntcp.endpoints[{}].local_ip {} is used by another endpoint", i, ip);
        }
        if !ifnames.insert(endpoint.ifname.as_str()) {
            bail!(
                "ntcp.endpoints[{}].ifname '{}' is used by another endpoint; \
                 each thread needs its own TUN device",
                i,
                endpoint.ifname
            );
        }
    }
    if !threads.is_empty() && config.endpoints.len() != threads.len() {
        bail!(
            "ntcp.endpoints has {} entries but {} threads run ntcp traffic groups {:?}; \
             give one endpoint per thread, in ascending thread order",
            config.endpoints.len(),
            threads.len(),
            threads
        );
    }
    Ok(())
}

/// Whether `ip` and `other` share the first `prefix_len` bits
fn same_network(ip: Ipv4Addr, other: Ipv4Addr, prefix_len: u8) -> bool {
    let mask = u32::MAX.checked_shl(32 - u32::from(prefix_len)).unwrap_or(0);
    u32::from(ip) & mask == u32::from(other) & mask
}

fn unicast(ip: Ipv4Addr) -> bool {
    !(ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() || ip.is_broadcast())
}

fn validate_dpdk(config: &NtcpConfig, threads: &[usize]) -> Result<()> {
    let Some(dpdk) = &config.dpdk else {
        bail!(
            "ntcp.backend = \"dpdk\" needs an [ntcp.dpdk] section with the port's device, \
             local_ips and prefix_len"
        );
    };
    if !threads.is_empty() && !SUPPORTED_DPDK {
        bail!(
            "ntcp.backend = \"dpdk\", but xylem was built without DPDK support; rebuild on \
             Linux with `--features ntcp-dpdk` in the nix dev shell"
        );
    }
    if dpdk.device.trim().is_empty() {
        bail!("ntcp.dpdk.device cannot be empty");
    }
    if config.mtu > u32::from(u16::MAX) {
        bail!("ntcp.mtu must fit 16 bits for the DPDK backend, got {}", config.mtu);
    }
    if dpdk.mbufs_per_queue == Some(0) {
        bail!(
            "ntcp.dpdk.mbufs_per_queue must be more than the queue's RX and TX descriptors, \
             got 0; leave it out for ntcp's default"
        );
    }
    if let Some(rx_desc) = dpdk.rx_desc {
        if rx_desc == 0 {
            bail!("ntcp.dpdk.rx_desc must be above 0, got 0; leave it out for ntcp's default");
        }
        // Without it the port alone judges the pool, by the rings its device
        // grants
        let mbufs = dpdk.mbufs_per_queue.unwrap_or(DPDK_DEFAULT_MBUFS);
        if u32::from(rx_desc) + u32::from(DPDK_TX_DESC) >= mbufs {
            bail!(
                "ntcp.dpdk.rx_desc {rx_desc} and the queue's {DPDK_TX_DESC} TX descriptors must \
                 together stay below its {mbufs} mbufs (ntcp.dpdk.mbufs_per_queue, \
                 {DPDK_DEFAULT_MBUFS} when left out)"
            );
        }
    }
    validate_addresses("dpdk", &dpdk.local_ips, dpdk.prefix_len, dpdk.gateway, threads)
}

fn validate_af_xdp(config: &NtcpConfig, threads: &[usize]) -> Result<()> {
    let Some(af_xdp) = &config.af_xdp else {
        bail!(
            "ntcp.backend = \"af_xdp\" needs an [ntcp.af_xdp] section with the interface's \
             ifname, local_ips and prefix_len"
        );
    };
    if !threads.is_empty() && !SUPPORTED_AF_XDP {
        bail!(
            "ntcp.backend = \"af_xdp\", but xylem was built without AF_XDP support; rebuild \
             on Linux with `--features ntcp-af-xdp` in the nix dev shell"
        );
    }
    let ifname = &af_xdp.ifname;
    if ifname.is_empty() || ifname.len() > 15 || ifname.contains(['/', '\0']) {
        bail!("ntcp.af_xdp.ifname {:?} is not a network interface name", ifname);
    }
    validate_addresses("af_xdp", &af_xdp.local_ips, af_xdp.prefix_len, af_xdp.gateway, threads)
}

fn validate_mlx5(config: &NtcpConfig, threads: &[usize]) -> Result<()> {
    let Some(mlx5) = &config.mlx5 else {
        bail!(
            "ntcp.backend = \"mlx5\" needs an [ntcp.mlx5] section with the port's device, \
             local_ips and prefix_len"
        );
    };
    if !threads.is_empty() && !SUPPORTED_MLX5 {
        bail!(
            "ntcp.backend = \"mlx5\", but xylem was built without ntcp's mlx5 driver; rebuild \
             on Linux with `--features ntcp-mlx5` in the nix dev shell"
        );
    }
    let device = &mlx5.device;
    if device.trim().is_empty() || device.contains('\0') {
        bail!("ntcp.mlx5.device {:?} names no netdev, PCI address or RDMA device", device);
    }
    let frame = config.mtu + MLX5_FRAME_OVERHEAD;
    let longest = u32::from(u16::MAX) / 64 * 64;
    if frame > longest {
        bail!(
            "ntcp.mtu {} makes {frame}-byte frames, longer than the longest RX buffer of ntcp's \
             mlx5 driver ({longest} bytes), which receives each frame into one buffer; lower \
             ntcp.mtu",
            config.mtu
        );
    }
    let rx_desc = mlx5.rx_desc.unwrap_or(MLX5_DEFAULT_RX_DESC);
    if rx_desc < 2 || !rx_desc.is_power_of_two() {
        bail!(
            "ntcp.mlx5.rx_desc must be a power of two, 2 or more, got {rx_desc}; leave it out \
             for ntcp's default ({MLX5_DEFAULT_RX_DESC})"
        );
    }
    let buffers = mlx5.rx_buffers_per_queue.unwrap_or(MLX5_DEFAULT_RX_BUFFERS);
    if buffers <= u32::from(rx_desc) {
        bail!(
            "ntcp.mlx5.rx_buffers_per_queue must be more than the queue's {rx_desc} RX \
             descriptors, got {buffers}; when left out, ntcp.mlx5.rx_buffers_per_queue is \
             {MLX5_DEFAULT_RX_BUFFERS} and ntcp.mlx5.rx_desc {MLX5_DEFAULT_RX_DESC}"
        );
    }
    if let Some(size) = mlx5.rx_buf_size {
        if u32::from(size) < frame || size % 64 != 0 {
            bail!(
                "ntcp.mlx5.rx_buf_size {size} must be a multiple of 64 and hold a {frame}-byte \
                 frame of ntcp.mtu {}: ntcp's mlx5 driver receives each frame into one buffer; \
                 leave it out to size it for the MTU",
                config.mtu
            );
        }
    }
    validate_addresses("mlx5", &mlx5.local_ips, mlx5.prefix_len, mlx5.gateway, threads)
}

/// Check the IPv4 addresses of a backend with one address per thread on one
/// network, `[ntcp.<section>]`
fn validate_addresses(
    section: &str,
    local_ips: &[Ipv4Addr],
    prefix_len: u8,
    gateway: Option<Ipv4Addr>,
    threads: &[usize],
) -> Result<()> {
    if !(1..=32).contains(&prefix_len) {
        bail!("ntcp.{section}.prefix_len must be between 1 and 32, got {prefix_len}");
    }
    let mut ips = HashSet::new();
    for (i, &ip) in local_ips.iter().enumerate() {
        if !unicast(ip) {
            bail!("ntcp.{section}.local_ips[{i}] must be a unicast address, got {ip}");
        }
        if !ips.insert(ip) {
            bail!("ntcp.{section}.local_ips[{i}] {ip} is used by another thread");
        }
        if let Some(gateway) = gateway {
            if gateway == ip || !same_network(ip, gateway, prefix_len) {
                bail!(
                    "ntcp.{section}.gateway {gateway} must be another address in the network \
                     {ip}/{prefix_len}"
                );
            }
        }
    }
    if let Some(gateway) = gateway {
        if !unicast(gateway) {
            bail!("ntcp.{section}.gateway must be a unicast address, got {gateway}");
        }
    }
    if !threads.is_empty() && local_ips.len() != threads.len() {
        bail!(
            "ntcp.{section}.local_ips has {} entries but {} threads run ntcp traffic groups \
             {:?}; give one address per thread, in ascending thread order",
            local_ips.len(),
            threads.len(),
            threads
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::config::ProfileConfig;

    /// A profile with one xylem-echo group per `(transport, threads)` and
    /// the given `[ntcp]` section (TOML, may be empty)
    fn profile(groups: &[(&str, &str)], ntcp: &str) -> ProfileConfig {
        let mut toml_str = String::from(
            "[experiment]\nname = \"ntcp-test\"\nduration = \"1s\"\n\n\
             [output]\nformat = \"json\"\nfile = \"/tmp/ntcp-test.json\"\n\n",
        );
        for (i, (transport, threads)) in groups.iter().enumerate() {
            toml_str.push_str(&format!(
                "[[traffic_groups]]\nname = \"g{i}\"\nprotocol = \"xylem-echo\"\n\
                 target = \"10.73.0.1:9999\"\ntransport = \"{transport}\"\nthreads = {threads}\n\
                 connections_per_thread = 1\ntraffic_policy = {{ type = \"closed-loop\" }}\n\n"
            ));
        }
        toml_str.push_str(ntcp);
        toml::from_str(&toml_str).unwrap()
    }

    const TWO_ENDPOINTS: &str = r#"
[ntcp]
backend = "tun"
endpoints = [
    { ifname = "ntcp0", local_ip = "10.73.0.2" },
    { ifname = "ntcp1", local_ip = "10.74.0.2" },
]
"#;

    fn error(groups: &[(&str, &str)], ntcp: &str) -> String {
        format!("{:#}", profile(groups, ntcp).validate().unwrap_err())
    }

    #[test]
    fn section_parses_with_defaults() {
        let config = profile(&[("tcp", "[0]")], TWO_ENDPOINTS);
        let ntcp = config.ntcp.unwrap();
        assert_eq!(ntcp.backend, super::NtcpBackend::Tun);
        assert_eq!(ntcp.mtu, 1500);
        assert_eq!(ntcp.counters_interval_ms, None);
        assert_eq!(ntcp.endpoints[1].ifname, "ntcp1");
        assert_eq!(ntcp.endpoints[1].local_ip.to_string(), "10.74.0.2");
        assert!(profile(&[("tcp", "[0]")], "").ntcp.is_none());
    }

    #[test]
    fn unknown_backend_and_fields_are_rejected() {
        let toml_str = "backend = \"xdp\"\nendpoints = []\n";
        assert!(toml::from_str::<super::NtcpConfig>(toml_str).is_err());
        let toml_str = "backend = \"dpdk\"\n[dpdk]\ndevice = \"x\"\nlocal_ips = []\n\
                        prefix_len = 24\nqueues = 2\n";
        assert!(toml::from_str::<super::NtcpConfig>(toml_str).is_err());
        let toml_str = "endpoints = [{ ifname = \"a\", local_ip = \"10.0.0.2\", mac = \"x\" }]\n";
        assert!(toml::from_str::<super::NtcpConfig>(toml_str).is_err());
        let toml_str = "endpoints = [{ ifname = \"a\", local_ip = \"not-an-ip\" }]\n";
        assert!(toml::from_str::<super::NtcpConfig>(toml_str).is_err());
    }

    #[test]
    fn endpoints_map_to_ntcp_threads_in_ascending_order() {
        // Thread 1 runs kernel TCP; threads 4 and 2 run ntcp
        let config = profile(&[("tcp", "[1]"), ("ntcp", "[4, 2]")], TWO_ENDPOINTS);
        assert_eq!(super::thread_ids(&config.traffic_groups), [2, 4]);
        let ntcp = config.ntcp.as_ref().unwrap();
        let ifname = |thread| {
            ntcp.endpoint_for_thread(&config.traffic_groups, thread)
                .map(|e| e.ifname.as_str())
        };
        assert_eq!(ifname(2), Some("ntcp0"));
        assert_eq!(ifname(4), Some("ntcp1"));
        assert_eq!(ifname(1), None);
    }

    #[test]
    fn unused_section_is_accepted() {
        profile(&[("tcp", "[0]")], TWO_ENDPOINTS).validate().unwrap();
        profile(&[("tcp", "[0]")], DPDK).validate().unwrap();
    }

    const DPDK: &str = r#"
[ntcp]
backend = "dpdk"

[ntcp.dpdk]
device = "0000:05:00.0,dv_flow_en=1"
eal_args = ["--in-memory"]
local_ips = ["10.80.0.12", "10.80.0.13"]
prefix_len = 24
"#;

    #[test]
    fn dpdk_section_parses() {
        let config = profile(&[("tcp", "[0]")], DPDK);
        let ntcp = config.ntcp.unwrap();
        assert_eq!(ntcp.backend, super::NtcpBackend::Dpdk);
        assert!(ntcp.endpoints.is_empty());
        let dpdk = ntcp.dpdk.unwrap();
        assert_eq!(dpdk.device, "0000:05:00.0,dv_flow_en=1");
        assert_eq!(dpdk.eal_args, ["--in-memory"]);
        assert_eq!(dpdk.local_ips[1].to_string(), "10.80.0.13");
        assert_eq!((dpdk.prefix_len, dpdk.gateway), (24, None));
        assert_eq!((dpdk.mbufs_per_queue, dpdk.rx_desc), (None, None));

        for ms in [0, 1000] {
            let section = DPDK.replace("[ntcp]", &format!("[ntcp]\ncounters_interval_ms = {ms}"));
            assert_eq!(
                profile(&[("tcp", "[0]")], &section).ntcp.unwrap().counters_interval_ms,
                Some(ms)
            );
        }

        let sized = DPDK
            .replace("prefix_len = 24", "prefix_len = 24\nmbufs_per_queue = 8191\nrx_desc = 4096");
        let mut config = profile(&[("tcp", "[0]")], &sized);
        config.validate().unwrap();
        let dpdk = config.ntcp.unwrap().dpdk.unwrap();
        assert_eq!((dpdk.mbufs_per_queue, dpdk.rx_desc), (Some(8191), Some(4096)));
    }

    #[test]
    fn rto_min_ms_is_unset_unless_the_section_sets_it_whatever_the_backend() {
        for section in [TWO_ENDPOINTS, DPDK, AF_XDP, MLX5] {
            let with = |line: &str| {
                let section = section.replace("[ntcp]\n", &format!("[ntcp]\n{line}"));
                let mut config = profile(&[("tcp", "[0]")], &section);
                config.validate().unwrap();
                config.ntcp.unwrap()
            };
            assert_eq!(with("").rto_min(), None);
            for ms in [1, 20, 200, super::MAX_RTO_MIN_MS] {
                let ntcp = with(&format!("rto_min_ms = {ms}\n"));
                assert_eq!(ntcp.rto_min(), Some(std::time::Duration::from_millis(ms)));
            }
            // Written back only when set: a profile without it stays the same
            let text = |line: &str| toml::to_string(&with(line)).unwrap();
            assert!(!text("").contains("rto_min_ms"));
            assert_eq!(text("rto_min_ms = 20\n").replace("rto_min_ms = 20\n", ""), text(""));
            // TOML has no null; JSON would show one
            assert!(serde_json::to_value(with("")).unwrap().get("rto_min_ms").is_none());
        }
    }

    #[test]
    fn rto_min_ms_takes_only_what_ntcp_takes_and_keeps_its_fast_path() {
        for ms in [0, super::MAX_RTO_MIN_MS + 1, 60_000, i64::MAX as u64] {
            let section = DPDK.replace("[ntcp]\n", &format!("[ntcp]\nrto_min_ms = {ms}\n"));
            let error = error(&[("tcp", "[0]")], &section);
            let expected = format!("ntcp.rto_min_ms must be between 1 and 1048, got {ms}; ");
            assert!(error.contains(&expected), "{error}");
        }
        for value in ["-1", "20.5", "\"20ms\""] {
            let section = format!("rto_min_ms = {value}\n");
            assert!(toml::from_str::<super::NtcpConfig>(&section).is_err(), "{value}");
        }
    }

    #[test]
    fn receive_burst_defaults_to_64_and_accepts_1_to_64() {
        let groups = &[("tcp", "[0]")];
        let default = profile(groups, TWO_ENDPOINTS).ntcp.unwrap();
        assert_eq!(default.receive_burst(), 64);
        assert!(!toml::to_string(&default).unwrap().contains("receive_burst"));
        let section = |n| TWO_ENDPOINTS.replace("[ntcp]", &format!("[ntcp]\nreceive_burst = {n}"));
        for n in [1, 4, 64] {
            let mut config = profile(groups, &section(n));
            config.validate().unwrap();
            assert_eq!(config.ntcp.unwrap().receive_burst(), n);
        }
        for n in [0, 65] {
            assert!(error(groups, &section(n)).contains("ntcp.receive_burst"));
        }
    }

    #[test]
    fn retained_receive_packets_is_unset_unless_the_section_sets_it_whatever_the_backend() {
        for backend in ["tun", "dpdk", "af_xdp", "mlx5"] {
            let section = |key: &str| format!("backend = \"{backend}\"\n{key}");
            let with = |key: &str| toml::from_str::<super::NtcpConfig>(&section(key)).unwrap();
            assert_eq!(with("").retained_receive_packets(), None);
            let set = with("retained_receive_packets = 256\n");
            assert_eq!(set.retained_receive_packets(), Some(256));
            // Left out, the profile written with the results is as before
            assert!(!toml::to_string(&with("")).unwrap().contains("retained_receive_packets"));
        }
    }

    #[test]
    fn retained_receive_packets_takes_only_what_ntcp_takes() {
        // Checked whatever the groups run on, like the section's other keys
        let error = |places: &str| {
            let key = format!("[ntcp]\nretained_receive_packets = {places}\n");
            error(&[("tcp", "[0]")], &TWO_ENDPOINTS.replace("[ntcp]\n", &key))
        };
        for places in ["0", "1", "4294967295"] {
            let expected = format!(
                "ntcp.retained_receive_packets must be between 2 and 4294967294, got {places}; "
            );
            let error = error(places);
            assert!(error.contains(&expected), "{error}");
        }
        for value in ["-1", "4294967296", "\"256\"", "256.0"] {
            let section = format!("retained_receive_packets = {value}\n");
            let error = toml::from_str::<super::NtcpConfig>(&section).unwrap_err().to_string();
            assert!(error.contains("retained_receive_packets"), "{value}: {error}");
        }
        let largest = "[ntcp]\nretained_receive_packets = 4294967294\n";
        profile(&[("tcp", "[0]")], &TWO_ENDPOINTS.replace("[ntcp]\n", largest))
            .validate()
            .unwrap();
    }

    #[test]
    fn results_name_rto_min_ms_only_if_set_and_a_group_runs_on_ntcp() {
        let set = TWO_ENDPOINTS.replace("[ntcp]\n", "[ntcp]\nrto_min_ms = 20\n");
        for (transport, section, expected) in [
            ("ntcp", set.as_str(), Some(20)),
            ("ntcp", TWO_ENDPOINTS, None),
            ("tcp", set.as_str(), None),
            ("tcp", "", None),
        ] {
            let config = profile(&[(transport, "[0, 1]")], section);
            let applied = super::applied_rto_min_ms(config.ntcp.as_ref(), &config.traffic_groups);
            assert_eq!(applied, expected, "{transport} {section}");
        }
    }

    #[test]
    fn tcp_segmentation_is_off_unless_a_dpdk_or_mlx5_section_sets_it() {
        type Read = fn(super::NtcpConfig) -> bool;
        let backends: [(&str, Read); 2] = [
            (DPDK, |ntcp| ntcp.dpdk.unwrap().tcp_segmentation),
            (MLX5, |ntcp| ntcp.mlx5.unwrap().tcp_segmentation),
        ];
        for (section, read) in backends {
            let with = |line: &str| {
                let section = section.replace("prefix_len = 24", &format!("prefix_len = 24{line}"));
                let mut config = profile(&[("tcp", "[0]")], &section);
                config.validate().unwrap();
                config.ntcp.unwrap()
            };
            assert!(!read(with("")));
            assert!(!read(with("\ntcp_segmentation = false")));
            assert!(read(with("\ntcp_segmentation = true")));
            // Written back only when on: a profile without it stays the same
            let text = |line: &str| toml::to_string(&with(line)).unwrap();
            assert!(!text("").contains("tcp_segmentation"));
            assert!(text("\ntcp_segmentation = true").contains("tcp_segmentation = true"));
        }
        // A boolean, and unknown where ntcp has no TSO
        let dpdk = "backend = \"dpdk\"\n[dpdk]\ndevice = \"d\"\nlocal_ips = []\nprefix_len = 24\n";
        let af_xdp =
            "backend = \"af_xdp\"\n[af_xdp]\nifname = \"e\"\nlocal_ips = []\nprefix_len = 24\n";
        for (section, value, expected) in [
            (dpdk, "1", "expected a boolean"),
            (dpdk, "\"on\"", "expected a boolean"),
            (af_xdp, "true", "unknown field `tcp_segmentation`"),
        ] {
            let section = format!("{section}tcp_segmentation = {value}\n");
            let error = toml::from_str::<super::NtcpConfig>(&section).unwrap_err().to_string();
            assert!(error.contains(expected), "{section}: {error}");
        }
    }

    /// The numbers the check of `ntcp.dpdk.rx_desc` counts on
    #[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
    #[test]
    fn dpdk_defaults_are_ntcp_s() {
        let port = ntcp_io_dpdk::PortConfig::new("net_ring0");
        assert_eq!(port.mbufs_per_queue, super::DPDK_DEFAULT_MBUFS);
        assert_eq!(port.tx_desc, super::DPDK_TX_DESC);
    }

    const AF_XDP: &str = r#"
[ntcp]
backend = "af_xdp"

[ntcp.af_xdp]
ifname = "enp5s0"
local_ips = ["10.80.0.20", "10.80.0.21"]
prefix_len = 24
"#;

    #[test]
    fn af_xdp_section_parses() {
        let config = profile(&[("tcp", "[0]")], AF_XDP);
        let ntcp = config.ntcp.unwrap();
        assert_eq!(ntcp.backend, super::NtcpBackend::AfXdp);
        let af_xdp = ntcp.af_xdp.unwrap();
        assert_eq!(af_xdp.ifname, "enp5s0");
        assert_eq!(af_xdp.mode, super::NtcpXdpMode::Native);
        assert_eq!(af_xdp.local_ips[1].to_string(), "10.80.0.21");
        assert_eq!((af_xdp.prefix_len, af_xdp.gateway), (24, None));
        let generic = AF_XDP.replace("prefix_len = 24", "prefix_len = 24\nmode = \"generic\"");
        let config = profile(&[("tcp", "[0]")], &generic);
        assert_eq!(config.ntcp.unwrap().af_xdp.unwrap().mode, super::NtcpXdpMode::Generic);
        let section = "backend = \"af_xdp\"\n[af_xdp]\nifname = \"e\"\nlocal_ips = []\n\
                       prefix_len = 24\n";
        assert!(toml::from_str::<super::NtcpConfig>(section).is_ok());
        let offload = format!("{section}mode = \"offload\"\n");
        assert!(toml::from_str::<super::NtcpConfig>(&offload).is_err());
    }

    #[test]
    fn af_xdp_backend_checks_its_section() {
        let tcp = [("tcp", "[0]")];
        let message = error(&tcp, "[ntcp]\nbackend = \"af_xdp\"\n");
        assert!(message.contains("needs an [ntcp.af_xdp] section"), "{message}");
        for (from, to, expected) in [
            ("ifname = \"enp5s0\"", "ifname = \"\"", "not a network interface name"),
            ("ifname = \"enp5s0\"", "ifname = \"a/b\"", "not a network interface name"),
            ("prefix_len = 24", "prefix_len = 0", "ntcp.af_xdp.prefix_len"),
            ("\"10.80.0.21\"", "\"10.80.0.20\"", "used by another thread"),
        ] {
            let message = error(&tcp, &AF_XDP.replace(from, to));
            assert!(message.contains(expected), "{to}: {message}");
        }
    }

    #[test]
    fn dpdk_backend_needs_its_section() {
        let message = error(&[("tcp", "[0]")], "[ntcp]\nbackend = \"dpdk\"\n");
        assert!(message.contains("needs an [ntcp.dpdk] section"), "{message}");
    }

    /// Every backend's settings, backend "tun"
    #[cfg(all(target_os = "linux", feature = "ntcp"))]
    fn both_backends() -> String {
        let dpdk = DPDK.split_once("[ntcp.dpdk]").unwrap().1;
        let af_xdp = AF_XDP.split_once("[ntcp.af_xdp]").unwrap().1;
        let mlx5 = MLX5.split_once("[ntcp.mlx5]").unwrap().1;
        format!("{TWO_ENDPOINTS}\n[ntcp.dpdk]{dpdk}\n[ntcp.af_xdp]{af_xdp}\n[ntcp.mlx5]{mlx5}")
    }

    const MLX5: &str = r#"
[ntcp]
backend = "mlx5"
mtu = 9000

[ntcp.mlx5]
device = "data1"
local_ips = ["10.80.0.30", "10.80.0.31"]
prefix_len = 24
"#;

    #[test]
    fn mlx5_section_parses_with_ntcp_s_defaults_unset() {
        let config = profile(&[("tcp", "[0]")], MLX5);
        let ntcp = config.ntcp.unwrap();
        assert_eq!(ntcp.backend, super::NtcpBackend::Mlx5);
        assert_eq!(ntcp.mtu, 9000);
        let mlx5 = ntcp.mlx5.unwrap();
        assert_eq!(mlx5.device, "data1");
        assert_eq!(mlx5.local_ips[1].to_string(), "10.80.0.31");
        assert_eq!((mlx5.prefix_len, mlx5.gateway), (24, None));
        assert_eq!((mlx5.rx_buffers_per_queue, mlx5.rx_buf_size), (None, None));
        assert_eq!(mlx5.rx_desc, None);
        profile(&[("tcp", "[0]")], MLX5).validate().unwrap();

        let sized = MLX5.replace(
            "prefix_len = 24",
            "prefix_len = 24\ngateway = \"10.80.0.1\"\nrx_buffers_per_queue = 4096\n\
             rx_buf_size = 9088\nrx_desc = 2048",
        );
        let mut config = profile(&[("tcp", "[0]")], &sized);
        config.validate().unwrap();
        let mlx5 = config.ntcp.unwrap().mlx5.unwrap();
        assert_eq!(mlx5.gateway.unwrap().to_string(), "10.80.0.1");
        assert_eq!((mlx5.rx_buffers_per_queue, mlx5.rx_buf_size), (Some(4096), Some(9088)));
        assert_eq!(mlx5.rx_desc, Some(2048));
        // A PCI address or an RDMA device name select the port too
        for device in ["0000:3b:00.0", "mlx5_0"] {
            let section = MLX5.replace("\"data1\"", &format!("\"{device}\""));
            profile(&[("tcp", "[0]")], &section).validate().unwrap();
        }
    }

    #[test]
    fn mlx5_section_takes_no_unknown_keys_or_out_of_range_values() {
        let section =
            "backend = \"mlx5\"\n[mlx5]\ndevice = \"d\"\nlocal_ips = []\nprefix_len = 24\n";
        assert!(toml::from_str::<super::NtcpConfig>(section).is_ok());
        // Isolation, the TX ring and the TX chunks are the backend's, not the
        // profile's
        for extra in
            ["isolate = false", "tx_desc = 1024", "tx_chunks_per_queue = 256", "queues = 2"]
        {
            let error =
                toml::from_str::<super::NtcpConfig>(&format!("{section}{extra}\n")).unwrap_err();
            assert!(error.to_string().contains("unknown field"), "{extra}: {error}");
        }
        for (key, value) in [
            ("rx_buf_size", "65536"),
            ("rx_desc", "65536"),
            ("rx_desc", "-1"),
            ("rx_buffers_per_queue", "-1"),
            ("rx_buffers_per_queue", "\"4096\""),
        ] {
            let error = toml::from_str::<super::NtcpConfig>(&format!("{section}{key} = {value}\n"))
                .unwrap_err()
                .to_string();
            assert!(error.contains(key), "{key} = {value}: {error}");
        }
        for missing in ["device = \"d\"\n", "local_ips = []\n", "prefix_len = 24\n"] {
            let error = toml::from_str::<super::NtcpConfig>(&section.replace(missing, ""))
                .unwrap_err()
                .to_string();
            let key = missing.split(' ').next().unwrap();
            assert!(error.contains(&format!("missing field `{key}`")), "{error}");
        }
    }

    #[test]
    fn mlx5_backend_needs_its_section() {
        let message = error(&[("tcp", "[0]")], "[ntcp]\nbackend = \"mlx5\"\n");
        assert!(message.contains("needs an [ntcp.mlx5] section"), "{message}");
    }

    #[test]
    fn mlx5_values_are_checked_naming_their_keys() {
        let tcp = [("tcp", "[0]")];
        for (from, to, expected) in [
            ("device = \"data1\"", "device = \" \"", "ntcp.mlx5.device \" \" names no netdev"),
            ("prefix_len = 24", "prefix_len = 0", "ntcp.mlx5.prefix_len must be between"),
            ("\"10.80.0.31\"", "\"10.80.0.30\"", "ntcp.mlx5.local_ips[1] 10.80.0.30 is used"),
            (
                "\"10.80.0.31\"",
                "\"255.255.255.255\"",
                "ntcp.mlx5.local_ips[1] must be a unicast",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\ngateway = \"10.81.0.1\"",
                "ntcp.mlx5.gateway 10.81.0.1",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_buffers_per_queue = 1024",
                "ntcp.mlx5.rx_buffers_per_queue must be more than the queue's 1024 RX descriptors, \
                 got 1024",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_buffers_per_queue = 2",
                "more than the queue's 1024 RX descriptors, got 2",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_desc = 0",
                "ntcp.mlx5.rx_desc must be a power of two, 2 or more, got 0",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_desc = 1",
                "ntcp.mlx5.rx_desc must be a power of two, 2 or more, got 1",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_desc = 3000",
                "ntcp.mlx5.rx_desc must be a power of two, 2 or more, got 3000",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_desc = 4096\nrx_buffers_per_queue = 4096",
                "ntcp.mlx5.rx_buffers_per_queue must be more than the queue's 4096 RX descriptors, \
                 got 4096",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_desc = 16384",
                "more than the queue's 16384 RX descriptors, got 16384; when left out, \
                 ntcp.mlx5.rx_buffers_per_queue is 16384 and ntcp.mlx5.rx_desc 1024",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_buf_size = 9018",
                "ntcp.mlx5.rx_buf_size 9018 must be a multiple of 64 and hold a 9018-byte frame",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_buf_size = 8960",
                "ntcp.mlx5.rx_buf_size 8960 must be",
            ),
            ("mtu = 9000", "mtu = 65455", "ntcp.mtu 65455 makes 65473-byte frames"),
        ] {
            let message = error(&tcp, &MLX5.replace(from, to));
            assert!(message.contains(expected), "{to}: {message}");
        }
        for ok in [
            "prefix_len = 24\nrx_buffers_per_queue = 1025",
            "prefix_len = 24\nrx_buf_size = 9024",
            "prefix_len = 24\nrx_buffers_per_queue = 65536",
            "prefix_len = 24\nrx_desc = 8192",
            "prefix_len = 24\nrx_desc = 2\nrx_buffers_per_queue = 3",
            "prefix_len = 24\nrx_desc = 32768\nrx_buffers_per_queue = 32769",
        ] {
            profile(&tcp, &MLX5.replace("prefix_len = 24", ok)).validate().unwrap();
        }
        // The longest frame an RX buffer holds, 65472 bytes
        profile(&tcp, &MLX5.replace("mtu = 9000", "mtu = 65454")).validate().unwrap();
        // The buffer follows the MTU
        let message = error(
            &tcp,
            &MLX5
                .replace("mtu = 9000", "mtu = 1500")
                .replace("prefix_len = 24", "prefix_len = 24\nrx_buf_size = 1472"),
        );
        assert!(message.contains("hold a 1518-byte frame of ntcp.mtu 1500"), "{message}");
        profile(
            &tcp,
            &MLX5
                .replace("mtu = 9000", "mtu = 1500")
                .replace("prefix_len = 24", "prefix_len = 24\nrx_buf_size = 1536"),
        )
        .validate()
        .unwrap();
    }

    #[test]
    fn dpdk_values_are_checked() {
        let tcp = [("tcp", "[0]")];
        for (from, to, expected) in [
            (
                "device = \"0000:05:00.0,dv_flow_en=1\"",
                "device = \" \"",
                "device cannot be empty",
            ),
            ("prefix_len = 24", "prefix_len = 0", "prefix_len must be between"),
            ("prefix_len = 24", "prefix_len = 33", "prefix_len must be between"),
            ("\"10.80.0.13\"", "\"10.80.0.12\"", "used by another thread"),
            ("\"10.80.0.13\"", "\"224.0.0.1\"", "unicast"),
            (
                "prefix_len = 24",
                "prefix_len = 24\ngateway = \"10.81.0.1\"",
                "gateway 10.81.0.1",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\ngateway = \"10.80.0.12\"",
                "gateway 10.80.0.12",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nmbufs_per_queue = 0",
                "ntcp.dpdk.mbufs_per_queue must be more than",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_desc = 0",
                "ntcp.dpdk.rx_desc must be above 0, got 0",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_desc = 15359",
                "ntcp.dpdk.rx_desc 15359 and the queue's 1024 TX descriptors must together stay \
                 below its 16383 mbufs (ntcp.dpdk.mbufs_per_queue, 16383 when left out)",
            ),
            (
                "prefix_len = 24",
                "prefix_len = 24\nrx_desc = 4096\nmbufs_per_queue = 5120",
                "ntcp.dpdk.rx_desc 4096 and the queue's 1024 TX descriptors must together stay \
                 below its 5120 mbufs",
            ),
        ] {
            let message = error(&tcp, &DPDK.replace(from, to));
            assert!(message.contains(expected), "{to}: {message}");
        }
        for ok in [
            "prefix_len = 24\nrx_desc = 1",
            "prefix_len = 24\nrx_desc = 15358",
            "prefix_len = 24\nrx_desc = 4096\nmbufs_per_queue = 5121",
            // Without rx_desc the port judges the pool, as before
            "prefix_len = 24\nmbufs_per_queue = 1500",
        ] {
            profile(&tcp, &DPDK.replace("prefix_len = 24", ok)).validate().unwrap();
        }
        for value in ["65536", "-1"] {
            let section = format!(
                "backend = \"dpdk\"\n[dpdk]\ndevice = \"d\"\nlocal_ips = []\nprefix_len = 24\n\
                 rx_desc = {value}\n"
            );
            let error = toml::from_str::<super::NtcpConfig>(&section).unwrap_err().to_string();
            assert!(error.contains("rx_desc"), "{value}: {error}");
        }
        let gateway = DPDK.replace("prefix_len = 24", "prefix_len = 24\ngateway = \"10.80.0.1\"");
        profile(&tcp, &gateway).validate().unwrap();
    }

    #[cfg(all(target_os = "linux", feature = "ntcp"))]
    mod supported {
        use super::*;

        #[test]
        fn the_other_backends_settings_are_ignored() {
            profile(&[("ntcp", "[0, 1]")], &both_backends()).validate().unwrap();
        }

        #[test]
        fn valid_ntcp_profile_passes() {
            profile(&[("ntcp", "[0, 1]")], TWO_ENDPOINTS).validate().unwrap();
            // Two groups sharing a thread share its endpoint
            profile(&[("ntcp", "[0]"), ("ntcp", "[0, 1]")], TWO_ENDPOINTS)
                .validate()
                .unwrap();
        }

        #[test]
        fn connections_may_be_limited_to_a_number_of_requests() {
            let mut config = profile(&[("ntcp", "[0, 1]")], TWO_ENDPOINTS);
            config.traffic_groups[0].max_requests_per_connection = Some(1);
            config.validate().unwrap();
        }

        /// Two groups on thread 0 with 4 connections each, one on thread 1
        fn with_places(places: u32, reconnect: bool) -> anyhow::Result<()> {
            let key = format!("[ntcp]\nretained_receive_packets = {places}\n");
            let section = TWO_ENDPOINTS.replace("[ntcp]\n", &key);
            let mut config = profile(&[("ntcp", "[0, 1]"), ("ntcp", "[0]")], &section);
            for group in &mut config.traffic_groups {
                group.connections_per_thread = 4;
            }
            if reconnect {
                config.traffic_groups[1].max_requests_per_connection = Some(1);
            }
            config.validate()
        }

        #[test]
        fn fewer_places_than_ntcp_s_own_are_rejected() {
            with_places(9, false).unwrap();
            // Enough for thread 1 alone
            for places in [5, 8] {
                let message = format!("{:#}", with_places(places, false).unwrap_err());
                assert_eq!(
                    message,
                    format!(
                        "ntcp.retained_receive_packets {places} is below ntcp's own number for \
                         thread 0, 9: one for each of its 8 connection slots and one more; set 9 \
                         or more, or leave it out for ntcp's own number"
                    )
                );
            }
            // Connections that reconnect take a second slot each, and 256 more
            with_places(8 + 4 + 256 + 1, true).unwrap();
            let message = format!("{:#}", with_places(8 + 4 + 256, true).unwrap_err());
            assert!(message.contains("thread 0, 269: "), "{message}");
        }

        #[test]
        fn missing_section_is_rejected() {
            let message = error(&[("ntcp", "[0]")], "");
            assert!(message.contains("no [ntcp] section"), "{message}");
        }

        #[test]
        fn endpoint_count_must_match_threads() {
            let message = error(&[("ntcp", "[0]")], TWO_ENDPOINTS);
            assert!(message.contains("2 entries but 1 threads"), "{message}");
            let message = error(&[("ntcp", "[0, 1, 2]")], TWO_ENDPOINTS);
            assert!(message.contains("2 entries but 3 threads"), "{message}");
        }

        #[test]
        fn endpoint_ips_and_devices_must_be_unique() {
            let duplicate_ip = r#"
[ntcp]
endpoints = [
    { ifname = "ntcp0", local_ip = "10.73.0.2" },
    { ifname = "ntcp1", local_ip = "10.73.0.2" },
]
"#;
            let message = error(&[("ntcp", "[0, 1]")], duplicate_ip);
            assert!(message.contains("used by another endpoint"), "{message}");

            let duplicate_device = r#"
[ntcp]
endpoints = [
    { ifname = "ntcp0", local_ip = "10.73.0.2" },
    { ifname = "ntcp0", local_ip = "10.74.0.2" },
]
"#;
            let message = error(&[("ntcp", "[0, 1]")], duplicate_device);
            assert!(message.contains("its own TUN device"), "{message}");
        }

        #[test]
        fn bad_endpoint_values_are_rejected() {
            let message = error(
                &[("ntcp", "[0]")],
                "[ntcp]\nendpoints = [{ ifname = \"\", local_ip = \"10.73.0.2\" }]\n",
            );
            assert!(message.contains("ifname cannot be empty"), "{message}");
            let message = error(
                &[("ntcp", "[0]")],
                "[ntcp]\nendpoints = [{ ifname = \"t\", local_ip = \"127.0.0.1\" }]\n",
            );
            assert!(message.contains("unicast"), "{message}");
            let message = error(
                &[("ntcp", "[0]")],
                "[ntcp]\nmtu = 40\nendpoints = [{ ifname = \"t\", local_ip = \"10.73.0.2\" }]\n",
            );
            assert!(message.contains("ntcp.mtu"), "{message}");
        }
    }

    /// One xylem-echo group over ntcp on `threads` with `timestamps`
    #[cfg(all(target_os = "linux", feature = "ntcp"))]
    fn timestamped(threads: &str, timestamps: &str, ntcp: &str) -> ProfileConfig {
        let mut config = profile(&[("ntcp", threads)], ntcp);
        config.traffic_groups[0].timestamps =
            toml::from_str::<Timestamps>(&format!("timestamps = {timestamps}"))
                .unwrap()
                .timestamps;
        config
    }

    #[cfg(all(target_os = "linux", feature = "ntcp"))]
    #[derive(serde::Deserialize)]
    struct Timestamps {
        timestamps: xylem_core::traffic_group::TimestampSourceConfig,
    }

    #[cfg(all(target_os = "linux", feature = "ntcp-dpdk"))]
    mod dpdk_supported {
        use super::*;

        #[test]
        fn valid_dpdk_profile_passes() {
            profile(&[("ntcp", "[2, 3]")], DPDK).validate().unwrap();
            timestamped("[2, 3]", "\"nic\"", DPDK).validate().unwrap();
            let both = both_backends().replace("backend = \"tun\"", "backend = \"dpdk\"");
            profile(&[("ntcp", "[2, 3]")], &both).validate().unwrap();
        }

        #[test]
        fn one_address_per_thread() {
            let message = error(&[("ntcp", "[2]")], DPDK);
            assert!(message.contains("local_ips has 2 entries but 1 threads"), "{message}");
        }
    }

    #[cfg(all(target_os = "linux", feature = "ntcp"))]
    #[test]
    fn nic_timestamps_need_the_dpdk_backend() {
        let message = format!(
            "{:#}",
            timestamped("[0, 1]", "\"nic\"", TWO_ENDPOINTS).validate().unwrap_err()
        );
        assert!(message.contains("needs ntcp.backend = \"dpdk\""), "{message}");
    }

    #[cfg(all(target_os = "linux", feature = "ntcp-af-xdp"))]
    #[test]
    fn valid_af_xdp_profile_passes() {
        profile(&[("ntcp", "[2, 3]")], AF_XDP).validate().unwrap();
        let both = both_backends().replace("backend = \"tun\"", "backend = \"af_xdp\"");
        profile(&[("ntcp", "[2, 3]")], &both).validate().unwrap();
        let message = error(&[("ntcp", "[2]")], AF_XDP);
        assert!(message.contains("local_ips has 2 entries but 1 threads"), "{message}");
        let message =
            format!("{:#}", timestamped("[2, 3]", "\"nic\"", AF_XDP).validate().unwrap_err());
        assert!(message.contains("needs ntcp.backend = \"dpdk\""), "{message}");
    }

    #[cfg(all(target_os = "linux", feature = "ntcp-mlx5"))]
    #[test]
    fn valid_mlx5_profile_passes_and_takes_no_nic_timestamps() {
        profile(&[("ntcp", "[2, 3]")], MLX5).validate().unwrap();
        let both = both_backends().replace("backend = \"tun\"", "backend = \"mlx5\"");
        profile(&[("ntcp", "[2, 3]")], &both).validate().unwrap();
        let message = error(&[("ntcp", "[2]")], MLX5);
        assert!(message.contains("ntcp.mlx5.local_ips has 2 entries but 1 threads"), "{message}");
        // The DPDK backend's alone
        let message =
            format!("{:#}", timestamped("[2, 3]", "\"nic\"", MLX5).validate().unwrap_err());
        assert!(message.contains("sets timestamps = \"nic\""), "{message}");
        assert!(message.contains("needs ntcp.backend = \"dpdk\""), "{message}");
        timestamped("[2, 3]", "\"user\"", MLX5).validate().unwrap();
    }

    #[cfg(all(target_os = "linux", feature = "ntcp", not(feature = "ntcp-mlx5")))]
    #[test]
    fn mlx5_backend_needs_the_feature() {
        let message = error(&[("ntcp", "[2, 3]")], MLX5);
        assert!(message.contains("built without ntcp's mlx5 driver"), "{message}");
        assert!(message.contains("--features ntcp-mlx5"), "{message}");
    }

    #[cfg(all(target_os = "linux", feature = "ntcp", not(feature = "ntcp-af-xdp")))]
    #[test]
    fn af_xdp_backend_needs_the_feature() {
        let message = error(&[("ntcp", "[2, 3]")], AF_XDP);
        assert!(message.contains("built without AF_XDP support"), "{message}");
    }

    #[cfg(all(target_os = "linux", feature = "ntcp", not(feature = "ntcp-dpdk")))]
    #[test]
    fn dpdk_backend_needs_the_feature() {
        let message = error(&[("ntcp", "[2, 3]")], DPDK);
        assert!(message.contains("built without DPDK support"), "{message}");
    }

    #[cfg(not(all(target_os = "linux", feature = "ntcp")))]
    #[test]
    fn ntcp_transport_needs_the_feature() {
        let message = error(&[("ntcp", "[0]")], TWO_ENDPOINTS);
        assert!(message.contains("built without ntcp support"), "{message}");
    }
}
