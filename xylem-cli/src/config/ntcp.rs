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
use xylem_core::traffic_group::{TimestampSourceConfig, TrafficGroupConfig};

/// Name of the transport in `traffic_groups[].transport`
pub const TRANSPORT: &str = "ntcp";

/// Whether this build can run the ntcp transport
pub const SUPPORTED: bool = cfg!(all(target_os = "linux", feature = "ntcp"));

/// Whether this build can run the ntcp transport's DPDK backend
pub const SUPPORTED_DPDK: bool = cfg!(all(target_os = "linux", feature = "ntcp-dpdk"));

/// Whether this build can run the ntcp transport's AF_XDP backend
pub const SUPPORTED_AF_XDP: bool = cfg!(all(target_os = "linux", feature = "ntcp-af-xdp"));

/// User-space TCP (ntcp) settings, required when a traffic group uses
/// `transport = "ntcp"`
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NtcpConfig {
    /// Packet backend: "tun" (an existing Linux TUN device per thread, in
    /// `endpoints`), "dpdk" (one DPDK port shared by the threads, in
    /// `[ntcp.dpdk]`) or "af_xdp" (AF_XDP sockets on one network interface,
    /// in `[ntcp.af_xdp]`)
    #[serde(default)]
    pub backend: NtcpBackend,
    /// IP MTU of every endpoint's link. ntcp sends and offers TCP segments of
    /// the MTU less 40 bytes (8960 at MTU 9000). With backend "dpdk" an
    /// mbuf holds a whole frame, never with RX scatter: its data room is the
    /// MTU and the port's L2 overhead in whole KiB (9216 bytes at MTU 9000),
    /// and each queue then takes about 163 MB of hugepage memory at 16383
    /// mbufs (45 MB at MTU 1500); xylem refuses to start a port whose memory
    /// the hugepages free on its NUMA node cannot hold
    #[serde(default = "default_mtu")]
    pub mtu: u32,
    /// Interval in milliseconds for logging cumulative network counters during polling.
    /// Zero disables logging. When omitted, XYLEM_NTCP_COUNTERS=1 selects 1000 ms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub counters_interval_ms: Option<u64>,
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
    /// RX descriptors of each queue (ntcp's default when unset: 1024), to
    /// size the ring the NIC receives into, e.g. small enough to overflow
    /// on purpose. The PMD may round or clamp it: the results report each
    /// queue's configured and effective count
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub rx_desc: Option<u16>,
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
    match config.backend {
        NtcpBackend::Tun => validate_tun(config, &threads)?,
        NtcpBackend::Dpdk => validate_dpdk(config, &threads)?,
        NtcpBackend::AfXdp => validate_af_xdp(config, &threads)?,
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
    if dpdk.rx_desc == Some(0) {
        bail!("ntcp.dpdk.rx_desc must be at least 1, got 0; leave it out for ntcp's default");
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
        assert_eq!(dpdk.mbufs_per_queue, None);

        for ms in [0, 1000] {
            let section = DPDK.replace("[ntcp]", &format!("[ntcp]\ncounters_interval_ms = {ms}"));
            assert_eq!(
                profile(&[("tcp", "[0]")], &section).ntcp.unwrap().counters_interval_ms,
                Some(ms)
            );
        }

        let sized = DPDK.replace("prefix_len = 24", "prefix_len = 24\nmbufs_per_queue = 4095");
        let dpdk = profile(&[("tcp", "[0]")], &sized).ntcp.unwrap().dpdk.unwrap();
        assert_eq!(dpdk.mbufs_per_queue, Some(4095));
    }

    #[test]
    fn dpdk_rx_desc_is_ntcp_s_default_unless_set() {
        let tcp = [("tcp", "[0]")];
        let mut config = profile(&tcp, DPDK);
        config.validate().unwrap();
        assert_eq!(config.ntcp.unwrap().dpdk.unwrap().rx_desc, None);
        for rx_desc in [1, 256, 4096, u16::MAX] {
            let set =
                DPDK.replace("prefix_len = 24", &format!("prefix_len = 24\nrx_desc = {rx_desc}"));
            let mut config = profile(&tcp, &set);
            config.validate().unwrap();
            assert_eq!(config.ntcp.unwrap().dpdk.unwrap().rx_desc, Some(rx_desc));
        }
        // Validation refuses 0 before the port starts; parsing what no
        // descriptor count can be
        let message = error(&tcp, &DPDK.replace("prefix_len = 24", "prefix_len = 24\nrx_desc = 0"));
        assert!(message.contains("ntcp.dpdk.rx_desc must be at least 1, got 0"), "{message}");
        for rx_desc in ["65536", "-1", "\"256\""] {
            let section = "backend = \"dpdk\"\n[dpdk]\ndevice = \"d\"\nlocal_ips = []\n\
                           prefix_len = 24\n";
            let section = format!("{section}rx_desc = {rx_desc}\n");
            let error = toml::from_str::<super::NtcpConfig>(&section).unwrap_err().to_string();
            assert!(error.contains("rx_desc"), "{rx_desc}: {error}");
        }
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
        format!("{TWO_ENDPOINTS}\n[ntcp.dpdk]{dpdk}\n[ntcp.af_xdp]{af_xdp}")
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
        ] {
            let message = error(&tcp, &DPDK.replace(from, to));
            assert!(message.contains(expected), "{to}: {message}");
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
