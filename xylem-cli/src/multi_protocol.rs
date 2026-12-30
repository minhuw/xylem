use crate::config::ProtocolConfig;
use anyhow::{Context, Result};
use xylem_common::{ConnectionRole, ErrorReply, Outbox, Parsed, Request, VerificationReport};
use xylem_core::seed::{measurement_seed, protocol_seed};
use xylem_core::traffic_group::TrafficGroup;
use xylem_protocols::Protocol;

/// Multi-protocol wrapper that can dispatch to any supported protocol
/// This allows different traffic groups to use different protocols
pub enum MultiProtocol {
    Redis(xylem_protocols::redis::RedisProtocol),
    MemcachedBinary(xylem_protocols::memcached::MemcachedBinaryProtocol),
    MemcachedAscii(xylem_protocols::memcached::MemcachedAsciiProtocol),
    Http(xylem_protocols::http::HttpProtocol),
    Http2(xylem_protocols::Http2Protocol),
    Grpc(xylem_protocols::Http2Protocol),
    XylemEcho(xylem_protocols::xylem_echo::XylemEchoProtocol),
    Masstree(xylem_protocols::MasstreeProtocol),
    Dns(xylem_protocols::DnsProtocol),
    NvmeTcp(xylem_protocols::NvmeTcpProtocol),
    ClickHouse(xylem_protocols::ClickHouseProtocol),
    Stream(xylem_protocols::StreamProtocol),
}

/// Position and count of distinct workers in first-appearance order within a group.
fn worker_position(thread: usize, threads: &[usize]) -> Option<(usize, usize)> {
    let mut positions = std::collections::HashMap::new();
    for &cpu in threads {
        let next = positions.len();
        positions.entry(cpu).or_insert(next);
    }
    Some((*positions.get(&thread)?, positions.len()))
}

fn worker_partition_and_seed(
    group: &TrafficGroup,
    thread: usize,
    master_seed: Option<u64>,
) -> Result<(usize, usize, Option<u64>)> {
    let (worker, count) = worker_position(thread, &group.threads)
        .with_context(|| format!("Thread {thread} missing from traffic group {}", group.id))?;
    Ok((worker, count, master_seed.map(|seed| protocol_seed(seed, group.id, worker))))
}

impl MultiProtocol {
    /// Seed and partition a group's protocol using the same worker position.
    pub fn for_worker(
        config: &ProtocolConfig,
        group: &TrafficGroup,
        thread: usize,
        master_seed: Option<u64>,
    ) -> Result<Self> {
        let (worker, count, seed) = worker_partition_and_seed(group, thread, master_seed)?;
        let mut protocol = Self::from_config(
            config,
            &group.target,
            &group.transport,
            group.max_pending_per_connection,
            seed,
        )?;
        protocol.partition_by_worker(worker, count);
        Ok(protocol)
    }

    /// Prepare the next window's draws before warm-up, keeping the live protocol in place.
    pub fn prepare_measurement(
        &mut self,
        config: &ProtocolConfig,
        group: &TrafficGroup,
        thread: usize,
        master_seed: Option<u64>,
        scan_load: Option<usize>,
    ) -> Result<()> {
        use ProtocolConfig as C;
        let (_, _, Some(seed)) = worker_partition_and_seed(group, thread, master_seed)? else {
            return Ok(());
        };
        let seed = measurement_seed(seed, scan_load);
        // Check the live variant separately so new config variants require a decision here.
        macro_rules! protocol {
            ($kind:ident) => {{
                let Self::$kind(p) = self else {
                    anyhow::bail!("Protocol config mismatch for traffic group {}", group.id);
                };
                p
            }};
        }
        match config {
            C::Redis(c) => protocol!(Redis).prepare_measurement(c, seed)?,
            C::MemcachedBinary(c) => protocol!(MemcachedBinary).prepare_measurement(c, seed)?,
            C::MemcachedAscii(c) => protocol!(MemcachedAscii).prepare_measurement(c, seed)?,
            C::Http(c) => protocol!(Http).prepare_measurement(c, seed)?,
            C::Masstree(c) => protocol!(Masstree).prepare_measurement(c, seed)?,
            C::Dns(c) => protocol!(Dns).prepare_measurement(c, seed)?,
            C::NvmeTcp(_) => protocol!(NvmeTcp).prepare_measurement(seed)?,
            C::ClickHouse(c) => protocol!(ClickHouse).prepare_measurement(c, seed)?,
            C::Http2(_) => protocol!(Http2).prepare_measurement(),
            C::Grpc(_) => protocol!(Grpc).prepare_measurement(),
            C::XylemEcho(_) => {
                protocol!(XylemEcho);
            }
            C::Stream(_) => {
                protocol!(Stream);
            }
        }
        Ok(())
    }

    /// Limit inserts to `thread`'s share in first-appearance order, ignoring duplicates.
    ///
    /// # Panics
    /// Panics if `thread` is missing from `threads`.
    pub fn partition_inserts(&mut self, thread: usize, threads: &[usize]) {
        let (worker, count) = worker_position(thread, threads).expect("thread missing from group");
        self.partition_by_worker(worker, count);
    }

    fn partition_by_worker(&mut self, worker: usize, count: usize) {
        use xylem_protocols::workload::InsertPhaseState as Fill;
        match self {
            Self::Redis(p) => Fill::partition(&mut p.insert_phase, worker, count),
            Self::Masstree(p) => Fill::partition(&mut p.insert_phase, worker, count),
            Self::MemcachedAscii(p) => Fill::partition(&mut p.insert_phase, worker, count),
            Self::MemcachedBinary(p) => Fill::partition(&mut p.insert_phase, worker, count),
            Self::NvmeTcp(p) => p.partition_by_worker(worker, count),
            _ => (),
        }
    }

    /// Construct a traffic group's protocol from the protocol_config that
    /// `ProfileConfig::validate` parsed. HTTP sends `target` as the Host header
    /// unless the config sets `host`, and HTTP/2 and gRPC as `:authority`
    /// unless the config sets `authority`, or "localhost" over "unix". Memcached frames its datagrams, and
    /// DNS sends bare messages instead of length-prefixed ones, when the
    /// group's `transport` is "udp". NVMe/TCP sizes its I/O queues to
    /// `max_pending`, the group's `max_pending_per_connection`.
    pub fn from_config(
        config: &ProtocolConfig,
        target: &str,
        transport: &str,
        max_pending: usize,
        seed: Option<u64>,
    ) -> Result<Self> {
        let udp = transport == "udp";
        // A socket path is no authority
        let authority = if transport == "unix" {
            "localhost"
        } else {
            target
        };
        let protocol = match config {
            ProtocolConfig::Redis(redis_config) => {
                Self::Redis(xylem_protocols::RedisProtocol::from_config(redis_config, seed)?)
            }
            ProtocolConfig::MemcachedBinary(mc_config) => {
                let protocol = xylem_protocols::memcached::MemcachedBinaryProtocol::from_config(
                    mc_config, seed,
                )?;
                Self::MemcachedBinary(if udp {
                    protocol.with_udp_framing()
                } else {
                    protocol
                })
            }
            ProtocolConfig::MemcachedAscii(mc_config) => {
                let protocol = xylem_protocols::memcached::MemcachedAsciiProtocol::from_config(
                    mc_config, seed,
                )?;
                Self::MemcachedAscii(if udp {
                    protocol.with_udp_framing()
                } else {
                    protocol
                })
            }
            ProtocolConfig::Http(http_config) => {
                let mut http_config = http_config.clone();
                http_config.host.get_or_insert_with(|| target.to_string());
                Self::Http(xylem_protocols::HttpProtocol::from_config(&http_config, seed)?)
            }
            ProtocolConfig::Http2(http2_config) => {
                Self::Http2(xylem_protocols::Http2Protocol::from_config(http2_config, authority)?)
            }
            ProtocolConfig::Grpc(grpc_config) => Self::Grpc(
                xylem_protocols::Http2Protocol::grpc_from_config(grpc_config, authority)?,
            ),
            ProtocolConfig::Masstree(mt_config) => {
                Self::Masstree(xylem_protocols::MasstreeProtocol::from_config(mt_config, seed)?)
            }
            ProtocolConfig::Dns(dns_config) => {
                let framing = if udp {
                    xylem_protocols::DnsFraming::Datagram
                } else {
                    xylem_protocols::DnsFraming::Stream
                };
                Self::Dns(
                    xylem_protocols::DnsProtocol::from_config(dns_config, seed)?
                        .with_framing(framing),
                )
            }
            ProtocolConfig::NvmeTcp(nvme_config) => Self::NvmeTcp(
                xylem_protocols::NvmeTcpProtocol::from_config(nvme_config, max_pending, seed)?,
            ),
            ProtocolConfig::ClickHouse(ch_config) => {
                Self::ClickHouse(xylem_protocols::ClickHouseProtocol::from_config(ch_config, seed)?)
            }
            ProtocolConfig::Stream(stream_config) => {
                Self::Stream(xylem_protocols::StreamProtocol::from_config(stream_config)?)
            }
            ProtocolConfig::XylemEcho(_echo_config) => create_xylem_echo_protocol(),
        };
        Ok(protocol)
    }
}

impl Protocol for MultiProtocol {
    type RequestId = (usize, u64);

    fn next_request(&mut self, conn_id: usize) -> Request<Self::RequestId> {
        self.next_request_in(conn_id, Vec::new())
    }

    fn next_request_in(&mut self, conn_id: usize, storage: Vec<u8>) -> Request<Self::RequestId> {
        match self {
            MultiProtocol::Redis(p) => p.next_request_in(conn_id, storage),
            MultiProtocol::MemcachedBinary(p) => p.next_request_in(conn_id, storage),
            MultiProtocol::MemcachedAscii(p) => p.next_request_in(conn_id, storage),
            MultiProtocol::Http(p) => p.next_request_in(conn_id, storage),
            MultiProtocol::XylemEcho(p) => p.next_request_in(conn_id, storage),
            MultiProtocol::Masstree(p) => {
                let request = p.next_request_in(conn_id, storage);
                Request::new(
                    request.data,
                    (request.request_id.0, request.request_id.1 as u64),
                    request.metadata,
                )
            }
            MultiProtocol::Dns(p) => {
                let request = p.next_request_in(conn_id, storage);
                let (conn, id) = request.request_id;
                Request::new(request.data, (conn, u64::from(id)), request.metadata)
            }
            MultiProtocol::NvmeTcp(p) => {
                let request = p.next_request_in(conn_id, storage);
                let (conn, tag) = request.request_id;
                Request::new(request.data, (conn, u64::from(tag)), request.metadata)
            }
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => {
                let request = p.next_request_in(conn_id, storage);
                let (conn, stream) = request.request_id;
                Request::new(request.data, (conn, u64::from(stream)), request.metadata)
            }
            MultiProtocol::ClickHouse(p) => p.next_request_in(conn_id, storage),
            MultiProtocol::Stream(p) => p.next_request_in(conn_id, storage),
        }
    }

    fn parse_response<'a>(
        &mut self,
        conn_id: usize,
        data: &'a [u8],
    ) -> Result<Parsed<'a, Self::RequestId>> {
        match self {
            MultiProtocol::Redis(p) => p.parse_response(conn_id, data),
            MultiProtocol::MemcachedBinary(p) => p.parse_response(conn_id, data),
            MultiProtocol::MemcachedAscii(p) => p.parse_response(conn_id, data),
            MultiProtocol::Http(p) => p.parse_response(conn_id, data),
            MultiProtocol::XylemEcho(p) => p.parse_response(conn_id, data),
            MultiProtocol::Masstree(p) => {
                Ok(p.parse_response(conn_id, data)?.map_id(|(conn, seq)| (conn, seq as u64)))
            }
            MultiProtocol::Dns(p) => {
                Ok(p.parse_response(conn_id, data)?.map_id(|(conn, id)| (conn, u64::from(id))))
            }
            MultiProtocol::NvmeTcp(p) => {
                Ok(p.parse_response(conn_id, data)?.map_id(|(conn, tag)| (conn, u64::from(tag))))
            }
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => Ok(p
                .parse_response(conn_id, data)?
                .map_id(|(conn, stream)| (conn, u64::from(stream)))),
            MultiProtocol::ClickHouse(p) => p.parse_response(conn_id, data),
            MultiProtocol::Stream(p) => p.parse_response(conn_id, data),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            MultiProtocol::Redis(p) => p.name(),
            MultiProtocol::MemcachedBinary(p) => p.name(),
            MultiProtocol::MemcachedAscii(p) => p.name(),
            MultiProtocol::Http(p) => p.name(),
            MultiProtocol::XylemEcho(p) => p.name(),
            MultiProtocol::Masstree(p) => p.name(),
            MultiProtocol::Dns(p) => p.name(),
            MultiProtocol::NvmeTcp(p) => p.name(),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.name(),
            MultiProtocol::ClickHouse(p) => p.name(),
            MultiProtocol::Stream(p) => p.name(),
        }
    }

    fn reset(&mut self) {
        match self {
            MultiProtocol::Redis(p) => p.reset(),
            MultiProtocol::MemcachedBinary(p) => p.reset(),
            MultiProtocol::MemcachedAscii(p) => p.reset(),
            MultiProtocol::Http(p) => p.reset(),
            MultiProtocol::XylemEcho(p) => p.reset(),
            MultiProtocol::Masstree(p) => p.reset(),
            MultiProtocol::Dns(p) => p.reset(),
            MultiProtocol::NvmeTcp(p) => p.reset(),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.reset(),
            MultiProtocol::ClickHouse(p) => p.reset(),
            MultiProtocol::Stream(p) => p.reset(),
        }
    }

    fn steady_request_response(&self, conn_id: usize) -> bool {
        matches!(self, Self::Masstree(p) if p.steady_request_response(conn_id))
    }

    fn can_send(&self, conn_id: usize) -> bool {
        match self {
            MultiProtocol::Redis(p) => p.can_send(conn_id),
            MultiProtocol::MemcachedBinary(p) => p.can_send(conn_id),
            MultiProtocol::MemcachedAscii(p) => p.can_send(conn_id),
            MultiProtocol::Http(p) => p.can_send(conn_id),
            MultiProtocol::XylemEcho(p) => p.can_send(conn_id),
            MultiProtocol::Masstree(p) => p.can_send(conn_id),
            MultiProtocol::Dns(p) => p.can_send(conn_id),
            MultiProtocol::NvmeTcp(p) => p.can_send(conn_id),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.can_send(conn_id),
            MultiProtocol::ClickHouse(p) => p.can_send(conn_id),
            MultiProtocol::Stream(p) => p.can_send(conn_id),
        }
    }

    fn setup_pending(&self, conn_id: usize) -> bool {
        match self {
            MultiProtocol::Redis(p) => p.setup_pending(conn_id),
            MultiProtocol::MemcachedBinary(p) => p.setup_pending(conn_id),
            MultiProtocol::MemcachedAscii(p) => p.setup_pending(conn_id),
            MultiProtocol::Http(p) => p.setup_pending(conn_id),
            MultiProtocol::XylemEcho(p) => p.setup_pending(conn_id),
            MultiProtocol::Masstree(p) => p.setup_pending(conn_id),
            MultiProtocol::Dns(p) => p.setup_pending(conn_id),
            MultiProtocol::NvmeTcp(p) => p.setup_pending(conn_id),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.setup_pending(conn_id),
            MultiProtocol::ClickHouse(p) => p.setup_pending(conn_id),
            MultiProtocol::Stream(p) => p.setup_pending(conn_id),
        }
    }

    fn preload_pending(&self, conn_id: usize) -> bool {
        match self {
            MultiProtocol::Redis(p) => p.preload_pending(conn_id),
            MultiProtocol::MemcachedBinary(p) => p.preload_pending(conn_id),
            MultiProtocol::MemcachedAscii(p) => p.preload_pending(conn_id),
            MultiProtocol::Http(p) => p.preload_pending(conn_id),
            MultiProtocol::XylemEcho(p) => p.preload_pending(conn_id),
            MultiProtocol::Masstree(p) => p.preload_pending(conn_id),
            MultiProtocol::Dns(p) => p.preload_pending(conn_id),
            MultiProtocol::NvmeTcp(p) => p.preload_pending(conn_id),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.preload_pending(conn_id),
            MultiProtocol::ClickHouse(p) => p.preload_pending(conn_id),
            MultiProtocol::Stream(p) => p.preload_pending(conn_id),
        }
    }

    fn connection_roles(&self, load: usize) -> Vec<ConnectionRole> {
        match self {
            MultiProtocol::Redis(p) => p.connection_roles(load),
            MultiProtocol::MemcachedBinary(p) => p.connection_roles(load),
            MultiProtocol::MemcachedAscii(p) => p.connection_roles(load),
            MultiProtocol::Http(p) => p.connection_roles(load),
            MultiProtocol::XylemEcho(p) => p.connection_roles(load),
            MultiProtocol::Masstree(p) => p.connection_roles(load),
            MultiProtocol::Dns(p) => p.connection_roles(load),
            MultiProtocol::NvmeTcp(p) => p.connection_roles(load),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.connection_roles(load),
            MultiProtocol::ClickHouse(p) => p.connection_roles(load),
            MultiProtocol::Stream(p) => p.connection_roles(load),
        }
    }

    fn bind_connections(&mut self, conn_ids: &[usize]) {
        match self {
            MultiProtocol::Redis(p) => p.bind_connections(conn_ids),
            MultiProtocol::MemcachedBinary(p) => p.bind_connections(conn_ids),
            MultiProtocol::MemcachedAscii(p) => p.bind_connections(conn_ids),
            MultiProtocol::Http(p) => p.bind_connections(conn_ids),
            MultiProtocol::XylemEcho(p) => p.bind_connections(conn_ids),
            MultiProtocol::Masstree(p) => p.bind_connections(conn_ids),
            MultiProtocol::Dns(p) => p.bind_connections(conn_ids),
            MultiProtocol::NvmeTcp(p) => p.bind_connections(conn_ids),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.bind_connections(conn_ids),
            MultiProtocol::ClickHouse(p) => p.bind_connections(conn_ids),
            MultiProtocol::Stream(p) => p.bind_connections(conn_ids),
        }
    }

    fn drain_outbox(&mut self, conn_id: usize, outbox: &mut Outbox) {
        match self {
            MultiProtocol::Redis(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::MemcachedBinary(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::MemcachedAscii(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::Http(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::XylemEcho(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::Masstree(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::Dns(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::NvmeTcp(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::ClickHouse(p) => p.drain_outbox(conn_id, outbox),
            MultiProtocol::Stream(p) => p.drain_outbox(conn_id, outbox),
        }
    }

    fn operations(&self) -> &'static [&'static str] {
        match self {
            MultiProtocol::Redis(p) => p.operations(),
            MultiProtocol::MemcachedBinary(p) => p.operations(),
            MultiProtocol::MemcachedAscii(p) => p.operations(),
            MultiProtocol::Http(p) => p.operations(),
            MultiProtocol::XylemEcho(p) => p.operations(),
            MultiProtocol::Masstree(p) => p.operations(),
            MultiProtocol::Dns(p) => p.operations(),
            MultiProtocol::NvmeTcp(p) => p.operations(),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.operations(),
            MultiProtocol::ClickHouse(p) => p.operations(),
            MultiProtocol::Stream(p) => p.operations(),
        }
    }

    fn reset_verification(&mut self) {
        match self {
            Self::Dns(p) => p.reset_verification(),
            Self::Http(p) => p.reset_verification(),
            Self::Masstree(p) => p.reset_verification(),
            Self::MemcachedAscii(p) => p.reset_verification(),
            _ => {}
        }
    }

    fn verification_exempt(&self) -> u64 {
        match self {
            Self::Masstree(p) => p.verification_exempt(),
            Self::MemcachedAscii(p) => p.verification_exempt(),
            _ => 0,
        }
    }

    fn verification_report(&self) -> Option<VerificationReport> {
        match self {
            MultiProtocol::Redis(p) => p.verification_report(),
            MultiProtocol::MemcachedBinary(p) => p.verification_report(),
            MultiProtocol::MemcachedAscii(p) => p.verification_report(),
            MultiProtocol::Http(p) => p.verification_report(),
            MultiProtocol::XylemEcho(p) => p.verification_report(),
            MultiProtocol::Masstree(p) => p.verification_report(),
            MultiProtocol::Dns(p) => p.verification_report(),
            MultiProtocol::NvmeTcp(p) => p.verification_report(),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.verification_report(),
            MultiProtocol::ClickHouse(p) => p.verification_report(),
            MultiProtocol::Stream(p) => p.verification_report(),
        }
    }

    fn accepts_unsolicited_responses(&self) -> bool {
        match self {
            MultiProtocol::Redis(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::MemcachedBinary(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::MemcachedAscii(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::Http(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::XylemEcho(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::Masstree(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::Dns(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::NvmeTcp(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::ClickHouse(p) => p.accepts_unsolicited_responses(),
            MultiProtocol::Stream(p) => p.accepts_unsolicited_responses(),
        }
    }

    fn peer_closes(&self) -> bool {
        match self {
            MultiProtocol::Redis(p) => p.peer_closes(),
            MultiProtocol::MemcachedBinary(p) => p.peer_closes(),
            MultiProtocol::MemcachedAscii(p) => p.peer_closes(),
            MultiProtocol::Http(p) => p.peer_closes(),
            MultiProtocol::XylemEcho(p) => p.peer_closes(),
            MultiProtocol::Masstree(p) => p.peer_closes(),
            MultiProtocol::Dns(p) => p.peer_closes(),
            MultiProtocol::NvmeTcp(p) => p.peer_closes(),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.peer_closes(),
            MultiProtocol::ClickHouse(p) => p.peer_closes(),
            MultiProtocol::Stream(p) => p.peer_closes(),
        }
    }

    fn is_done(&self) -> bool {
        match self {
            MultiProtocol::Redis(p) => p.is_done(),
            MultiProtocol::MemcachedBinary(p) => p.is_done(),
            MultiProtocol::MemcachedAscii(p) => p.is_done(),
            MultiProtocol::Http(p) => p.is_done(),
            MultiProtocol::XylemEcho(p) => p.is_done(),
            MultiProtocol::Masstree(p) => p.is_done(),
            MultiProtocol::Dns(p) => p.is_done(),
            MultiProtocol::NvmeTcp(p) => p.is_done(),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.is_done(),
            MultiProtocol::ClickHouse(p) => p.is_done(),
            MultiProtocol::Stream(p) => p.is_done(),
        }
    }

    fn on_measurement_start(&mut self) {
        match self {
            MultiProtocol::Redis(p) => p.on_measurement_start(),
            MultiProtocol::MemcachedBinary(p) => p.on_measurement_start(),
            MultiProtocol::MemcachedAscii(p) => p.on_measurement_start(),
            MultiProtocol::Http(p) => p.on_measurement_start(),
            MultiProtocol::XylemEcho(p) => p.on_measurement_start(),
            MultiProtocol::Masstree(p) => p.on_measurement_start(),
            MultiProtocol::Dns(p) => p.on_measurement_start(),
            MultiProtocol::NvmeTcp(p) => p.on_measurement_start(),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.on_measurement_start(),
            MultiProtocol::ClickHouse(p) => p.on_measurement_start(),
            MultiProtocol::Stream(p) => p.on_measurement_start(),
        }
    }

    fn on_connection_closed(&mut self, conn_id: usize) -> Option<ErrorReply<'static>> {
        match self {
            MultiProtocol::Redis(p) => p.on_connection_closed(conn_id),
            MultiProtocol::MemcachedBinary(p) => p.on_connection_closed(conn_id),
            MultiProtocol::MemcachedAscii(p) => p.on_connection_closed(conn_id),
            MultiProtocol::Http(p) => p.on_connection_closed(conn_id),
            MultiProtocol::XylemEcho(p) => p.on_connection_closed(conn_id),
            MultiProtocol::Masstree(p) => p.on_connection_closed(conn_id),
            MultiProtocol::Dns(p) => p.on_connection_closed(conn_id),
            MultiProtocol::NvmeTcp(p) => p.on_connection_closed(conn_id),
            MultiProtocol::Http2(p) | MultiProtocol::Grpc(p) => p.on_connection_closed(conn_id),
            MultiProtocol::ClickHouse(p) => p.on_connection_closed(conn_id),
            MultiProtocol::Stream(p) => p.on_connection_closed(conn_id),
        }
    }
}

/// Create a Redis protocol that draws commands from `redis_selector`
pub fn create_redis_protocol(
    redis_selector: Box<dyn xylem_protocols::CommandSelector<xylem_protocols::RedisOp>>,
) -> MultiProtocol {
    MultiProtocol::Redis(xylem_protocols::redis::RedisProtocol::new(redis_selector))
}

pub fn create_xylem_echo_protocol() -> MultiProtocol {
    MultiProtocol::XylemEcho(xylem_protocols::xylem_echo::XylemEchoProtocol::default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_phase_strides_from_the_sequential_start_and_leaves_load_keys_alone() {
        use serde_json::{from_value, json};
        let threads = [11, 9, 17, 9, 4];
        let workers = [11, 9, 17, 4];
        for (count, w) in (0..workers.len()).flat_map(|w| [(3, w), (11, w)]) {
            let config = json!({
                "keys": {"strategy": "sequential", "start": 123, "value_size": 4},
                "insert_phase": {"key_count": count},
            });
            for config in [
                ProtocolConfig::Redis(from_value(config.clone()).unwrap()),
                ProtocolConfig::Masstree(from_value(config.clone()).unwrap()),
                ProtocolConfig::MemcachedAscii(from_value(config.clone()).unwrap()),
                ProtocolConfig::MemcachedBinary(from_value(config).unwrap()),
            ] {
                let mut p = MultiProtocol::from_config(&config, "", "tcp", 1, None).unwrap();
                p.partition_inserts(workers[w], &threads);
                if let MultiProtocol::Masstree(mt) = &mut p {
                    mt.mark_handshake_done(0);
                }
                for key in (123 + w..123 + count).step_by(workers.len()) {
                    assert!(p.preload_pending(0));
                    let r = p.next_request(0);
                    assert!(r.metadata.is_warmup);
                    assert!(String::from_utf8_lossy(&r.data).contains(&format!("key:{key}")));
                }
                assert!(!p.preload_pending(0));
                let r = p.next_request(0);
                assert!(!r.metadata.is_warmup);
                assert!(String::from_utf8_lossy(&r.data).contains("key:123"));
            }
        }
    }

    #[test]
    fn test_create_redis_protocol() {
        let selector =
            Box::new(xylem_protocols::FixedCommandSelector::new(xylem_protocols::RedisOp::Get));
        let protocol = create_redis_protocol(selector);
        assert_eq!(protocol.name(), "redis");
    }

    #[test]
    fn masstree_reuses_caller_storage_and_keeps_owned_frames_independent() {
        let mut protocol = MultiProtocol::Masstree(xylem_protocols::MasstreeProtocol::default());
        let storage = Vec::with_capacity(128);
        let allocation = storage.as_ptr();
        let setup = protocol.next_request_in(5, storage);
        assert!(setup.metadata.is_setup);
        protocol.parse_response(5, b"\x95\x00\x0f\xc3\x00\xa3Bag").unwrap();
        let first = protocol.next_request_in(5, setup.data);
        let next = protocol.next_request(5);
        assert_eq!(first.data.as_ptr(), allocation);
        assert_eq!(first.data, b"\x93\xce\x00\x00\x00\x00\xcc\x02\xa5key:0");
        assert_eq!(next.request_id, (5, 1));
        assert_ne!(next.data.as_ptr(), allocation);
    }

    #[test]
    fn dns_sends_bare_messages_over_udp_only() {
        let config: xylem_protocols::DnsConfig =
            serde_json::from_value(serde_json::json!({ "names": [{ "name": "a.test" }] })).unwrap();
        let config = ProtocolConfig::Dns(config);
        for (transport, framing) in [
            ("tcp", xylem_protocols::DnsFraming::Stream),
            ("unix", xylem_protocols::DnsFraming::Stream),
            ("udp", xylem_protocols::DnsFraming::Datagram),
        ] {
            let protocol = MultiProtocol::from_config(&config, "127.0.0.1:53", transport, 1, None);
            let Ok(MultiProtocol::Dns(dns)) = protocol else {
                panic!("not a DNS protocol");
            };
            assert_eq!(dns.framing(), framing, "{transport}");
            assert_eq!(dns.name(), "dns");
        }
    }
}
