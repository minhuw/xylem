//! Xylem Protocol Implementations
//!
//! This crate provides implementations of various application-level protocols
//! for latency measurement.

pub use xylem_common::{
    ConnectionRole, ErrorReply, Outbox, Parsed, Protocol, Request, RequestMeta, Rest,
};

pub mod clickhouse;
pub mod configs;
pub mod dns;
pub mod http;
pub mod http2;
pub mod masstree;
pub mod memcached;
pub mod nvme_tcp;
pub mod redis;
pub mod stream;
pub mod workload;
pub mod xylem_echo;

// Re-export commonly used types
pub use clickhouse::{ClickHouseConfig, ClickHouseProtocol};
pub use configs::{
    CommandValueSizeConfig, HttpConfig, InsertPhaseConfig, InsertValueSizeConfig, KeysConfig,
    MasstreeCommandParams, MasstreeConfig, MasstreeOperationsConfig, MasstreeScanConfig,
    MemcachedCommandParams, MemcachedConfig, MemcachedOperationsConfig, OperationWeight,
    OperationsConfig, RedisAuthConfig, RedisCommandParams, RedisCommandWeight, RedisConfig,
    RedisOperationsConfig, SizeWeight, StreamConfig, StreamDirection, ValueSizeConfig,
    XylemEchoConfig,
};
pub use dns::{DnsConfig, DnsFraming, DnsProtocol};
pub use http::HttpMethod;
pub use http::HttpProtocol;
pub use http2::{GrpcConfig, Http2Config, Http2Protocol};
pub use masstree::{MasstreeOp, MasstreeProtocol, ResultCode};
pub use memcached::{MemcachedAsciiProtocol, MemcachedBinaryProtocol};
pub use nvme_tcp::{NvmeAccess, NvmeTcpConfig, NvmeTcpProtocol};
pub use redis::command_template::CommandTemplate;
pub use redis::{RedisOp, RedisProtocol};
pub use stream::{check_stream_pattern, fill_stream_pattern, stream_pattern_word, StreamProtocol};
pub use workload::selector::{
    CommandSelector, FixedCommandSelector, KeyGenerator, WeightedCommandSelector,
};
pub use xylem_echo::XylemEchoProtocol;
