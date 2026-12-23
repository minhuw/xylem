//! The `[rdma]` profile section and the RDMA transport's checks of a traffic
//! group
//!
//! The section is part of the profile format whether or not xylem was built
//! with the `rdma` feature.

use anyhow::{bail, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::num::NonZeroU16;
use xylem_core::traffic_group::TrafficGroupConfig;

/// Name of the transport in `traffic_groups[].transport`
pub const TRANSPORT: &str = "rdma";

/// Whether this build can run the RDMA transport
pub const SUPPORTED: bool = cfg!(all(target_os = "linux", feature = "rdma"));

/// Settings of the traffic groups with `transport = "rdma"`
#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RdmaConfig {
    /// Messages each connection can hold for the server until xylem reads
    /// them. When unset, the transport derives it from
    /// `max_pending_per_connection`. The results report the value in effect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slots: Option<NonZeroU16>,
}

/// Reject an RDMA group this build or the transport cannot run; the checks
/// every transport shares cover its timestamps, timeouts and request limits
pub fn validate(group: &TrafficGroupConfig, index: usize) -> Result<()> {
    if group.transport != TRANSPORT {
        return Ok(());
    }
    if !SUPPORTED {
        bail!(
            "Traffic group {} '{}' uses transport 'rdma', but xylem was built without RDMA \
             support; rebuild on Linux with `--features rdma`",
            index,
            group.name
        );
    }
    #[cfg(all(target_os = "linux", feature = "rdma"))]
    if group.max_pending_per_connection > xylem_transport::rdma::MAX_PENDING {
        bail!(
            "Traffic group {} '{}' max_pending_per_connection is {}, but an RDMA connection's \
             queue has slots for at most {} requests",
            index,
            group.name,
            group.max_pending_per_connection,
            xylem_transport::rdma::MAX_PENDING
        );
    }
    Ok(())
}
