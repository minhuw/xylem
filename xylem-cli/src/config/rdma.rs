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

/// The smallest `max_message` of the wire format
const MIN_MESSAGE: u32 = 64;

/// Settings of the traffic groups with `transport = "rdma"`
#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RdmaConfig {
    /// Messages each connection can hold for the server until xylem reads
    /// them (default 64)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slots: Option<NonZeroU16>,
    /// Bytes of the largest message xylem receives and sends, its 8-byte
    /// header included (default 4096, at least 64)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 64))]
    pub max_message: Option<u32>,
    /// Bytes of each connection's writes that may wait in the transport while
    /// the server has no slot free (default 65536); with 0 none do
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_limit: Option<u32>,
}

impl RdmaConfig {
    /// Reject what the wire format can't carry
    pub fn validate(&self) -> Result<()> {
        if let Some(bytes) = self.max_message.filter(|bytes| *bytes < MIN_MESSAGE) {
            bail!("rdma.max_message is {bytes}, but must be at least {MIN_MESSAGE}");
        }
        Ok(())
    }
}

/// Reject an RDMA group this build cannot run; the checks every transport
/// shares cover its timestamps, timeouts and request limits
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
    Ok(())
}
