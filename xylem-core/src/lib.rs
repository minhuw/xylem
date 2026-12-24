//! Xylem Core Library
//!
//! This crate provides the core functionality for the Xylem distributed latency
//! measurement tool, including transport layer, statistics engine, threading
//! runtime, and workload generation.

pub mod connection;
pub mod duration;
pub mod error;
pub mod request_dump;
pub mod scheduler;
pub mod seed;
mod slots;
pub mod stats;
mod strict;
pub mod threading;
pub mod timing;
pub mod traffic_group;
pub mod workload;

// Re-export transport types from xylem-transport
pub use xylem_transport::{
    ConnectionGroup, RecvOutcome, SendReceipt, Timestamp as TransportTimestamp, TransportFactory,
};

pub use error::{Error, Result};
