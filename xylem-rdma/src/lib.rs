//! Byte streams over RDMA with two-sided SEND and RECV (format version 1)
//!
//! So far the protocol only: the state machine of one connection, without any
//! device.

#![warn(missing_debug_implementations)]

mod api;
#[allow(dead_code)] // No device uses it yet
mod format;
#[allow(dead_code)]
mod stream;

pub use api::*;
