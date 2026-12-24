//! Byte streams over RDMA with two-sided SEND and RECV (format version 1, see
//! the crate's `FORMAT.md`)
//!
//! A [`Context`] belongs to one thread and owns everything: the device's
//! completion queue, one shared receive queue with its pool of registered
//! buffers, a pool of registered send buffers, and all connections of that
//! thread. Contexts share nothing. The crate has no global state, starts no
//! thread, needs no async runtime and takes no lock on the data path. (rdma-core
//! itself keeps a list of the host's devices per process, behind a lock that
//! only connecting and closing take.) A context can be moved to another thread,
//! but not shared.
//!
//! No call waits for a peer, except [`Context::wait`] for as long as its caller
//! says, and [`Context::open`] with [`Device::Toward`]. All work happens inside
//! the calls, most of it in `wait`: accepting, sending what waited, handing
//! slots back, time limits, and what a [`close`](Context::close) left to do. So
//! call `wait` regularly while there are connections, closing ones included.
//!
//! No peer can cause a panic. What it does wrong breaks its own connection,
//! with a [`Failure`] that names the reason, and the others go on. There is one
//! exception, because all connections of a context share its receive buffers: a
//! peer that sends more messages than it has slots for, while this side doesn't
//! look, takes buffers that belong to others. A connection that keeps every
//! rule can then break as well: its peer reports [`Cause::NoBuffer`], and this
//! side that the peer disconnected.
//!
//! ```no_run
//! # #[cfg(all(target_os = "linux", feature = "verbs"))]
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! use std::time::Duration;
//! use xylem_rdma::{Config, Context, Listener, ReadError, Received};
//!
//! let mut context = Context::open(&Config::default())?;
//! context.attach(Listener::bind("10.0.0.2:7000".parse()?, 128)?, 0)?;
//! let (mut events, mut buffer) = (Vec::new(), [0; 4096]);
//! loop {
//!     context.wait(&mut events, 64, Some(Duration::ZERO))?;
//!     for event in &events {
//!         if !event.readable {
//!             continue;
//!         }
//!         match context.read(event.conn, &mut buffer) {
//!             Ok(Received::Bytes(n)) => {
//!                 // An answer the engine doesn't take whole must be kept, and
//!                 // the rest written when `event.writable` says so
//!                 let taken = context.write(event.conn, &buffer[..n])?;
//!                 assert_eq!(taken, n);
//!             }
//!             Err(ReadError::Empty) => {}
//!             Ok(Received::End) | Err(_) => context.close(event.conn)?,
//!         }
//!     }
//! }
//! # }
//! # #[cfg(not(all(target_os = "linux", feature = "verbs")))]
//! # fn main() {}
//! ```
//!
//! # Features
//!
//! `verbs` (off by default, Linux only) adds [`Context`] and [`Listener`]. Its
//! build script compiles a small C shim and finds rdma-core's libibverbs and
//! librdmacm through pkg-config. Without it the crate has only the plain types
//! and the protocol's state machine, and builds everywhere.

#![warn(missing_debug_implementations)]
#![deny(unsafe_op_in_unsafe_fn, clippy::undocumented_unsafe_blocks)]
// The documentation links to `Context` and `Listener`, which only `verbs` has
#![cfg_attr(
    not(all(target_os = "linux", feature = "verbs")),
    allow(rustdoc::broken_intra_doc_links)
)]

mod api;
#[cfg_attr(not(all(target_os = "linux", feature = "verbs")), allow(dead_code))]
mod format;
#[cfg_attr(not(all(target_os = "linux", feature = "verbs")), allow(dead_code))]
mod stream;

#[cfg(all(target_os = "linux", feature = "verbs"))]
mod context;
#[cfg(all(target_os = "linux", feature = "verbs"))]
mod pool;
#[cfg(all(target_os = "linux", feature = "verbs"))]
mod sleep;
#[cfg(all(target_os = "linux", feature = "verbs"))]
mod verbs;

pub use api::*;
#[cfg(all(target_os = "linux", feature = "verbs"))]
pub use context::{Context, Listener};
