//! Workload generation for protocol-specific request generation
//!
//! This module provides workload generation capabilities that protocols use
//! to generate request content. Each protocol embeds its own workload generator
//! and decides what to send when the core scheduler signals it's time to send.
//!
//! Key types:
//! - `KeyGeneration` - Key distribution strategies (sequential, random, zipfian, etc.)
//! - `ValueSizeGenerator` - Value size generation strategies
//! - `CommandSelector` - Operation selection: one operation or a weighted mix
//!
//! # Design Philosophy
//!
//! The core library (`xylem-core`) decides **when** to send requests (scheduling,
//! rate control, connection management). This module decides **what** to send
//! (request content, key distribution, value sizes).

pub mod keys;
pub mod selector;
pub mod value_size;

// Re-export main types
pub use keys::{KeyGeneration, KeyGeneratorTrait};
pub use selector::{CommandSelector, FixedCommandSelector, WeightedCommandSelector};
pub use value_size::{
    FixedSize, NormalSize, PerCommandSize, UniformSize, ValueSizeGenerator, WeightedSize,
};

/// This thread's share of a group's insert phase, shared by its connections.
#[derive(Debug)]
pub struct InsertPhaseState<S> {
    pub(crate) value_size: S,
    start: u64,
    pub(crate) offsets: std::ops::Range<u64>,
    pub(crate) step: u64,
}

impl<S> InsertPhaseState<S> {
    pub(crate) fn range(count: u64, value_size: S) -> Self {
        let offsets = 0..count;
        Self { value_size, offsets, start: 0, step: 1 }
    }
    pub(crate) fn with_keys(mut self, keys: Option<&KeyGeneration>) -> Self {
        if let Some(KeyGeneration::Sequential { start, .. }) = keys {
            self.start = *start;
        }
        self
    }
    pub fn partition(phase: &mut Option<Self>, position: usize, threads: usize) {
        if let Some(fill) = phase {
            fill.offsets.start = position as u64;
            fill.step = threads as u64;
        }
    }
    pub fn is_complete(&self) -> bool {
        self.offsets.is_empty()
    }
    pub fn next_key(&mut self) -> Option<u64> {
        let offset = self.offsets.next()?;
        self.offsets.start = offset + self.step;
        Some(self.start + offset)
    }
}
