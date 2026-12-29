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

/// Request generators for warmup and an optional, independently seeded measurement.
/// Only the inactive generators live behind a pointer.
#[derive(Debug)]
pub(crate) struct Draws<T> {
    pub(crate) active: T,
    parked: Parked<T>,
}

#[derive(Debug)]
enum Parked<T> {
    Empty,
    Prepared(Box<T>),
    SavedWarmup(Box<T>),
}

impl<T> Draws<T> {
    pub(crate) fn new(active: T) -> Self {
        Self { active, parked: Parked::Empty }
    }

    /// Resume the warmup stream where the previous load left it.
    pub(crate) fn prepare(&mut self, next: T) {
        if let Parked::SavedWarmup(saved) = &mut self.parked {
            std::mem::swap(&mut self.active, saved);
        }
        self.parked = Parked::Prepared(Box::new(next));
    }

    /// Switch once, keeping the old generators in the same allocation so
    /// nothing is allocated or dropped at the measurement boundary.
    pub(crate) fn start(&mut self) {
        self.parked = match std::mem::replace(&mut self.parked, Parked::Empty) {
            Parked::Prepared(mut next) => {
                std::mem::swap(&mut self.active, &mut next);
                Parked::SavedWarmup(next)
            }
            other => other,
        };
    }

    pub(crate) fn for_each_mut(&mut self, mut f: impl FnMut(&mut T)) {
        f(&mut self.active);
        if let Parked::Prepared(other) | Parked::SavedWarmup(other) = &mut self.parked {
            f(other);
        }
    }
}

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

#[cfg(test)]
mod tests {
    use super::Draws;
    use std::cell::Cell;

    #[test]
    fn measurement_switch_keeps_warmup_for_the_next_load() {
        struct Stream<'a> {
            pos: u32,
            drops: &'a Cell<u32>,
        }
        impl Drop for Stream<'_> {
            fn drop(&mut self) {
                self.drops.set(self.drops.get() + 1);
            }
        }

        let drops = Cell::new(0);
        let stream = |pos| Stream { pos, drops: &drops };
        let mut draws = Draws::new(stream(0));
        draws.start();
        assert_eq!(draws.active.pos, 0);
        draws.prepare(stream(10));
        draws.for_each_mut(|s| s.pos += 1);
        assert_eq!(draws.active.pos, 1);
        draws.start();
        draws.for_each_mut(|s| s.pos += 1);
        draws.start();
        assert_eq!(draws.active.pos, 12);
        assert_eq!(drops.get(), 0);

        draws.prepare(stream(10));
        assert_eq!(draws.active.pos, 2);
        assert_eq!(drops.get(), 1);
        draws.start();
        assert_eq!(draws.active.pos, 10);
        assert_eq!(drops.get(), 1);
        drop(draws);
        assert_eq!(drops.get(), 3);
    }
}
