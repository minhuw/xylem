//! The sole recordless unlimited group's successful user-space responses.
//! Completed chunks stay in recording order, including across worker merges.
use super::*;
use std::sync::Mutex;

pub(super) const RANKS: [f64; 6] = [0.5, 0.95, 0.99, 0.999, 0.9999, 0.99999];
const GROWTH_SAMPLES: usize = 128 * 1024;

#[derive(Default)]
pub(super) struct OrderedTotal {
    pub group: usize,
    pub sent: u64,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub drained: u64,
    previous: Vec<Vec<u64>>,
    previous_len: usize,
    active: Vec<u64>,
    // Queries can take &self on a live collector. Appends never access the
    // cache: its moment count identifies the exact prefix it summarizes.
    replay: Mutex<Option<Replay>>,
    pub reserve_limit: usize,
    pub reserved: usize,
    pub growths: usize,
}

struct Replay {
    moments: Moments,
    percentiles: Vec<u64>,
    breakdown: BreakdownSummary,
}

// Keep the rank relative to the selected byte for the next radix pass.
fn select_byte(counts: &[usize; 256], rank: &mut usize) -> usize {
    for (byte, &count) in counts.iter().enumerate() {
        if *rank < count {
            return byte;
        }
        *rank -= count;
    }
    unreachable!("rank belongs to one of this prefix's bytes")
}

impl OrderedTotal {
    pub fn new(group: usize, reserve_limit: usize) -> Self {
        Self {
            group,
            reserve_limit,
            ..Default::default()
        }
    }

    pub fn len(&self) -> usize {
        self.previous_len + self.active.len()
    }

    pub fn usage(&self) -> (usize, usize, usize) {
        (self.reserved, self.len(), self.growths)
    }

    pub fn reserve(&mut self, expected: usize, limit: usize) {
        assert_eq!(self.len(), 0, "reserve the ordered log before measuring");
        let mut count = expected.min(limit);
        let mut buffer = Vec::<u64>::new();
        // The estimate is speculative. A rejected reservation must never
        // restrict how many samples can subsequently be appended.
        while let Err(err) = buffer.try_reserve_exact(count) {
            tracing::warn!(expected, count, %err, "reducing ordered latency reservation");
            count /= 2;
        }
        // Write a word on each page (including the last, for an unaligned
        // allocation). Spare slots are never read before a real append.
        let spare = buffer.spare_capacity_mut();
        for slot in spare.iter_mut().step_by(4096 / size_of::<u64>()) {
            slot.write(1);
        }
        if let Some(slot) = spare.last_mut() {
            slot.write(1);
        }
        std::hint::black_box(spare);
        self.reserved = buffer.capacity();
        self.active = buffer;
    }

    pub fn push(&mut self, ns: u64) {
        if self.active.len() == self.active.capacity() {
            self.grow();
        }
        self.active.push(ns);
    }

    #[cold]
    fn grow(&mut self) {
        // Never reallocate/copy the whole history across an underestimated
        // reservation. Under allocation pressure ask for a smaller chunk.
        let mut next = Vec::new();
        let mut count = self.active.capacity().saturating_mul(2).clamp(4096, GROWTH_SAMPLES);
        while let Err(err) = next.try_reserve_exact(count) {
            assert!(count > 1, "ordered latency log exhausted after {} samples: {err}", self.len());
            count /= 2;
        }
        let old = std::mem::replace(&mut self.active, next);
        self.save_chunk(old);
        self.growths += 1;
    }

    fn save_chunk(&mut self, chunk: Vec<u64>) {
        if !chunk.is_empty() {
            self.previous_len += chunk.len();
            self.previous.push(chunk);
        }
    }

    pub fn merge(&mut self, other: Self) {
        let old = std::mem::replace(&mut self.active, other.active);
        self.save_chunk(old);
        self.previous_len += other.previous_len;
        self.previous.extend(other.previous);
        self.sent += other.sent;
        self.drained += other.drained;
        self.tx_bytes += other.tx_bytes;
        self.rx_bytes += other.rx_bytes;
        self.reserve_limit = self.reserve_limit.saturating_add(other.reserve_limit);
        self.reserved += other.reserved;
        self.growths += other.growths;
    }

    pub fn samples(&self) -> impl Iterator<Item = u64> + '_ {
        self.previous.iter().chain(std::iter::once(&self.active)).flatten().copied()
    }

    fn with_replay<T>(&self, read: impl FnOnce(&Replay) -> T) -> T {
        let mut cached = self.replay.lock().expect("ordered latency report poisoned");
        if let Some(replay) = cached.as_ref().filter(|r| r.moments.count == self.len() as u64) {
            return read(replay);
        }
        let replay = {
            let mut moments = Moments::default();
            let mut breakdown = BreakdownStats::default();
            let mut sorted = Vec::new();
            let sort_copy =
                self.len() <= self.reserve_limit && sorted.try_reserve_exact(self.len()).is_ok();
            for ns in self.samples() {
                moments.record(ns);
                breakdown.record_user_service_ns(ns);
                if sort_copy {
                    sorted.push(ns);
                }
            }
            let percentiles = if sort_copy {
                sample_percentiles(&mut sorted, &RANKS)
            } else {
                self.select_ranks()
            };
            Replay {
                moments,
                percentiles,
                breakdown: breakdown.summary(),
            }
        };
        read(cached.insert(replay))
    }

    // Order statistics without a second full history under memory pressure.
    // Refine each zero-based rank one byte at a time. This reads the log
    // eight times and needs just 256 counters per requested percentile.
    fn select_ranks(&self) -> Vec<u64> {
        debug_assert!(self.len() > 0);
        let last = self.len() - 1;
        let mut ranks = RANKS.map(|p| ((p * last as f64).round() as usize).min(last));
        let mut prefixes = [0u64; RANKS.len()];
        let mut mask = 0;
        for shift in (0..64).step_by(8).rev() {
            let mut counts = [[0usize; 256]; RANKS.len()];
            for ns in self.samples() {
                for (prefix, bins) in prefixes.iter().zip(&mut counts) {
                    bins[((ns >> shift) & 255) as usize] += usize::from(ns & mask == *prefix);
                }
            }
            for ((rank, prefix), bins) in ranks.iter_mut().zip(&mut prefixes).zip(counts) {
                let byte = select_byte(&bins, rank);
                *prefix |= (byte as u64) << shift;
            }
            mask |= 255 << shift;
        }
        prefixes.to_vec()
    }

    /// Reuse the ordered allocation for the global reservoir when trading a
    /// shared log for independently writable scopes. Release overflow chunks
    /// as they are copied, before allocating the independent group copy.
    pub fn into_entry(self) -> (StatsEntry, BreakdownStats) {
        let len = self.len();
        let mut chunks = self.previous.into_iter().chain(std::iter::once(self.active));
        let mut samples = chunks.next().unwrap();
        samples.reserve_exact(len - samples.len());
        for mut chunk in chunks {
            samples.append(&mut chunk);
        }
        let mut moments = Moments::default();
        let mut breakdown = BreakdownStats::default();
        for &ns in &samples {
            moments.record(ns);
            breakdown.record_user_service_ns(ns);
        }
        let reservoir = Reservoir {
            samples,
            capacity: usize::MAX,
            rate: 1.0,
            seen: len as u64,
        };
        let entry = StatsEntry {
            request_count: len as u64 - self.drained,
            rx_bytes: self.rx_bytes,
            tx_bytes: self.tx_bytes,
            latency: LatencyStorage {
                quantiles: Quantiles::Samples(reservoir),
                moments,
            },
        };
        (entry, breakdown)
    }

    pub fn aggregate(&self, duration: Duration) -> AggregatedStats {
        self.with_replay(|replay| {
            aggregate(
                &replay.moments,
                &replay.percentiles,
                self.len() as u64,
                None,
                self.len() as u64 - self.drained,
                self.tx_bytes,
                self.rx_bytes,
                duration,
            )
        })
    }

    pub fn breakdown(&self) -> BreakdownSummary {
        self.with_replay(|r| r.breakdown)
    }

    pub fn counts(&self) -> RequestCounts {
        RequestCounts {
            sent: self.sent,
            completed: self.len() as u64,
            ..Default::default()
        }
    }
}
