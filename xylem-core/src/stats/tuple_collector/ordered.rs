//! The sole recordless unlimited group's successful user-space responses.
//! Completed chunks stay in recording order, including across worker merges.
//!
//! A group without operations logs plain latencies. The log of a group with
//! operations (see [`OrderedTotal::tagged`]) packs each word: a latency in
//! its low [`NS_BITS`] bits, at most [`MAX_TAGGED_NS`] (over two years), and
//! the request's operation in the byte above: zero without one, the
//! operation's index plus one otherwise. What a word cannot hold is no
//! ordered event (see [`OrderedTotal::holds`]): the collector records it
//! eagerly.
use super::*;
use std::sync::Mutex;
use xylem_common::MAX_OPERATIONS;

pub(super) const RANKS: [f64; 6] = [0.5, 0.95, 0.99, 0.999, 0.9999, 0.99999];
const GROWTH_SAMPLES: usize = 128 * 1024;
const PAGE_SAMPLES: usize = 4096 / size_of::<u64>();
/// Pages that one [`OrderedTotal::touch`] faults in. The worker polls its
/// transport between two of them, and 256 KiB take 0.1 to 0.2 ms: less than
/// 1,024 full-size frames, a small NIC ring, take to arrive at 25 Gbit/s
/// (0.5 ms), yet long beside a poll that finds nothing.
const TOUCH_PAGES: usize = 64;
const NS_BITS: u32 = 56;
const NS_MASK: u64 = (1 << NS_BITS) - 1;
/// The largest latency a tagged log holds, in nanoseconds
const MAX_TAGGED_NS: u64 = NS_MASK;

/// The tag and the latency of a word of a log, tagged if `tagged`: the tag
/// is 0 without an operation, else its index plus one
fn split(word: u64, tagged: bool) -> (usize, u64) {
    match tagged {
        true => ((word >> NS_BITS) as usize, word & NS_MASK),
        false => (0, word),
    }
}

#[derive(Default)]
pub(super) struct OrderedTotal {
    pub group: usize,
    pub sent: u64,
    pub misses: u64,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub drained: u64,
    /// Of `drained`, those of each operation, by index
    drained_by_operation: [u64; MAX_OPERATIONS],
    /// Whether the group's protocol declares operations, whose words carry
    /// them; set before anything is logged
    tagged: bool,
    previous: Vec<Vec<u64>>,
    previous_len: usize,
    active: Vec<u64>,
    // Queries can take &self on a live collector. Appends never access the
    // cache: its moment count identifies the exact prefix it summarizes.
    replay: Mutex<Option<Replay>>,
    pub reserve_limit: usize,
    pub reserved: usize,
    /// Of `reserved`, those on pages that [`Self::touch`] faulted in
    touched: usize,
    pub growths: usize,
}

struct Replay {
    moments: Moments,
    percentiles: Vec<u64>,
    breakdown: BreakdownSummary,
    /// Moments and percentiles of each operation's latencies, by index, up
    /// to the last operation logged
    operations: Vec<(Moments, Vec<u64>)>,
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

    /// Allocate room for `expected` samples, at most `limit`. Its pages are
    /// for [`Self::touch`] to fault in.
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
        self.reserved = buffer.capacity();
        self.touched = 0;
        self.active = buffer;
    }

    /// Fault in the next [`TOUCH_PAGES`] pages of the reservation; returns
    /// whether any are left
    pub fn touch(&mut self) -> bool {
        assert_eq!(self.len(), 0, "touch the reservation before measuring");
        let spare = self.active.spare_capacity_mut();
        let end = spare.len().min(self.touched + TOUCH_PAGES * PAGE_SAMPLES);
        let part = &mut spare[self.touched..end];
        // Write a word on each page (including the last, for an unaligned
        // allocation). Spare slots are never read before a real append.
        for slot in part.iter_mut().step_by(PAGE_SAMPLES) {
            slot.write(1);
        }
        if let Some(slot) = part.last_mut() {
            slot.write(1);
        }
        std::hint::black_box(part);
        self.touched = end;
        end < spare.len()
    }

    /// Whether the log's words carry their operations
    pub fn is_tagged(&self) -> bool {
        self.tagged
    }

    /// Make the log's words carry their operations; see [`Self::holds`]
    pub fn tag_operations(&mut self) {
        assert_eq!(self.len(), 0, "tag the ordered log before logging");
        self.tagged = true;
    }

    /// Whether a word holds a latency of `ns` of `operation`: a log without
    /// operations holds any latency of none, a tagged log any operation's
    /// latency up to [`MAX_TAGGED_NS`]
    #[inline]
    pub fn holds(&self, ns: u64, operation: Option<u8>) -> bool {
        match self.tagged {
            true => ns <= MAX_TAGGED_NS,
            false => operation.is_none(),
        }
    }

    /// Log a latency of `operation`, which [`Self::holds`]
    #[inline]
    pub fn push(&mut self, ns: u64, operation: Option<u8>) {
        debug_assert!(self.holds(ns, operation), "{ns} ns of {operation:?} is no ordered word");
        if self.active.len() == self.active.capacity() {
            self.grow();
        }
        let tag = operation.map_or(0, |index| u64::from(index) + 1);
        self.active.push(ns | tag << NS_BITS);
    }

    /// Count a latency of `operation` logged during the drain
    pub fn record_drained(&mut self, operation: Option<u8>) {
        self.drained += 1;
        if let Some(index) = operation {
            self.drained_by_operation[usize::from(index)] += 1;
        }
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
        assert_eq!(self.tagged, other.tagged, "ordered logs of one group differ in operations");
        let old = std::mem::replace(&mut self.active, other.active);
        self.save_chunk(old);
        self.previous_len += other.previous_len;
        self.previous.extend(other.previous);
        self.sent += other.sent;
        self.misses += other.misses;
        self.drained += other.drained;
        for (mine, theirs) in self.drained_by_operation.iter_mut().zip(other.drained_by_operation) {
            *mine += theirs;
        }
        self.tx_bytes += other.tx_bytes;
        self.rx_bytes += other.rx_bytes;
        self.reserve_limit = self.reserve_limit.saturating_add(other.reserve_limit);
        self.reserved += other.reserved;
        self.growths += other.growths;
    }

    /// Every logged word: a latency and its operation's tag
    fn words(&self) -> impl Iterator<Item = u64> + '_ {
        self.previous.iter().chain(std::iter::once(&self.active)).flatten().copied()
    }

    /// Every logged latency
    pub fn samples(&self) -> impl Iterator<Item = u64> + '_ {
        self.samples_of(None)
    }

    /// The logged latencies of the operation tagged `tag`, or every one if `None`
    fn samples_of(&self, tag: Option<usize>) -> impl Iterator<Item = u64> + '_ {
        self.words()
            .map(|word| split(word, self.tagged))
            .filter(move |&(word_tag, _)| tag.is_none_or(|tag| word_tag == tag))
            .map(|(_, ns)| ns)
    }

    fn with_replay<T>(&self, read: impl FnOnce(&Replay) -> T) -> T {
        let mut cached = self.replay.lock().expect("ordered latency report poisoned");
        if let Some(replay) = cached.as_ref().filter(|r| r.moments.count == self.len() as u64) {
            return read(replay);
        }
        let replay = {
            let mut moments = Moments::default();
            let mut breakdown = BreakdownStats::default();
            let mut tagged: [Moments; MAX_OPERATIONS + 1] = Default::default();
            let mut sorted = Vec::new();
            let sort_copy =
                self.len() <= self.reserve_limit && sorted.try_reserve_exact(self.len()).is_ok();
            for word in self.words() {
                let (tag, ns) = split(word, self.tagged);
                moments.record(ns);
                breakdown.record_user_service_ns(ns);
                tagged[tag].record(ns);
                if sort_copy {
                    sorted.push(ns);
                }
            }
            let mut percentiles = |tag: Option<usize>, count: u64| match sort_copy {
                true => {
                    if tag.is_some() {
                        sorted.clear();
                        sorted.extend(self.samples_of(tag));
                    }
                    sample_percentiles(&mut sorted, &RANKS)
                }
                false if count == 0 => vec![0; RANKS.len()],
                false => self.select_ranks(tag, count as usize),
            };
            let group = percentiles(None, moments.count);
            let last = tagged.iter().rposition(|moments| moments.count > 0).unwrap_or(0);
            let operations = (1..=last)
                .map(|tag| {
                    let count = tagged[tag].count;
                    (tagged[tag].clone(), percentiles(Some(tag), count))
                })
                .collect();
            Replay {
                moments,
                percentiles: group,
                breakdown: breakdown.summary(),
                operations,
            }
        };
        read(cached.insert(replay))
    }

    // Order statistics without a second full history under memory pressure.
    // Refine each zero-based rank one byte at a time. This reads the log
    // eight times and needs just 256 counters per requested percentile.
    // Only the `len` latencies of the operation tagged `tag` count, if set.
    fn select_ranks(&self, tag: Option<usize>, len: usize) -> Vec<u64> {
        debug_assert!(len > 0);
        let last = len - 1;
        let mut ranks = RANKS.map(|p| ((p * last as f64).round() as usize).min(last));
        let mut prefixes = [0u64; RANKS.len()];
        let mut mask = 0;
        for shift in (0..64).step_by(8).rev() {
            let mut counts = [[0usize; 256]; RANKS.len()];
            for ns in self.samples_of(tag) {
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
    /// The latencies of operations move to their own storage.
    pub fn into_entry(self) -> (StatsEntry, BreakdownStats) {
        let len = self.len();
        let tagged = self.tagged;
        let mut chunks = self.previous.into_iter().chain(std::iter::once(self.active));
        let mut samples = chunks.next().unwrap();
        samples.reserve_exact(len - samples.len());
        for mut chunk in chunks {
            samples.append(&mut chunk);
        }
        let mut moments = Moments::default();
        let mut breakdown = BreakdownStats::default();
        let mut operations: Vec<(Moments, Vec<u64>)> = Vec::new();
        // A word without an operation stays, as its latency
        samples.retain_mut(|word| {
            let (tag, ns) = split(*word, tagged);
            breakdown.record_user_service_ns(ns);
            if tag == 0 {
                moments.record(ns);
                *word = ns;
                return true;
            }
            if operations.len() < tag {
                operations.resize_with(tag, Default::default);
            }
            let (moments, samples) = &mut operations[tag - 1];
            moments.record(ns);
            samples.push(ns);
            false
        });
        let storage = |moments: Moments, samples: Vec<u64>| {
            let seen = samples.len() as u64;
            let reservoir = Reservoir {
                filled: Vec::new(),
                samples,
                capacity: usize::MAX,
                rate: 1.0,
                seen,
            };
            LatencyStorage {
                quantiles: Quantiles::Samples(reservoir),
                moments,
            }
        };
        let mut entry = StatsEntry::with_latency(storage(moments, samples));
        entry.request_count = len as u64 - self.drained;
        entry.rx_bytes = self.rx_bytes;
        entry.tx_bytes = self.tx_bytes;
        entry.operations = operations
            .into_iter()
            .zip(self.drained_by_operation)
            .map(|((moments, samples), drained)| OperationEntry {
                completed: moments.count,
                request_count: moments.count - drained,
                latency: storage(moments, samples),
            })
            .collect();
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

    /// Requests completed and the latency and throughput of each operation,
    /// by index, up to the last operation logged; bytes are not split by
    /// operation
    pub fn aggregate_operations(&self, duration: Duration) -> Vec<(u64, AggregatedStats)> {
        self.with_replay(|replay| {
            let drained = self.drained_by_operation.iter();
            (replay.operations.iter().zip(drained))
                .map(|((moments, percentiles), drained)| {
                    let stats = aggregate(
                        moments,
                        percentiles,
                        moments.count,
                        None,
                        moments.count - drained,
                        0,
                        0,
                        duration,
                    );
                    (moments.count, stats)
                })
                .collect()
        })
    }

    pub fn breakdown(&self) -> BreakdownSummary {
        self.with_replay(|r| r.breakdown)
    }

    pub fn counts(&self) -> RequestCounts {
        RequestCounts {
            sent: self.sent,
            misses: self.misses,
            completed: self.len() as u64,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whether every page of the log's memory is in RAM
    #[cfg(target_os = "linux")]
    fn resident(log: &OrderedTotal) -> bool {
        // SAFETY: sysconf only reads the page size
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        let memory = log.active.as_ptr_range();
        let start = memory.start as usize / page * page;
        let end = memory.start as usize + log.active.capacity() * size_of::<u64>();
        let mut pages = vec![0u8; (end - start).div_ceil(page)];
        // SAFETY: the range is the log's allocation, extended to whole pages,
        // and `pages` has a byte for each of them
        let code = unsafe { libc::mincore(start as *mut _, end - start, pages.as_mut_ptr()) };
        assert_eq!(code, 0, "{}", std::io::Error::last_os_error());
        pages.iter().all(|page| page & 1 == 1)
    }

    /// The steps leave the reservation as large as asked for, or as its
    /// limit, with every page in RAM, so that logging into it faults none in
    #[test]
    fn the_steps_complete_the_reservation() {
        let step = TOUCH_PAGES * PAGE_SAMPLES;
        for (expected, limit, reserved, steps) in [
            (0, usize::MAX, 0, 1),
            (1, usize::MAX, 1, 1),
            (step, usize::MAX, step, 1),
            (step + 1, usize::MAX, step + 1, 2),
            (129_096, usize::MAX, 129_096, 4),
            (1_000_000, 700_001, 700_001, 22),
        ] {
            let mut log = OrderedTotal::new(0, limit);
            log.reserve(expected, limit);
            let mut taken = 1;
            while log.touch() {
                taken += 1;
            }
            assert_eq!((log.usage(), taken), ((reserved, 0, 0), steps), "{expected}, {limit}");
            #[cfg(target_os = "linux")]
            assert!(reserved == 0 || resident(&log), "{expected}, {limit}");
        }
    }
}
