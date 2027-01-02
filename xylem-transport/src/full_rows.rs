//! Throwaway diagnosis: record rows of consecutive full-burst `Network::drive`
//! calls, sample their stacks, and poll the DPDK port's sysfs receive-loss
//! counter to correlate drops with long rows.
//!
//! Each worker's [`Rows`] lives inside its `stack_samples::Slot`. A row starts
//! on a drive that received a whole burst, or at most 3 frames fewer, and ends
//! on the first drive that did not (which is not part of it); only rows of two
//! or more drives are kept. Rows reaching [`SAMPLE_FROM`] drives are sampled by
//! the stack sampler thread, including between drives of the row. Every
//! [`RING_EVERY`] drives of a row the worker reads how full its RX ring is.

use crate::stack_samples::{
    add_sample, format_group, sorted_groups, Moves, Resolver, Sample, Slot, DEPTH,
};
use crate::time_ns;
use std::cell::Cell;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{compiler_fence, AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

/// Row length (consecutive full drives) at which stack sampling starts
pub(crate) const SAMPLE_FROM: u64 = 16;

/// Minimum spacing between row stack signals per worker (ns); the sampler's
/// 100 us idle sleep plus its wake-up is just above this
pub(crate) const SAMPLE_EVERY_NS: u64 = 90_000;

/// Stored row samples per worker, pre-touched up front
const ROOM: usize = 32_768;

/// Longest rows kept per worker, by drive count
const TOP: usize = 10;

/// Row length (drives) recorded in `long` spans for receive-loss correlation
const LONG: u64 = 32;

/// Pre-allocated capacity of each worker's `long` spans
const LONG_ROOM: usize = 16_384;

/// Row-length buckets reported per worker
const CLASSES: [&str; 5] = ["2-15", "16-31", "32-63", "64-127", "128+"];

/// Row lengths for which the summary relates readings and lost frames to rows
const LOSS_CLASSES: [u64; 3] = [LONG, 64, 128];

/// Target period between sysfs receive-loss counter readings
const READ_EVERY: Duration = Duration::from_millis(10);

/// Pre-allocated capacity for recorded receive-loss rises
const RISES: usize = 65_536;

/// Lookback before a loss reading for correlating it with a long row (20 ms)
const IN_ROW_LOOKBACK_NS: u64 = 20_000_000;

/// Largest loss rises printed in the summary
const LOSS_RISES: usize = 40;

/// Loss rises listed in time order, for their spacing, and how many a line has
const ALL_RISES: usize = 2_500;
const RISES_PER_LINE: usize = 500;

/// Full drives of a row from one reading of the worker's RX ring to the next: a
/// ring that was full loses at most 1,024 of its 4,096 frames in between, so it
/// always shows as 3,072 or more
const RING_EVERY: u64 = 16;

/// Pre-allocated capacity of each worker's `ring` readings
const RING_ROOM: usize = 32_768;

/// Waiting frames for which the summary relates readings and lost frames to rings
const RING_CLASSES: [u16; 3] = [1_024, 2_048, RING_FULL];

/// Waiting frames from which a ring may have been full since its last reading
const RING_FULL: u16 = 3_072;

/// Loss rises listed with every worker's drives, and how many a line has
const WORK_RISES: usize = 400;
const WORK_RISES_PER_LINE: usize = 100;

/// Most frequent row stacks logged across all workers
const STACKS: usize = 20;

/// One sample taken during a sampled row
struct RowSample {
    row: AtomicUsize,
    between: AtomicBool,
    addrs: [AtomicUsize; DEPTH],
}

/// Running or finished row of consecutive full-burst drives
#[derive(Clone, Copy, Default)]
struct Row {
    start_ns: u64,
    end_ns: u64,
    drives: u64,
    frames: u64,
    longest_ns: u64,
    /// Fast-path counters before the first drive while running; delta once finished
    moves: Moves,
}

/// Returns the frames that wait in the RX ring of a port's queue, or a negative errno
type ReadRing = fn(u16, u16) -> i32;

thread_local! {
    /// How to read this worker's RX ring, with its port and queue
    static RING: Cell<Option<(ReadRing, u16, u16)>> = const { Cell::new(None) };

    /// Worker's running row; `moves` holds counters before its first drive until finished
    static ROW: Cell<Row> = const {
        Cell::new(Row {
            start_ns: 0,
            end_ns: 0,
            drives: 0,
            frames: 0,
            longest_ns: 0,
            moves: Moves { returns: 0, exits: 0 },
        })
    };
}

/// Have this worker read the RX ring of `queue` of `port` with `read` in its rows
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp-dpdk")), allow(dead_code))]
pub(crate) fn set_ring(read: ReadRing, port: u16, queue: u16) {
    RING.set(Some((read, port, queue)));
}

/// Cumulative ntcp TCP timeout and retransmission counts
#[derive(Clone, Copy, Default)]
pub(crate) struct Tcp {
    pub timeouts: u64,
    pub retransmitted: u64,
}

/// Finished rows kept by a worker
#[derive(Default)]
struct Kept {
    /// Up to [`TOP`] longest rows by drives, most first (earlier first on a tie)
    longest: Vec<Row>,
    /// `(rows, ns)` for each bucket in [`CLASSES`]
    classes: [(u64, u64); 5],
    frames: u64,
    drives: u64,
    /// `(start_ns, end_ns, drives)` of rows with [`LONG`] or more drives
    long: Vec<(u64, u64, u64)>,
    long_lost: u64,
    /// `(ns, waiting frames)` of each reading of the RX ring, in time order
    ring: Vec<(u64, u16)>,
    ring_lost: u64,
    ring_ns: u64,
    ring_longest_ns: u64,
    /// The errno that ended the readings
    ring_error: Option<i32>,
    /// Sum over closed windows
    tcp: Tcp,
    /// Totals when the open window opened
    tcp_open: Option<Tcp>,
}

impl Kept {
    fn new() -> Self {
        // Non-zero fill touches every page up front rather than during a drive
        let mut long = vec![(1, 1, 1); LONG_ROOM];
        long.clear();
        let mut ring = vec![(1, 1); RING_ROOM];
        ring.clear();
        Self {
            longest: Vec::with_capacity(TOP),
            classes: [(0, 0); 5],
            frames: 0,
            drives: 0,
            long,
            long_lost: 0,
            ring,
            ring_lost: 0,
            ring_ns: 0,
            ring_longest_ns: 0,
            ring_error: None,
            tcp: Tcp::default(),
            tcp_open: None,
        }
    }
}

/// Insert `row` into `longest` (up to [`TOP`], most drives first, earlier first on a tie)
fn insert(longest: &mut Vec<Row>, row: Row) {
    let pos = longest.partition_point(|r| r.drives >= row.drives);
    if pos >= TOP {
        return;
    }
    if longest.len() == TOP {
        longest.pop();
    }
    longest.insert(pos, row);
}

/// Per-worker full-drive row state, cache-line isolated inside `stack_samples::Slot`
#[repr(align(128))]
pub(crate) struct Rows {
    /// Full drives of the running row, 0 outside one; written by the worker,
    /// read by the sampler thread and the signal handler
    drives: AtomicU64,
    window_start_ns: AtomicU64,
    /// Frames that all drives in windows received
    frames: AtomicU64,
    /// Start of the window's latest drive, 0 before its first
    last_start: AtomicU64,
    /// Longest time from one drive's start to the next one's since the loss
    /// reader last set it to 0
    gap_ns: AtomicU64,
    /// Whether this worker's measurement window is open
    open: AtomicBool,
    /// Rows that reached [`SAMPLE_FROM`] so far
    number: AtomicUsize,
    /// Samples taken in rows, those past [`ROOM`] included; written by the signal handler
    taken: AtomicUsize,
    /// Pre-touched sample slots filled by the signal handler
    samples: Box<[RowSample]>,
    kept: Mutex<Kept>,
}

impl Rows {
    pub(crate) fn new() -> Self {
        // Non-zero fill touches every page now rather than in the signal
        // handler (a zero fill can become calloc)
        let samples = (0..ROOM)
            .map(|_| RowSample {
                row: AtomicUsize::new(1),
                between: AtomicBool::new(true),
                addrs: std::array::from_fn(|_| AtomicUsize::new(1)),
            })
            .collect();
        Self {
            drives: AtomicU64::new(0),
            window_start_ns: AtomicU64::new(0),
            frames: AtomicU64::new(0),
            last_start: AtomicU64::new(0),
            gap_ns: AtomicU64::new(0),
            open: AtomicBool::new(false),
            number: AtomicUsize::new(0),
            taken: AtomicUsize::new(0),
            samples,
            kept: Mutex::new(Kept::new()),
        }
    }

    /// Record the measurement window's start and mark it open
    #[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
    pub(crate) fn open(&self, start_ns: u64) {
        self.window_start_ns.store(start_ns, Ordering::Relaxed);
        self.last_start.store(0, Ordering::Relaxed);
        self.open.store(true, Ordering::Release);
    }

    /// Count a drive from `start` to `now` that received `received` frames;
    /// `before` are the fast-path counters read at the drive's start
    #[inline]
    pub(crate) fn count(&self, start: u64, now: u64, received: usize, full: bool, before: Moves) {
        if received != 0 {
            let frames = self.frames.load(Ordering::Relaxed);
            self.frames.store(frames + received as u64, Ordering::Relaxed);
        }
        let last_start = self.last_start.load(Ordering::Relaxed);
        self.last_start.store(start, Ordering::Relaxed);
        let gap_ns = start.saturating_sub(last_start);
        if last_start != 0 && gap_ns > self.gap_ns.load(Ordering::Relaxed) {
            self.gap_ns.store(gap_ns, Ordering::Relaxed);
        }
        let drives = self.drives.load(Ordering::Relaxed);
        if !full {
            if drives != 0 {
                self.finish(before);
            }
            return;
        }
        let mut row = if drives == 0 {
            Row {
                start_ns: start,
                moves: before,
                ..Row::default()
            }
        } else {
            ROW.get()
        };
        row.end_ns = now;
        row.drives += 1;
        row.frames += received as u64;
        row.longest_ns = row.longest_ns.max(now.saturating_sub(start));
        ROW.set(row);
        if row.drives == SAMPLE_FROM {
            let number = self.number.load(Ordering::Relaxed);
            self.number.store(number + 1, Ordering::Relaxed);
        }
        compiler_fence(Ordering::SeqCst);
        self.drives.store(row.drives, Ordering::Relaxed);
        if row.drives % RING_EVERY == 0 {
            self.read_ring();
        }
    }

    /// Record how many frames wait in this worker's RX ring
    #[cold]
    #[inline(never)]
    fn read_ring(&self) {
        let Some((read, port, queue)) = RING.get() else {
            return;
        };
        let before_ns = time_ns();
        let waiting = read(port, queue);
        let ns = time_ns().saturating_sub(before_ns);
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        if waiting < 0 {
            kept.ring_error = Some(-waiting);
            RING.set(None);
            return;
        }
        if kept.ring.len() < RING_ROOM {
            kept.ring.push((before_ns, waiting as u16));
        } else {
            kept.ring_lost += 1;
        }
        kept.ring_ns += ns;
        kept.ring_longest_ns = kept.ring_longest_ns.max(ns);
    }

    /// What the worker did since the loss reader's last call, which left its
    /// total of frames in `seen`
    fn work_since(&self, seen: &mut u64) -> Work {
        let frames = self.frames.load(Ordering::Relaxed);
        let new = frames - std::mem::replace(seen, frames);
        // A gap that the worker compares with the old value just before this
        // swap is lost; that is at most one per reading
        let gap_ns = self.gap_ns.swap(0, Ordering::Relaxed);
        Work {
            frames: new as u32,
            gap_us: (gap_ns / 1_000) as u32,
        }
    }

    /// Mark the window closed and finish any running row
    pub(crate) fn close(&self, before: Moves) {
        self.open.store(false, Ordering::Release);
        if self.drives.load(Ordering::Relaxed) != 0 {
            self.finish(before);
        }
    }

    /// Record ntcp's TCP totals when the window opens
    #[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
    pub(crate) fn tcp_open(&self, now: Tcp) {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.tcp_open = Some(now);
    }

    /// Add ntcp's TCP counts over the closing window
    #[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
    pub(crate) fn tcp_close(&self, now: Tcp) {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(open) = kept.tcp_open.take() {
            kept.tcp.timeouts += now.timeouts - open.timeouts;
            kept.tcp.retransmitted += now.retransmitted - open.retransmitted;
        }
    }

    /// End the running row and record it if it had at least two full drives
    #[cold]
    #[inline(never)]
    fn finish(&self, before: Moves) {
        self.drives.store(0, Ordering::Relaxed);
        let mut row = ROW.get();
        if row.drives < 2 {
            return;
        }
        row.moves = before.since(row.moves);
        let ns = row.end_ns.saturating_sub(row.start_ns);
        let class = match row.drives {
            2..=15 => 0,
            16..=31 => 1,
            32..=63 => 2,
            64..=127 => 3,
            _ => 4,
        };
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.classes[class].0 += 1;
        kept.classes[class].1 += ns;
        kept.frames += row.frames;
        kept.drives += row.drives;
        if row.drives >= LONG {
            if kept.long.len() < LONG_ROOM {
                kept.long.push((row.start_ns, row.end_ns, row.drives));
            } else {
                kept.long_lost += 1;
            }
        }
        insert(&mut kept.longest, row);
    }

    /// Whether the worker is currently in a row long enough to sample
    #[inline]
    pub(crate) fn sampled(&self) -> bool {
        self.drives.load(Ordering::Relaxed) >= SAMPLE_FROM
    }

    /// Claim a sample slot in the running row; async-signal-safe (atomics only)
    pub(crate) fn next_sample(&self, between: bool) -> Option<&[AtomicUsize; DEPTH]> {
        if !self.sampled() {
            return None;
        }
        let n = self.taken.load(Ordering::Relaxed);
        self.taken.store(n + 1, Ordering::Relaxed);
        if n >= ROOM {
            return None;
        }
        let sample = &self.samples[n];
        sample.row.store(self.number.load(Ordering::Relaxed), Ordering::Relaxed);
        sample.between.store(between, Ordering::Relaxed);
        Some(&sample.addrs)
    }
}

/// Path to the DPDK port's sysfs receive-loss counter, or the error finding it
static LOSS_FILE: OnceLock<Result<PathBuf, String>> = OnceLock::new();

/// Record the DPDK port's sysfs receive-loss counter file; the first call wins
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp-dpdk")), allow(dead_code))]
pub(crate) fn set_loss_file(file: io::Result<PathBuf>) {
    let _ = LOSS_FILE.set(file.map_err(|e| e.to_string()));
}

/// One observed increase in the receive-loss counter
#[derive(Clone, Copy)]
struct Rise {
    from_ns: u64,
    at_ns: u64,
    frames: u64,
}

/// What a worker did from one loss reading to the next
#[derive(Clone, Copy, Default)]
struct Work {
    frames: u32,
    gap_us: u32,
}

/// Readings of the DPDK port's sysfs receive-loss counter during the run
pub(crate) struct Losses {
    file: String,
    readings: u64,
    /// Start and end of each reading, for how many fall in rows by chance
    times: Vec<(u64, u64)>,
    first_ns: u64,
    last_ns: u64,
    longest_read_ns: u64,
    rises: Vec<Rise>,
    /// For each of the first [`ALL_RISES`] rises, every worker's work up to its
    /// reading and up to the reading before, in the order of the slots
    work: Vec<[Work; 2]>,
    more_rises: u64,
    more_frames: u64,
    error: Option<String>,
}

impl Losses {
    fn new(workers: usize) -> Self {
        // Non-zero fill touches every page up front
        let mut rises = vec![Rise { from_ns: 1, at_ns: 1, frames: 1 }; RISES];
        rises.clear();
        let mut work = vec![[Work { frames: 1, gap_us: 1 }; 2]; ALL_RISES * workers];
        work.clear();
        Self {
            file: String::new(),
            readings: 0,
            times: Vec::new(),
            first_ns: 0,
            last_ns: 0,
            longest_read_ns: 0,
            rises,
            work,
            more_rises: 0,
            more_frames: 0,
            error: None,
        }
    }

    /// Empty readings carrying `message` as the failure reason
    pub(crate) fn error(message: impl Into<String>) -> Self {
        Self {
            error: Some(message.into()),
            ..Self::new(0)
        }
    }
}

/// Open the configured receive-loss file once, storing any error in `losses`
fn open_loss_file(losses: &mut Losses) -> Option<File> {
    let path = match LOSS_FILE.get() {
        Some(Ok(path)) => path,
        Some(Err(err)) => {
            losses.error = Some(err.clone());
            return None;
        }
        None => {
            losses.error = Some("no DPDK port".to_string());
            return None;
        }
    };
    losses.file = path.display().to_string();
    match File::open(path) {
        Ok(file) => Some(file),
        Err(e) => {
            losses.error = Some(format!("open {}: {e}", losses.file));
            None
        }
    }
}

/// Take one reading from `file`, updating `losses` and `last`; returns `false` on error
fn read_loss(file: &File, losses: &mut Losses, last: &mut u64) -> bool {
    let mut buf = [0u8; 32];
    let from = time_ns();
    let read = file.read_at(&mut buf, 0);
    let at = time_ns();
    let n = match read {
        Ok(n) => n,
        Err(e) => {
            losses.error = Some(format!("read {}: {e}", losses.file));
            return false;
        }
    };
    let value = match std::str::from_utf8(&buf[..n])
        .map_err(|e| e.to_string())
        .and_then(|text| text.trim().parse::<u64>().map_err(|e| e.to_string()))
    {
        Ok(value) => value,
        Err(e) => {
            losses.error = Some(format!("parse {}: {e}", losses.file));
            return false;
        }
    };
    if losses.readings == 0 {
        losses.first_ns = at;
    } else if value < *last {
        losses.error = Some(format!("{}: went back from {} to {value}", losses.file, *last));
        return false;
    } else if value > *last {
        let frames = value - *last;
        if losses.rises.len() < RISES {
            losses.rises.push(Rise { from_ns: from, at_ns: at, frames });
        } else {
            losses.more_rises += 1;
            losses.more_frames += frames;
        }
    }
    *last = value;
    losses.readings += 1;
    losses.times.push((from, at));
    losses.last_ns = at;
    losses.longest_read_ns = losses.longest_read_ns.max(at.saturating_sub(from));
    true
}

/// Poll the sysfs receive-loss counter while any worker's window is open
pub(crate) fn watch(slots: &[Slot], stop: &AtomicBool) -> Losses {
    let mut losses = Losses::new(slots.len());
    let mut seen = vec![0u64; slots.len()];
    let mut work = vec![[Work::default(); 2]; slots.len()];
    let mut file: Option<File> = None;
    let mut last = 0u64;
    let mut open = false;
    loop {
        let started = Instant::now();
        let stopping = stop.load(Ordering::Relaxed);
        let was_open = std::mem::replace(
            &mut open,
            slots.iter().any(|slot| slot.rows.open.load(Ordering::Acquire)),
        );
        if open || was_open {
            if file.is_none() {
                let Some(opened) = open_loss_file(&mut losses) else {
                    return losses;
                };
                file = Some(opened);
            }
            if let Some(f) = &file {
                let rises = losses.rises.len();
                if !read_loss(f, &mut losses, &mut last) {
                    return losses;
                }
                for ((work, seen), slot) in work.iter_mut().zip(&mut seen).zip(slots) {
                    *work = [slot.rows.work_since(seen), work[0]];
                }
                if losses.rises.len() > rises && rises < ALL_RISES {
                    losses.work.extend_from_slice(&work);
                }
            }
        }
        if stopping {
            return losses;
        }
        thread::sleep(READ_EVERY.saturating_sub(started.elapsed()));
    }
}

/// Formatted `full_rows` log lines and row stack groups for `stack_samples::log`
pub(crate) struct Report {
    /// Header, per-worker summaries, per-worker longest rows, and losses lines
    pub lines: Vec<String>,
    /// Top [`STACKS`] row stacks as `(samples, formatted line)`
    pub stacks: Vec<(usize, String)>,
    /// Row stack groups beyond the top [`STACKS`] and their total samples
    pub tail_groups: usize,
    pub tail_samples: usize,
}

fn signed_offset(t: u64, origin: u64) -> i64 {
    t as i64 - origin as i64
}

/// Whether a worker was in one of `long_spans` in the lookback before a
/// reading that took from `from_ns` to `at_ns`
fn in_row(long_spans: &[Vec<(u64, u64)>], from_ns: u64, at_ns: u64) -> bool {
    let min_end = from_ns.saturating_sub(IN_ROW_LOOKBACK_NS);
    long_spans.iter().any(|spans| {
        let i = spans.partition_point(|&(_, end)| end < min_end);
        spans.get(i).is_some_and(|&(start, _)| start <= at_ns)
    })
}

/// Most frames that waited at one of a worker's `ring` readings in the lookback
/// before a loss reading that took from `from_ns` to `at_ns`
fn most_waiting(ring: &[(u64, u16)], from_ns: u64, at_ns: u64) -> Option<u16> {
    let first = ring.partition_point(|&(ns, _)| ns < from_ns.saturating_sub(IN_ROW_LOOKBACK_NS));
    let end = ring.partition_point(|&(ns, _)| ns <= at_ns);
    ring[first..end].iter().map(|&(_, waiting)| waiting).max()
}

/// The fullest RX ring that a worker read before `rise`, and the next fullest
/// if that one may have been full too
fn format_rings(per_slot: &[(&Slot, Kept)], rise: &Rise, origin: u64) -> String {
    let mut rings: Vec<(u16, usize)> = per_slot
        .iter()
        .filter_map(|(slot, kept)| {
            let most = most_waiting(&kept.ring, rise.from_ns, rise.at_ns)?;
            Some((most, slot.thread_id))
        })
        .collect();
    rings.sort_by_key(|&(waiting, _)| std::cmp::Reverse(waiting));
    let offset_ms = signed_offset(rise.at_ns, origin) / 1_000_000;
    let Some((waiting, thread)) = rings.first() else {
        return format!("{offset_ms}:-");
    };
    let mut entry = format!("{offset_ms}:{thread}/{waiting}");
    if let Some((waiting, thread)) = rings.get(1).filter(|&&(waiting, _)| waiting >= RING_FULL) {
        write!(entry, "+{thread}/{waiting}").unwrap();
    }
    entry
}

/// Every worker's work up to the reading of `rise` and up to the one before
fn format_work(rise: &Rise, work: &[[Work; 2]], origin: u64) -> String {
    let workers = work
        .iter()
        .map(|[now, before]| {
            format!("{}/{}/{}/{}", now.frames, now.gap_us, before.frames, before.gap_us)
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("{}:{workers}", signed_offset(rise.at_ns, origin) / 1_000_000)
}

/// Build all `full_rows` log lines once every worker and background thread has joined
pub(crate) fn report(slots: &[Slot], losses: Option<Losses>, resolver: &mut Resolver) -> Report {
    let mut lines = Vec::new();
    lines.push(format!(
        "full_rows sample_from={SAMPLE_FROM} sample_every_us=100 depth={DEPTH} room={ROOM} \
         (a row: 2 or more drives in sequence that each received a whole burst, or at most 3 \
         frames fewer; the drive that ends it is not in it; offsets are from the window's start; \
         ns: from its first drive's start to its last one's end; returns, exits: up to the start of \
         the drive that ended it; between_drives: samples taken outside Network::drive; \
         timeouts, retransmitted_segments: ntcp's counts within the window)"
    ));

    let per_slot: Vec<(&Slot, Kept)> = slots
        .iter()
        .map(|slot| {
            let mut guard = slot.rows.kept.lock().unwrap_or_else(PoisonError::into_inner);
            (slot, std::mem::take(&mut *guard))
        })
        .collect();

    for (slot, kept) in &per_slot {
        let rows: u64 = kept.classes.iter().map(|&(r, _)| r).sum();
        let ns: u64 = kept.classes.iter().map(|&(_, n)| n).sum();
        let by_drives = CLASSES
            .iter()
            .zip(kept.classes)
            .map(|(name, (r, n))| format!("{name}:{r}/{n}"))
            .collect::<Vec<_>>()
            .join(",");
        let taken = slot.rows.taken.load(Ordering::Relaxed);
        let stored = taken.min(ROOM);
        let between_drives = slot.rows.samples[..stored]
            .iter()
            .filter(|s| s.between.load(Ordering::Relaxed))
            .count();
        let lost_samples = taken - stored;
        let tcp = if kept.tcp_open.is_some() {
            "timeouts=unknown retransmitted_segments=unknown".to_string()
        } else {
            format!(
                "timeouts={} retransmitted_segments={}",
                kept.tcp.timeouts, kept.tcp.retransmitted,
            )
        };
        let ring_max = kept.ring.iter().map(|&(_, waiting)| waiting).max().unwrap_or(0);
        let mut by_waiting = [0u64; 4];
        for &(_, waiting) in &kept.ring {
            by_waiting[usize::from(waiting / 1_024).min(3)] += 1;
        }
        let [to_1023, to_2047, to_3071, more] = by_waiting;
        let mut line = format!(
            "full_rows thread={} {tcp} rows={rows} drives={} frames={} ns={ns} \
             rows_by_drives={by_drives} samples={stored} between_drives={between_drives} \
             lost_samples={lost_samples} ring_reads={} ring_lost={} ring_max={ring_max} \
             ring_by_waiting=0-1023:{to_1023},1024-2047:{to_2047},2048-3071:{to_3071},\
             3072+:{more} ring_read_ns={} ring_longest_read_ns={}",
            slot.thread_id,
            kept.drives,
            kept.frames,
            kept.ring.len(),
            kept.ring_lost,
            kept.ring_ns,
            kept.ring_longest_ns,
        );
        if let Some(errno) = kept.ring_error {
            write!(line, " ring_error={errno}").unwrap();
        }
        lines.push(line);
    }

    for (slot, kept) in &per_slot {
        if kept.longest.is_empty() {
            continue;
        }
        let window_start_ns = slot.rows.window_start_ns.load(Ordering::Relaxed);
        let entries = kept
            .longest
            .iter()
            .map(|row| {
                format!(
                    "{}/{}/{}/{}/{}/{}/{}",
                    row.start_ns.saturating_sub(window_start_ns),
                    row.drives,
                    row.frames,
                    row.end_ns.saturating_sub(row.start_ns),
                    row.longest_ns,
                    row.moves.returns,
                    row.moves.exits,
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        lines.push(format!(
            "full_rows thread={} \
             longest=start_offset_ns/drives/frames/ns/longest_drive_ns/returns/exits {entries}",
            slot.thread_id,
        ));
    }

    match losses {
        None => lines.push("full_rows losses none: no CPU is free of workers".to_string()),
        Some(losses) if losses.readings == 0 => {
            let reason = losses.error.as_deref().unwrap_or("no window was open");
            lines.push(format!("full_rows losses none: {reason}"));
        }
        Some(losses) => {
            let origin = slots
                .iter()
                .map(|slot| slot.rows.window_start_ns.load(Ordering::Relaxed))
                .filter(|&t| t != 0)
                .min()
                .unwrap_or(0);
            let spans_from = |least: u64| -> Vec<Vec<(u64, u64)>> {
                let spans = |kept: &Kept| {
                    let long = kept.long.iter().filter(|&&(_, _, drives)| drives >= least);
                    long.map(|&(start, end, _)| (start, end)).collect()
                };
                per_slot.iter().map(|(_, kept)| spans(kept)).collect()
            };
            let long_spans = spans_from(LONG);
            let related = |spans: &[Vec<(u64, u64)>]| {
                let readings =
                    losses.times.iter().filter(|&&(from, at)| in_row(spans, from, at)).count();
                let hit = losses.rises.iter().filter(|r| in_row(spans, r.from_ns, r.at_ns));
                format!("{readings}/{}", hit.map(|r| r.frames).sum::<u64>())
            };
            let by_row_drives = LOSS_CLASSES
                .map(|least| format!("{least}+:{}", related(&spans_from(least))))
                .join(",");
            let by_ring_waiting = RING_CLASSES
                .map(|least| {
                    // A ring reading is a span without length
                    let points = |kept: &Kept| {
                        let ring = kept.ring.iter().filter(|&&(_, waiting)| waiting >= least);
                        ring.map(|&(ns, _)| (ns, ns)).collect()
                    };
                    let points: Vec<_> = per_slot.iter().map(|(_, kept)| points(kept)).collect();
                    format!("{least}+:{}", related(&points))
                })
                .join(",");
            let long_rows_lost: u64 = per_slot.iter().map(|(_, kept)| kept.long_lost).sum();

            let mut in_row_rises = 0u64;
            let mut in_row_frames = 0u64;
            let mut other_rises = 0u64;
            let mut other_frames = 0u64;
            let mut classified: Vec<(Rise, bool)> = losses
                .rises
                .iter()
                .copied()
                .map(|rise| {
                    let hit = in_row(&long_spans, rise.from_ns, rise.at_ns);
                    if hit {
                        in_row_rises += 1;
                        in_row_frames += rise.frames;
                    } else {
                        other_rises += 1;
                        other_frames += rise.frames;
                    }
                    (rise, hit)
                })
                .collect();

            let rises = in_row_rises + other_rises + losses.more_rises;
            let frames = in_row_frames + other_frames + losses.more_frames;
            let mut line = format!(
                "full_rows losses file={} readings={} first_offset_ns={} last_offset_ns={} \
                 longest_read_ns={} rises={rises} frames={frames} in_row_rises={in_row_rises} \
                 in_row_frames={in_row_frames} other_rises={other_rises} \
                 other_frames={other_frames} unclassified_frames={} \
                 long_rows_lost={long_rows_lost} by_row_drives={by_row_drives} \
                 by_ring_waiting={by_ring_waiting} (in_row: a worker \
                 was in a row of {LONG} or more drives in the 20 ms before the reading; \
                 by_row_drives: row length:readings in such a row/frames lost in them, where the \
                 share of all readings is what chance alone would give; by_ring_waiting: the \
                 same for a worker that read at least so many frames waiting in its RX ring in \
                 those 20 ms)",
                losses.file,
                losses.readings,
                signed_offset(losses.first_ns, origin),
                signed_offset(losses.last_ns, origin),
                losses.longest_read_ns,
                losses.more_frames,
            );
            if let Some(error) = &losses.error {
                write!(line, " error={error}").unwrap();
            }
            lines.push(line);

            if !classified.is_empty() {
                classified.sort_by(|(a, _), (b, _)| {
                    b.frames.cmp(&a.frames).then_with(|| a.at_ns.cmp(&b.at_ns))
                });
                let entries = classified
                    .iter()
                    .take(LOSS_RISES)
                    .map(|&(rise, hit)| {
                        let kind = if hit { "row" } else { "other" };
                        format!("{}:{}:{kind}", signed_offset(rise.at_ns, origin), rise.frames)
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                lines.push(format!("full_rows loss_rises offset_ns:frames:row|other {entries}"));

                let listed = &losses.rises[..losses.rises.len().min(ALL_RISES)];
                let omitted = losses.rises.len() - listed.len();
                for part in listed.chunks(RISES_PER_LINE) {
                    let entries = part
                        .iter()
                        .map(|r| {
                            format!("{}:{}", signed_offset(r.at_ns, origin) / 1_000_000, r.frames)
                        })
                        .collect::<Vec<_>>()
                        .join(",");
                    lines.push(format!(
                        "full_rows all_rises omitted={omitted} offset_ms:frames {entries}"
                    ));
                }

                for part in listed.chunks(RISES_PER_LINE) {
                    let entries = part
                        .iter()
                        .map(|r| format_rings(&per_slot, r, origin))
                        .collect::<Vec<_>>()
                        .join(",");
                    lines.push(format!("full_rows rise_rings offset_ms:thread/waiting {entries}"));
                }

                let listed = &listed[..listed.len().min(WORK_RISES)];
                let omitted = losses.rises.len() - listed.len();
                let threads =
                    slots.iter().map(|slot| slot.thread_id.to_string()).collect::<Vec<_>>();
                let mut threads = format!("threads={} ", threads.join(","));
                let line_work = losses.work.chunks(WORK_RISES_PER_LINE * slots.len());
                for (part, work) in listed.chunks(WORK_RISES_PER_LINE).zip(line_work) {
                    let entries = part
                        .iter()
                        .zip(work.chunks(slots.len()))
                        .map(|(r, work)| format_work(r, work, origin))
                        .collect::<Vec<_>>()
                        .join(";");
                    lines.push(format!(
                        "full_rows rise_workers {threads}omitted={omitted} \
                         offset_ms:frames/gap_us/frames_before/gap_us_before {entries}"
                    ));
                    threads.clear();
                }
            }
        }
    }

    let mut all_groups = HashMap::new();
    for (worker, slot) in slots.iter().enumerate() {
        let stored = slot.rows.taken.load(Ordering::Relaxed).min(ROOM);
        for sample in &slot.rows.samples[..stored] {
            let row = sample.row.load(Ordering::Relaxed);
            let addrs: Sample = std::array::from_fn(|i| sample.addrs[i].load(Ordering::Relaxed));
            add_sample(&mut all_groups, &addrs, (worker, row), resolver);
        }
    }
    let groups = sorted_groups(all_groups);
    let stacks: Vec<(usize, String)> = groups
        .iter()
        .take(STACKS)
        .enumerate()
        .map(|(i, (callers, group))| {
            let formatted = format_group(callers, group, resolver);
            let line = format!(
                "full_rows stack rank={} samples={} rows={} {formatted}",
                i + 1,
                group.samples,
                group.drives,
            );
            (group.samples, line)
        })
        .collect();
    let tail_groups = groups.len() - stacks.len();
    let tail_samples: usize = groups[stacks.len()..].iter().map(|(_, g)| g.samples).sum();

    Report { lines, stacks, tail_groups, tail_samples }
}
