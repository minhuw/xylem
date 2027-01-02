//! Throwaway diagnosis: record `Network::drive` calls longer than [`KEEP_NS`],
//! their fast-path moves, and stack samples taken while they ran, and log them
//! once all workers have joined.
//!
//! When a CPU is free of workers, a background sampler thread polls each
//! worker's cache-line-isolated `start_ns` and sends `SIGPROF` via `tgkill`
//! while a drive exceeds [`FIRST_NS`]. The signal handler records `RIP`, an
//! optional leaf caller from `RSP`, and the frame-pointer chain from `RBP` into
//! a pre-touched per-drive scratch buffer. Drives longer than [`KEEP_NS`] copy
//! their samples out into the worker's kept state (up to [`ROOM`] samples for
//! stack grouping, plus all of each top-[`DRIVES`] longest and longest small
//! drive's samples) and record their fast-path graduations and exits; shorter
//! drives reset `taken` to 0 without touching the sampler thread.
//!
//! Each worker's [`Slot`] also tracks rows of consecutive full-burst drives
//! (`full_rows::Rows`), which the same sampler thread and signal handler sample
//! at ~100 us intervals, including between drives of a row. When a CPU is free,
//! a second thread polls the DPDK port's sysfs receive-loss counter while any
//! window is open and correlates rises with long rows at log time.

use crate::full_rows::{self, Losses, Rows, Tcp, SAMPLE_EVERY_NS};
use crate::time_ns;
use std::cell::Cell;
use std::collections::HashMap;
use std::ffi::{CStr, OsStr};
use std::io;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{
    compiler_fence, AtomicBool, AtomicI32, AtomicU64, AtomicU8, AtomicUsize, Ordering,
};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// A drive is sampled once it has run longer than this (ns)
const FIRST_NS: u64 = 300_000;

/// Samples and drive record are kept only for drives longer than this (ns)
const KEEP_NS: u64 = 1_000_000;

/// Sampler sleep while no drive is past [`FIRST_NS`]
const IDLE: Duration = Duration::from_micros(100);

/// Sampler sleep while at least one drive is past [`FIRST_NS`]; waking and
/// signalling add about 12 us to it
const EVERY: Duration = Duration::from_micros(30);

/// Maximum addresses stored per sample
pub(crate) const DEPTH: usize = 32;

/// Stored samples per worker for process-wide stack grouping
const ROOM: usize = 16_384;

/// Samples of one running drive held in the scratch buffer
const SCRATCH: usize = 512;

/// Maximum received frames of a small slow drive kept in its own top list
const SMALL_FRAMES: usize = 2;

/// Largest caller groups logged across the process
const STACKS: usize = 30;

/// Most frequent leaf addresses logged per group
const LEAVES: usize = 8;

/// Longest slow drives logged across the process
const DRIVES: usize = 10;

/// Cap on bytes logged by `log` before omitting further stack lines
const LOG_BYTES: usize = 38_000;

/// Cap on total bytes logged by `log` before omitting further `full_rows` stack lines
const ALL_BYTES: usize = 59_000;

/// Approximate bytes tracing adds to each log line
const LOG_PREFIX_BYTES: usize = 110;

/// Signal sent to worker threads to take a stack sample
const SIGNAL: libc::c_int = libc::SIGPROF;

/// Bit flags in `Slot::want` telling the signal handler what to sample
const SLOW: u8 = 1;
const ROW: u8 = 2;

/// Innermost address first, terminated by 0 if shorter than [`DEPTH`]
pub(crate) type Sample = [usize; DEPTH];

unsafe extern "C" {
    static __executable_start: u8;
    static etext: u8;
}

/// Program load address and end of its text segment
#[inline]
fn text_range() -> Range<usize> {
    // Linker symbols bracketing the executable's text; only their addresses are taken.
    (&raw const __executable_start).addr()..(&raw const etext).addr()
}

/// A network's graduations to ntcp's fast path so far and its exits from it
#[derive(Clone, Copy, Default)]
pub(crate) struct Moves {
    pub returns: u64,
    pub exits: u64,
}

impl Moves {
    pub(crate) fn since(self, before: Self) -> Self {
        Self {
            returns: self.returns - before.returns,
            exits: self.exits - before.exits,
        }
    }

    fn add(&mut self, other: Self) {
        self.returns += other.returns;
        self.exits += other.exits;
    }
}

/// Running drive's start time on its own cache line (0 between drives)
#[repr(align(128))]
struct Line(AtomicU64);

/// Record of one kept slow drive
#[derive(Clone)]
struct Drive {
    offset_ns: u64,
    ns: u64,
    received: usize,
    /// Fast-path moves during the drive; `None` if it failed and its counters were not read
    moves: Option<Moves>,
    samples: Vec<Sample>,
}

/// What a worker keeps of its slow drives
#[derive(Default)]
struct Kept {
    drives: usize,
    small_drives: usize,
    unsampled: usize,
    lost: usize,
    ns: u64,
    received: usize,
    moves: Moves,
    /// Slow drives bucketed by fast-path returns: 0, 1, 2-15, 16-47, 48+
    by_returns: [usize; 5],
    /// Slow drives whose fast-path counters were not read
    unknown: usize,
    /// `(drive number, sample)` of up to [`ROOM`] samples
    samples: Vec<(usize, Sample)>,
    /// Up to [`DRIVES`] longest slow drives, longest first
    longest: Vec<Drive>,
    /// Up to [`DRIVES`] longest slow drives with at most [`SMALL_FRAMES`] frames, longest first
    longest_small: Vec<Drive>,
}

impl Kept {
    fn new() -> Self {
        // Non-zero fill touches every page up front rather than during a drive
        let mut samples = vec![(1, [1; DEPTH]); ROOM];
        samples.clear();
        Self {
            samples,
            longest: Vec::with_capacity(DRIVES),
            longest_small: Vec::with_capacity(DRIVES),
            ..Self::default()
        }
    }

    fn add(&mut self, drive: &Drive, lost: usize) {
        let number = self.drives;
        self.drives += 1;
        let small = drive.received <= SMALL_FRAMES;
        if small {
            self.small_drives += 1;
        }
        if drive.samples.is_empty() {
            self.unsampled += 1;
        }
        self.ns += drive.ns;
        self.received += drive.received;
        match drive.moves {
            Some(moves) => {
                self.moves.add(moves);
                let bucket = match moves.returns {
                    0 => 0,
                    1 => 1,
                    2..=15 => 2,
                    16..=47 => 3,
                    _ => 4,
                };
                self.by_returns[bucket] += 1;
            }
            None => self.unknown += 1,
        }
        let keep = drive.samples.len().min(ROOM.saturating_sub(self.samples.len()));
        for &sample in &drive.samples[..keep] {
            self.samples.push((number, sample));
        }
        self.lost += drive.samples.len() - keep + lost;
        insert(&mut self.longest, drive);
        if small {
            insert(&mut self.longest_small, drive);
        }
    }
}

/// Put a clone of `drive` into `longest` (up to [`DRIVES`], longest first) if it belongs there
fn insert(longest: &mut Vec<Drive>, drive: &Drive) {
    let pos = longest.partition_point(|d| d.ns >= drive.ns);
    if pos >= DRIVES {
        return;
    }
    if longest.len() == DRIVES {
        longest.pop();
    }
    longest.insert(pos, drive.clone());
}

/// Per-worker sampling state, leaked so a late signal never sees freed memory
pub struct Slot {
    start_ns: Line,
    pub(crate) rows: Rows,
    pub(crate) thread_id: usize,
    tid: AtomicI32,
    stack_top: AtomicUsize,
    /// Bits [`SLOW`] and [`ROW`]: what the sampler asks of the next signal
    want: AtomicU8,
    /// Samples taken during the running drive (including those past [`SCRATCH`]);
    /// written by the signal handler
    taken: AtomicUsize,
    /// Running drive's samples: innermost address first, terminated by 0 if shorter than [`DEPTH`]
    scratch: Box<[[AtomicUsize; DEPTH]]>,
    kept: Mutex<Kept>,
}

impl Slot {
    fn new(thread_id: usize) -> Self {
        // Non-zero fill touches every page now rather than in the signal
        // handler (a zero fill can become calloc)
        let scratch = (0..SCRATCH).map(|_| std::array::from_fn(|_| AtomicUsize::new(1))).collect();
        Self {
            start_ns: Line(AtomicU64::new(0)),
            rows: Rows::new(),
            thread_id,
            tid: AtomicI32::new(0),
            stack_top: AtomicUsize::new(0),
            want: AtomicU8::new(0),
            taken: AtomicUsize::new(0),
            scratch,
            kept: Mutex::new(Kept::new()),
        }
    }

    /// Record the calling worker thread's TID, stack top, and slot pointer
    pub fn attach(&'static self) {
        // SAFETY: gettid takes no arguments and always succeeds on Linux.
        let tid = unsafe { libc::syscall(libc::SYS_gettid) } as i32;
        let mut attr = MaybeUninit::<libc::pthread_attr_t>::uninit();
        // SAFETY: pthread_getattr_np initializes `attr` for the calling thread.
        let rc = unsafe { libc::pthread_getattr_np(libc::pthread_self(), attr.as_mut_ptr()) };
        assert_eq!(rc, 0, "pthread_getattr_np failed: {rc}");
        let mut base = std::ptr::null_mut();
        let mut size = 0;
        // SAFETY: `attr` is initialized and `base`/`size` are writable.
        let rc = unsafe { libc::pthread_attr_getstack(attr.as_ptr(), &mut base, &mut size) };
        // SAFETY: `attr` was initialized by pthread_getattr_np and is not used again.
        unsafe { libc::pthread_attr_destroy(attr.as_mut_ptr()) };
        assert_eq!(rc, 0, "pthread_attr_getstack failed: {rc}");
        self.stack_top.store(base.addr().saturating_add(size), Ordering::Release);
        SLOT.set(Some(self));
        self.tid.store(tid, Ordering::Release);
    }
}

thread_local! {
    /// Worker's own slot: const-initialized with no Drop so the signal handler may read it
    static SLOT: Cell<Option<&'static Slot>> = const { Cell::new(None) };
    /// Fast-path counters at the start of the running drive
    static BEFORE: Cell<Moves> = const { Cell::new(Moves { returns: 0, exits: 0 }) };
}

/// Background sampler and loss-reader threads (when a CPU is free for them)
/// and their leaked per-worker slots
pub struct Sampler {
    slots: &'static [Slot],
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    losses: Option<JoinHandle<Losses>>,
}

impl Sampler {
    /// Start sampling workers `thread_ids` from threads pinned to `cpus`
    pub fn start(thread_ids: &[usize], cpus: &[usize]) -> Self {
        let slots: Box<[Slot]> = thread_ids.iter().copied().map(Slot::new).collect();
        let slots: &'static [Slot] = Box::leak(slots);
        let stop = Arc::new(AtomicBool::new(false));
        let (thread, losses) = if cpus.is_empty() {
            tracing::error!(
                "stack_samples: no CPU is free of workers, so slow drives are recorded without \
                 stacks"
            );
            (None, None)
        } else {
            install_handler();
            let sampler_stop = Arc::clone(&stop);
            let sampler_cpus = cpus.to_vec();
            let thread = thread::Builder::new()
                .name("stack-sampler".to_string())
                .spawn(move || sampler_loop(slots, &sampler_stop, &sampler_cpus))
                .expect("spawn stack sampler thread");
            let loss_stop = Arc::clone(&stop);
            let loss_cpus = cpus.to_vec();
            let losses = thread::Builder::new()
                .name("loss-reader".to_string())
                .spawn(move || {
                    pin(&loss_cpus);
                    full_rows::watch(slots, &loss_stop)
                })
                .expect("spawn loss reader thread");
            tracing::info!(
                "stack_samples cpus={cpus:?} first_ns={FIRST_NS} keep_ns={KEEP_NS} idle_us={} \
                 every_us={} depth={DEPTH} room={ROOM}",
                IDLE.as_micros(),
                EVERY.as_micros(),
            );
            (Some(thread), Some(losses))
        };
        Self { slots, stop, thread, losses }
    }

    /// Slot for worker index `i`
    pub fn slot(&self, i: usize) -> &'static Slot {
        &self.slots[i]
    }

    /// Stop the sampler and loss reader, join them, and log collected drives,
    /// rows, losses, and samples; call once every worker thread has been joined
    pub fn finish(self) {
        self.stop.store(true, Ordering::Relaxed);
        if self.thread.is_some_and(|thread| thread.join().is_err()) {
            tracing::error!("stack_samples: the sampler thread panicked");
        }
        let losses = self.losses.map(|thread| match thread.join() {
            Ok(losses) => losses,
            Err(_) => {
                tracing::error!("stack_samples: the loss-reader thread panicked");
                Losses::error("the loss-reader thread panicked")
            }
        });
        log(self.slots, losses);
    }
}

/// Mark the worker's measurement window open at `window_start_ns`
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
pub(crate) fn open(window_start_ns: u64) {
    if let Some(slot) = SLOT.get() {
        slot.rows.open(window_start_ns);
    }
}

/// Mark the worker's measurement window closed and finish any running row
pub(crate) fn close() {
    if let Some(slot) = SLOT.get() {
        slot.rows.close(BEFORE.get());
    }
}

/// Record ntcp's TCP totals when the window opens
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
pub(crate) fn tcp_open(now: Tcp) {
    if let Some(slot) = SLOT.get() {
        slot.rows.tcp_open(now);
    }
}

/// Record ntcp's TCP totals when the window closes
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
pub(crate) fn tcp_close(now: Tcp) {
    if let Some(slot) = SLOT.get() {
        slot.rows.tcp_close(now);
    }
}

/// Mark a drive's start at `now` and record the fast-path counters before it
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
#[inline]
pub(crate) fn begin(now: u64, moves: impl FnOnce() -> Moves) {
    if let Some(slot) = SLOT.get() {
        BEFORE.set(moves());
        slot.start_ns.0.store(now, Ordering::Relaxed);
        compiler_fence(Ordering::SeqCst);
    }
}

/// Mark the running drive's end at `now`
#[inline]
pub(crate) fn end(
    now: u64,
    received: usize,
    full: bool,
    window_start_ns: u64,
    moves: impl FnOnce() -> Option<Moves>,
) {
    let Some(slot) = SLOT.get() else {
        return;
    };
    let start = slot.start_ns.0.load(Ordering::Relaxed);
    compiler_fence(Ordering::SeqCst);
    slot.start_ns.0.store(0, Ordering::Release);
    compiler_fence(Ordering::SeqCst);
    if start == 0 {
        return;
    }
    slot.rows.count(start, now, received, full, BEFORE.get());
    if now.saturating_sub(start) > KEEP_NS || slot.taken.load(Ordering::Relaxed) != 0 {
        finish_drive(slot, start, now, received, window_start_ns, moves());
    }
}

/// Keep a slow drive's samples and record, or reset `taken` after a shorter
/// drive that was sampled
#[cold]
#[inline(never)]
fn finish_drive(
    slot: &Slot,
    start: u64,
    now: u64,
    received: usize,
    window_start_ns: u64,
    moves: Option<Moves>,
) {
    let taken = slot.taken.load(Ordering::Relaxed);
    slot.taken.store(0, Ordering::Relaxed);
    let ns = now.saturating_sub(start);
    if ns <= KEEP_NS {
        return;
    }
    let stored = taken.min(SCRATCH);
    let samples = slot.scratch[..stored]
        .iter()
        .map(|sample| std::array::from_fn(|i| sample[i].load(Ordering::Relaxed)))
        .collect();
    let drive = Drive {
        offset_ns: start.saturating_sub(window_start_ns),
        ns,
        received,
        moves: moves.map(|after| after.since(BEFORE.get())),
        samples,
    };
    let mut kept = slot.kept.lock().unwrap_or_else(PoisonError::into_inner);
    kept.add(&drive, taken - stored);
}

fn install_handler() {
    // SAFETY: `sigaction` is a C struct; zeroing initializes all fields.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = (on_signal as *const ()).addr();
    action.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
    // SAFETY: `action.sa_mask` is a valid `sigset_t`.
    let rc = unsafe { libc::sigemptyset(&mut action.sa_mask) };
    assert_eq!(rc, 0, "sigemptyset failed: {}", io::Error::last_os_error());
    // SAFETY: `action` installs an async-signal-safe `SA_SIGINFO` handler.
    let rc = unsafe { libc::sigaction(SIGNAL, &action, std::ptr::null_mut()) };
    assert_eq!(rc, 0, "sigaction(SIGPROF) failed: {}", io::Error::last_os_error());
}

/// Pin the calling thread to `cpus`
fn pin(cpus: &[usize]) {
    // SAFETY: zero is an empty `cpu_set_t`.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    for &cpu in cpus {
        assert!(cpu < libc::CPU_SETSIZE as usize, "CPU {cpu} exceeds CPU_SETSIZE");
        // SAFETY: `cpu` is less than `CPU_SETSIZE`.
        unsafe { libc::CPU_SET(cpu, &mut set) };
    }
    // SAFETY: `set` is an initialized `cpu_set_t` and pid 0 targets this thread.
    let rc = unsafe { libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) };
    assert_eq!(rc, 0, "sched_setaffinity({cpus:?}) failed: {}", io::Error::last_os_error());
}

fn sampler_loop(slots: &'static [Slot], stop: &AtomicBool, cpus: &[usize]) {
    pin(cpus);

    // SAFETY: PR_SET_TIMERSLACK takes one unsigned long slack in nanoseconds.
    let rc = unsafe {
        libc::prctl(
            libc::PR_SET_TIMERSLACK,
            1 as libc::c_ulong,
            0 as libc::c_ulong,
            0 as libc::c_ulong,
            0 as libc::c_ulong,
        )
    };
    assert_eq!(rc, 0, "prctl(PR_SET_TIMERSLACK) failed: {}", io::Error::last_os_error());

    // SAFETY: getpid takes no arguments and always succeeds.
    let pid = unsafe { libc::getpid() };
    let mut last_row = vec![0u64; slots.len()];
    while !stop.load(Ordering::Relaxed) {
        let now = time_ns();
        let mut any = false;
        for (slot, last_row) in slots.iter().zip(&mut last_row) {
            let start = slot.start_ns.0.load(Ordering::Relaxed);
            let slow = start != 0 && now.saturating_sub(start) > FIRST_NS;
            let row = slot.rows.sampled() && now.saturating_sub(*last_row) >= SAMPLE_EVERY_NS;
            if !slow && !row {
                continue;
            }
            let tid = slot.tid.load(Ordering::Acquire);
            if tid == 0 {
                continue;
            }
            let mut bits = 0u8;
            if slow {
                any = true;
                bits |= SLOW;
            }
            if row {
                bits |= ROW;
                *last_row = now;
            }
            slot.want.fetch_or(bits, Ordering::Relaxed);
            // SAFETY: `pid`, `tid`, and `SIGNAL` are valid arguments for tgkill.
            let rc = unsafe { libc::syscall(libc::SYS_tgkill, pid, tid, SIGNAL) };
            if rc != 0 {
                let err = io::Error::last_os_error();
                assert_eq!(
                    err.raw_os_error(),
                    Some(libc::ESRCH),
                    "tgkill(pid={pid}, tid={tid}, SIGPROF) failed: {err}"
                );
            }
        }
        thread::sleep(if any { EVERY } else { IDLE });
    }
}

/// Async-signal-safe stack walk: record `RIP`, optional caller at `RSP` when
/// interrupted outside program text, and the `RBP` frame chain into `sample`
fn walk(slot: &Slot, context: *mut libc::c_void, sample: &[AtomicUsize; DEPTH]) {
    // SAFETY: Linux passes a valid `ucontext_t` pointer to an `SA_SIGINFO` handler.
    let gregs = unsafe { &(*context.cast::<libc::ucontext_t>()).uc_mcontext.gregs };
    let rip = gregs[libc::REG_RIP as usize] as usize;
    let sp = gregs[libc::REG_RSP as usize] as usize;
    let mut fp = gregs[libc::REG_RBP as usize] as usize;

    let text = text_range();
    let stack_top = slot.stack_top.load(Ordering::Relaxed);
    let mut len = 0;

    sample[len].store(rip, Ordering::Relaxed);
    len += 1;

    // Library leaf functions such as memcpy keep no frame; their return address
    // sits at RSP and would otherwise be skipped by the RBP chain
    if !text.contains(&rip) && sp != 0 && sp.checked_add(8).is_some_and(|end| end <= stack_top) {
        // SAFETY: `sp..sp + 8` is within this thread's stack; unaligned read allows any RSP.
        let top = unsafe { std::ptr::read_unaligned(sp as *const usize) };
        if text.contains(&top) {
            sample[len].store(top, Ordering::Relaxed);
            len += 1;
        }
    }

    // C code without frame pointers leaves garbage in RBP; bounds keep every
    // read inside this thread's stack
    while len < DEPTH
        && fp >= sp
        && fp.checked_add(16).is_some_and(|end| end <= stack_top)
        && fp.is_multiple_of(8)
    {
        let frame = fp as *const usize;
        // SAFETY: `fp..fp + 16` is 8-byte aligned and inside `[sp, stack_top]`.
        let (next, ret) = unsafe { (*frame, *frame.add(1)) };
        if ret == 0 {
            break;
        }
        sample[len].store(ret, Ordering::Relaxed);
        len += 1;
        if next <= fp {
            break;
        }
        fp = next;
    }

    if len < DEPTH {
        sample[len].store(0, Ordering::Relaxed);
    }
}

/// Async-signal-safe handler: take slow-drive and/or full-row stack samples as
/// requested in `Slot::want`
extern "C" fn on_signal(
    _sig: libc::c_int,
    _info: *mut libc::siginfo_t,
    context: *mut libc::c_void,
) {
    let Some(slot) = SLOT.get() else {
        return;
    };
    if context.is_null() {
        return;
    }
    let want = slot.want.swap(0, Ordering::Relaxed);
    let in_drive = slot.start_ns.0.load(Ordering::Relaxed) != 0;
    if want & SLOW != 0 && in_drive {
        let n = slot.taken.load(Ordering::Relaxed);
        slot.taken.store(n + 1, Ordering::Relaxed);
        if n < SCRATCH {
            walk(slot, context, &slot.scratch[n]);
        }
    }
    if want & ROW != 0 {
        if let Some(sample) = slot.rows.next_sample(!in_drive) {
            walk(slot, context, sample);
        }
    }
}

#[derive(Default)]
pub(crate) struct Group {
    pub(crate) samples: usize,
    pub(crate) drives: usize,
    last_drive: Option<(usize, usize)>,
    leaves: HashMap<usize, usize>,
}

/// Formats addresses relative to the program or shared objects and caches
/// `dladdr` lookups
pub(crate) struct Resolver {
    text: Range<usize>,
    external: HashMap<usize, Option<String>>,
}

impl Resolver {
    fn new() -> Self {
        Self {
            text: text_range(),
            external: HashMap::new(),
        }
    }

    fn is_valid_caller(&mut self, addr: usize) -> bool {
        self.text.contains(&addr) || self.lookup_external(addr).is_some()
    }

    fn format(&mut self, addr: usize) -> String {
        if self.text.contains(&addr) {
            format!("{:#x}", addr - self.text.start)
        } else {
            self.lookup_external(addr).cloned().unwrap_or_else(|| "?".to_string())
        }
    }

    fn lookup_external(&mut self, addr: usize) -> Option<&String> {
        let text_start = self.text.start;
        self.external
            .entry(addr)
            .or_insert_with(|| dladdr_name(addr, text_start))
            .as_ref()
    }
}

fn dladdr_name(addr: usize, text_start: usize) -> Option<String> {
    if addr == 0 {
        return None;
    }
    // SAFETY: `Dl_info` is a C struct of pointers; zeroing initializes it.
    let mut info: libc::Dl_info = unsafe { std::mem::zeroed() };
    // SAFETY: `dladdr` does not dereference `addr` and writes only to `info`.
    if unsafe { libc::dladdr(addr as *const libc::c_void, &mut info) } == 0 {
        return None;
    }
    let base = info.dli_fbase.addr();
    if base == text_start || info.dli_fname.is_null() {
        return None;
    }
    // SAFETY: `dladdr` succeeded and `dli_fname` is a non-null NUL-terminated string.
    let path = unsafe { CStr::from_ptr(info.dli_fname) }.to_string_lossy();
    let name = Path::new(path.as_ref())
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or(path.as_ref());
    if name.is_empty() {
        return None;
    }
    Some(format!("{name}+{:#x}", addr.saturating_sub(base)))
}

fn read_sample(sample: &Sample, resolver: &mut Resolver) -> Option<(usize, Vec<usize>)> {
    let mut addrs = sample.iter().copied().take_while(|&a| a != 0);
    let leaf = addrs.next()?;
    let mut callers = Vec::new();
    for ret in addrs {
        let call_site = ret - 1;
        if !resolver.is_valid_caller(call_site) {
            break;
        }
        callers.push(call_site);
    }
    Some((leaf, callers))
}

pub(crate) fn add_sample(
    groups: &mut HashMap<Vec<usize>, Group>,
    sample: &Sample,
    drive: (usize, usize),
    resolver: &mut Resolver,
) {
    let Some((leaf, callers)) = read_sample(sample, resolver) else {
        return;
    };
    let group = groups.entry(callers).or_default();
    group.samples += 1;
    if group.last_drive != Some(drive) {
        group.last_drive = Some(drive);
        group.drives += 1;
    }
    *group.leaves.entry(leaf).or_insert(0) += 1;
}

pub(crate) fn sorted_groups(groups: HashMap<Vec<usize>, Group>) -> Vec<(Vec<usize>, Group)> {
    let mut list: Vec<_> = groups.into_iter().collect();
    list.sort_by(|(a_callers, a), (b_callers, b)| {
        b.samples.cmp(&a.samples).then_with(|| a_callers.cmp(b_callers))
    });
    list
}

pub(crate) fn format_group(callers: &[usize], group: &Group, resolver: &mut Resolver) -> String {
    let mut leaves: Vec<(usize, usize)> = group.leaves.iter().map(|(&a, &c)| (a, c)).collect();
    leaves.sort_by(|(a_addr, a_count), (b_addr, b_count)| {
        b_count.cmp(a_count).then_with(|| a_addr.cmp(b_addr))
    });
    let mut leaf_parts: Vec<String> = leaves
        .iter()
        .take(LEAVES)
        .map(|&(addr, count)| format!("{}:{count}", resolver.format(addr)))
        .collect();
    let other: usize = leaves.iter().skip(LEAVES).map(|&(_, count)| count).sum();
    if other > 0 {
        leaf_parts.push(format!("other:{other}"));
    }
    let callers_str = if callers.is_empty() {
        "none".to_string()
    } else {
        callers.iter().map(|&addr| resolver.format(addr)).collect::<Vec<_>>().join(",")
    };
    format!("leaf={} callers={callers_str}", leaf_parts.join(","))
}

/// Tracks the bytes logged by `log`
#[derive(Default)]
struct Log {
    bytes: usize,
}

impl Log {
    fn line(&mut self, text: &str) {
        self.bytes += text.len() + LOG_PREFIX_BYTES;
        tracing::info!("{text}");
    }

    fn fits(&self, text: &str, limit: usize) -> bool {
        self.bytes + text.len() + LOG_PREFIX_BYTES <= limit
    }
}

fn log_drives(
    out: &mut Log,
    kind: &str,
    per_slot: &[(&Slot, Kept)],
    select: fn(&Kept) -> &[Drive],
    resolver: &mut Resolver,
) {
    let mut drives: Vec<(usize, &Drive)> = Vec::new();
    for (slot, kept) in per_slot {
        drives.extend(select(kept).iter().map(|drive| (slot.thread_id, drive)));
    }
    drives.sort_by(|&(a_thread, a), &(b_thread, b)| {
        b.ns.cmp(&a.ns)
            .then_with(|| a_thread.cmp(&b_thread))
            .then_with(|| a.offset_ns.cmp(&b.offset_ns))
    });
    for (i, &(thread_id, drive)) in drives.iter().take(DRIVES).enumerate() {
        let mut one = HashMap::new();
        for sample in &drive.samples {
            add_sample(&mut one, sample, (0, 0), resolver);
        }
        let top = sorted_groups(one);
        let summary = match top.first() {
            Some((callers, group)) => {
                let formatted = format_group(callers, group, resolver);
                format!("top_samples={} {formatted}", group.samples)
            }
            None => "none".to_string(),
        };
        let moves = match drive.moves {
            Some(moves) => format!("returns={} exits={}", moves.returns, moves.exits),
            None => "returns=unknown exits=unknown".to_string(),
        };
        out.line(&format!(
            "stack_samples {kind} rank={} thread={} start_offset_ns={} drive_ns={} received={} \
             {moves} samples={} {summary}",
            i + 1,
            thread_id,
            drive.offset_ns,
            drive.ns,
            drive.received,
            drive.samples.len(),
        ));
    }
}

fn log(slots: &'static [Slot], losses: Option<Losses>) {
    let mut out = Log::default();
    let exe = std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|e| format!("unknown ({e})"));
    out.line(&format!(
        "stack_samples exe={exe} first_ns={FIRST_NS} keep_ns={KEEP_NS} idle_us={} every_us={} \
         depth={DEPTH} room={ROOM} scratch={SCRATCH} (offsets are from the program's load \
         address; callers are return addresses minus 1, so addr2line names the call; \
         leaf=offset:count; returns: graduations to ntcp's fast path during the drive, a \
         connection's first included; exits: exits from it; lost_samples: missing in the stacks, \
         but the longest drives have all of theirs)",
        IDLE.as_micros(),
        EVERY.as_micros(),
    ));

    let per_slot: Vec<(&Slot, Kept)> = slots
        .iter()
        .map(|slot| {
            let mut guard = slot.kept.lock().unwrap_or_else(PoisonError::into_inner);
            (slot, std::mem::take(&mut *guard))
        })
        .collect();

    for (slot, kept) in &per_slot {
        let [r0, r1, r2, r3, r4] = kept.by_returns;
        out.line(&format!(
            "stack_samples thread={} slow_drives={} small_drives={} unsampled_drives={} \
             samples={} lost_samples={} slow_ns={} slow_received={} slow_returns={} \
             slow_exits={} drives_by_returns=0:{r0},1:{r1},2-15:{r2},16-47:{r3},48+:{r4},\
             unknown:{}",
            slot.thread_id,
            kept.drives,
            kept.small_drives,
            kept.unsampled,
            kept.samples.len(),
            kept.lost,
            kept.ns,
            kept.received,
            kept.moves.returns,
            kept.moves.exits,
            kept.unknown,
        ));
    }

    let mut resolver = Resolver::new();
    log_drives(&mut out, "drive", &per_slot, |k| &k.longest, &mut resolver);
    log_drives(&mut out, "small_drive", &per_slot, |k| &k.longest_small, &mut resolver);

    let mut all_groups = HashMap::new();
    for (worker, (_, kept)) in per_slot.iter().enumerate() {
        for (drive, sample) in &kept.samples {
            add_sample(&mut all_groups, sample, (worker, *drive), &mut resolver);
        }
    }

    let groups = sorted_groups(all_groups);
    let mut printed = 0;
    for (i, (callers, group)) in groups.iter().take(STACKS).enumerate() {
        let formatted = format_group(callers, group, &mut resolver);
        let line = format!(
            "stack_samples stack rank={} samples={} drives={} {formatted}",
            i + 1,
            group.samples,
            group.drives,
        );
        if !out.fits(&line, LOG_BYTES) {
            break;
        }
        out.line(&line);
        printed += 1;
    }
    let omitted_groups = groups.len() - printed;
    let omitted_samples: usize = groups[printed..].iter().map(|(_, g)| g.samples).sum();

    let rows_report = full_rows::report(slots, losses, &mut resolver);
    for line in &rows_report.lines {
        out.line(line);
    }
    let mut row_printed = 0;
    for (_, line) in &rows_report.stacks {
        if !out.fits(line, ALL_BYTES) {
            break;
        }
        out.line(line);
        row_printed += 1;
    }
    let row_omitted_groups = rows_report.tail_groups + (rows_report.stacks.len() - row_printed);
    let row_omitted_samples: usize = rows_report.tail_samples
        + rows_report.stacks[row_printed..]
            .iter()
            .map(|(samples, _)| *samples)
            .sum::<usize>();
    out.line(&format!(
        "full_rows stacks_omitted groups={row_omitted_groups} samples={row_omitted_samples}"
    ));

    out.line(&format!(
        "stack_samples stacks_omitted groups={omitted_groups} samples={omitted_samples}"
    ));
}
