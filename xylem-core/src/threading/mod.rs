//! Threading runtime and worker management
//!
//! Uses native OS threads (std::thread) for maximum control and performance.

use crate::Result;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex, PoisonError};
use std::thread;
use xylem_transport::stack_samples::Sampler;

pub mod affinity;
pub mod failure;
pub mod worker;

// Re-export main types
pub use affinity::{
    bind_memory_to_node, cpu_numa_node, get_available_core_ids, get_core_count, memory_policy,
    numa_nodes, pin_thread, unbind_memory, CpuPinning, MemoryPolicy,
};
pub use failure::{FailureSource, LostConnections, WorkerFailure};
pub use worker::{Worker, WorkerConfig, DEFAULT_DRAIN_TIMEOUT, DEFAULT_SETUP_TIMEOUT};
pub use xylem_common::{ConnectionRole, ErrorReply, Outbox, Parsed, Protocol, RequestMeta, Rest};

/// How long after the last thread reaches the start gate the run starts, so
/// every thread is awake and spinning by then; the same for the measured run
/// after the last thread finished preloading
const START_DELAY_NS: u64 = 10_000_000;

/// The stop signal shared by the threads of a run: the first thread to fail
/// sets it, and the others stop within a pass of their loops instead of
/// running to the end of their windows, so the run fails at once
///
/// A worker reads it with one relaxed load per pass of its loops, and waits
/// in a poll at most [`worker::ABORT_POLL`] while it can be set. A worker
/// that stops for it returns `Ok`: the run's error is the failed thread's.
#[derive(Clone, Default)]
pub struct RunAbort(Arc<AtomicBool>);

impl RunAbort {
    /// Whether a thread of the run failed
    #[inline]
    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// Stop every thread of the run
    pub fn set(&self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Sets its [`RunAbort`] when dropped armed, as by a thread that failed or
/// unwound
struct AbortOnFailure(Option<RunAbort>);

impl AbortOnFailure {
    /// The thread succeeded: drop without stopping the others
    fn disarm(mut self) {
        self.0.take();
    }
}

impl Drop for AbortOnFailure {
    fn drop(&mut self) {
        if let Some(abort) = self.0.take() {
            abort.set();
        }
    }
}

/// Start gate shared by the threads of a run, and the barrier they meet at
/// when they preload
pub struct StartGate {
    deadline: Arc<AtomicU64>,
    state: Mutex<GateState>,
    released: Condvar,
    abort: RunAbort,
}

struct GateState {
    /// Tickets that have neither waited nor been dropped
    outstanding: usize,
    /// The start time, once the last ticket arrived
    start_ns: Option<u64>,
    /// Whether a thread that waited has preload work
    preload: bool,
    /// Threads that have not finished preloading
    preloading: usize,
    /// A thread dropped out before it finished preloading
    abandoned: bool,
    /// The start of the measured run, once the last thread finished preloading
    measure_ns: Option<u64>,
    /// Whether any worker needs a rendezvous after warmup or a start hook.
    window_required: bool,
    /// Window participants that have yet to finish warmup, including those
    /// with zero warmup or still waiting to run.
    warming_up: usize,
    /// Workers of the load that have yet to drain; see [`DrainTicket`]
    draining: usize,
}

impl StartGate {
    fn new(count: usize, abort: RunAbort) -> Arc<Self> {
        Arc::new(Self {
            deadline: Arc::default(),
            state: Mutex::new(GateState {
                outstanding: count,
                start_ns: None,
                preload: false,
                preloading: count,
                abandoned: false,
                measure_ns: None,
                window_required: false,
                warming_up: count,
                draining: 0,
            }),
            released: Condvar::new(),
            abort,
        })
    }

    pub fn tickets(count: usize, abort: RunAbort) -> Vec<StartTicket> {
        let gate = Self::new(count, abort.clone());
        let window = Self::new(0, abort);
        (0..count)
            .map(|_| StartTicket {
                gate: Some(Arc::clone(&gate)),
                window: Arc::clone(&window),
            })
            .collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Count a ticket in, with or without preload work; the last one sets
    /// the start time and wakes the rest
    fn arrive(&self, preload: bool) -> std::sync::MutexGuard<'_, GateState> {
        let mut state = self.lock();
        state.outstanding -= 1;
        state.preload |= preload;
        if state.outstanding == 0 {
            state.start_ns = Some(crate::timing::time_ns().saturating_add(START_DELAY_NS));
            self.released.notify_all();
        }
        state
    }
}

/// A thread's place at the start gate of [`ThreadingRuntime::run_workers_with_start`]
///
/// Once every thread has called [`StartTicket::wait`] or dropped its ticket,
/// for instance by failing or panicking before the start, the start time is
/// set and every waiting thread returns it.
pub struct StartTicket {
    gate: Option<Arc<StartGate>>,
    window: Arc<StartGate>,
}

impl StartTicket {
    /// What the threads of a scan's load share about its end: the highest
    /// bucket that one of them entered, or the last one once the controller
    /// stopped the load (see [`worker::SCAN_STOP`]). Unused in other runs.
    pub fn deadline(&self) -> Arc<AtomicU64> {
        self.gate.as_ref().unwrap().deadline.clone()
    }

    /// The run's stop signal, which the runtime sets once a thread failed
    pub fn run_abort(&self) -> RunAbort {
        self.gate.as_ref().expect("a ticket arrives once").abort.clone()
    }

    /// Count only participants in the measurement window. Register before
    /// arriving at the start gate, so the count is final when it opens.
    fn window_ticket(&self, required: bool) -> PreloadTicket {
        let mut state = self.window.lock();
        state.window_required |= required;
        state.preloading += 1;
        state.warming_up += 1;
        PreloadTicket {
            gate: Arc::clone(&self.window),
            arrived: false,
        }
    }

    /// Count a worker in the load's drain. Like [`Self::window_ticket`], take
    /// it before arriving at the start gate. Separate from that ticket, which
    /// a thread that runs no worker can hold too.
    fn drain_ticket(&self) -> DrainTicket {
        self.window.lock().draining += 1;
        DrainTicket(Arc::clone(&self.window))
    }

    /// Wait until every thread has arrived; returns the shared start time, a
    /// `timing::time_ns` value shortly in the future
    ///
    /// The thread has no preload work: if another thread does, this one
    /// counts as done preloading.
    pub fn wait(self) -> u64 {
        let (start_ns, preload) = self.wait_for_run(false);
        if let Some(mut preload) = preload {
            preload.arrive();
        }
        start_ns
    }

    /// Wait until every thread has arrived, telling them whether this one
    /// has preload work (see [`crate::threading::Protocol::preload_pending`]);
    /// returns the shared start time and, if any thread has preload work,
    /// this thread's place at the preload barrier
    pub fn wait_for_run(mut self, preload: bool) -> (u64, Option<PreloadTicket>) {
        let gate = self.gate.take().expect("a ticket arrives once");
        let mut state = gate.arrive(preload);
        loop {
            if let Some(start_ns) = state.start_ns {
                let preload = state.preload;
                drop(state);
                let ticket = PreloadTicket { gate, arrived: false };
                return (start_ns, preload.then_some(ticket));
            }
            state = gate.released.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Arrive at the start gate without blocking, returning a [`StartWait`]
    /// handle that can be polled while keeping the worker's transport active
    pub fn arrive_for_run(mut self, preload: bool) -> StartWait {
        let gate = self.gate.take().expect("a ticket arrives once");
        drop(gate.arrive(preload));
        StartWait { gate: Some(gate) }
    }
}

/// Non-blocking handle returned by [`StartTicket::arrive_for_run`],
/// allowing a worker to keep polling its transport (e.g. Queue 0's
/// shared ARP RX on `ntcp-dpdk`) while other threads finish connecting.
pub struct StartWait {
    gate: Option<Arc<StartGate>>,
}

impl StartWait {
    /// Poll whether every thread has reached the start gate, without blocking.
    pub fn poll(&mut self) -> Option<(u64, Option<PreloadTicket>)> {
        let gate = self.gate.as_ref()?;
        let state = gate.lock();
        let start_ns = state.start_ns?;
        let preload = state.preload;
        drop(state);
        let gate = self.gate.take().expect("checked above");
        let ticket = PreloadTicket { gate, arrived: false };
        Some((start_ns, preload.then_some(ticket)))
    }
}

impl Drop for StartWait {
    /// If the worker exits early (error/panic while polling at the gate),
    /// abandon the preload barrier so peers do not wait forever.
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.lock().abandoned = true;
        }
    }
}

impl Drop for StartTicket {
    /// A thread that never waits must not hold up the others, nor let them
    /// measure without its preload
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.arrive(false).abandoned = true;
        }
    }
}

/// What a thread's [`PreloadTicket`] finds at the preload barrier
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreloadWait {
    /// Some thread is still preloading
    Waiting,
    /// Every thread finished preloading; the measured run starts at this
    /// `timing::time_ns` value, shortly in the future and the same for all
    Start(u64),
    /// A thread failed before it finished preloading: the run fails, and no
    /// thread measures
    Abandoned,
}

/// A thread's place at the preload barrier of a run whose threads preload;
/// see [`StartTicket::wait_for_run`]
///
/// Dropping it before [`Self::arrive`] abandons the barrier for every thread.
pub struct PreloadTicket {
    gate: Arc<StartGate>,
    arrived: bool,
}

impl PreloadTicket {
    /// A shared NIC baseline must follow every participant's warmup.
    fn finish_warmup(&self) {
        self.gate.lock().warming_up -= 1;
    }

    /// Count this thread's preload as finished, once; the last thread to
    /// finish sets the start of the measured run
    pub fn arrive(&mut self) {
        if std::mem::replace(&mut self.arrived, true) {
            return;
        }
        let mut state = self.gate.lock();
        state.preloading -= 1;
        if state.preloading == 0 {
            state.measure_ns = Some(crate::timing::time_ns().saturating_add(START_DELAY_NS));
        }
    }

    /// Whether every thread finished preloading, without waiting
    pub fn poll(&self) -> PreloadWait {
        let state = self.gate.lock();
        match state.measure_ns {
            _ if state.abandoned => PreloadWait::Abandoned,
            Some(start_ns) => PreloadWait::Start(start_ns),
            None => PreloadWait::Waiting,
        }
    }
}

impl Drop for PreloadTicket {
    fn drop(&mut self) {
        if !self.arrived {
            self.gate.lock().abandoned = true;
        }
    }
}

/// A worker's part in its load's drain, which ends when this is dropped: once
/// the worker settled, or when it fails, unwinds or stops early
struct DrainTicket(Arc<StartGate>);

impl DrainTicket {
    /// End this worker's part; the gate tells how many are left
    fn finish(self) -> Arc<StartGate> {
        Arc::clone(&self.0)
    }
}

impl Drop for DrainTicket {
    fn drop(&mut self) {
        self.0.lock().draining -= 1;
    }
}

/// Abortable barrier synchronizing worker threads entering `idle_hold`.
///
/// Unlike [`std::sync::Barrier`], any thread that fails or unwinds before
/// reaching `idle_hold` can call [`Self::abort`] (typically via an RAII
/// [`IdleHoldGuard`] from [`Self::guard`]), waking every waiting peer
/// immediately so they skip the idle hold and close cleanly instead of
/// deadlocking.
pub struct IdleHoldBarrier {
    total: usize,
    state: Mutex<(usize, bool)>,
    condvar: Condvar,
}

impl IdleHoldBarrier {
    /// Create an abortable barrier for `total` worker threads.
    pub fn new(total: usize) -> Self {
        Self {
            total,
            state: Mutex::new((0, false)),
            condvar: Condvar::new(),
        }
    }

    /// Wait until all `total` threads arrive or [`Self::abort`] is called.
    ///
    /// Returns `true` if every thread arrived cleanly, or `false` if the
    /// barrier was aborted.
    pub fn arrive(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.1 {
            return false;
        }
        state.0 += 1;
        if state.0 >= self.total {
            self.condvar.notify_all();
            return true;
        }
        while !state.1 && state.0 < self.total {
            state = self.condvar.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
        state.0 >= self.total
    }

    /// Abort the barrier, immediately waking any threads waiting in [`Self::arrive`].
    pub fn abort(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.1 = true;
        self.condvar.notify_all();
    }

    /// Create an RAII guard that calls [`Self::abort`] on drop unless
    /// [`IdleHoldGuard::arrive`] or [`IdleHoldGuard::disarm`] is called first.
    pub fn guard(self: &Arc<Self>) -> IdleHoldGuard {
        IdleHoldGuard { barrier: Some(Arc::clone(self)) }
    }
}

/// RAII guard for a participant in an [`IdleHoldBarrier`].
///
/// Dropping the guard without calling [`Self::arrive`] or [`Self::disarm`]
/// aborts the barrier so peers waiting in `idle_hold` wake immediately.
pub struct IdleHoldGuard {
    barrier: Option<Arc<IdleHoldBarrier>>,
}

impl IdleHoldGuard {
    /// Arrive at the barrier, disarming this guard.
    pub fn arrive(mut self) -> bool {
        match self.barrier.take() {
            Some(barrier) => barrier.arrive(),
            None => true,
        }
    }

    /// Disarm this guard so dropping it does not abort the barrier.
    pub fn disarm(&mut self) {
        self.barrier = None;
    }
}

impl Drop for IdleHoldGuard {
    fn drop(&mut self) {
        if let Some(barrier) = self.barrier.take() {
            barrier.abort();
        }
    }
}

/// Cross-thread hook invoked once when all worker threads enter and leave
/// the timed measurement window.
///
/// The last thread to call [`Self::notify_start`] runs `on_start`
/// synchronously before entering its measurement loop, and the last thread to
/// call [`Self::notify_end`] runs `on_end` synchronously after exiting its
/// measurement loop (before post-measurement draining, `idle_hold`, and
/// teardown). Because the last thread to start cannot reach [`Self::notify_end`]
/// until `on_start` has returned `Ok(())`, `on_start` strictly happens-before
/// `on_end`, and if `on_start` returns an error then `on_end` is never invoked.
pub struct MeasurementHook {
    /// Workers sharing a hook through `run_at` have no `StartTicket`.
    standalone: Option<Arc<StartGate>>,
    remaining_start: AtomicUsize,
    remaining_end: AtomicUsize,
    on_start: Box<dyn Fn() -> Result<()> + Send + Sync>,
    on_end: Box<dyn Fn() + Send + Sync>,
}

impl MeasurementHook {
    /// Create a measurement hook synchronized across `total_threads` workers.
    ///
    /// # Panics
    /// Panics if `total_threads == 0`.
    pub fn new<S, E>(total_threads: usize, on_start: S, on_end: E) -> Self
    where
        S: Fn() -> Result<()> + Send + Sync + 'static,
        E: Fn() + Send + Sync + 'static,
    {
        assert!(total_threads > 0, "MeasurementHook requires at least one thread");
        Self {
            standalone: (total_threads > 1)
                .then(|| StartGate::new(total_threads, RunAbort::default())),
            remaining_start: AtomicUsize::new(total_threads),
            remaining_end: AtomicUsize::new(total_threads),
            on_start: Box::new(on_start),
            on_end: Box::new(on_end),
        }
    }

    /// Record that a worker thread has reached the start of its measurement
    /// window (after preload and warm-up). The last thread invokes `on_start`.
    pub fn notify_start(&self) -> Result<()> {
        if self.remaining_start.fetch_sub(1, Ordering::AcqRel) == 1 {
            (self.on_start)()?;
        }
        Ok(())
    }

    /// Record that a worker thread has finished its timed measurement window
    /// (before draining, `idle_hold`, and closing connections). The last
    /// thread invokes `on_end`.
    pub fn notify_end(&self) {
        if self.remaining_end.fetch_sub(1, Ordering::AcqRel) == 1 {
            (self.on_end)();
        }
    }
}

/// Where the threads of a run pin themselves and bind their memory, and
/// the first failure among them
struct ThreadPreparation {
    cpu_pinning: CpuPinning,
    /// The CPU and NUMA node each thread binds its memory to, by thread ID,
    /// or why its node is unknown; none without NUMA binding
    bindings: HashMap<usize, std::result::Result<(usize, usize), String>>,
    /// The spawning thread's own memory policy, while there are bindings
    spawner: Option<affinity::SavedMemoryPolicy>,
    /// The threads and, once it spawned them all, the spawning thread
    prepared: Barrier,
    failure: Mutex<Option<String>>,
}

impl ThreadPreparation {
    /// Spawn thread `thread_id` to run `work` once every thread is prepared
    ///
    /// A thread inherits its spawner's memory policy, so the spawning thread
    /// binds itself to the new thread's node while it spawns it: what
    /// `pthread_create` writes and the new thread's allocations before
    /// `work`, such as its malloc arena, come from that node too.
    fn spawn<T: Send + 'static>(
        self: &Arc<Self>,
        thread_id: usize,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> thread::JoinHandle<Result<T>> {
        let bound = self.bind_spawner(thread_id);
        let preparation = Arc::clone(self);
        let handle = thread::spawn(move || {
            preparation.prepare(thread_id, bound)?;
            work()
        });
        if bound {
            let spawner = self.spawner.as_ref().expect("saved with the bindings");
            if let Err(e) = spawner.restore() {
                self.fail(format!("Cannot restore the spawning thread's memory policy: {e}"));
            }
        }
        handle
    }

    /// Bind the calling thread to thread `thread_id`'s node, if it has one;
    /// returns whether it did
    fn bind_spawner(&self, thread_id: usize) -> bool {
        let off = "set experiment.numa_membind = false to run without binding worker memory";
        match self.bindings.get(&thread_id) {
            Some(Err(message)) => self.fail(format!("Thread {thread_id}: {message}; {off}")),
            Some(&Ok((cpu, node))) => match affinity::bind_memory_to_node(node) {
                Ok(()) => return true,
                Err(e) => self.fail(format!("Thread {thread_id} on CPU {cpu}: {e}; {off}")),
            },
            None => {}
        }
        false
    }

    /// Let the threads start their work, once the calling thread spawned
    /// them all: a failure to restore its policy after the last spawn still
    /// fails every thread
    fn spawned(&self) {
        self.prepared.wait();
    }

    fn fail(&self, message: String) {
        let mut failure = self.failure.lock().unwrap_or_else(PoisonError::into_inner);
        failure.get_or_insert(message);
    }

    /// Pin the calling thread, then wait for the other threads. Fails, on
    /// every thread, if any thread failed to pin or bind, so no thread
    /// starts the run.
    fn prepare(&self, thread_id: usize, bound: bool) -> Result<()> {
        if let Err(e) = affinity::pin_thread(thread_id, &self.cpu_pinning) {
            match affinity::target_core_id(thread_id, &self.cpu_pinning) {
                Ok(Some(cpu)) => {
                    self.fail(format!("Thread {thread_id}: cannot pin it to CPU {cpu}: {e}"))
                }
                _ => self.fail(format!("Thread {thread_id}: cannot pin it: {e}")),
            }
        } else if let Some(Ok((cpu, node))) = self.bindings.get(&thread_id).filter(|_| bound) {
            tracing::debug!(
                "Bound thread {}'s memory to NUMA node {} of CPU {}",
                thread_id,
                node,
                cpu
            );
        }
        self.prepared.wait();
        match &*self.failure.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(message) => Err(crate::Error::Config(message.clone())),
            None => Ok(()),
        }
    }
}

/// Multi-threaded runtime for spawning and managing workers
pub struct ThreadingRuntime {
    /// Thread IDs (used as CPU core IDs for pinning)
    thread_ids: Vec<usize>,
    cpu_pinning: CpuPinning,
    numa_membind: bool,
}

impl ThreadingRuntime {
    /// Create a new threading runtime with contiguous thread IDs (0..num_threads)
    pub fn new(num_threads: usize) -> Self {
        Self {
            thread_ids: (0..num_threads).collect(),
            cpu_pinning: CpuPinning::None,
            numa_membind: false,
        }
    }

    /// Create a new threading runtime with CPU pinning (contiguous thread IDs)
    pub fn with_cpu_pinning(num_threads: usize, cpu_pinning: CpuPinning) -> Self {
        Self {
            thread_ids: (0..num_threads).collect(),
            cpu_pinning,
            numa_membind: false,
        }
    }

    /// Create a new threading runtime with specific thread IDs for CPU pinning
    ///
    /// Thread IDs are used directly as CPU core IDs for pinning.
    /// For example, thread_ids = [2, 3, 4] will pin workers to CPU cores 2, 3, 4.
    pub fn with_thread_ids(thread_ids: Vec<usize>, cpu_pinning: CpuPinning) -> Self {
        Self {
            thread_ids,
            cpu_pinning,
            numa_membind: false,
        }
    }

    /// Bind each pinned thread's memory to the NUMA node of its CPU
    /// (`set_mempolicy(MPOL_BIND)`) from its first allocation, before the
    /// worker is built, for the rest of the thread's life
    ///
    /// Memory then never leaves the node, and the kernel's NUMA balancing
    /// no longer scans it from the worker thread. Without CPU pinning there
    /// is no node to bind to and this does nothing. If a thread fails to
    /// bind, every thread fails before the run starts.
    pub fn with_numa_membind(mut self, numa_membind: bool) -> Self {
        self.numa_membind = numa_membind;
        self
    }

    /// Look up each thread's NUMA node. A CPU that is not available gets no
    /// binding: pinning to it fails the run.
    fn preparation(&self) -> Arc<ThreadPreparation> {
        let mut bindings = HashMap::new();
        if self.numa_membind {
            let available = get_available_core_ids().unwrap_or_default();
            for &thread_id in &self.thread_ids {
                let Ok(Some(cpu)) = affinity::target_core_id(thread_id, &self.cpu_pinning) else {
                    continue;
                };
                if available.contains(&cpu) {
                    let node = cpu_numa_node(cpu)
                        .map(|node| (cpu, node))
                        .map_err(|e| format!("Cannot find the NUMA node of CPU {cpu}: {e}"));
                    bindings.insert(thread_id, node);
                }
            }
        }
        let mut failure = None;
        let spawner = match bindings.is_empty() {
            true => None,
            false => match affinity::SavedMemoryPolicy::save() {
                Ok(saved) => Some(saved),
                Err(e) => {
                    failure = Some(format!("Cannot read the spawning thread's memory policy: {e}"));
                    bindings.clear();
                    None
                }
            },
        };
        Arc::new(ThreadPreparation {
            cpu_pinning: self.cpu_pinning.clone(),
            bindings,
            spawner,
            prepared: Barrier::new(self.thread_ids.len() + 1),
            failure: Mutex::new(failure),
        })
    }

    /// Run multiple workers in parallel and aggregate results (generic over stats type)
    ///
    /// Uses native OS threads with a barrier for synchronization.
    /// All threads start execution simultaneously after the barrier.
    /// The callback receives the thread ID (which may be non-contiguous).
    pub fn run_workers_generic<F, T>(&self, worker_factory: F) -> Result<Vec<T>>
    where
        F: Fn(usize) -> Result<T> + Send + Sync + Clone + 'static,
        T: Send + 'static,
    {
        // Every thread pins itself and waits for the others
        let preparation = self.preparation();
        let mut handles = Vec::new();

        // Spawn worker threads, one per thread_id
        for &thread_id in &self.thread_ids {
            let worker_factory = worker_factory.clone();
            // With CpuPinning::Auto, thread_id is used as the core ID
            let handle = preparation.spawn(thread_id, move || worker_factory(thread_id));
            handles.push(handle);
        }
        preparation.spawned();

        // Collect results from all workers
        let mut results = Vec::new();
        for handle in handles {
            let stats = handle
                .join()
                .map_err(|e| crate::Error::Other(format!("Thread panicked: {e:?}")))??;
            results.push(stats);
        }

        Ok(results)
    }

    /// Run multiple workers in parallel that start at one shared time
    ///
    /// Each thread builds its worker (connecting, for instance) and calls
    /// [`StartTicket::wait`], which returns once every thread has done so or
    /// dropped its ticket: the start time, the same for every thread, shortly
    /// after the last one arrived. Pass it to [`Worker::run_at`]. The callback
    /// receives the thread ID (which may be non-contiguous) and its ticket.
    pub fn run_workers_with_start<F, T>(&self, worker_factory: F) -> Result<Vec<T>>
    where
        F: Fn(usize, StartTicket) -> Result<T> + Send + Sync + Clone + 'static,
        T: Send + 'static,
    {
        self.run_workers_with_preparation(false, move |id, start, _| worker_factory(id, start))
    }

    /// Optionally provide a second, abortable rendezvous after timed warmup.
    /// The new measurement epoch follows the last worker's preparation.
    ///
    /// The first thread to fail or unwind sets the run's [`RunAbort`] (see
    /// [`StartTicket::run_abort`]): [`Worker::run_with_start`] stops on it,
    /// so the others return soon after. Once every thread returned, the run
    /// returns the error of the first, in thread order, that failed.
    pub fn run_workers_with_preparation<F, T>(
        &self,
        prepare: bool,
        worker_factory: F,
    ) -> Result<Vec<T>>
    where
        F: Fn(usize, StartTicket, Option<PreloadTicket>) -> Result<T>
            + Send
            + Sync
            + Clone
            + 'static,
        T: Send + 'static,
    {
        let abort = RunAbort::default();
        let tickets = StartGate::tickets(self.thread_ids.len(), abort.clone());
        let preparation = self.preparation();
        let cpus = affinity::sampler_cpus(&self.thread_ids, &self.cpu_pinning);
        let sampler = Sampler::start(&self.thread_ids, &cpus);
        let mut handles = Vec::new();

        for (i, (&thread_id, ticket)) in self.thread_ids.iter().zip(tickets).enumerate() {
            let prepared = prepare.then(|| ticket.window_ticket(true));
            let worker_factory = worker_factory.clone();
            let abort = abort.clone();
            let slot = sampler.slot(i);
            // Pinned and bound before the worker allocates anything
            let handle = preparation.spawn(thread_id, move || {
                let stop_others = AbortOnFailure(Some(abort));
                slot.attach();
                let result = worker_factory(thread_id, ticket, prepared);
                if result.is_ok() {
                    stop_others.disarm();
                }
                result
            });
            handles.push(handle);
        }
        drop(worker_factory);
        preparation.spawned();

        // Join every thread, which the abort stops soon after a failure, so
        // none still uses the transport once the run returns; the run's
        // error is that of the first thread, in order, that failed
        let mut results = Vec::new();
        let mut error = None;
        for handle in handles {
            match handle.join() {
                Ok(Ok(stats)) => results.push(stats),
                Ok(Err(e)) => {
                    error.get_or_insert(e);
                }
                Err(e) => {
                    error.get_or_insert(crate::Error::Other(format!("Thread panicked: {e:?}")));
                }
            }
        }
        sampler.finish();
        match error {
            Some(error) => Err(error),
            None => Ok(results),
        }
    }

    /// Get number of threads
    pub fn num_threads(&self) -> usize {
        self.thread_ids.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::{SamplingPolicy, TupleStatsCollector};
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_threading_runtime_basic() {
        let runtime = ThreadingRuntime::new(4);

        let results = runtime
            .run_workers_generic(|thread_id| {
                // Simulate some work
                thread::sleep(Duration::from_millis(10));

                // Create a collector with thread-specific data
                let mut collector = TupleStatsCollector::new(
                    SamplingPolicy::Limited { max_samples: 100, rate: 1.0 },
                    Duration::from_secs(1),
                );
                collector.record_latency(0, 0, Duration::from_micros(thread_id as u64 * 10));

                Ok(collector)
            })
            .unwrap();

        assert_eq!(results.len(), 4);

        // Verify each worker produced results
        for (i, stats) in results.iter().enumerate() {
            let global = stats.aggregate_global(Duration::from_secs(1));
            assert_eq!(global.total_requests, 1);
            assert_eq!(
                stats
                    .entries()
                    .map(|(_, entry)| entry)
                    .map(|entry| entry.latency.count())
                    .sum::<u64>(),
                1
            );
            assert_eq!(global.latency_p50, Duration::from_micros(i as u64 * 10));
        }
    }

    #[test]
    fn test_threading_runtime_single_thread() {
        let runtime = ThreadingRuntime::new(1);

        let results = runtime
            .run_workers_generic(|_thread_id| {
                let mut collector = TupleStatsCollector::default();
                collector.record_latency(0, 0, Duration::from_micros(100));
                Ok(collector)
            })
            .unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].aggregate_global(Duration::from_secs(1)).total_requests, 1);
    }

    /// A pinned thread is bound to its CPU's node before its worker is
    /// built; an unpinned one keeps the default policy
    #[cfg(target_os = "linux")]
    #[test]
    fn pinned_threads_bind_their_memory_to_their_cpus_node() {
        if numa_nodes().unwrap().is_empty() {
            return; // No NUMA support in this kernel
        }
        let cpus = get_available_core_ids().unwrap();
        let before = memory_policy().unwrap();
        let runtime = ThreadingRuntime::with_thread_ids(cpus.clone(), CpuPinning::Auto)
            .with_numa_membind(true);
        let policies = runtime.run_workers_with_start(|_, _| Ok(memory_policy()?)).unwrap();
        for (&cpu, policy) in cpus.iter().zip(policies) {
            let node = cpu_numa_node(cpu).unwrap();
            assert_eq!(policy, MemoryPolicy { mode: "bind", nodes: vec![node] }, "CPU {cpu}");
        }
        let unbound = ThreadingRuntime::new(2).with_numa_membind(true);
        let policies = unbound.run_workers_with_start(|_, _| Ok(memory_policy()?)).unwrap();
        assert_eq!(policies, vec![before.clone(), before]);
    }

    /// A thread the kernel refuses to bind fails every thread before its
    /// work, naming the errno and the switch, and the spawner keeps its policy
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_binding_fails_every_thread_before_its_work() {
        let before = memory_policy().unwrap();
        let preparation = Arc::new(ThreadPreparation {
            cpu_pinning: CpuPinning::None,
            // No host has node 1023 online
            bindings: HashMap::from([(0, Ok((0, 1023)))]),
            spawner: Some(affinity::SavedMemoryPolicy::save().unwrap()),
            prepared: Barrier::new(3),
            failure: Mutex::new(None),
        });
        let worked = Arc::new(Mutex::new(0));
        let handles = [0, 1].map(|thread_id| {
            let worked = Arc::clone(&worked);
            preparation.spawn(thread_id, move || {
                *worked.lock().unwrap() += 1;
                Ok(())
            })
        });
        preparation.spawned();
        assert_eq!(memory_policy().unwrap(), before);
        for handle in handles {
            let error = handle.join().unwrap().unwrap_err().to_string();
            assert!(
                error.starts_with(
                    "Configuration error: Thread 0 on CPU 0: Cannot bind memory to NUMA node \
                     1023: set_mempolicy(MPOL_BIND) failed: EINVAL: "
                ) && error.ends_with(
                    "; set experiment.numa_membind = false to run without binding worker memory"
                ),
                "{error}"
            );
        }
        assert_eq!(*worked.lock().unwrap(), 0);
    }

    /// A thread that cannot be pinned, here to a CPU outside the mask it
    /// inherited, fails every thread before its work, naming itself, the CPU
    /// and why
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_pin_fails_every_thread_before_its_work() {
        let cpus = get_available_core_ids().unwrap();
        // Another CPU, or on a one-CPU host one that no host has
        let (inside, outside) = (cpus[0], cpus.get(1).copied().unwrap_or(1 << 20));
        let (result, worked) = thread::spawn(move || {
            // The threads the runtime spawns inherit this thread's mask
            pin_thread(inside, &CpuPinning::Auto).unwrap();
            let worked = Arc::new(Mutex::new(0));
            let runtime =
                ThreadingRuntime::with_thread_ids(vec![inside, outside], CpuPinning::Auto);
            let result = runtime.run_workers_generic({
                let worked = Arc::clone(&worked);
                move |_| {
                    *worked.lock().unwrap() += 1;
                    Ok(())
                }
            });
            let worked = *worked.lock().unwrap();
            (result, worked)
        })
        .join()
        .unwrap();
        assert_eq!(worked, 0);
        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Configuration error: Thread {outside}: cannot pin it to CPU {outside}: Cannot \
                 pin to CPU core {outside}: available CPU IDs are [{inside}]"
            )
        );
    }

    #[test]
    fn start_gate_gives_every_thread_one_start_time() {
        let runtime = ThreadingRuntime::new(4);
        let before = crate::timing::time_ns();
        let starts = runtime
            .run_workers_with_start(|thread_id, start| {
                // Threads arrive at different times
                thread::sleep(Duration::from_millis(5 * thread_id as u64));
                Ok(start.wait())
            })
            .unwrap();
        assert!(starts.iter().all(|&start| start == starts[0]), "{starts:?}");
        assert!(starts[0] >= before + 15_000_000 + START_DELAY_NS, "after the last arrival");
    }

    #[test]
    fn threads_measure_from_one_time_after_the_last_finished_preloading() {
        let runtime = ThreadingRuntime::new(3);
        let starts = runtime
            .run_workers_with_start(|thread_id, start| {
                // Only thread 0 preloads
                let (_, preload) = start.wait_for_run(thread_id == 0);
                let mut preload = preload.expect("a thread preloads, so all wait for it");
                if thread_id == 0 {
                    thread::sleep(Duration::from_millis(20));
                    assert_eq!(preload.poll(), PreloadWait::Waiting);
                }
                let finished = crate::timing::time_ns();
                preload.arrive();
                loop {
                    match preload.poll() {
                        PreloadWait::Start(start_ns) => return Ok((thread_id, finished, start_ns)),
                        PreloadWait::Waiting => thread::yield_now(),
                        PreloadWait::Abandoned => panic!("no thread failed"),
                    }
                }
            })
            .unwrap();
        let measure_ns = starts[0].2;
        assert!(starts.iter().all(|&(_, _, start_ns)| start_ns == measure_ns), "{starts:?}");
        let last_finished = starts.iter().map(|&(_, finished, _)| finished).max().unwrap();
        assert!(measure_ns >= last_finished + START_DELAY_NS);
    }

    #[test]
    fn no_thread_waits_for_preload_when_none_preloads() {
        let runtime = ThreadingRuntime::new(2);
        let preloads = runtime
            .run_workers_with_start(|_, start| Ok(start.wait_for_run(false).1.is_none()))
            .unwrap();
        assert_eq!(preloads, [true, true]);
    }

    #[test]
    fn a_thread_that_fails_before_it_finished_preloading_abandons_the_barrier() {
        let runtime = ThreadingRuntime::new(3);
        let result = runtime.run_workers_with_start(|thread_id, start| match thread_id {
            // Fails before the start, and while preloading
            0 => Err(crate::Error::Other("failed to connect".into())),
            1 => {
                let (_, preload) = start.wait_for_run(true);
                drop(preload);
                Err(crate::Error::Other("failed while preloading".into()))
            }
            _ => {
                let (_, mut preload) = start.wait_for_run(false);
                let preload = preload.as_mut().expect("thread 1 preloads");
                preload.arrive();
                while preload.poll() == PreloadWait::Waiting {
                    thread::yield_now();
                }
                assert_eq!(preload.poll(), PreloadWait::Abandoned);
                Ok(())
            }
        });
        assert!(
            matches!(result, Err(crate::Error::Other(message)) if message == "failed to connect")
        );
    }

    #[test]
    fn start_gate_releases_the_others_when_a_thread_fails_or_panics_first() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let runtime = ThreadingRuntime::new(4);
        let started = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&started);
        // Threads are joined in order, so 0 and 1 finish before 2's error returns
        let result = runtime.run_workers_with_start(move |thread_id, start| match thread_id {
            2 => Err(crate::Error::Other("failed to connect".into())),
            3 => panic!("worker panicked before the start"),
            _ => {
                start.wait();
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });
        assert!(
            matches!(result, Err(crate::Error::Other(message)) if message == "failed to connect")
        );
        assert_eq!(started.load(Ordering::SeqCst), 2, "both waiting threads started");
    }

    #[test]
    fn start_wait_polls_until_last_thread_arrives_and_returns_shared_start_and_preload() {
        let mut tickets = StartGate::tickets(3, RunAbort::default());
        let mut wait0 = tickets.remove(0).arrive_for_run(false);
        assert!(wait0.poll().is_none(), "still waiting on two threads");

        let mut wait1 = tickets.remove(0).arrive_for_run(true);
        assert!(wait0.poll().is_none(), "still waiting on last thread");
        assert!(wait1.poll().is_none(), "still waiting on last thread");

        let before = crate::timing::time_ns();
        let mut wait2 = tickets.remove(0).arrive_for_run(false);

        let (start0, preload0) = wait0.poll().expect("all threads arrived");
        let (start1, preload1) = wait1.poll().expect("all threads arrived");
        let (start2, preload2) = wait2.poll().expect("all threads arrived");
        assert_eq!(start0, start1);
        assert_eq!(start1, start2);
        assert!(start0 >= before + START_DELAY_NS, "start time is after last arrival");
        assert!(wait0.poll().is_none(), "handle yields start only once");

        let mut p0 = preload0.expect("thread 1 preloads");
        let mut p1 = preload1.expect("thread 1 preloads");
        let mut p2 = preload2.expect("thread 1 preloads");
        p0.arrive();
        p1.arrive();
        assert_eq!(p0.poll(), PreloadWait::Waiting);
        p2.arrive();
        assert!(matches!(p0.poll(), PreloadWait::Start(_)));

        // When no thread has preload work, poll returns None for the preload ticket
        let mut no_preload = StartGate::tickets(2, RunAbort::default());
        let mut a = no_preload.remove(0).arrive_for_run(false);
        assert!(a.poll().is_none());
        let mut b = no_preload.remove(0).arrive_for_run(false);
        let (sa, pa) = a.poll().expect("both arrived");
        let (sb, pb) = b.poll().expect("both arrived");
        assert_eq!(sa, sb);
        assert!(pa.is_none());
        assert!(pb.is_none());
    }

    #[test]
    fn dropping_start_wait_before_release_abandons_preload_barrier() {
        let mut tickets = StartGate::tickets(2, RunAbort::default());
        let wait0 = tickets.remove(0).arrive_for_run(false);
        // Thread 0 exits early while polling at the start gate
        drop(wait0);

        let mut wait1 = tickets.remove(0).arrive_for_run(true);
        let (_, preload1) = wait1.poll().expect("all threads accounted for");
        let mut preload1 = preload1.expect("thread 1 preloads");
        preload1.arrive();
        assert_eq!(preload1.poll(), PreloadWait::Abandoned);
    }
}
