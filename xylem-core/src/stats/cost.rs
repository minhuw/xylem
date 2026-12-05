//! Wall time and, on Linux, CPU and fault deltas for latency collection.
use std::time::Instant;

/// Resource usage at one phase boundary. RSS is the process lifetime high
/// water mark in KiB on Linux, including allocations made by other threads.
#[derive(Clone, Copy)]
pub struct PhaseCost {
    start: Instant,
    #[cfg(target_os = "linux")]
    before: Option<libc::rusage>,
}

impl PhaseCost {
    pub fn process() -> Self {
        Self::new(false)
    }
    pub(super) fn worker() -> Self {
        Self::new(true)
    }

    fn new(_worker: bool) -> Self {
        #[cfg(target_os = "linux")]
        let who = if _worker {
            libc::RUSAGE_THREAD
        } else {
            libc::RUSAGE_SELF
        };
        Self {
            start: Instant::now(),
            #[cfg(target_os = "linux")]
            before: usage(who),
        }
    }

    pub fn report(self, phase: &'static str) {
        self.report_until(Self::process(), phase, None);
    }

    pub(super) fn report_until(self, end: Self, phase: &'static str, worker: Option<usize>) {
        let wall_us = end.start.duration_since(self.start).as_micros();
        #[cfg(target_os = "linux")]
        if let Some((begin, end)) = self.before.zip(end.before) {
            let us = |t: libc::timeval| i128::from(t.tv_sec) * 1_000_000 + i128::from(t.tv_usec);
            tracing::info!(
                phase,
                worker,
                wall_us,
                user_us = us(end.ru_utime) - us(begin.ru_utime),
                system_us = us(end.ru_stime) - us(begin.ru_stime),
                minor_faults = end.ru_minflt - begin.ru_minflt,
                major_faults = end.ru_majflt - begin.ru_majflt,
                max_rss_kib = end.ru_maxrss,
                "latency collection cost"
            );
            return;
        }
        tracing::info!(phase, worker, wall_us, "latency collection cost");
    }
}

#[cfg(target_os = "linux")]
fn usage(who: libc::c_int) -> Option<libc::rusage> {
    let mut usage = std::mem::MaybeUninit::uninit();
    // SAFETY: getrusage initializes the output on success.
    unsafe { (libc::getrusage(who, usage.as_mut_ptr()) == 0).then(|| usage.assume_init()) }
}
