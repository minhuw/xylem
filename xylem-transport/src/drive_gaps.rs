//! Throwaway diagnosis: the longest times between the starts of two
//! consecutive `Network::drive` calls of an ntcp worker, and what filled them.
//!
//! All state is the calling thread's own. The ntcp transport opens the window
//! and marks the drives; the worker reports its phases and sends, calls
//! [`stop`] when the window closes, before it drains, and [`finish`] after.
//! Outside a window every hook only checks a flag.
//!
//! A phase counts in the span that is open when it is reported, so it must
//! not contain a drive: one that does makes `other_ns` negative.

use std::cell::RefCell;

/// Longest spans kept
const TOP: usize = 5;

/// From one drive's start to the next one's
#[derive(Clone, Copy, Default)]
struct Span {
    start_ns: u64,
    gap_ns: u64,
    drive_ns: u64,
    recv_parse_ns: u64,
    send_ns: u64,
    /// From its start to just before its `Network::drive`, part of `other_ns`
    diag_cost_ns: u64,
    thread_cpu_ns: u64,
    rx_frames: u64,
    read_bytes: u64,
    requests_sent: u64,
}

#[derive(Default)]
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
struct Gaps {
    active: bool,
    window_start_ns: u64,
    /// The span in progress; before the window's first drive, one to discard
    span: Span,
    /// Thread CPU time at its start, `None` before the window's first drive
    cpu_ns: Option<u64>,
    /// Longest first; unused places have a `gap_ns` of 0
    top: [Span; TOP],
    drives: u64,
    spans: u64,
    /// Total time from a drive's start to just before its `Network::drive`
    cost_ns: u64,
}

thread_local! {
    static GAPS: RefCell<Gaps> = RefCell::default();
}

/// Run `f` on this thread's state if its window is open
#[inline]
fn active<T: Default>(f: impl FnOnce(&mut Gaps) -> T) -> T {
    GAPS.with_borrow_mut(|gaps| if gaps.active { f(gaps) } else { T::default() })
}

/// Add `elapsed_ns` of reading and parsing responses, without any drive
#[inline]
pub fn receive(elapsed_ns: u64) {
    active(|gaps| gaps.span.recv_parse_ns += elapsed_ns);
}

/// Add `elapsed_ns` of sending requests, without any drive or receive phase
#[inline]
pub fn send(elapsed_ns: u64) {
    active(|gaps| gaps.span.send_ns += elapsed_ns);
}

/// Count `count` requests whose send completed
#[inline]
pub fn sent(count: usize) {
    active(|gaps| gaps.span.requests_sent += count as u64);
}

/// Close the window: the span in progress is dropped, later drives not seen
pub fn stop() {
    GAPS.with_borrow_mut(|gaps| gaps.active = false);
}

/// Close the window if still open, log it, and forget it
#[cold]
pub fn finish(thread_id: usize) {
    let gaps = GAPS.take();
    tracing::info!(
        "drive_gaps thread={thread_id} drives={} complete_spans={} diag_cost_mean_ns={:.1} \
         diag_cost_total_ns={} (diag_cost: drive start to just before Network::drive, i.e. the \
         thread CPU clock read and span accounting; part of other_ns; without the phase hooks \
         and the stamp at the drive's return)",
        gaps.drives,
        gaps.spans,
        gaps.cost_ns as f64 / gaps.drives.max(1) as f64,
        gaps.cost_ns,
    );
    for (i, span) in gaps.top.iter().take_while(|span| span.gap_ns > 0).enumerate() {
        let parts = span.drive_ns + span.recv_parse_ns + span.send_ns;
        tracing::info!(
            "drive_gaps thread={thread_id} rank={} start_offset_ns={} gap_ns={} drive_ns={} \
             recv_parse_ns={} send_ns={} other_ns={} diag_cost_ns={} thread_cpu_ns={} \
             rx_frames={} read_bytes={} requests_sent={}",
            i + 1,
            span.start_ns - gaps.window_start_ns,
            span.gap_ns,
            span.drive_ns,
            span.recv_parse_ns,
            span.send_ns,
            span.gap_ns as i64 - parts as i64,
            span.diag_cost_ns,
            span.thread_cpu_ns,
            span.rx_frames,
            span.read_bytes,
            span.requests_sent,
        );
    }
}

/// The ntcp transport's hooks
#[cfg(all(target_os = "linux", feature = "ntcp"))]
pub(crate) mod hooks {
    use super::{active, Gaps, Span, GAPS, TOP};
    use crate::time_ns;

    /// Start a window at `start_ns`; its first span starts with its first drive
    pub fn open(start_ns: u64) {
        GAPS.set(Gaps {
            active: true,
            window_start_ns: start_ns,
            ..Gaps::default()
        });
    }

    /// End the span in progress and start the next with the drive that starts
    /// at `now`; returns the time just before `Network::drive`, for [`end`]
    #[inline]
    pub fn begin(now: u64) -> u64 {
        active(|gaps| {
            let cpu_ns = thread_cpu_ns();
            if let Some(start_cpu_ns) = gaps.cpu_ns.replace(cpu_ns) {
                gaps.span.gap_ns = now - gaps.span.start_ns;
                gaps.span.thread_cpu_ns = cpu_ns - start_cpu_ns;
                gaps.spans += 1;
                if gaps.span.gap_ns > gaps.top[TOP - 1].gap_ns {
                    insert(&mut gaps.top, gaps.span);
                }
            }
            gaps.span = Span { start_ns: now, ..Span::default() };
            gaps.drives += 1;
            let before = time_ns();
            // `now` never steps back, `time_ns` may when the thread changes CPU
            gaps.span.diag_cost_ns = before.saturating_sub(now);
            gaps.cost_ns += gaps.span.diag_cost_ns;
            before
        })
    }

    /// The drive that `begin` returned `before` for returned with `frames`
    #[inline]
    pub fn end(before: u64, frames: usize) {
        active(|gaps| {
            gaps.span.drive_ns = time_ns().saturating_sub(before);
            gaps.span.rx_frames = frames as u64;
        });
    }

    /// Count `bytes` read from a connection
    #[inline]
    pub fn read(bytes: usize) {
        active(|gaps| gaps.span.read_bytes += bytes as u64);
    }

    /// Put `span`, longer than the last of `top`, in its place
    #[cold]
    fn insert(top: &mut [Span; TOP], span: Span) {
        let mut i = TOP - 1;
        while i > 0 && top[i - 1].gap_ns < span.gap_ns {
            top[i] = top[i - 1];
            i -= 1;
        }
        top[i] = span;
    }

    fn thread_cpu_ns() -> u64 {
        let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `ts` is a valid timespec to write to
        let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
        assert_eq!(
            rc,
            0,
            "clock_gettime(CLOCK_THREAD_CPUTIME_ID): {}",
            std::io::Error::last_os_error()
        );
        ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
    }
}
