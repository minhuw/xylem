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

#[cfg(all(target_os = "linux", feature = "ntcp"))]
use ntcp_native::WALK_NAMES;
use std::cell::RefCell;

#[cfg(not(all(target_os = "linux", feature = "ntcp")))]
const WALK_NAMES: &[&str] = &[];

/// Entries visited by each of ntcp's walks, in the order of `WALK_NAMES`
type Walks = [u64; WALK_NAMES.len()];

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
    rx_frames: u64,
    /// Frames its drive transmitted
    drive_tx: u64,
    /// `Network::push` calls, the frames they transmitted and their time,
    /// part of `send_ns` for the pushes of a send phase
    pushes: u64,
    push_tx: u64,
    push_ns: u64,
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
    /// The thread's walks at its start, `None` before the window's first drive
    walks: Option<Walks>,
    /// Longest first, with the walks of each; unused places have a `gap_ns`
    /// of 0
    top: [(Span, Option<Walks>); TOP],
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
         walk count snapshot and span accounting; part of other_ns; without the phase and push \
         hooks, the stamp at the drive's return and ntcp's own counting)",
        gaps.drives,
        gaps.spans,
        gaps.cost_ns as f64 / gaps.drives.max(1) as f64,
        gaps.cost_ns,
    );
    for (i, (span, walks)) in gaps.top.iter().take_while(|top| top.0.gap_ns > 0).enumerate() {
        let parts = span.drive_ns + span.recv_parse_ns + span.send_ns;
        let walks: String = WALK_NAMES
            .iter()
            .zip(walks.iter().flatten())
            .map(|(name, entries)| format!(" walk_{name}={entries}"))
            .collect();
        tracing::info!(
            "drive_gaps thread={thread_id} rank={} start_offset_ns={} gap_ns={} drive_ns={} \
             recv_parse_ns={} send_ns={} other_ns={} diag_cost_ns={} rx_frames={} \
             read_bytes={} requests_sent={} drive_tx={} pushes={} push_tx={} push_ns={}{walks}",
            i + 1,
            span.start_ns - gaps.window_start_ns,
            span.gap_ns,
            span.drive_ns,
            span.recv_parse_ns,
            span.send_ns,
            span.gap_ns as i64 - parts as i64,
            span.diag_cost_ns,
            span.rx_frames,
            span.read_bytes,
            span.requests_sent,
            span.drive_tx,
            span.pushes,
            span.push_tx,
            span.push_ns,
        );
    }
}

/// The ntcp transport's hooks
#[cfg(all(target_os = "linux", feature = "ntcp"))]
pub(crate) mod hooks {
    use super::{active, Gaps, Span, Walks, GAPS, TOP};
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
            let walks = ntcp_native::walk_counts();
            if let Some(start) = &gaps.walks {
                gaps.span.gap_ns = now - gaps.span.start_ns;
                gaps.spans += 1;
                if gaps.span.gap_ns > gaps.top[TOP - 1].0.gap_ns {
                    insert(&mut gaps.top, gaps.span, start, &walks);
                }
            }
            gaps.walks = Some(walks);
            gaps.span = Span { start_ns: now, ..Span::default() };
            gaps.drives += 1;
            let before = time_ns();
            // `now` never steps back, `time_ns` may when the thread changes CPU
            gaps.span.diag_cost_ns = before.saturating_sub(now);
            gaps.cost_ns += gaps.span.diag_cost_ns;
            before
        })
    }

    /// The drive that `begin` returned `before` for returned: it received
    /// `frames` and sent `transmitted`
    #[inline]
    pub fn end(before: u64, frames: usize, transmitted: usize) {
        active(|gaps| {
            gaps.span.drive_ns = time_ns().saturating_sub(before);
            gaps.span.rx_frames = frames as u64;
            gaps.span.drive_tx = transmitted as u64;
        });
    }

    /// Count one `Network::push` call, the frames it sent and its time
    #[inline]
    pub fn push(transmitted: usize, elapsed_ns: u64) {
        active(|gaps| {
            gaps.span.pushes += 1;
            gaps.span.push_tx += transmitted as u64;
            gaps.span.push_ns += elapsed_ns;
        });
    }

    /// Count `bytes` read from a connection
    #[inline]
    pub fn read(bytes: usize) {
        active(|gaps| gaps.span.read_bytes += bytes as u64);
    }

    /// Put `span`, longer than the last of `top`, in its place, with the
    /// walks from its `start` to its `end`
    #[cold]
    fn insert(top: &mut [(Span, Option<Walks>); TOP], span: Span, start: &Walks, end: &Walks) {
        let mut i = TOP - 1;
        while i > 0 && top[i - 1].0.gap_ns < span.gap_ns {
            top[i] = top[i - 1];
            i -= 1;
        }
        top[i] = (span, Some(std::array::from_fn(|walk| end[walk] - start[walk])));
    }
}
