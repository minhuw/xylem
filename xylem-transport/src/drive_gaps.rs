//! Throwaway diagnosis: the longest times between two consecutive receive
//! polls of a worker's DPDK queue, and what ran in them.
//!
//! A gap runs from the end of one poll to the end of the next, empty polls
//! included: DPDK calls [`hooks::polled`] inside `rte_eth_rx_burst`, right
//! after the PMD's receive function returned. So a gap starts with the
//! delivery of the burst that opened it, and ends with the PMD call that
//! closes it, whose own time DPDK gives no hook to split off.
//!
//! `Network::drive` polls never, once or several times, after timers, retained
//! input and some transmits. Its time is split at each poll. The frames it
//! sent are known only once it returns, and are never split: see
//! [`Gap::drive_tx`] and [`Gap::close_drive_tx`].
//!
//! All state is the calling thread's own. The ntcp transport opens the window
//! and marks drives and pushes, the worker reports its phases and calls
//! [`stop`] when the window closes, and [`LogOnDrop`] logs it however the run
//! ends. Outside a window every hook only checks a flag.

use crate::{stack_samples, time_ns};
use std::cell::{Cell, RefCell};

/// Longest gaps kept
const TOP: usize = 5;

/// From the end of one receive poll to the end of the next
#[derive(Clone, Copy, Default)]
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
struct Gap {
    start_ns: u64,
    gap_ns: u64,
    /// Drives that started in it: 0 if one drive made both polls, more than 1
    /// if drives passed without a poll
    drives: u64,
    /// Time in `Network::drive`, the closing PMD call included
    drive_ns: u64,
    /// Of `drive_ns`: from the opening poll to the return of its drive
    drive_tail_ns: u64,
    /// Of `drive_ns`: from the start of the closing poll's drive to the end
    /// of that poll; 0 if the same drive made the opening one
    drive_head_ns: u64,
    recv_parse_ns: u64,
    send_ns: u64,
    /// Worker phases that began before the gap did, whose whole time it got
    split_phases: u64,
    /// `Network::push` calls, the frames they sent and their time, which is
    /// part of `send_ns`, or of `recv_parse_ns` for sends a response drove
    pushes: u64,
    push_tx: u64,
    push_ns: u64,
    /// Pushes left to the next drive, since an earlier one sent a full burst
    deferred_pushes: u64,
    /// Frames sent by the drives that returned in it. The opening poll's
    /// drive counts whole, with what it sent before that poll.
    drive_tx: u64,
    /// The closing poll's drive, counted from 1, and the frames it sent in
    /// all, before and after that poll; `None` if it did not return
    close_drive: u64,
    close_drive_tx: Option<u64>,
    /// Frames of the opening poll, delivered in the gap, and the most it took
    rx_frames: u16,
    rx_max: u16,
    /// Frames of the closing poll, and the most it took
    close_rx_frames: u16,
    close_rx_max: u16,
    read_bytes: u64,
    requests_sent: u64,
}

#[derive(Default)]
#[cfg_attr(not(all(target_os = "linux", feature = "ntcp")), allow(dead_code))]
struct Gaps {
    /// Whether there is a window to log, and whether it is still open
    opened: bool,
    active: bool,
    window_start_ns: u64,
    /// The gap in progress; before the window's first poll, one to discard
    gap: Gap,
    /// Longest first; unused places have a `gap_ns` of 0
    top: [Gap; TOP],
    /// Whether `top` has gaps closed by the running drive
    close_tx_due: bool,
    /// The start of the running drive, or its last poll
    drive_from_ns: Option<u64>,
    drive_polls: u64,
    drives: u64,
    drives_without_poll: u64,
    drives_with_more_polls: u64,
    polls: u64,
    empty_polls: u64,
    /// Frames the polls returned, and those the drives reported as received
    polled_frames: u64,
    received: u64,
    /// The window's clipped ends: before its first poll and after its last
    head_ns: u64,
    tail_ns: u64,
}

thread_local! {
    static GAPS: RefCell<Gaps> = RefCell::default();
    /// The queue of this thread's last receive poll, in a window or not
    static QUEUE: Cell<Option<u16>> = const { Cell::new(None) };
}

/// Run `f` on this thread's state if its window is open
#[inline]
fn active(f: impl FnOnce(&mut Gaps)) {
    GAPS.with_borrow_mut(|gaps| {
        if gaps.active {
            f(gaps)
        }
    });
}

/// Add `elapsed_ns` of reading and parsing responses since `start_ns`, without
/// any drive
#[inline]
pub fn receive(start_ns: u64, elapsed_ns: u64) {
    active(|gaps| {
        gaps.gap.recv_parse_ns += elapsed_ns;
        gaps.gap.split_phases += u64::from(start_ns < gaps.gap.start_ns);
    });
}

/// Add `elapsed_ns` of sending requests since `start_ns`, without any drive or
/// receive phase
#[inline]
pub fn send(start_ns: u64, elapsed_ns: u64) {
    active(|gaps| {
        gaps.gap.send_ns += elapsed_ns;
        gaps.gap.split_phases += u64::from(start_ns < gaps.gap.start_ns);
    });
}

/// Count `count` requests whose send completed
#[inline]
pub fn sent(count: usize) {
    active(|gaps| gaps.gap.requests_sent += count as u64);
}

/// Close the window: the gap in progress is its tail, later polls are not seen
pub fn stop() {
    active(|gaps| {
        gaps.active = false;
        let from = if gaps.polls > 0 {
            gaps.gap.start_ns
        } else {
            gaps.window_start_ns
        };
        let now = time_ns();
        gaps.tail_ns = now.saturating_sub(from);
        stack_samples::end(now, 0, false, gaps.window_start_ns, || None);
        stack_samples::close();
    });
}

/// Closes and logs thread `.0`'s window when dropped, if it opened one, so
/// that a run that fails logs it too, before its error gets out
pub struct LogOnDrop(pub usize);

impl Drop for LogOnDrop {
    fn drop(&mut self) {
        stop();
        log(self.0);
    }
}

/// Log the window, if there is one, and forget it
#[cold]
fn log(thread_id: usize) {
    let gaps = GAPS.take();
    if !gaps.opened {
        return;
    }
    let Some(queue) = QUEUE.get().filter(|_| gaps.polls > 0) else {
        tracing::error!(
            "drive_gaps thread={thread_id} drives={} polls=0: no DPDK receive poll was seen in \
             the window, so no gap was measured",
            gaps.drives
        );
        return;
    };
    tracing::info!(
        "drive_gaps thread={thread_id} queue={queue} polls={} empty_polls={} polled_frames={} \
         drives={} drives_without_poll={} drives_with_more_polls={} drive_received={} head_ns={} \
         tail_ns={} (gaps run from poll end to poll end; head and tail are clipped by the window \
         and not ranked; drive_tx: whole drives that returned in the gap, the opening poll's \
         included; close_drive_tx: the closing poll's whole drive, known at its return)",
        gaps.polls,
        gaps.empty_polls,
        gaps.polled_frames,
        gaps.drives,
        gaps.drives_without_poll,
        gaps.drives_with_more_polls,
        gaps.received,
        gaps.head_ns,
        gaps.tail_ns,
    );
    for (i, gap) in gaps.top.iter().take_while(|gap| gap.gap_ns > 0).enumerate() {
        let parts = gap.drive_ns + gap.recv_parse_ns + gap.send_ns;
        let close_drive_tx =
            gap.close_drive_tx.map_or_else(|| "unknown".to_string(), |tx| tx.to_string());
        tracing::info!(
            "drive_gaps thread={thread_id} queue={queue} rank={} start_offset_ns={} gap_ns={} \
             drive_ns={} drive_tail_ns={} drive_head_ns={} recv_parse_ns={} send_ns={} \
             other_ns={} drives={} pushes={} push_ns={} push_tx={} deferred_pushes={} \
             drive_tx={} close_drive_tx={close_drive_tx} rx_frames={} rx_max={} \
             close_rx_frames={} close_rx_max={} read_bytes={} requests_sent={} split_phases={}",
            i + 1,
            gap.start_ns.saturating_sub(gaps.window_start_ns),
            gap.gap_ns,
            gap.drive_ns,
            gap.drive_tail_ns,
            gap.drive_head_ns,
            gap.recv_parse_ns,
            gap.send_ns,
            gap.gap_ns as i64 - parts as i64,
            gap.drives,
            gap.pushes,
            gap.push_ns,
            gap.push_tx,
            gap.deferred_pushes,
            gap.drive_tx,
            gap.rx_frames,
            gap.rx_max,
            gap.close_rx_frames,
            gap.close_rx_max,
            gap.read_bytes,
            gap.requests_sent,
            gap.split_phases,
        );
    }
}

/// The ntcp transport's hooks
#[cfg(all(target_os = "linux", feature = "ntcp"))]
pub(crate) mod hooks {
    use super::{active, Gap, Gaps, GAPS, QUEUE, TOP};
    use crate::stack_samples::{self, Moves};
    use crate::time_ns;

    /// Start a window at `start_ns`; its first gap starts with its first poll
    ///
    /// # Panics
    ///
    /// If the backend's polls are `stamped`, yet none was on this thread,
    /// though its connections are open: the callback does not run.
    pub fn open(start_ns: u64, stamped: bool) {
        assert!(
            !stamped || QUEUE.get().is_some(),
            "drive_gaps: the DPDK queue's receive callback never ran on this thread"
        );
        GAPS.set(Gaps {
            opened: true,
            active: true,
            window_start_ns: start_ns,
            ..Gaps::default()
        });
        stack_samples::open(start_ns);
    }

    /// A drive starts at `now`
    #[inline]
    pub fn begin(now: u64, moves: impl FnOnce() -> Moves) {
        active(|gaps| {
            stack_samples::begin(now, moves);
            gaps.drive_from_ns = Some(now);
            gaps.drive_polls = 0;
            gaps.drives += 1;
            gaps.gap.drives += 1;
        });
    }

    /// The PMD just returned `frames` of at most `max` from a poll of `queue`:
    /// end the gap in progress and start the next
    #[inline]
    #[cfg_attr(not(feature = "ntcp-dpdk"), allow(dead_code))]
    pub fn polled(queue: u16, frames: u16, max: u16) {
        let now = time_ns();
        QUEUE.set(Some(queue));
        active(|gaps| {
            if let Some(from) = &mut gaps.drive_from_ns {
                let drive_ns = now.saturating_sub(*from);
                *from = now;
                gaps.gap.drive_ns += drive_ns;
                if gaps.gap.drives > 0 {
                    gaps.gap.drive_head_ns = drive_ns;
                }
            }
            if gaps.polls == 0 {
                gaps.head_ns = now.saturating_sub(gaps.window_start_ns);
            } else {
                gaps.gap.gap_ns = now.saturating_sub(gaps.gap.start_ns);
                if gaps.gap.gap_ns > gaps.top[TOP - 1].gap_ns {
                    gaps.gap.close_drive = gaps.drives;
                    gaps.gap.close_rx_frames = frames;
                    gaps.gap.close_rx_max = max;
                    insert(&mut gaps.top, gaps.gap);
                    gaps.close_tx_due = true;
                }
            }
            gaps.polls += 1;
            gaps.drive_polls += 1;
            gaps.empty_polls += u64::from(frames == 0);
            gaps.polled_frames += u64::from(frames);
            gaps.gap = Gap {
                start_ns: now,
                rx_frames: frames,
                rx_max: max,
                ..Gap::default()
            };
        });
    }

    /// The running drive returned: it `received` and `transmitted` so many
    /// frames in all, and `full` tells whether it took a whole receive burst
    #[inline]
    pub fn end(received: usize, transmitted: usize, full: bool, moves: impl FnOnce() -> Moves) {
        active(|gaps| {
            let Some(from) = gaps.drive_from_ns.take() else {
                return;
            };
            let now = time_ns();
            let drive_ns = now.saturating_sub(from);
            stack_samples::end(now, received, full, gaps.window_start_ns, || Some(moves()));
            gaps.gap.drive_ns += drive_ns;
            if gaps.gap.drives == 0 {
                gaps.gap.drive_tail_ns = drive_ns;
            }
            gaps.gap.drive_tx += transmitted as u64;
            gaps.received += received as u64;
            gaps.drives_without_poll += u64::from(gaps.drive_polls == 0);
            gaps.drives_with_more_polls += u64::from(gaps.drive_polls > 1);
            if std::mem::take(&mut gaps.close_tx_due) {
                for gap in gaps.top.iter_mut().filter(|gap| gap.close_drive == gaps.drives) {
                    gap.close_drive_tx = Some(transmitted as u64);
                }
            }
        });
    }

    /// Count one `Network::push` call since `start_ns`, and the frames it sent
    #[inline]
    pub fn push(start_ns: u64, transmitted: usize) {
        active(|gaps| {
            gaps.gap.pushes += 1;
            gaps.gap.push_tx += transmitted as u64;
            gaps.gap.push_ns += time_ns().saturating_sub(start_ns);
        });
    }

    /// Count a push left to the next drive
    #[inline]
    pub fn push_deferred() {
        active(|gaps| gaps.gap.deferred_pushes += 1);
    }

    /// Count `bytes` read from a connection
    #[inline]
    pub fn read(bytes: usize) {
        active(|gaps| gaps.gap.read_bytes += bytes as u64);
    }

    /// Put `gap`, longer than the last of `top`, in its place
    #[cold]
    fn insert(top: &mut [Gap; TOP], gap: Gap) {
        let mut i = TOP - 1;
        while i > 0 && top[i - 1].gap_ns < gap.gap_ns {
            top[i] = top[i - 1];
            i -= 1;
        }
        top[i] = gap;
    }
}
