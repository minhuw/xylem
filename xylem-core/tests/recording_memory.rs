//! Recording must not stop a worker for memory: while it waits for the kernel
//! its receive queue fills, and the server's answers look late.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::time::Duration;
use xylem_core::stats::{LatencyBreakdown, SamplingPolicy, StatsRecorder, TupleStatsCollector};
use xylem_core::timing::time_ns;

const CONNECTIONS: usize = 32;
/// Enough that a buffer that doubles would grow from 1 MiB to 2 MiB
const PASSES: usize = 5_000;

struct Counting;

thread_local! {
    static ASKED: Cell<usize> = const { Cell::new(0) };
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn ask(size: usize) {
    ASKED.set(ASKED.get() + size);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ask(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ask(size);
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[test]
fn no_pass_asks_for_much_memory_with_records_of_every_latency() {
    let hour = Duration::from_secs(3600);
    let mut stats = TupleStatsCollector::new(SamplingPolicy::Unlimited, hour);
    stats.register_group_policy(0, SamplingPolicy::Unlimited);
    let (mut most, mut expected) = ((0, 0), Vec::new());
    for pass in 0..PASSES {
        // What the worker does while it has nothing to send or receive
        while StatsRecorder::prepare(&mut stats, time_ns()) {}
        let before = ASKED.get();
        for connection in 0..CONNECTIONS {
            let latency = Duration::from_nanos((pass * CONNECTIONS + connection) as u64 + 1);
            let breakdown = LatencyBreakdown::user_space(latency);
            stats.record_response(0, connection, 1, latency, &breakdown);
        }
        let asked = ASKED.get() - before;
        // Sample 513 starts a new block on every connection. Allow room for
        // block descriptors, well below the 128 KiB of sample blocks alone.
        if pass == 512 {
            assert!(asked < 32 * 1024, "pass {pass} asked for {asked} bytes");
        }
        most = most.max((asked, pass));
        expected.extend((0..CONNECTIONS).map(|c| (pass * CONNECTIONS + c) as u64 + 1));
    }
    // Buffers up to one block of 4 KiB each still double, in one pass at worst
    assert!(most.0 < 256 * 1024, "pass {} asked for {} bytes", most.1, most.0);

    // Every latency is still there, in the group's and in the global storage
    let last = expected.len() as u64;
    let groups = stats.aggregate_by_group(hour);
    assert_eq!(groups.len(), 1);
    let group = &groups[&0];
    assert_eq!(group.percentile_sample_count, Some(last));
    assert_eq!(group.max_latency, Some(Duration::from_nanos(last)));
    assert_eq!(group.latency_p50, Duration::from_nanos(last / 2 + 1));
    let global = stats.aggregate_global(hour);
    assert_eq!(global.percentile_sample_count, Some(last));
    assert_eq!(global.latency_p50, Duration::from_nanos(last / 2 + 1));
}
