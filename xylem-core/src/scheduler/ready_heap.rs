//! ReadyHeap - Min-heap for efficient connection scheduling
//!
//! This is a data structure (not a scheduler) that maintains connections in a min-heap
//! ordered by their next send time. It enables O(log N) lookup of the next ready
//! connection instead of O(N) iteration.
//!
//! The actual scheduling decisions are made by each connection's `Policy` - this heap
//! just organizes them efficiently for lookup.
//!
//! ## Scheduling Invariant
//!
//! Each connection maintains an `on_heap` flag to ensure the invariant:
//! **A connection is on the heap ⟺ it can send and is ready**
//!
//! This invariant ensures:
//! - **No duplicate entries**: Each connection appears at most once on the heap
//! - **Efficient scheduling**: No stale entries to filter during `pick_connection()`
//! - **Clear state machine**: Explicit transitions when adding/removing from heap
//!
//! The heap itself doesn't enforce uniqueness (it's just a BinaryHeap), but the
//! ConnectionPool maintains the invariant by checking the `on_heap` flag before
//! calling `push()`.
//!
//! ## Architecture
//!
//! ```text
//! ReadyHeap (data structure)
//! └── Min-Heap of (next_send_time, connection_id)
//!
//! ConnectionPool (owns the heap + maintains invariant)
//! └── Connections (each with own Policy + on_heap flag)
//!     ├── Connection 0: FixedRatePolicy(1000 req/s), on_heap=true
//!     ├── Connection 1: PoissonPolicy(500 req/s), on_heap=false (pipeline full)
//!     └── Connection 2: ClosedLoopPolicy, on_heap=true
//! ```

use std::cmp::Ordering;
use std::collections::BinaryHeap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SlotKey {
    pub id: usize,
    pub generation: u64,
}

const MAX_BATCH: usize = 64;

/// With identical deadlines, BinaryHeap's pop order depends only on the
/// number of insertions. Use the actual heap to derive that permutation.
fn pop_orders() -> &'static [[u8; MAX_BATCH]; MAX_BATCH + 1] {
    static ORDERS: std::sync::OnceLock<[[u8; MAX_BATCH]; MAX_BATCH + 1]> =
        std::sync::OnceLock::new();
    ORDERS.get_or_init(|| {
        let mut orders = [[0; MAX_BATCH]; MAX_BATCH + 1];
        let mut heap = BinaryHeap::with_capacity(MAX_BATCH);
        for (n, order) in orders.iter_mut().enumerate() {
            for i in 0..n {
                heap.push(HeapEntry::new(None, i));
            }
            for entry in &mut order[..n] {
                *entry = heap.pop().unwrap().key.id as u8;
            }
        }
        orders
    })
}

struct ImmediateBatch {
    entries: Vec<SlotKey>,
    consumed: usize,
    orders: &'static [[u8; MAX_BATCH]; MAX_BATCH + 1],
}

/// Entry in the ready heap
///
/// Orders connections by their next send time (earliest first).
/// Connections with `None` (closed-loop, always ready) have highest priority.
#[derive(Debug, Clone, Eq, PartialEq)]
struct HeapEntry {
    /// When this connection should send next (None = ready immediately)
    next_send_time_ns: Option<u64>,
    /// Connection index
    key: SlotKey,
}

impl HeapEntry {
    fn new(next_send_time_ns: Option<u64>, conn_idx: usize) -> Self {
        Self {
            next_send_time_ns,
            key: SlotKey { id: conn_idx, generation: 0 },
        }
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse ordering for min-heap (BinaryHeap is max-heap by default)
        // None (closed-loop) has highest priority (smallest)
        match (self.next_send_time_ns, other.next_send_time_ns) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Greater, // None > Some for max-heap = highest priority
            (Some(_), None) => Ordering::Less,
            (Some(a), Some(b)) => b.cmp(&a), // Reverse order for min-heap
        }
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Min-heap of connections ordered by next send time
///
/// This is a data structure for efficient O(log N) lookup of the next ready connection.
/// Each connection's `Policy` decides when it should send - this heap just organizes
/// them for fast retrieval.
///
/// # Example
///
/// ```
/// use xylem_core::scheduler::ReadyHeap;
///
/// let mut heap = ReadyHeap::new();
///
/// // Add connections (with their ready times from their policies)
/// heap.push(0, Some(1000)); // conn 0 ready at t=1000ns
/// heap.push(1, Some(2000)); // conn 1 ready at t=2000ns
/// heap.push(2, None);       // conn 2 ready immediately (closed-loop)
///
/// // Pop next ready connection
/// let current_time = 500;
/// if let Some(conn_id) = heap.pop_ready(current_time) {
///     println!("Send on connection {}", conn_id);
/// }
/// ```
pub struct ReadyHeap {
    /// Min-heap of connections ordered by next send time
    heap: BinaryHeap<HeapEntry>,
    batch: Option<ImmediateBatch>,
}

impl ReadyHeap {
    /// Create a new ready heap
    pub fn new() -> Self {
        Self { heap: BinaryHeap::new(), batch: None }
    }

    /// Add a connection to the heap with its next send time
    ///
    /// # Parameters
    /// - `connection_id`: Connection ID
    /// - `next_send_time_ns`: When this connection should send next (None = ready immediately)
    pub fn push(&mut self, connection_id: usize, next_send_time_ns: Option<u64>) {
        self.push_slot(SlotKey { id: connection_id, generation: 0 }, next_send_time_ns);
    }

    pub(crate) fn batches_enabled(&self) -> bool {
        self.batch.is_some()
    }

    pub(crate) fn enable_batches(&mut self) {
        self.batch = Some(ImmediateBatch {
            entries: Vec::with_capacity(MAX_BATCH),
            consumed: 0,
            orders: pop_orders(),
        });
    }

    /// Replay membership mutations only. Generating, submitting and sampling
    /// are worker operations and are never replayed.
    fn restore_heap(&mut self) {
        if let Some(batch) = &mut self.batch {
            for key in batch.entries.drain(..) {
                self.heap.push(HeapEntry { next_send_time_ns: None, key });
            }
            for _ in 0..batch.consumed {
                self.heap.pop().unwrap();
            }
            batch.consumed = 0;
        }
    }

    pub(crate) fn disable_batches(&mut self) {
        self.restore_heap();
        self.batch = None;
    }

    pub(crate) fn push_slot(&mut self, key: SlotKey, next_send_time_ns: Option<u64>) {
        if let Some(batch) = &mut self.batch {
            if self.heap.is_empty()
                && next_send_time_ns.is_none()
                && batch.consumed == 0
                && batch.entries.len() < MAX_BATCH
            {
                batch.entries.push(key);
                return;
            }
            self.restore_heap();
        }
        self.heap.push(HeapEntry { next_send_time_ns, key });
    }

    /// Pop the next connection that is ready to send
    ///
    /// Returns the connection ID whose next send time is <= current_time,
    /// or None if no connection is ready.
    ///
    /// # Parameters
    /// - `current_time_ns`: Current time in nanoseconds
    ///
    /// # Returns
    /// - `Some(connection_id)`: Connection ID that is ready to send
    /// - `None`: No connection is ready yet
    pub fn pop_ready(&mut self, current_time_ns: u64) -> Option<usize> {
        self.pop_slot(current_time_ns).map(|key| key.id)
    }

    pub(crate) fn pop_slot(&mut self, now: u64) -> Option<SlotKey> {
        if let Some(batch) = &mut self.batch {
            if !batch.entries.is_empty() {
                let order = &batch.orders[batch.entries.len()];
                let key = batch.entries[order[batch.consumed] as usize];
                batch.consumed += 1;
                if batch.consumed == batch.entries.len() {
                    batch.entries.clear();
                    batch.consumed = 0;
                }
                return Some(key);
            }
        }
        if self.heap.peek()?.next_send_time_ns.is_some_and(|t| t > now) {
            return None;
        }
        self.heap.pop().map(|entry| entry.key)
    }

    /// Peek at the next ready time (when the next connection will be ready)
    ///
    /// Useful for sleep/busy-wait decisions.
    ///
    /// # Returns
    /// - `Some(time_ns)`: Next time when a connection will be ready
    /// - `None`: A connection is ready now (closed-loop) or heap is empty
    pub fn peek_next_time(&self) -> Option<u64> {
        self.heap.peek()?.next_send_time_ns
    }

    /// Check if any connection is ready to send now
    ///
    /// # Parameters
    /// - `current_time_ns`: Current time in nanoseconds
    pub fn has_ready(&self, current_time_ns: u64) -> bool {
        if self.batch.as_ref().is_some_and(|b| !b.entries.is_empty()) {
            return true;
        }
        if let Some(entry) = self.heap.peek() {
            match entry.next_send_time_ns {
                None => true, // Closed-loop: always ready
                Some(ready_time) => ready_time <= current_time_ns,
            }
        } else {
            false
        }
    }

    /// Clear all entries from the heap
    pub fn clear(&mut self) {
        self.heap.clear();
        if let Some(b) = &mut self.batch {
            b.entries.clear();
            b.consumed = 0;
        }
    }

    /// Get the number of entries in the heap
    pub fn len(&self) -> usize {
        self.heap.len() + self.batch.as_ref().map_or(0, |b| b.entries.len() - b.consumed)
    }

    /// Check if the heap is empty
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for ReadyHeap {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immediate_bursts_match_heap_ties_through_interleaving_and_overflow() {
        for n in 0..=MAX_BATCH + 1 {
            for boundary in 0..=n {
                let mut reference = ReadyHeap::new();
                let mut candidate = ReadyHeap::new();
                candidate.enable_batches();
                for i in 0..n {
                    let key = SlotKey {
                        id: i * 73 % 257,
                        generation: i as u64 + 1,
                    };
                    reference.push_slot(key, None);
                    candidate.push_slot(key, None);
                }
                for _ in 0..boundary {
                    assert_eq!(candidate.pop_slot(0), reference.pop_slot(0));
                }
                if boundary % 2 == 0 {
                    candidate.disable_batches();
                }
                // Interleaved insertion after consuming a prefix must restore
                // the precise parent heap, including tied original entries.
                reference.push(500, None);
                candidate.push(500, None);
                reference.push(501, Some(17));
                candidate.push(501, Some(17));
                while reference.has_ready(0) {
                    assert_eq!(candidate.pop_slot(0), reference.pop_slot(0));
                }
                assert_eq!(candidate.peek_next_time(), Some(17));
                assert_eq!(candidate.pop_slot(17), reference.pop_slot(17));
                assert!(candidate.is_empty());
            }
        }
    }

    #[test]
    fn test_heap_entry_ordering() {
        // None (closed-loop) should have highest priority
        let closed_loop = HeapEntry::new(None, 0);
        let timed = HeapEntry::new(Some(1000), 1);

        // In max-heap, greater means higher priority (popped first)
        assert!(closed_loop > timed);
    }

    #[test]
    fn test_heap_entry_ordering_times() {
        // Earlier times should have higher priority
        let early = HeapEntry::new(Some(1000), 0);
        let late = HeapEntry::new(Some(2000), 1);

        assert!(early > late); // early has higher priority
    }

    #[test]
    fn test_ready_heap_closed_loop() {
        let mut heap = ReadyHeap::new();

        // Add closed-loop connection (always ready)
        heap.push(0, None);

        // Should be ready immediately
        let ready = heap.pop_ready(0);
        assert_eq!(ready, Some(0));
    }

    #[test]
    fn test_ready_heap_timed() {
        let mut heap = ReadyHeap::new();

        // Add connection ready at t=1000
        heap.push(0, Some(1000));

        // Not ready at t=500
        let ready = heap.pop_ready(500);
        assert_eq!(ready, None);

        // Ready at t=1000
        heap.push(0, Some(1000));
        let ready = heap.pop_ready(1000);
        assert_eq!(ready, Some(0));

        // Ready at t=1500 (past ready time)
        heap.push(0, Some(1000));
        let ready = heap.pop_ready(1500);
        assert_eq!(ready, Some(0));
    }

    #[test]
    fn test_ready_heap_multiple_connections() {
        // Test 1: Pick earliest ready connection
        let mut heap = ReadyHeap::new();
        heap.push(0, Some(3000));
        heap.push(1, Some(1000)); // Earliest
        heap.push(2, Some(2000));

        // At t=500: none ready
        assert_eq!(heap.pop_ready(500), None);

        // At t=1000: conn 1 ready (earliest), heap is cleared after pick
        assert_eq!(heap.pop_ready(1000), Some(1));

        // Test 2: Pick second earliest
        heap.clear();
        heap.push(0, Some(3000));
        heap.push(2, Some(2000)); // Now earliest

        assert_eq!(heap.pop_ready(2000), Some(2));

        // Test 3: Pick last one
        heap.clear();
        heap.push(0, Some(3000));

        assert_eq!(heap.pop_ready(3000), Some(0));
    }

    #[test]
    fn test_ready_heap_closed_loop_priority() {
        let mut heap = ReadyHeap::new();

        // Add timed and closed-loop connections
        heap.push(0, Some(1000)); // Timed
        heap.push(1, None); // Closed-loop (highest priority)
        heap.push(2, Some(500)); // Timed (earlier)

        // Closed-loop should be picked first
        assert_eq!(heap.pop_ready(0), Some(1));
    }

    #[test]
    fn test_ready_heap_peek_next_time() {
        let mut heap = ReadyHeap::new();

        // Empty heap
        assert_eq!(heap.peek_next_time(), None);

        // Add connections
        heap.push(0, Some(3000));
        heap.push(1, Some(1000)); // Earliest
        heap.push(2, Some(2000));

        // Should return earliest time
        assert_eq!(heap.peek_next_time(), Some(1000));
    }

    #[test]
    fn test_ready_heap_peek_next_time_closed_loop() {
        let mut heap = ReadyHeap::new();

        // Add closed-loop connection
        heap.push(0, None);
        heap.push(1, Some(1000));

        // Closed-loop means ready now (None)
        assert_eq!(heap.peek_next_time(), None);
    }

    #[test]
    fn test_ready_heap_has_ready() {
        let mut heap = ReadyHeap::new();

        // Empty heap
        assert!(!heap.has_ready(0));

        // Add connection ready at t=1000
        heap.push(0, Some(1000));

        assert!(!heap.has_ready(500)); // Not ready
        assert!(heap.has_ready(1000)); // Ready
        assert!(heap.has_ready(1500)); // Ready (past)
    }

    #[test]
    fn test_ready_heap_clear() {
        let mut heap = ReadyHeap::new();

        heap.push(0, Some(1000));
        heap.push(1, Some(2000));

        assert_eq!(heap.len(), 2);

        heap.clear();

        assert_eq!(heap.len(), 0);
        assert!(heap.is_empty());
    }

    #[test]
    fn test_ready_heap_no_duplicates_with_tracking() {
        let mut heap = ReadyHeap::new();

        heap.push(0, Some(1000));
        assert_eq!(heap.len(), 1);

        heap.push(0, Some(2000));
        assert_eq!(heap.len(), 2, "Heap allows duplicates - ConnectionPool must prevent them");
    }
}
