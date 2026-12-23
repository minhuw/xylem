//! The send buffers of a context, shared by its connections
//!
//! One buffer is kept for every connection the context may have, so that a
//! connection whose peer doesn't read can't stop the others by holding all of
//! them, and one that is written to alone always gets on. The rest is for
//! whoever comes first, and connections that found none are served in the order
//! of their refusals.
#![forbid(unsafe_code)]

use crate::api::ConnId;
use crate::stream::SendBuf;
use std::collections::VecDeque;

#[derive(Debug)]
pub struct SendPool {
    free: Vec<SendBuf>,
    /// Connection places that hold no buffer: as many of `free` are kept
    kept: u32,
    /// Buffers promised to connections that were told to write again
    granted: u32,
    /// Exactly the connections whose share says `waiting`, each once
    waiting: VecDeque<ConnId>,
}

/// One connection's part in the pool
#[derive(Debug, Default)]
pub struct Share {
    held: u32,
    waiting: bool,
    granted: bool,
}

impl SendPool {
    /// `buffers` must be at least `connections`
    pub fn new(buffers: u32, connections: u32) -> Self {
        assert!(buffers >= connections, "one buffer for each connection");
        Self {
            free: (0..buffers).rev().map(SendBuf).collect(),
            kept: connections,
            granted: 0,
            waiting: VecDeque::new(),
        }
    }

    /// Buffers that are free and neither kept nor promised
    fn spare(&self) -> u32 {
        self.free.len() as u32 - self.kept - self.granted
    }

    pub fn available(&self, share: &Share) -> bool {
        share.held == 0 || share.granted || self.spare() > 0
    }

    pub fn take(&mut self, share: &mut Share) -> Option<SendBuf> {
        if !self.available(share) {
            return None;
        }
        if share.held == 0 {
            self.kept -= 1;
        } else if share.granted {
            share.granted = false;
            self.granted -= 1;
        }
        share.held += 1;
        self.free.pop()
    }

    /// Call [`Self::next`] afterwards
    pub fn give_back(&mut self, share: &mut Share, conn: ConnId, buffer: SendBuf) {
        share.held -= 1;
        self.free.push(buffer);
        if share.held == 0 {
            // The one that is kept for it will do: it needs no other's
            self.kept += 1;
            self.forget(share, conn);
        }
    }

    /// `conn` was refused a buffer and wants to know once there is one
    pub fn wait(&mut self, share: &mut Share, conn: ConnId) {
        if !share.waiting && !share.granted {
            share.waiting = true;
            self.waiting.push_back(conn);
        }
    }

    /// The connection doesn't want one any more: it leaves the queue, and
    /// what it was promised is free for others. Call [`Self::next`]
    /// afterwards.
    pub fn forget(&mut self, share: &mut Share, conn: ConnId) {
        if std::mem::take(&mut share.waiting) {
            self.waiting.retain(|other| *other != conn);
        }
        if std::mem::take(&mut share.granted) {
            self.granted -= 1;
        }
    }

    /// The next connection to [`Self::grant`] a buffer, if there is one to
    /// spare
    pub fn next(&mut self) -> Option<ConnId> {
        if self.waiting.is_empty() || self.spare() == 0 {
            return None;
        }
        self.waiting.pop_front()
    }

    /// Promise a buffer to the connection that [`Self::next`] has named
    pub fn grant(&mut self, share: &mut Share) {
        debug_assert!(share.waiting && !share.granted);
        share.waiting = false;
        share.granted = true;
        self.granted += 1;
    }

    pub fn free(&self) -> u32 {
        self.free.len() as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conn(index: u32) -> ConnId {
        ConnId { index, generation: 0 }
    }

    /// A pool with its connections, and the buffers each holds
    struct Users {
        pool: SendPool,
        shares: Vec<Share>,
        held: Vec<Vec<SendBuf>>,
        buffers: usize,
    }

    impl Users {
        fn new(buffers: u32, connections: u32) -> Self {
            Self {
                pool: SendPool::new(buffers, connections),
                shares: (0..connections).map(|_| Share::default()).collect(),
                held: (0..connections).map(|_| Vec::new()).collect(),
                buffers: buffers as usize,
            }
        }

        /// Take a buffer or wait for one
        fn take(&mut self, i: usize) -> bool {
            match self.pool.take(&mut self.shares[i]) {
                Some(buffer) => self.held[i].push(buffer),
                None => {
                    self.pool.wait(&mut self.shares[i], conn(i as u32));
                    return false;
                }
            }
            self.check();
            true
        }

        fn give_back(&mut self, i: usize) {
            let buffer = self.held[i].pop().unwrap();
            self.pool.give_back(&mut self.shares[i], conn(i as u32), buffer);
            self.check();
        }

        fn forget(&mut self, i: usize) {
            self.pool.forget(&mut self.shares[i], conn(i as u32));
            self.check();
        }

        /// Promise what there is, and say to whom
        fn serve(&mut self) -> Vec<u32> {
            let mut served = Vec::new();
            while let Some(id) = self.pool.next() {
                self.pool.grant(&mut self.shares[id.index()]);
                served.push(id.index);
            }
            self.check();
            served
        }

        fn check(&self) {
            let held: usize = self.held.iter().map(Vec::len).sum();
            assert_eq!(held + self.pool.free.len(), self.buffers);
            let without = self.held.iter().filter(|held| held.is_empty()).count();
            assert_eq!(self.pool.kept as usize, without);
            let granted = self.shares.iter().filter(|share| share.granted).count();
            assert_eq!(self.pool.granted as usize, granted);
            assert!(self.pool.free.len() >= without + granted, "promised more than there is");
            let mut waiting: Vec<_> = self.pool.waiting.iter().map(|id| id.index()).collect();
            waiting.sort_unstable();
            let wants = |i: &usize| self.shares[*i].waiting;
            assert_eq!(waiting, (0..self.shares.len()).filter(wants).collect::<Vec<_>>());
        }
    }

    #[test]
    fn a_greedy_connection_leaves_one_buffer_for_each_other() {
        let mut users = Users::new(5, 3);
        while users.take(0) {}
        assert_eq!(users.held[0].len(), 3);
        assert!(users.take(1) && users.take(2));
        assert!(!users.take(1));
        assert_eq!(users.pool.free(), 0);
        // It is kept for the same connection again
        users.give_back(1);
        assert!(users.serve().is_empty());
        assert!(!users.take(0) && users.take(1));
    }

    #[test]
    fn refused_connections_are_served_in_their_order() {
        let mut users = Users::new(5, 3);
        for i in [0, 1, 2, 0, 0] {
            assert!(users.take(i));
        }
        assert!(!users.take(2) && !users.take(1) && !users.take(2));
        assert!(users.serve().is_empty());
        users.give_back(0);
        assert_eq!(users.serve(), [2]);
        // Promised: nobody else gets it
        assert!(!users.take(0) && !users.take(1));
        assert!(users.take(2));
        users.give_back(0);
        assert_eq!(users.serve(), [1]);
        assert!(users.take(1));
    }

    #[test]
    fn who_loses_interest_holds_nothing_back() {
        let mut users = Users::new(4, 3);
        for i in [0, 1, 2, 0] {
            assert!(users.take(i));
        }
        assert!(!users.take(1) && !users.take(2));
        // From the queue
        users.forget(1);
        users.give_back(0);
        assert_eq!(users.serve(), [2]);
        // And with a promise, which goes to the next
        assert!(!users.take(1));
        users.forget(2);
        assert_eq!(users.serve(), [1]);
        // Asking again and again leaves no trace in the queue
        for _ in 0..100 {
            assert!(!users.take(2));
            users.forget(2);
        }
        assert!(users.pool.waiting.is_empty());
    }

    /// With one buffer for each, a connection depends on no other one,
    /// whatever those hold, wait for or were promised
    #[test]
    fn one_connection_alone_always_gets_on() {
        let mut users = Users::new(3, 3);
        for i in 0..3 {
            assert!(users.take(i) && !users.take(i));
        }
        for _ in 0..100 {
            assert!(!users.take(1));
            users.give_back(1);
            assert!(users.serve().is_empty());
            assert!(users.take(1), "its own buffer is back");
        }
    }
}
