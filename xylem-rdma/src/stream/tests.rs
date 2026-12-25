//! Two streams wired together without a device: random orders of events with
//! every byte checked, and every order there is for few slots and bytes

use super::*;
use crate::api::{Cause, Failure};
use std::collections::HashSet;

const PEER: usize = 1;

/// The byte at `position` of the stream that side `side` sends
fn byte(side: usize, position: usize) -> u8 {
    (position as u32).wrapping_mul(0x9e37_79b1).rotate_left(9) as u8 ^ (side as u8 * 0x5a)
}

#[derive(Clone, Debug)]
struct Message {
    header: Header,
    payload: Vec<u8>,
}

impl Message {
    fn arrived(&self) -> Arrived {
        let bytes = HEADER_BYTES + self.payload.len() as u32;
        Arrived {
            header: self.header.encode(),
            bytes,
            immediate: false,
        }
    }
}

/// One side's buffers, and the messages it sent that the peer has not
/// processed yet: on the wire, or in the peer's completion queue
#[derive(Clone, Debug, Default)]
struct Memory {
    receive: Vec<Vec<u8>>,
    /// Receive buffers not in use by an unread message
    posted: Vec<u32>,
    send: Vec<Vec<u8>>,
    free: Vec<u32>,
    /// Buffers of unconfirmed messages
    sending: VecDeque<Option<u32>>,
    out: VecDeque<Message>,
}

impl Wire for Memory {
    fn take(&mut self) -> Option<SendBuf> {
        self.free.pop().map(SendBuf)
    }
    fn give_back(&mut self, buffer: SendBuf) {
        self.free.push(buffer.0);
    }
    fn fill(&mut self, buffer: &SendBuf, at: usize, bytes: &[u8]) {
        self.send[buffer.0 as usize][at..at + bytes.len()].copy_from_slice(bytes);
    }
    fn copy_out(&self, buffer: &RecvBuf, at: usize, bytes: &mut [u8]) {
        bytes.copy_from_slice(&self.receive[buffer.0 as usize][at..at + bytes.len()]);
    }
    fn send(&mut self, header: Header, buffer: Option<SendBuf>) {
        let payload = buffer.as_ref().map_or(vec![], |buffer| {
            self.send[buffer.0 as usize][..header.length as usize].to_vec()
        });
        self.sending.push_back(buffer.map(|buffer| buffer.0));
        self.out.push_back(Message { header, payload });
    }
}

#[derive(Clone, Debug)]
struct Side {
    stream: Stream,
    memory: Memory,
    written: usize,
    read: usize,
    saw_end: bool,
}

/// Both ends of a connection
#[derive(Clone, Debug)]
struct Pair([Side; 2]);

#[derive(Clone, Copy, Debug)]
struct Setup {
    slots: [u16; 2],
    message: [u32; 2],
    queue: u32,
    wait_limit: usize,
    send_buffers: u32,
}

fn limits(setup: &Setup, side: usize) -> Limits {
    Limits {
        hello: Hello {
            slots: setup.slots[side],
            max_message: setup.message[side],
        },
        send_message: setup.message[side],
        send_queue: setup.queue,
        wait_limit: setup.wait_limit,
        wait_buffers: wait_buffers(setup.wait_limit as u32, setup.message[side]) as usize,
    }
}

fn stream(setup: &Setup, side: usize) -> Stream {
    Stream::new(limits(setup, side), limits(setup, side ^ PEER).hello)
}

impl Pair {
    fn new(setup: &Setup) -> Self {
        Self([0, 1].map(|side| {
            let buffers = u32::from(setup.slots[side]) + crate::format::EXTRA_BUFFERS;
            let payload = (setup.message[side] - HEADER_BYTES) as usize;
            Side {
                stream: stream(setup, side),
                memory: Memory {
                    receive: vec![vec![0; payload]; buffers as usize],
                    posted: (0..buffers).collect(),
                    send: vec![vec![0; payload]; setup.send_buffers as usize],
                    free: (0..setup.send_buffers).collect(),
                    ..Memory::default()
                },
                written: 0,
                read: 0,
                saw_end: false,
            }
        }))
    }

    /// Write `len` bytes; how many were taken, and why not more
    fn write(&mut self, side: usize, len: usize) -> (usize, Option<Refusal>) {
        let Side { stream, memory, written, .. } = &mut self.0[side];
        let data: Vec<u8> = (*written..*written + len).map(|at| byte(side, at)).collect();
        let (a, b) = data.split_at(len / 3);
        let slices = [IoSlice::new(a), IoSlice::new(&[]), IoSlice::new(b)];
        let result = stream.write(&slices, memory);
        *written += result.0;
        result
    }

    /// Whether a write got this refusal because too many buffers wait, not too
    /// many bytes: never with a peer that takes full messages
    fn out_of_buffers(&self, side: usize, refusal: Option<Refusal>) -> bool {
        let Stream { limits, waiting, waiting_bytes, .. } = &self.0[side].stream;
        let too_much = matches!(refusal, Some(Refusal::NoSlot | Refusal::QueueFull));
        if !too_much || *waiting_bytes == limits.wait_limit {
            return false;
        }
        assert!(self.0[side ^ PEER].stream.limits.hello.max_message < limits.send_message);
        assert_eq!(waiting.len(), limits.wait_buffers);
        assert_eq!(self.0[side].stream.room(true), Some(false));
        true
    }

    /// Read up to `len` bytes and check them
    fn read(&mut self, side: usize, len: usize) -> Option<Received> {
        let mut out = vec![0; len];
        let Side { stream, memory, read, saw_end, .. } = &mut self.0[side];
        let mut returns = Returns::default();
        let received = stream.read(&mut out, memory, &mut returns)?.expect("not broken");
        post(stream, memory, &mut returns);
        match received {
            Received::Bytes(n) => {
                for (i, got) in out[..n].iter().enumerate() {
                    assert_eq!(*got, byte(side ^ PEER, *read + i), "byte {}", *read + i);
                }
                *read += n;
                assert!(!*saw_end);
            }
            Received::End => *saw_end = true,
        }
        Some(received)
    }

    /// Process the first `count` messages for `side` as one batch
    fn process(&mut self, side: usize, count: usize) {
        let mut returns = Returns::default();
        for _ in 0..count {
            let message = self.0[side ^ PEER].memory.out.pop_front().unwrap();
            let Side { stream, memory, .. } = &mut self.0[side];
            let buffer = memory.posted.pop().expect("a buffer for every message");
            memory.receive[buffer as usize][..message.payload.len()]
                .copy_from_slice(&message.payload);
            let arrived = message.arrived();
            stream.receive(RecvBuf(buffer), arrived, &mut returns).expect("no rule broken");
        }
        let Side { stream, memory, .. } = &mut self.0[side];
        post(stream, memory, &mut returns);
    }

    /// The peer's device confirms the oldest message of `side`
    fn confirm(&mut self, side: usize) {
        let Side { stream, memory, .. } = &mut self.0[side];
        if let Some(buffer) = memory.sending.pop_front().unwrap() {
            memory.free.push(buffer);
        }
        stream.sent();
        post(stream, memory, &mut Returns::default());
    }

    fn confirm_all(&mut self, side: usize) {
        while !self.0[side].memory.sending.is_empty() {
            self.confirm(side);
        }
    }

    fn shutdown(&mut self, side: usize) {
        let Side { stream, memory, .. } = &mut self.0[side];
        stream.shutdown(memory);
    }

    /// What must hold at every moment
    fn check(&self) {
        for side in [0, 1] {
            let (mine, peer) = (&self.0[side], &self.0[side ^ PEER]);
            let slots = mine.stream.limits.hello.slots;
            let coming = &peer.memory.out;
            // Whatever is on the way finds a buffer
            assert!(coming.len() <= mine.memory.posted.len(), "a message without a buffer");
            let held = mine.stream.unread.len();
            assert_eq!(held + mine.memory.posted.len(), usize::from(slots) + 3, "buffers lost");
            let count = |kind| coming.iter().filter(|m| m.header.kind == kind).count();
            assert!(count(Kind::Credit) <= 2 && count(Kind::End) <= 1);
            if let Some(end) = coming.iter().position(|m| m.header.kind == Kind::End) {
                assert!(coming.iter().skip(end).all(|m| m.header.kind != Kind::Data));
            }
            // Every slot is free for the peer, in use, owed or on its way back
            let returning: u16 = mine.memory.out.iter().map(|m| m.header.credits).sum();
            let account = peer.stream.free_slots
                + count(Kind::Data) as u16
                + mine.stream.own_slots_used()
                + returning;
            if mine.stream.end_received {
                assert!(account <= slots);
            } else {
                assert_eq!(account, slots, "slots lost");
            }
            // Bytes wait only while nothing can go out
            assert!(mine.stream.waiting.is_empty() || !mine.stream.can_send());
            assert!(mine.stream.waiting.len() <= mine.stream.limits.wait_buffers);
            let buffers = mine.memory.free.len()
                + mine.stream.waiting.len()
                + mine.memory.sending.iter().flatten().count();
            assert_eq!(buffers, mine.memory.send.len(), "send buffers lost");
        }
    }

    /// Nothing on its way, everything read and confirmed
    fn quiet(&self) -> bool {
        self.0.iter().all(|side| {
            side.memory.out.is_empty()
                && side.stream.unread.is_empty()
                && side.stream.in_flight.is_empty()
        })
    }

    /// Nobody may be stuck once it is quiet
    fn check_quiet(&self) {
        for side in [0, 1] {
            let (mine, peer) = (&self.0[side], &self.0[side ^ PEER]);
            assert_eq!(mine.stream.waiting_bytes, 0, "bytes wait forever");
            assert_eq!(peer.read, mine.written);
            if mine.stream.shut {
                assert!(mine.stream.end_sent && peer.stream.end_received);
            } else {
                assert_eq!(mine.stream.room(true), Some(true), "never writable again");
            }
            if mine.stream.both_ended() {
                assert!(mine.stream.finished());
            }
        }
    }

    /// Let everything arrive and be read
    fn settle(&mut self) {
        while !self.quiet() {
            for side in [0, 1] {
                self.process(side, self.0[side ^ PEER].memory.out.len());
                self.check();
                while matches!(self.read(side, 4096), Some(Received::Bytes(_))) {}
                self.check();
                self.confirm_all(side);
            }
        }
        self.check_quiet();
    }
}

fn post(stream: &mut Stream, memory: &mut Memory, returns: &mut Returns) {
    let posted = returns
        .post(|buffers| {
            memory.posted.extend(buffers.drain(..).map(|buffer| buffer.0));
            Ok::<(), ()>(())
        })
        .unwrap();
    stream.posted(&posted, memory);
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let x = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((x ^ (x >> 31)) % limit as u64) as usize
    }
    fn of<T: Copy>(&mut self, choices: &[T]) -> T {
        choices[self.below(choices.len())]
    }
}

#[test]
fn random_orders_keep_every_byte_and_every_slot() {
    let (mut refused, mut joined, mut ended, mut out_of_buffers) = (0, 0, 0, 0);
    for seed in 0..600 {
        let mut random = Random(seed);
        let setup = Setup {
            slots: [random.of(&[1, 2, 3, 4, 7, 64]), random.of(&[1, 2, 3, 4, 7, 64])],
            message: [random.of(&[64, 100, 1024]), random.of(&[64, 100, 1024])],
            queue: random.of(&[1, 2, 64]),
            wait_limit: random.of(&[0, 1, 50, 200, 5000]),
            send_buffers: random.of(&[1, 3, 200]),
        };
        let mut pair = Pair::new(&setup);
        // Some sides are slow at one thing or another
        let weights: Vec<usize> = (0..8).map(|_| random.of(&[1, 1, 4, 16])).collect();
        let ends_at = [random.below(2000), random.below(2000)];
        for step in 0..1500 {
            let side = random.below(2);
            let event = random.below(4);
            if random.below(weights[side * 4 + event]) != 0 {
                continue;
            }
            match event {
                0 if !pair.0[side].stream.shut => {
                    let len = random.of(&[1, 2, 21, 55, 56, 57, 1000, 3000]);
                    let before = pair.0[side].stream.room(!pair.0[side].memory.free.is_empty());
                    let (taken, refusal) = pair.write(side, len);
                    assert_eq!(taken > 0, before == Some(true), "room is what a write finds");
                    assert_eq!(taken < len, refusal.is_some());
                    out_of_buffers += u32::from(pair.out_of_buffers(side, refusal));
                }
                1 => {
                    let coming = pair.0[side ^ PEER].memory.out.len();
                    pair.process(side, random.below(coming + 1));
                }
                2 => {
                    pair.read(side, random.of(&[1, 2, 100, 5000]));
                }
                3 if !pair.0[side].memory.sending.is_empty() => pair.confirm(side),
                _ => {}
            }
            if step >= ends_at[side] && !pair.0[side].stream.shut {
                pair.shutdown(side);
            }
            pair.check();
        }
        pair.settle();
        for side in [0, 1] {
            let (mine, peer) = (pair.0[side].stream.info(), pair.0[side ^ PEER].stream.info());
            let (sent, received) = (mine.counters, peer.counters);
            assert_eq!(sent.bytes_sent, pair.0[side].written as u64);
            assert_eq!(sent.bytes_sent, received.bytes_received);
            assert_eq!(sent.data_sent, received.data_received);
            assert_eq!(sent.credit_sent, received.credit_received);
            assert_eq!(sent.credits_sent, received.credits_received);
            assert_eq!(sent.end_sent, received.end_received);
            assert!(sent.peer_slots_used_max <= setup.slots[side ^ PEER]);
            assert!(sent.own_slots_used_max <= setup.slots[side]);
            refused += sent.writes_refused;
            joined += sent.writes_joined;
            ended += sent.end_sent;
        }
    }
    assert!(refused > 1000 && joined > 1000 && ended > 600, "{refused} {joined} {ended}");
    assert!(out_of_buffers > 1000, "{out_of_buffers}");
}

/// The wire of several connections that share one pool, of which nothing
/// arrives anywhere
struct Common {
    free: Vec<SendBuf>,
}

impl Wire for Common {
    fn take(&mut self) -> Option<SendBuf> {
        self.free.pop()
    }
    fn give_back(&mut self, buffer: SendBuf) {
        self.free.push(buffer);
    }
    fn fill(&mut self, _: &SendBuf, _: usize, _: &[u8]) {}
    fn copy_out(&self, _: &RecvBuf, _: usize, _: &mut [u8]) {}
    fn send(&mut self, _: Header, _: Option<SendBuf>) {}
}

/// A peer that takes only small messages, and reads none, gets no more send
/// buffers than any other: the pool has enough for one more connection
#[test]
fn a_peer_of_small_messages_takes_no_buffers_of_others() {
    let (slots, message, wait_limit) = (64, 4096, 65_536);
    let share = u32::from(slots) + wait_buffers(wait_limit, message);
    let limits = Limits {
        hello: Hello { slots, max_message: message },
        send_message: message,
        send_queue: slots.into(),
        wait_limit: wait_limit as usize,
        wait_buffers: wait_buffers(wait_limit, message) as usize,
    };
    let mut pool = Common {
        free: (0..2 * share).map(SendBuf).collect(),
    };
    let data = vec![0; 1 << 20];
    let data = [IoSlice::new(&data)];

    let mut small = Stream::new(limits, Hello { slots, max_message: 64 });
    let (taken, refusal) = small.write(&data, &mut pool);
    let mut other = Stream::new(limits, limits.hello);
    let full = usize::from(slots) * 4088 + 65_536;
    assert_eq!(other.write(&data, &mut pool), (full, Some(Refusal::NoSlot)));

    assert_eq!((taken, refusal), (share as usize * 56, Some(Refusal::NoSlot)));
    assert_eq!(small.room(true), Some(false));
    assert!(pool.free.is_empty(), "the pool is as large as both need");
}

/// Refused for its buffers, not its bytes, a write goes on as soon as a waiting
/// message has gone out: when a slot is free again, or a message confirmed
#[test]
fn a_write_refused_for_its_waiting_buffers_goes_on_later() {
    for (slots, queue, refusal) in [(2, 64, Refusal::NoSlot), (64, 2, Refusal::QueueFull)] {
        let setup = Setup {
            slots: [4, slots],
            message: [1024, 64],
            queue,
            wait_limit: 5000,
            send_buffers: 100,
        };
        let mut pair = Pair::new(&setup);
        // 2 messages on their way, and 5 buffers wait, as many as 5000 bytes
        // need in full messages
        assert_eq!(pair.write(0, 3000), (7 * 56, Some(refusal)));
        for pool in [true, false] {
            assert_eq!(pair.0[0].stream.room(pool), Some(false));
        }
        assert_eq!(pair.write(0, 1), (0, Some(refusal)));
        pair.process(1, 2);
        pair.read(1, 4096);
        pair.process(0, pair.0[1].memory.out.len());
        pair.confirm(0);
        pair.check();
        assert_eq!(pair.0[0].stream.room(true), Some(true));
        assert!(pair.write(0, 1).0 == 1);
        pair.settle();
    }
}

/// What tells one state from another. Contents follow from the positions, and
/// the counters don't influence anything.
fn key(pair: &Pair, budget: [u8; 2]) -> Vec<u8> {
    let mut key = Vec::with_capacity(64);
    for (side, budget) in pair.0.iter().zip(budget) {
        let Side { stream, memory, .. } = side;
        assert_eq!((stream.unposted_credits, stream.unposted_slots), (0, 0));
        key.extend([budget, stream.free_slots as u8, stream.owed as u8]);
        key.push(
            u8::from(stream.shut)
                | u8::from(stream.end_sent) << 1
                | u8::from(stream.end_received) << 2
                | u8::from(side.saw_end) << 3,
        );
        key.push(stream.unread.len() as u8);
        key.extend(stream.unread.iter().map(|unread| (unread.at << 4 | unread.len) as u8));
        key.push(stream.waiting.len() as u8);
        key.extend(stream.waiting.iter().map(|waiting| waiting.len as u8));
        key.push(stream.in_flight.len() as u8);
        key.extend(stream.in_flight.iter().map(|(kind, _)| *kind as u8));
        key.push(memory.out.len() as u8);
        key.extend(memory.out.iter().flat_map(|message| {
            let Header { kind, credits, length } = message.header;
            [kind as u8, credits as u8, length as u8]
        }));
    }
    key
}

/// Go through every order of events in which each side writes at most
/// `budget` bytes, one at a time, and ends at any moment or never. Returns
/// the number of states.
///
/// With `prompt`, a message is confirmed as soon as it was sent.
fn exhaust(slots: [u16; 2], budget: u8, queue: u32, prompt: bool) -> usize {
    let setup = Setup {
        slots,
        message: [64, 64],
        queue,
        wait_limit: 2,
        send_buffers: queue + 4,
    };
    let start = (Pair::new(&setup), [budget; 2]);
    let mut seen = HashSet::from([key(&start.0, start.1)]);
    let mut todo = vec![start];
    while let Some((pair, budget)) = todo.pop() {
        assert!(seen.len() < 20_000_000, "too many states");
        if pair.quiet() {
            pair.check_quiet();
        }
        let mut visit = |mut next: Pair, budget: [u8; 2]| {
            if prompt {
                for side in [0, 1] {
                    next.confirm_all(side);
                }
            }
            next.check();
            if seen.insert(key(&next, budget)) {
                todo.push((next, budget));
            }
        };
        for side in [0, 1] {
            if !pair.0[side].stream.shut {
                if budget[side] > 0 {
                    let mut next = pair.clone();
                    let mut left = budget;
                    left[side] -= next.write(side, 1).0 as u8;
                    visit(next, left);
                }
                let mut next = pair.clone();
                next.shutdown(side);
                visit(next, budget);
            }
            for count in 1..=pair.0[side ^ PEER].memory.out.len() {
                let mut next = pair.clone();
                next.process(side, count);
                visit(next, budget);
            }
            if pair.0[side].stream.readable() && !pair.0[side].saw_end {
                let mut next = pair.clone();
                next.read(side, 1);
                visit(next, budget);
            }
            if !pair.0[side].memory.sending.is_empty() {
                let mut next = pair.clone();
                next.confirm(side);
                visit(next, budget);
            }
        }
    }
    seen.len()
}

#[test]
fn every_order_with_few_slots_is_sound() {
    let mut states = 0;
    for slots in [[1, 1], [1, 2], [2, 2], [1, 3], [2, 3]] {
        states += exhaust(slots, 3, 8, true);
    }
    // Late confirmations, also with a send queue shorter than the slots
    states += exhaust([1, 1], 2, 8, false);
    states += exhaust([2, 2], 2, 1, false);
    assert!(states > 10_000, "{states}");
}

/// Larger; run with `cargo test --release -- --ignored`
#[test]
#[ignore = "takes minutes"]
fn every_order_with_more_slots_is_sound() {
    for (slots, budget, queue, prompt) in [
        ([1, 1], 5, 8, true),
        ([1, 2], 5, 8, true),
        ([2, 2], 5, 8, true),
        ([3, 3], 5, 8, true),
        ([1, 4], 5, 8, true),
        ([1, 1], 3, 8, false),
        ([2, 2], 3, 8, false),
        ([3, 3], 3, 2, false),
    ] {
        let states = exhaust(slots, budget, queue, prompt);
        println!(
            "slots {slots:?}, {budget} bytes, queue {queue}, prompt {prompt}: {states} states"
        );
    }
}

fn setup(slots: u16, wait_limit: usize) -> Setup {
    Setup {
        slots: [slots; 2],
        message: [64; 2],
        queue: 64,
        wait_limit,
        send_buffers: 100,
    }
}

#[test]
fn a_write_goes_out_at_once_and_waits_only_without_a_slot() {
    let mut pair = Pair::new(&setup(2, 100));
    assert_eq!(pair.write(0, 1), (1, None));
    assert_eq!(pair.0[0].memory.out.len(), 1);
    // The second takes the last slot; the rest waits, up to the limit
    assert_eq!(pair.write(0, 56 + 90), (146, None));
    assert_eq!(pair.0[0].memory.out.len(), 2);
    assert_eq!(pair.write(0, 30), (10, Some(Refusal::NoSlot)));
    assert_eq!(pair.write(0, 1), (0, Some(Refusal::NoSlot)));
    let info = pair.0[0].stream.info();
    assert_eq!((info.waiting_bytes, info.free_slots), (100, 0));
    let counters = info.counters;
    assert_eq!((counters.writes, counters.writes_joined, counters.writes_refused), (4, 2, 2));
    pair.process(1, 2);
    assert_eq!(pair.read(1, 1), Some(Received::Bytes(1)));
    // Half of 2 slots is owed: a CREDIT, and with it the waiting bytes go
    // out, joined into a full message
    pair.process(0, 1);
    let message = pair.0[0].memory.out.back().unwrap();
    assert_eq!((message.header.kind, message.header.length), (Kind::Data, 56));
    pair.settle();
    assert_eq!(pair.0[1].read, 157);
}

/// A confirmation makes room, and a write comes before the waiting bytes have
/// used it
#[test]
fn bytes_that_wait_go_out_before_newer_ones() {
    let mut pair = Pair::new(&Setup { queue: 1, ..setup(4, 200) });
    assert_eq!(pair.write(0, 156), (156, None));
    let Side { stream, memory, .. } = &mut pair.0[0];
    memory.free.extend(memory.sending.pop_front().unwrap());
    stream.sent();
    assert_eq!(pair.write(0, 1), (1, None));
    assert_eq!(pair.0[0].memory.out.len(), 1);
    pair.settle();
    assert_eq!((pair.0[1].read, pair.0[0].stream.counters().data_sent), (157, 3));
}

#[test]
fn each_refusal_has_its_reason() {
    let mut pair = Pair::new(&Setup { queue: 1, ..setup(2, 0) });
    assert_eq!(pair.write(0, 57), (56, Some(Refusal::QueueFull)));
    pair.confirm(0);
    assert_eq!(pair.write(0, 57), (56, Some(Refusal::NoSlot)));
    let mut pair = Pair::new(&Setup { send_buffers: 1, ..setup(2, 100) });
    assert_eq!(pair.write(0, 57), (56, Some(Refusal::NoSendBuffer)));
    assert_eq!(pair.0[0].stream.room(false), None);
    assert_eq!(pair.0[0].stream.room(true), Some(true));
    pair.shutdown(0);
    assert_eq!(pair.write(0, 1), (0, Some(Refusal::Ended)));
}

/// A long answer still comes after the client's END: more DATA than slots
#[test]
fn after_its_end_a_side_still_hands_slots_back() {
    for slots in 1..=4 {
        let mut pair = Pair::new(&setup(slots, 0));
        pair.write(0, 21);
        pair.shutdown(0);
        pair.process(1, 2);
        let mut sent = 0;
        while sent < 40 * 56 {
            sent += pair.write(1, 40 * 56 - sent).0;
            pair.check();
            pair.process(0, pair.0[1].memory.out.len());
            pair.read(0, 100);
            pair.process(1, pair.0[0].memory.out.len());
            for side in [0, 1] {
                pair.confirm_all(side);
            }
        }
        pair.shutdown(1);
        pair.settle();
        assert_eq!(pair.0[0].read, 40 * 56);
        assert!(pair.0[0].saw_end && pair.0[1].saw_end);
        let counters = pair.0[0].stream.counters();
        assert!(counters.credit_sent >= 40 / u64::from(slots) - 1, "{counters:?}");
        // The side that got the END owes nothing
        assert_eq!(pair.0[1].stream.counters().credit_sent, 0);
    }
}

fn data(credits: u16, payload: usize) -> Message {
    let header = Header {
        kind: Kind::Data,
        credits,
        length: payload as u32,
    };
    Message { header, payload: vec![7; payload] }
}

fn control(kind: Kind, credits: u16) -> Message {
    Message {
        header: Header { kind, credits, length: 0 },
        payload: vec![],
    }
}

/// Side 0 receives `messages` in one batch, whatever they are
fn inject(pair: &mut Pair, messages: &[Message]) -> Result<(), Rule> {
    let Side { stream, memory, .. } = &mut pair.0[0];
    let mut returns = Returns::default();
    let mut result = Ok(());
    for message in messages {
        let buffer = memory.posted.pop().unwrap();
        memory.receive[buffer as usize][..message.payload.len()].copy_from_slice(&message.payload);
        let arrived = message.arrived();
        let next = stream.receive(RecvBuf(buffer), arrived, &mut returns);
        result = result.and(next);
    }
    post(stream, memory, &mut returns);
    result
}

#[test]
fn each_broken_rule_is_named_and_keeps_what_came_before() {
    let end = control(Kind::End, 0);
    for (messages, rule) in [
        (vec![data(0, 1), data(0, 1), data(0, 1)], Rule::TooManyData),
        (vec![data(0, 1), end.clone(), data(0, 1)], Rule::DataAfterEnd),
        (vec![data(0, 1), end.clone(), end.clone()], Rule::SecondEnd),
        (vec![data(0, 1), data(1, 1)], Rule::TooManyCredits),
        (vec![data(0, 1), control(Kind::Credit, 1)], Rule::TooManyCredits),
        (vec![data(0, 1), control(Kind::End, 1)], Rule::TooManyCredits),
        (vec![data(0, 1), control(Kind::Credit, 0)], Rule::SmallCredit),
        (vec![data(0, 1), control(Kind::Data, 0)], Rule::Length),
    ] {
        let mut pair = Pair::new(&setup(2, 0));
        assert_eq!(inject(&mut pair, &messages), Err(rule));
        // What comes later is ignored, and its buffer goes back
        assert_eq!(inject(&mut pair, &[data(0, 1)]), Ok(()));
        let ended = messages.iter().any(|message| message.header.kind == Kind::End)
            && rule != Rule::TooManyCredits;
        let read = |pair: &mut Pair| {
            let Side { stream, memory, .. } = &mut pair.0[0];
            let mut out = [0; 200];
            let mut returns = Returns::default();
            let got = stream.read(&mut out, memory, &mut returns);
            post(stream, memory, &mut returns);
            got
        };
        assert!(matches!(read(&mut pair), Some(Ok(Received::Bytes(1 | 2)))));
        assert_eq!(pair.0[0].memory.posted.len(), 5, "{rule}: buffers lost");
        let Side { stream, memory, .. } = &mut pair.0[0];
        stream.gone(Drain::give_up(), failure(Cause::Violation(rule)), memory);
        let last = read(&mut pair).unwrap();
        if ended {
            assert_eq!(last, Ok(Received::End));
        } else {
            assert_eq!(last.unwrap_err().cause, Cause::Violation(rule));
        }
    }
}

fn failure(cause: Cause) -> Failure {
    Failure { cause, detail: String::new() }
}

/// A credit is only good for slots that are in use
#[test]
fn credits_in_one_batch_are_added_up_before_they_are_checked() {
    let mut pair = Pair::new(&setup(2, 0));
    pair.write(0, 1);
    pair.write(0, 1);
    assert_eq!(inject(&mut pair, &[control(Kind::Credit, 1), control(Kind::Credit, 1)]), Ok(()));
    assert_eq!(pair.0[0].stream.free_slots, 2);
    pair.write(0, 1);
    let twice = [control(Kind::Credit, 1), control(Kind::Credit, 1)];
    assert_eq!(inject(&mut pair, &twice), Err(Rule::TooManyCredits));
}

/// Half of the PEER's slots, rounded up, not of this side's
#[test]
fn a_credit_message_needs_half_of_the_senders_slots() {
    for (peer_slots, credits, good) in [
        (5, 2, false),
        (5, 3, true),
        (4, 1, false),
        (4, 2, true),
        (1, 0, false),
        (1, 1, true),
    ] {
        let slots = [64, peer_slots];
        let mut pair = Pair::new(&Setup { slots, ..setup(1, 0) });
        for _ in 0..peer_slots {
            pair.write(0, 1);
        }
        let result = inject(&mut pair, &[control(Kind::Credit, credits)]);
        assert_eq!(result, if good { Ok(()) } else { Err(Rule::SmallCredit) }, "{peer_slots}");
        // DATA and END may carry fewer, or none
        assert_eq!(inject(&mut pair, &[data(0, 1)]), Ok(()));
    }
}

#[test]
fn immediate_data_breaks_a_rule() {
    let mut pair = Pair::new(&setup(2, 0));
    let Side { stream, memory, .. } = &mut pair.0[0];
    let mut returns = Returns::default();
    let arrived = Arrived { immediate: true, ..data(0, 1).arrived() };
    let buffer = RecvBuf(memory.posted.pop().unwrap());
    assert_eq!(stream.receive(buffer, arrived, &mut returns), Err(Rule::ImmediateData));
    post(stream, memory, &mut returns);
    assert!(stream.has_received() && !stream.readable());
}

/// The last answer, END and a disconnect at once: everything is read first,
/// then the end; without the END the failure comes last
#[test]
fn bytes_from_before_a_break_come_first() {
    for ended in [true, false] {
        let mut pair = Pair::new(&setup(2, 0));
        pair.write(1, 100);
        if ended {
            pair.shutdown(1);
        }
        pair.process(0, pair.0[1].memory.out.len());
        let Side { stream, memory, .. } = &mut pair.0[0];
        stream.gone(Drain::give_up(), failure(Cause::Disconnected), memory);
        assert_eq!(pair.write(0, 1), (0, Some(Refusal::Broken)));
        assert_eq!(pair.read(0, 2), Some(Received::Bytes(2)));
        assert_eq!(pair.read(0, 200), Some(Received::Bytes(98)));
        if ended {
            assert_eq!(pair.read(0, 1), Some(Received::End));
        } else {
            let Side { stream, memory, .. } = &mut pair.0[0];
            let read = stream.read(&mut [0], memory, &mut Returns::default());
            assert_eq!(read, Some(Err(failure(Cause::Disconnected))));
        }
        // This side had not ended: its half broke in both cases
        assert!(pair.0[0].stream.failure().is_some());
    }
}

#[test]
fn a_credit_that_cannot_be_delivered_after_both_ends_is_no_failure() {
    let mut pair = Pair::new(&setup(1, 0));
    pair.write(1, 5);
    pair.shutdown(0);
    pair.process(0, 1);
    // Side 0 has ended and hands the slot back; side 1 ends before that
    pair.read(0, 5);
    assert_eq!(pair.0[0].memory.out.back().unwrap().header.kind, Kind::Credit);
    pair.shutdown(1);
    pair.process(0, 1);
    pair.confirm(0);
    assert!(pair.0[0].stream.finished(), "a CREDIT on its way doesn't keep it open");
    let Side { stream, memory, .. } = &mut pair.0[0];
    stream.send_failed();
    stream.gone(Drain::give_up(), failure(Cause::NotAnswering), memory);
    assert_eq!(stream.failure(), None);
    assert_eq!(stream.lost(), [0, 0, 0]);
    assert_eq!(pair.read(0, 1), Some(Received::End));
}

/// Both sides have sent END, and the connection goes before the peer's device
/// has confirmed everything: in order, but unconfirmed DATA is told apart
#[test]
fn ends_without_confirmation_are_of_two_kinds() {
    // Side 0 sends DATA, then END; how many of them were confirmed, whether
    // the device failed the others or they never completed, and what counts
    for (confirmed, flushed, kinds, bytes) in [
        (0, false, [1, 0], 10),
        (0, true, [1, 0], 10),
        (1, false, [0, 1], 0),
        (1, true, [0, 1], 0),
        (2, false, [0, 0], 0),
    ] {
        let mut pair = Pair::new(&setup(2, 0));
        pair.write(0, 10);
        pair.shutdown(0);
        pair.shutdown(1);
        pair.process(0, 1);
        for _ in 0..confirmed {
            pair.confirm(0);
        }
        let Side { stream, memory, .. } = &mut pair.0[0];
        assert!(stream.both_ended());
        assert_eq!(stream.finished(), confirmed == 2);
        for _ in 0..if flushed { 2 - confirmed } else { 0 } {
            stream.send_failed();
        }
        stream.gone(Drain::give_up(), failure(Cause::NotAnswering), memory);
        assert_eq!(stream.failure(), None, "in order all the same");
        let counters = stream.counters();
        let counted = [counters.ended_data_unconfirmed, counters.ended_control_unconfirmed];
        assert_eq!((counted, stream.lost()[1]), (kinds, bytes), "{confirmed} {flushed}");
        assert_eq!(pair.read(0, 1), Some(Received::End));
        assert_eq!(pair.read(0, 1), Some(Received::End), "again");
    }
}

/// Without the peer's END it is a failure, and counts as nothing else
#[test]
fn a_break_before_both_ends_is_no_end_without_confirmation() {
    let mut pair = Pair::new(&setup(2, 0));
    pair.write(0, 10);
    pair.shutdown(0);
    let Side { stream, memory, .. } = &mut pair.0[0];
    stream.gone(Drain::give_up(), failure(Cause::Disconnected), memory);
    assert!(stream.failure().is_some());
    let counters = stream.counters();
    assert_eq!((counters.ended_data_unconfirmed, counters.ended_control_unconfirmed), (0, 0));
    assert_eq!(stream.lost(), [0, 10, 0]);
}

/// A rule broken after both ends is still named
#[test]
fn a_broken_rule_is_a_failure_after_both_ends_too() {
    let mut pair = Pair::new(&setup(2, 0));
    pair.shutdown(0);
    assert_eq!(inject(&mut pair, &[control(Kind::End, 0), data(0, 1)]), Err(Rule::DataAfterEnd));
    let Side { stream, memory, .. } = &mut pair.0[0];
    assert!(stream.both_ended());
    stream.gone(Drain::give_up(), failure(Cause::Violation(Rule::DataAfterEnd)), memory);
    assert_eq!(stream.failure().unwrap().cause, Cause::Violation(Rule::DataAfterEnd));
}

#[test]
fn nothing_is_sent_once_the_connection_comes_down() {
    let mut pair = Pair::new(&setup(2, 100));
    pair.write(1, 30);
    pair.0[0].stream.stop();
    // Writes still wait, and what arrives still counts
    assert_eq!(pair.write(0, 150), (100, Some(Refusal::QueueFull)));
    pair.process(0, 1);
    assert_eq!(pair.read(0, 100), Some(Received::Bytes(30)));
    pair.shutdown(0);
    assert!(pair.0[0].memory.out.is_empty());
    let Side { stream, memory, .. } = &mut pair.0[0];
    stream.gone(Drain::give_up(), failure(Cause::Disconnected), memory);
    assert_eq!(stream.lost(), [100, 0, 0]);
}

#[test]
fn what_a_break_cuts_off_is_counted() {
    let mut pair = Pair::new(&setup(2, 1000));
    pair.write(0, 56 + 56 + 70);
    pair.write(1, 30);
    pair.confirm(0);
    pair.process(0, 1);
    let Side { stream, memory, .. } = &mut pair.0[0];
    stream.gone(Drain::give_up(), failure(Cause::Disconnected), memory);
    let mut returns = Returns::default();
    stream.discard(&mut returns);
    post(stream, memory, &mut returns);
    assert_eq!(stream.lost(), [70, 56, 30]);
    assert_eq!(memory.posted.len(), 5);
    // Two waited, one was confirmed; the device gives back the fourth
    assert_eq!(memory.free.len(), 99);
}

/// A closed connection reads for the peer, so that it can come to its end
#[test]
fn a_discarding_side_hands_slots_back() {
    let mut pair = Pair::new(&setup(2, 5000));
    pair.write(1, 5000);
    let Side { stream, memory, .. } = &mut pair.0[0];
    let mut returns = Returns::default();
    stream.discard(&mut returns);
    post(stream, memory, &mut returns);
    pair.shutdown(0);
    pair.shutdown(1);
    while !pair.0[0].stream.finished() || !pair.0[1].stream.finished() {
        for side in [0, 1] {
            pair.process(side, pair.0[side ^ PEER].memory.out.len());
            pair.confirm_all(side);
        }
    }
    let info = pair.0[1].stream.info();
    assert_eq!(pair.0[0].stream.lost()[2], info.counters.bytes_sent);
    assert_eq!(info.waiting_bytes, 0);
}

#[test]
fn a_connection_is_drained_only_in_order() {
    let mut pair = Pair::new(&setup(2, 0));
    let mut drain = Drain::Receiving;
    // An empty queue before the device has stopped proves nothing
    drain.polled(0, 32);
    assert_eq!(drain, Drain::Receiving);
    drain.stopped(100);
    assert!(drain.finish(&pair.0[0].stream).is_none());
    drain.polled(32, 32);
    assert!(drain.finish(&pair.0[0].stream).is_none());
    drain.polled(31, 32);
    assert!(drain.finish(&pair.0[0].stream).is_some());
    // A queue that is never found empty has given all from before after as
    // many completions as it can hold, and not one earlier
    let mut busy = Drain::Receiving;
    busy.polled(32, 32);
    busy.stopped(65);
    busy.polled(32, 32);
    busy.polled(32, 32);
    assert!(busy.finish(&pair.0[0].stream).is_none());
    busy.polled(32, 32);
    assert!(busy.finish(&pair.0[0].stream).is_some());
    // Neither does one while a send is outstanding
    pair.write(0, 1);
    assert!(drain.finish(&pair.0[0].stream).is_none());
    pair.0[0].stream.send_failed();
    assert!(drain.finish(&pair.0[0].stream).is_some());
}
