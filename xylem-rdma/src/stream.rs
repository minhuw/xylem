//! The protocol of one connection as a state machine: slots, credits, CREDIT
//! and END, joined and refused writes, partial reads, end against error
//!
//! Nothing in here does I/O or knows verbs. The layer below hands in what
//! happened and offers buffers and sending through [`Wire`]. Two orders the
//! format depends on are part of the types, so that the layer below can't get
//! them wrong by accident:
//!
//! - **Buffers go back before their credits count.** [`Stream::receive`] and
//!   [`Stream::read`] put finished buffers into [`Returns`] and only note what
//!   they are worth. [`Stream::posted`] turns that into slots to use and
//!   credits to send, and it needs a [`Posted`], which only
//!   [`Returns::post`] makes, after the buffers were posted.
//! - **What arrived is handed over before a break is reported.**
//!   [`Stream::gone`] needs a [`Drained`], which a [`Drain`] gives out only
//!   once the device has stopped receiving, the completion queue was found
//!   empty *after* that, and no send is outstanding.
#![forbid(unsafe_code)]

use crate::api::{ConnInfo, Counters, Failure, Phase, Received, Rule, HEADER_BYTES};
use crate::format::{Header, Hello, Kind};
use std::collections::VecDeque;
use std::io::IoSlice;
use std::marker::PhantomData;

/// CREDIT and END messages of one connection that can be on their way at once,
/// beside its DATA. The peer's rules need no more than 3; one more than that
/// covers a completion that comes later than the peer's answer.
pub const CONTROL_SENDS: u32 = 4;

/// Send buffers of one connection that may wait for a slot: as many as
/// `wait_limit` bytes need in messages of `send_message` bytes. The pool has
/// that many for each connection.
pub fn wait_buffers(wait_limit: u32, send_message: u32) -> u32 {
    wait_limit.div_ceil(send_message - HEADER_BYTES)
}

/// A receive buffer this side holds: not posted. Not `Clone`, so it goes back
/// once at most. `verbs` hands a slice of them to C as numbers.
#[derive(Debug, PartialEq, Eq, Hash)]
#[cfg_attr(test, derive(Clone))] // The tests go through states by copying them
#[repr(transparent)]
pub struct RecvBuf(pub u32);

/// A send buffer taken from the pool
#[derive(Debug, PartialEq, Eq, Hash)]
#[cfg_attr(test, derive(Clone))] // The tests go through states by copying them
pub struct SendBuf(pub u32);

/// Receive buffers on their way back into the receive queue
#[derive(Debug, Default)]
pub struct Returns(Vec<RecvBuf>);

/// A message in a receive buffer
#[derive(Clone, Copy, Debug)]
pub struct Arrived {
    /// Its first bytes; meaningless beyond `bytes`
    pub header: [u8; HEADER_BYTES as usize],
    pub bytes: u32,
    pub immediate: bool,
}

/// Proof that every buffer that was in [`Returns`] is posted again. It borrows
/// them, so nothing can be added while it is in use.
#[derive(Debug)]
pub struct Posted<'a>(PhantomData<&'a mut Returns>);

impl Returns {
    /// Post all of them with `post`, which must leave none
    pub fn post<E>(
        &mut self,
        post: impl FnOnce(&mut Vec<RecvBuf>) -> Result<(), E>,
    ) -> Result<Posted<'_>, E> {
        if !self.0.is_empty() {
            post(&mut self.0)?;
            assert!(self.0.is_empty(), "{} buffers were not posted", self.0.len());
        }
        Ok(Posted(PhantomData))
    }

    pub fn push(&mut self, buffer: RecvBuf) {
        self.0.push(buffer);
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
}

/// Where a connection is on the way from "stop" to "everything that arrived
/// was handed over"
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Drain {
    /// The device still receives for the connection
    Receiving,
    /// It has stopped, but completions may still be in the queue: among the
    /// next `left` ones at most
    Stopped { left: usize },
    /// All that was in the queue then was processed
    Emptied,
}

/// Proof that every message that arrived was given to [`Stream::receive`]
#[derive(Debug)]
pub struct Drained(());

impl Drain {
    /// The device takes no more receive buffers for the connection. The
    /// completion queue never holds more than `entries`.
    pub fn stopped(&mut self, entries: usize) {
        if *self == Drain::Receiving {
            *self = Drain::Stopped { left: entries };
        }
    }

    /// The completion queue was asked for `asked` completions and gave `got`,
    /// which were all processed. It was empty if it gave fewer. Under constant
    /// load it never is, but it gives the oldest first: once it gave as many as
    /// it can hold, none is left from before.
    pub fn polled(&mut self, got: usize, asked: usize) {
        if let Drain::Stopped { left } = self {
            *left = left.saturating_sub(got);
            if got < asked || *left == 0 {
                *self = Drain::Emptied;
            }
        }
    }

    pub fn finish(self, stream: &Stream) -> Option<Drained> {
        (self == Drain::Emptied && stream.in_flight.is_empty()).then_some(Drained(()))
    }

    /// For a connection that never got as far as receiving anything, or whose
    /// device doesn't say that it has stopped: then messages may be missing
    pub fn give_up() -> Drained {
        Drained(())
    }
}

/// What a stream needs from the layer below
pub trait Wire {
    /// A send buffer for this connection; `None` if the pool has none for it
    fn take(&mut self) -> Option<SendBuf>;
    /// Give a buffer back that was not sent
    fn give_back(&mut self, buffer: SendBuf);
    /// Copy into a send buffer, `at` bytes into its payload
    fn fill(&mut self, buffer: &SendBuf, at: usize, bytes: &[u8]);
    /// Copy out of a receive buffer, from `at` bytes into its payload
    fn copy_out(&self, buffer: &RecvBuf, at: usize, bytes: &mut [u8]);
    /// Send a message; DATA comes with its buffer, whose payload is filled.
    /// Messages arrive in the order of these calls, and [`Stream::sent`] must
    /// follow for each, in the same order.
    fn send(&mut self, header: Header, buffer: Option<SendBuf>);
}

/// Why a write took nothing, or not everything
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    NoSlot,
    QueueFull,
    NoSendBuffer,
    Ended,
    Broken,
}

/// This side's settings, as far as a stream needs them
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub hello: Hello,
    pub send_message: u32,
    pub send_queue: u32,
    pub wait_limit: usize,
    /// See [`wait_buffers`]
    pub wait_buffers: usize,
}

#[derive(Debug)]
#[cfg_attr(test, derive(Clone))] // The tests go through states by copying them
struct Waiting {
    buffer: SendBuf,
    len: usize,
}

#[derive(Debug)]
#[cfg_attr(test, derive(Clone))] // The tests go through states by copying them
struct Unread {
    buffer: RecvBuf,
    at: usize,
    len: usize,
}

/// One connection from its two hellos on
#[derive(Debug)]
#[cfg_attr(test, derive(Clone))] // The tests go through states by copying them
pub struct Stream {
    limits: Limits,
    peer: Hello,
    /// Largest payload of a message to the peer
    payload: usize,

    /// The peer's slots this side may use, and those it was given in messages
    /// whose buffers are not posted again yet
    free_slots: u16,
    unposted_credits: u16,
    /// Messages the peer's device has not confirmed, with their payload
    in_flight: VecDeque<(Kind, u32)>,
    data_in_flight: u32,
    /// Taken by writes, without a slot so far. Only the last can have room.
    waiting: VecDeque<Waiting>,
    waiting_bytes: usize,
    /// No more writes: END goes out after the waiting bytes
    shut: bool,
    end_sent: bool,

    /// This side's slots: in use by unread messages, read but not posted
    /// again, and posted again but not handed back
    unread: VecDeque<Unread>,
    unread_bytes: u64,
    unposted_slots: u16,
    owed: u16,
    end_received: bool,
    /// Throw away what arrives (closed by the application)
    discarding: bool,
    /// The peer broke a rule: nothing it sends counts any more
    violated: bool,
    /// The connection is being brought down: nothing is sent any more
    stopped: bool,

    /// Nothing can be sent or received any more, and why unless in order
    gone: bool,
    failure: Option<Failure>,

    counters: Counters,
    bytes_discarded: u64,
    bytes_unsent: u64,
    bytes_unconfirmed: u64,
    /// Whether DATA, or CREDIT or END, failed or never completed
    data_unconfirmed: bool,
    control_unconfirmed: bool,
}

impl Stream {
    pub fn new(limits: Limits, peer: Hello) -> Self {
        let message = limits.send_message.min(peer.max_message);
        Self {
            limits,
            peer,
            payload: (message - HEADER_BYTES) as usize,
            free_slots: peer.slots,
            unposted_credits: 0,
            in_flight: VecDeque::new(),
            data_in_flight: 0,
            waiting: VecDeque::new(),
            waiting_bytes: 0,
            shut: false,
            end_sent: false,
            unread: VecDeque::new(),
            unread_bytes: 0,
            unposted_slots: 0,
            owed: 0,
            end_received: false,
            discarding: false,
            violated: false,
            stopped: false,
            gone: false,
            failure: None,
            counters: Counters::default(),
            bytes_discarded: 0,
            bytes_unsent: 0,
            bytes_unconfirmed: 0,
            data_unconfirmed: false,
            control_unconfirmed: false,
        }
    }

    /// A message arrived in `buffer`. An error is the rule the peer broke; the
    /// connection must then be brought down.
    ///
    /// Call [`Self::posted`] afterwards; one call is enough for a batch of
    /// messages, and nothing they bring is used before it.
    pub fn receive(
        &mut self,
        buffer: RecvBuf,
        arrived: Arrived,
        returns: &mut Returns,
    ) -> Result<(), Rule> {
        if self.violated {
            returns.push(buffer);
            return Ok(());
        }
        let checked = Header::decode(arrived.header, arrived.bytes).and_then(|header| {
            if arrived.immediate {
                return Err(Rule::ImmediateData);
            }
            self.check(header)?;
            Ok(header)
        });
        let header = match checked {
            Ok(header) => header,
            Err(rule) => {
                self.violate();
                returns.push(buffer);
                return Err(rule);
            }
        };
        self.unposted_credits += header.credits;
        self.counters.credits_received += u64::from(header.credits);
        match header.kind {
            Kind::Data => {
                self.counters.data_received += 1;
                self.counters.bytes_received += u64::from(header.length);
                if self.discarding {
                    self.bytes_discarded += u64::from(header.length);
                    self.unposted_slots += 1;
                    returns.push(buffer);
                } else {
                    self.unread_bytes += u64::from(header.length);
                    self.unread.push_back(Unread {
                        buffer,
                        at: 0,
                        len: header.length as usize,
                    });
                }
                let used = self.own_slots_used();
                self.counters.own_slots_used_max = self.counters.own_slots_used_max.max(used);
            }
            Kind::Credit => {
                self.counters.credit_received += 1;
                returns.push(buffer);
            }
            Kind::End => {
                self.counters.end_received += 1;
                self.end_received = true;
                // The peer needs no more slots
                self.owed = 0;
                returns.push(buffer);
            }
        }
        Ok(())
    }

    /// The peer broke a rule: nothing it sends counts from here on. For what
    /// the device reports instead of a message.
    pub fn violate(&mut self) {
        self.violated = true;
        self.stopped = true;
    }

    /// Whether any message has arrived
    pub fn has_received(&self) -> bool {
        let Counters { data_received, credit_received, .. } = self.counters;
        data_received + credit_received > 0 || self.end_received || self.violated
    }

    fn check(&self, header: Header) -> Result<(), Rule> {
        match header.kind {
            Kind::Data if self.end_received => return Err(Rule::DataAfterEnd),
            Kind::Data if self.own_slots_used() >= self.limits.hello.slots => {
                return Err(Rule::TooManyData)
            }
            Kind::End if self.end_received => return Err(Rule::SecondEnd),
            // The 2 buffers for CREDIT are enough only if none comes early.
            // The credits are for the peer's slots, so its own number counts.
            Kind::Credit if header.credits < self.peer.slots.div_ceil(2) => {
                return Err(Rule::SmallCredit)
            }
            _ => {}
        }
        if header.credits > self.peer.slots - self.free_slots - self.unposted_credits {
            return Err(Rule::TooManyCredits);
        }
        Ok(())
    }

    /// This side's slots the peer can't use: unread or not handed back
    fn own_slots_used(&self) -> u16 {
        // No more than `hello.slots`, which `check` makes sure of
        self.unread.len() as u16 + self.unposted_slots + self.owed
    }

    /// The buffers of everything received and read so far are posted again:
    /// only now use the credits received and hand back the slots read, and
    /// send what that allows
    pub fn posted(&mut self, _: &Posted<'_>, wire: &mut impl Wire) {
        // If the credits of a CREDIT were used while its buffer is still out,
        // the peer could answer with another CREDIT before the buffer is back,
        // and a third one would find none: 2 are enough only in this order
        self.free_slots += std::mem::take(&mut self.unposted_credits);
        let slots = std::mem::take(&mut self.unposted_slots);
        if !self.end_received {
            self.owed += slots;
        }
        self.pump(wire);
    }

    /// The peer's device confirmed the oldest unconfirmed message. Call
    /// [`Self::posted`] afterwards: there may be room for more now.
    pub fn sent(&mut self) {
        let sent = self.in_flight.pop_front();
        debug_assert!(sent.is_some(), "more confirmations than messages");
        if matches!(sent, Some((Kind::Data, _))) {
            self.data_in_flight -= 1;
        }
    }

    /// The oldest unconfirmed message failed: it may have arrived or not
    pub fn send_failed(&mut self) {
        if let Some((kind, bytes)) = self.in_flight.front() {
            self.bytes_unconfirmed += u64::from(*bytes);
            match kind {
                Kind::Data => self.data_unconfirmed = true,
                Kind::Credit | Kind::End => self.control_unconfirmed = true,
            }
        }
        self.sent();
    }

    /// Whether some message was not confirmed, or is not yet
    pub fn unconfirmed(&self) -> bool {
        self.data_unconfirmed || self.control_unconfirmed || !self.in_flight.is_empty()
    }

    /// Whether a DATA message can go out now
    fn can_send(&self) -> bool {
        self.free_slots > 0 && self.data_in_flight < self.limits.send_queue && !self.stopped
    }

    /// Send everything that has to go out now: waiting bytes, END, CREDIT
    fn pump(&mut self, wire: &mut impl Wire) {
        if self.stopped {
            return;
        }
        while self.can_send() {
            let Some(Waiting { buffer, len }) = self.waiting.pop_front() else {
                break;
            };
            self.waiting_bytes -= len;
            self.send_data(buffer, len, wire);
        }
        let controls = self.in_flight.len() as u32 - self.data_in_flight;
        let mut room = CONTROL_SENDS.saturating_sub(controls);
        if self.shut && !self.end_sent && self.waiting.is_empty() && room > 0 {
            room -= 1;
            self.end_sent = true;
            self.counters.end_sent += 1;
            self.send(Kind::End, 0, None, wire);
        }
        // No DATA could take them along. Below half they wait for more.
        if self.owed >= self.limits.hello.slots.div_ceil(2) && room > 0 {
            self.counters.credit_sent += 1;
            self.send(Kind::Credit, 0, None, wire);
        }
    }

    fn send_data(&mut self, buffer: SendBuf, len: usize, wire: &mut impl Wire) {
        self.free_slots -= 1;
        self.data_in_flight += 1;
        let used = self.peer.slots - self.free_slots;
        self.counters.peer_slots_used_max = self.counters.peer_slots_used_max.max(used);
        self.counters.data_sent += 1;
        self.counters.bytes_sent += len as u64;
        self.send(Kind::Data, len as u32, Some(buffer), wire);
    }

    fn send(&mut self, kind: Kind, length: u32, buffer: Option<SendBuf>, wire: &mut impl Wire) {
        let credits = std::mem::take(&mut self.owed);
        self.counters.credits_sent += u64::from(credits);
        self.in_flight.push_back((kind, length));
        wire.send(Header { kind, credits, length }, buffer);
    }

    /// Whether the next byte that has to wait needs a buffer of its own
    fn tail_full(&self) -> bool {
        self.waiting.back().is_none_or(|last| last.len == self.payload)
    }

    /// Bytes that may wait beside those that do. A peer of small messages gets
    /// few bytes into each buffer, so the buffers have a limit as well: it
    /// would take those of other connections. With full messages the bytes
    /// always reach theirs first, or both at once.
    fn wait_room(&self) -> usize {
        if self.tail_full() && self.waiting.len() >= self.limits.wait_buffers {
            return 0;
        }
        self.limits.wait_limit - self.waiting_bytes
    }

    /// Take the first bytes of `data`, as many as go out now or may wait.
    /// The refusal says why the rest was not taken.
    pub fn write(
        &mut self,
        data: &[IoSlice<'_>],
        wire: &mut impl Wire,
    ) -> (usize, Option<Refusal>) {
        let total: usize = data.iter().map(|slice| slice.len()).sum();
        if self.failure.is_some() || self.gone {
            return (0, Some(Refusal::Broken));
        }
        if self.shut {
            return (0, Some(Refusal::Ended));
        }
        if total == 0 {
            return (0, None);
        }
        let mut source = Source { slices: data, at: 0 };
        let (mut taken, mut joined, mut refusal) = (0, false, None);
        while taken < total {
            // Bytes that wait go first; `pump` left some only without a slot
            let now = self.waiting.is_empty() && self.can_send();
            let room = if now { usize::MAX } else { self.wait_room() };
            if room == 0 {
                refusal = Some(if self.free_slots == 0 {
                    Refusal::NoSlot
                } else {
                    Refusal::QueueFull
                });
                break;
            }
            if self.tail_full() {
                let Some(buffer) = wire.take() else {
                    refusal = Some(Refusal::NoSendBuffer);
                    break;
                };
                self.waiting.push_back(Waiting { buffer, len: 0 });
            }
            let last = self.waiting.back_mut().expect("one was pushed if there was none");
            let len = room.min(self.payload - last.len).min(total - taken);
            source.copy(len, |at, bytes| wire.fill(&last.buffer, last.len + at, bytes));
            last.len += len;
            taken += len;
            if now {
                let Waiting { buffer, len } = self.waiting.pop_back().expect("just filled");
                self.send_data(buffer, len, wire);
            } else {
                self.waiting_bytes += len;
                joined = true;
            }
        }
        self.counters.writes += 1;
        self.counters.writes_joined += u64::from(joined);
        self.counters.writes_refused += u64::from(refusal.is_some());
        (taken, refusal)
    }

    /// Whether a write would take at least a byte, if the pool has a buffer
    /// for this connection or not (`pool`); `None`: only for want of one
    pub fn room(&self, pool: bool) -> Option<bool> {
        if self.gone || self.failure.is_some() || self.shut {
            return Some(false);
        }
        let now = self.waiting.is_empty() && self.can_send();
        if !now && self.wait_room() == 0 {
            return Some(false);
        }
        (!self.tail_full() || pool).then_some(true)
    }

    /// Copy what arrived into `out`. If messages were finished, call
    /// [`Self::posted`] afterwards.
    ///
    /// `None`: nothing now. After a break everything that arrived comes
    /// first, then the failure, unless the peer had ended its stream.
    pub fn read(
        &mut self,
        out: &mut [u8],
        wire: &impl Wire,
        returns: &mut Returns,
    ) -> Option<Result<Received, Failure>> {
        let mut done = 0;
        while done < out.len() {
            let Some(first) = self.unread.front_mut() else {
                break;
            };
            let len = (first.len - first.at).min(out.len() - done);
            wire.copy_out(&first.buffer, first.at, &mut out[done..done + len]);
            first.at += len;
            done += len;
            if first.at == first.len {
                let first = self.unread.pop_front().expect("it was there");
                self.unposted_slots += 1;
                returns.push(first.buffer);
            }
        }
        self.unread_bytes -= done as u64;
        if done > 0 || out.is_empty() {
            Some(Ok(Received::Bytes(done)))
        } else if self.end_received {
            Some(Ok(Received::End))
        } else {
            self.failure.clone().map(Err)
        }
    }

    /// Whether a read returns something now
    pub fn readable(&self) -> bool {
        !self.unread.is_empty() || self.end_received || self.failure.is_some()
    }

    /// Whether the peer's END has arrived, whatever is unread before it
    pub fn peer_ended(&self) -> bool {
        self.end_received
    }

    /// End this side's stream after the waiting bytes
    pub fn shutdown(&mut self, wire: &mut impl Wire) {
        self.shut = true;
        self.pump(wire);
    }

    /// Throw away what is unread and whatever still arrives. Call
    /// [`Self::posted`] afterwards: the peer gets its slots back, so that it
    /// can come to its end.
    pub fn discard(&mut self, returns: &mut Returns) {
        self.discarding = true;
        self.bytes_discarded += std::mem::take(&mut self.unread_bytes);
        for unread in self.unread.drain(..) {
            self.unposted_slots += 1;
            returns.push(unread.buffer);
        }
    }

    /// Both directions have ended, and the peer's device has confirmed this
    /// side's END: time to disconnect
    pub fn finished(&self) -> bool {
        self.end_received
            && self.end_sent
            && !self.in_flight.iter().any(|(kind, _)| *kind != Kind::Credit)
    }

    /// Both sides have sent END. A disconnect is in order from here on, and a
    /// CREDIT that can't be delivered is no error.
    ///
    /// A peer that isn't in a hurry disconnects only after this side's END has
    /// arrived. The confirmation can still get lost, so it isn't asked for. But
    /// a peer that gave up waiting looks the same from here, and then DATA may
    /// be lost: [`Self::gone`] counts ends with unconfirmed DATA apart.
    pub fn both_ended(&self) -> bool {
        self.end_received && self.end_sent
    }

    /// Send nothing any more: the connection is being brought down, and
    /// [`Self::gone`] follows. What arrived until then still counts.
    pub fn stop(&mut self) {
        self.stopped = true;
    }

    /// The connection is gone, and everything that had arrived before was
    /// given to [`Self::receive`]. Whatever the reason, it is no failure if
    /// both sides had ended, unless the peer broke a rule.
    pub fn gone(&mut self, _: Drained, failure: Failure, wire: &mut impl Wire) {
        self.gone = true;
        self.stopped = true;
        while !self.in_flight.is_empty() {
            self.send_failed();
        }
        if !self.both_ended() || self.violated {
            self.failure = Some(failure);
        } else if self.data_unconfirmed {
            self.counters.ended_data_unconfirmed = 1;
        } else if self.control_unconfirmed {
            self.counters.ended_control_unconfirmed = 1;
        }
        self.bytes_unsent += std::mem::take(&mut self.waiting_bytes) as u64;
        for waiting in self.waiting.drain(..) {
            wire.give_back(waiting.buffer);
        }
    }

    pub fn failure(&self) -> Option<&Failure> {
        self.failure.as_ref()
    }

    pub fn unread_messages(&self) -> u32 {
        self.unread.len() as u32
    }

    pub fn counters(&self) -> &Counters {
        &self.counters
    }

    /// Bytes never sent, sent but never confirmed, and never read; final once
    /// the stream is gone and discarded
    pub fn lost(&self) -> [u64; 3] {
        [self.bytes_unsent, self.bytes_unconfirmed, self.bytes_discarded]
    }

    pub fn info(&self) -> ConnInfo {
        ConnInfo {
            phase: if self.failure.is_some() {
                Phase::Broken
            } else {
                Phase::Open
            },
            failure: self.failure.clone(),
            counters: self.counters,
            peer_slots: self.peer.slots,
            peer_max_message: self.peer.max_message,
            free_slots: self.free_slots,
            credits_owed: self.owed,
            sends_in_flight: self.data_in_flight,
            waiting_bytes: self.waiting_bytes as u64,
            unread_bytes: self.unread_bytes,
            unread_messages: self.unread_messages(),
            shut_down: self.shut,
            end_sent: self.end_sent,
            end_received: self.end_received,
        }
    }
}

/// Reads slices as if they were one
struct Source<'a> {
    slices: &'a [IoSlice<'a>],
    /// Bytes of the first slice that are used up
    at: usize,
}

impl Source<'_> {
    /// Give the next `len` bytes to `put`, piece by piece, with their offset
    fn copy(&mut self, len: usize, mut put: impl FnMut(usize, &[u8])) {
        let mut done = 0;
        while done < len {
            let rest = &self.slices[0][self.at..];
            let piece = rest.len().min(len - done);
            if piece > 0 {
                put(done, &rest[..piece]);
            }
            done += piece;
            if piece == rest.len() {
                self.slices = &self.slices[1..];
                self.at = 0;
            } else {
                self.at += piece;
            }
        }
    }
}

#[cfg(test)]
mod tests;
