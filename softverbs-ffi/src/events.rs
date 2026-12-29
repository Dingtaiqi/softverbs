// SPDX-License-Identifier: MIT OR Apache-2.0
//! Per-context, one-shot completion notifications. The lock order is
//! submission -> CQ -> channel. An event waiter holds no session/CQ lock
//! and consumes an event, never a work completion.
use crate::{ARG, HANDLE, Id, Result, TIMEOUT};
use soft_rdma_core::Status;
use soft_rdma_net::v2::Client;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Event {
    pub cq: Id,
    pub cookie: u64,
}
const _: () = {
    assert!(size_of::<Event>() == 16);
    assert!(std::mem::offset_of!(Event, cookie) == 8);
};

const BUSY: i32 = Status::InvalidState as i32;
const FULL: i32 = Status::QueueFull as i32;
const CAP: usize = 4096;

#[derive(Default)]
struct Sub {
    cookie: u64,
    armed: bool,
    solicited_only: bool,
    pending: usize,
    borrowed: u64,
}

#[derive(Default)]
struct State {
    subscribers: HashMap<Id, Sub>,
    queue: VecDeque<Id>,
    armed: usize,
    delivered: u64,
    error: Option<i32>,
}

#[derive(Default)]
pub(crate) struct Channel {
    state: Mutex<State>,
    ready: Condvar,
    client: Option<Client>,
}

pub(crate) struct Binding {
    cq: Id,
    channel: Arc<Channel>,
}

impl Channel {
    pub fn new(client: &Client) -> Self {
        Self {
            client: Some(client.clone()),
            ..Self::default()
        }
    }
    pub fn subscribe(self: Arc<Self>, cq: Id, cookie: u64) -> Result<Binding> {
        let mut state = self.state.lock().unwrap();
        if let Some(err) = state.error {
            return Err(err);
        }
        let old = state.subscribers.insert(
            cq,
            Sub {
                cookie,
                ..Sub::default()
            },
        );
        debug_assert!(old.is_none());
        drop(state);
        Ok(Binding { cq, channel: self })
    }

    pub fn get(&self, timeout_ms: u32) -> Result<(Id, u64)> {
        let mut event = Event::default();
        self.get_many(timeout_ms, 1, |_, item| event = item)?;
        Ok((event.cq, event.cookie))
    }

    pub fn counters(&self) -> (usize, u64, u64) {
        let state = self.state.lock().unwrap();
        (
            state.queue.len(),
            state.delivered,
            state
                .subscribers
                .values()
                .fold(0u64, |a, s| a.saturating_add(s.borrowed)),
        )
    }

    /// The caller validates the whole output array before entering. Once a
    /// wakeup is observed, transfer up to capacity records in the same lock.
    pub fn get_many(
        &self,
        timeout_ms: u32,
        capacity: usize,
        mut write: impl FnMut(usize, Event),
    ) -> Result<usize> {
        let start = Instant::now();
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        let mut state = self.state.lock().unwrap();
        loop {
            if let Some(err) = state.error {
                return Err(err);
            }
            if !state.queue.is_empty() {
                let count = state.queue.len().min(capacity);
                for i in 0..count {
                    let id = state.queue.pop_front().unwrap();
                    let sub = state.subscribers.get_mut(&id).ok_or(HANDLE)?;
                    sub.pending -= 1;
                    sub.borrowed += 1;
                    write(
                        i,
                        Event {
                            cq: id,
                            cookie: sub.cookie,
                        },
                    );
                }
                state.delivered = state.delivered.saturating_add(count as u64);
                return Ok(count);
            }
            // No new submission is needed to observe a dead transport. The
            // SRD2 worker sets a flag after its heartbeat fails. Sleep on the
            // condition variable and check at most once per heartbeat period.
            if self.client.as_ref().is_some_and(Client::is_closed) {
                return Err(crate::IO);
            }
            let tick = Duration::from_millis(250);
            let remaining = if timeout_ms == u32::MAX {
                tick
            } else {
                timeout
                    .checked_sub(start.elapsed())
                    .filter(|x| !x.is_zero())
                    .ok_or(TIMEOUT)?
                    .min(tick)
            };
            state = self.ready.wait_timeout(state, remaining).unwrap().0;
        }
    }

    pub fn destroy(&self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if !state.subscribers.is_empty() {
            return Err(BUSY);
        }
        state.error = Some(HANDLE);
        self.ready.notify_all();
        Ok(())
    }

    pub fn stop(&self, error: i32) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.error = Some(error);
        state.queue.clear();
        state.subscribers.clear();
        state.armed = 0;
        self.ready.notify_all();
    }
}

impl Binding {
    // Reserve one event slot at arm time. A successful arm can never silently
    // lose an event because a different CQ filled the same channel.
    pub fn arm(&self) -> Result<()> {
        self.arm_for(false)
    }

    pub fn arm_for(&self, solicited_only: bool) -> Result<()> {
        let mut state = self.channel.state.lock().unwrap();
        if let Some(err) = state.error {
            return Err(err);
        }
        let sub = state.subscribers.get_mut(&self.cq).ok_or(HANDLE)?;
        if sub.armed {
            // A repeat arm consumes no slot. Keep the union of interests:
            // an ordinary arm must never be narrowed by a later filtered arm.
            sub.solicited_only &= solicited_only;
            return Ok(());
        }
        let borrowed = sub.borrowed;
        if state.armed + state.queue.len() >= CAP || borrowed >= u64::MAX - CAP as u64 {
            return Err(FULL);
        }
        let reserved = state.armed + 1;
        state.queue.reserve(reserved);
        state.armed = reserved;
        let sub = state.subscribers.get_mut(&self.cq).unwrap();
        sub.armed = true;
        sub.solicited_only = solicited_only;
        Ok(())
    }

    pub fn fire(&self, solicited_or_error: bool) {
        let mut state = self.channel.state.lock().unwrap();
        let Some(sub) = state.subscribers.get_mut(&self.cq) else {
            return;
        };
        if sub.armed && (!sub.solicited_only || solicited_or_error) {
            sub.armed = false;
            sub.pending += 1;
            state.armed -= 1;
            state.queue.push_back(self.cq);
            self.channel.ready.notify_one();
        }
    }

    pub fn ack(&self, count: u32) -> Result<()> {
        if count == 0 {
            return Err(ARG);
        }
        let mut state = self.channel.state.lock().unwrap();
        if let Some(err) = state.error {
            return Err(err);
        }
        let sub = state.subscribers.get_mut(&self.cq).ok_or(HANDLE)?;
        sub.borrowed = sub.borrowed.checked_sub(u64::from(count)).ok_or(ARG)?;
        Ok(())
    }

    pub fn detach(&self) -> Result<()> {
        let mut state = self.channel.state.lock().unwrap();
        let sub = state.subscribers.get(&self.cq).ok_or(HANDLE)?;
        if sub.pending != 0 || sub.borrowed != 0 {
            return Err(BUSY);
        }
        if sub.armed {
            state.armed -= 1;
        }
        state.subscribers.remove(&self.cq);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn filtered_arms_survive_unsolicited_entries_and_rearming_cannot_narrow() {
        let ch = Arc::new(Channel::default());
        let a = ch.clone().subscribe(1, 11).unwrap();
        let b = ch.clone().subscribe(2, 22).unwrap();
        a.arm_for(true).unwrap();
        b.arm().unwrap();
        b.arm_for(true).unwrap();
        a.fire(false);
        b.fire(false);
        assert_eq!(ch.get(0), Ok((2, 22)));
        assert_eq!(ch.get(0), Err(TIMEOUT));
        a.fire(true);
        a.fire(true);
        assert_eq!(ch.get(0), Ok((1, 11)));
        assert_eq!(ch.get(0), Err(TIMEOUT));
        a.arm_for(true).unwrap();
        a.arm().unwrap();
        a.fire(false);
        assert_eq!(ch.get(0), Ok((1, 11)));
        assert_eq!(ch.counters(), (0, 3, 3));
        assert_eq!(a.detach(), Err(BUSY));
        b.ack(1).unwrap();
        a.ack(2).unwrap();
        a.detach().unwrap();
        b.detach().unwrap();
        ch.destroy().unwrap();
    }

    #[test]
    fn capacity_is_reserved_on_arm_and_released_on_get() {
        let ch = Arc::new(Channel::default());
        let a = ch.clone().subscribe(77, 12).unwrap();
        let b = ch.clone().subscribe(88, 13).unwrap();
        a.arm().unwrap();
        for _ in 1..CAP {
            b.arm().unwrap();
            b.arm().unwrap();
            b.fire(false);
        }
        assert_eq!(b.arm(), Err(FULL));
        a.fire(false);
        assert_eq!(b.arm(), Err(FULL));
        assert_eq!(a.detach(), Err(BUSY));
        assert_eq!(b.ack(1), Err(ARG));
        assert_eq!(ch.get(0), Ok((88, 13)));
        b.arm().unwrap();
        assert_eq!(b.ack(2), Err(ARG));
        for _ in 2..CAP {
            assert_eq!(ch.get(0), Ok((88, 13)));
        }
        b.ack(CAP as u32 - 1).unwrap();
        b.detach().unwrap();
        assert_eq!(ch.get(0), Ok((77, 12)));
        assert_eq!(a.detach(), Err(BUSY));
        a.ack(1).unwrap();
        a.detach().unwrap();
        ch.destroy().unwrap();
        assert_eq!(ch.get(0), Err(HANDLE));
    }
}
