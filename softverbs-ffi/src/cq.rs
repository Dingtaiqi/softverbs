//! The C CQ carries the originating QP handle and can be closed while a
//! consumer sleeps. No consumer needs the session's submission lock.
use crate::{Id, Result, TIMEOUT, Wc, events::Binding};
use soft_rdma_core::Status;
use std::{
    collections::VecDeque,
    sync::{Condvar, Mutex},
    time::{Duration, Instant},
};

#[derive(Default)]
struct State {
    pending: VecDeque<Wc>,
    error: Option<i32>,
    published: u64,
    batches: u64,
}

pub(crate) struct Cq {
    state: Mutex<State>,
    ready: Condvar,
    depth: usize,
    binding: Option<Binding>,
}

impl Cq {
    pub fn new(depth: usize, binding: Option<Binding>) -> Self {
        Self {
            state: Mutex::default(),
            ready: Condvar::new(),
            depth,
            binding,
        }
    }

    pub fn binding(&self) -> Result<&Binding> {
        self.binding.as_ref().ok_or(Status::InvalidState as i32)
    }

    pub fn detach(&self) -> Result<()> {
        if let Some(b) = &self.binding {
            b.detach()?;
        }
        Ok(())
    }

    pub fn stop(&self, code: i32) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.error = Some(code);
        state.pending.clear();
        self.ready.notify_all();
    }

    pub fn contains(&self, qp: Id) -> bool {
        self.state
            .lock()
            .unwrap()
            .pending
            .iter()
            .any(|wc| wc.qp == qp)
    }

    // Posting, CQ destruction and context teardown share one writer lock.
    // Consumers may only increase the available space between check and push.
    pub fn reserve(&self, n: usize) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if self.depth - state.pending.len() < n {
            return Err(Status::QueueFull as i32);
        }
        state.pending.reserve(n);
        Ok(())
    }

    pub fn publish(&self, batch: impl Iterator<Item = Wc>) {
        let mut state = self.state.lock().unwrap();
        let before = state.pending.len();
        state.pending.extend(batch);
        state.published = state
            .published
            .saturating_add((state.pending.len() - before) as u64);
        debug_assert!(state.pending.len() <= self.depth);
        if state.pending.len() != before
            && let Some(b) = &self.binding
        {
            b.fire();
        }
        drop(state);
        self.ready.notify_all();
    }

    pub fn poll(&self, capacity: usize) -> Result<Vec<Wc>> {
        let mut state = self.state.lock().unwrap();
        if let Some(code) = state.error {
            return Err(code);
        }
        let n = state.pending.len().min(capacity);
        Ok(state.pending.drain(..n).collect())
    }

    pub fn counters(&self) -> (usize, u64, u64) {
        let state = self.state.lock().unwrap();
        (state.pending.len(), state.published, state.batches)
    }

    /// Drain directly into the caller's (possibly uninitialized) WC array,
    /// with one lock acquisition and no intermediate allocation.
    pub fn poll_into(&self, out: &mut [std::mem::MaybeUninit<Wc>]) -> Result<usize> {
        let mut state = self.state.lock().unwrap();
        if let Some(code) = state.error {
            return Err(code);
        }
        let n = state.pending.len().min(out.len());
        for (slot, wc) in out.iter_mut().zip(state.pending.drain(..n)) {
            slot.write(wc);
        }
        state.batches = state.batches.saturating_add(1);
        Ok(n)
    }

    pub fn wait(&self, timeout_ms: u32) -> Result<Wc> {
        let start = Instant::now();
        let timeout = Duration::from_millis(timeout_ms.into());
        let mut state = self.state.lock().unwrap();
        loop {
            if let Some(code) = state.error {
                return Err(code);
            }
            if let Some(wc) = state.pending.pop_front() {
                return Ok(wc);
            }
            let remaining = timeout.checked_sub(start.elapsed()).ok_or(TIMEOUT)?;
            if remaining.is_zero() {
                return Err(TIMEOUT);
            }
            state = self.ready.wait_timeout(state, remaining).unwrap().0;
        }
    }
}
