// SPDX-License-Identifier: MIT OR Apache-2.0
//! Local notification for the peer's receive FIFO. Session submission
//! serializes posting, successful consumption and rearming. Waiting never
//! holds a session or adapter state lock.
use crate::{IO, Result, TIMEOUT};
use soft_rdma_net::v2::Client;
use std::{
    sync::{Condvar, Mutex},
    time::{Duration, Instant},
};

struct State {
    limit: usize,
    events: u64,
    error: Option<i32>,
}

pub(crate) struct Limit {
    client: Client,
    state: Mutex<State>,
    changed: Condvar,
}

impl Limit {
    pub fn new(client: &Client, limit: u32) -> Self {
        Self {
            client: client.clone(),
            state: Mutex::new(State {
                limit: limit as usize,
                events: 0,
                error: None,
            }),
            changed: Condvar::new(),
        }
    }

    pub fn modify(&self, limit: u32) {
        self.state.lock().unwrap().limit = limit as usize;
    }

    pub fn consume(&self, before: usize, after: usize) {
        let mut state = self.state.lock().unwrap();
        if before >= state.limit && after < state.limit {
            state.limit = 0;
            state.events = state.events.saturating_add(1);
            self.changed.notify_one();
        }
    }

    pub fn wait(&self, timeout_ms: u32) -> Result<()> {
        let start = Instant::now();
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        let mut state = self.state.lock().unwrap();
        loop {
            if let Some(code) = state.error {
                return Err(code);
            }
            if state.events > 0 {
                state.events -= 1;
                return Ok(());
            }
            if self.client.is_closed() {
                return Err(IO);
            }
            let tick = Duration::from_millis(250);
            let remaining = if timeout_ms == u32::MAX {
                tick
            } else {
                timeout
                    .checked_sub(start.elapsed())
                    .filter(|d| !d.is_zero())
                    .ok_or(TIMEOUT)?
                    .min(tick)
            };
            state = self.changed.wait_timeout(state, remaining).unwrap().0;
        }
    }

    pub fn stop(&self, code: i32) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.error = Some(code);
        self.changed.notify_all();
    }
}
