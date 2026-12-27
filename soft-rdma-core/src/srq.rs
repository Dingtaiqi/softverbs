// SPDX-License-Identifier: MIT OR Apache-2.0
//! A shared receive FIFO. The consumer checks the head and commits its
//! effect under one lock. Rejected work cannot steal a receive or a wakeup.
use crate::{Status, verbs::DEPTH};
use std::{
    collections::VecDeque,
    sync::{Condvar, Mutex},
    time::Duration,
};

struct State<T> {
    posted: VecDeque<T>,
    limit: usize,
    events: u64,
}

/// A limit is one-shot. Only a successful dequeue crossing from `limit`
/// to `limit - 1` fires it. A new limit does not erase undelivered events.
pub struct SharedReceiveQueue<T> {
    depth: usize,
    state: Mutex<State<T>>,
    changed: Condvar,
}

impl<T> SharedReceiveQueue<T> {
    pub fn new(depth: usize, limit: usize) -> Result<Self, Status> {
        if !(1..=DEPTH).contains(&depth) || limit > depth {
            return Err(Status::LocalLengthErr);
        }
        Ok(Self {
            depth,
            state: Mutex::new(State {
                posted: VecDeque::new(),
                limit,
                events: 0,
            }),
            changed: Condvar::new(),
        })
    }

    pub fn len(&self) -> usize {
        self.state.lock().unwrap().posted.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn modify(&self, limit: usize) -> Result<(), Status> {
        if limit > self.depth {
            return Err(Status::LocalLengthErr);
        }
        self.state.lock().unwrap().limit = limit;
        Ok(())
    }

    pub fn post(&self, entry: T) -> Result<(), Status> {
        self.post_batch(std::iter::once(entry))
    }

    pub(crate) fn post_batch(
        &self,
        entries: impl ExactSizeIterator<Item = T>,
    ) -> Result<(), Status> {
        let mut s = self.state.lock().unwrap();
        if entries.len() > self.depth - s.posted.len() {
            return Err(Status::QueueFull);
        }
        s.posted.extend(entries);
        Ok(())
    }

    /// Check the next buffer without exposing it to a second consumer.
    /// The callback must not try to reacquire this queue.
    pub fn consume(&self, check: impl FnOnce(&T) -> Result<(), Status>) -> Result<T, Status> {
        let mut s = self.state.lock().unwrap();
        check(s.posted.front().ok_or(Status::ReceiverNotReady)?)?;
        let fire = s.posted.len() == s.limit;
        let entry = s.posted.pop_front().unwrap();
        if fire {
            s.limit = 0;
            s.events = s.events.saturating_add(1);
            self.changed.notify_one();
        }
        Ok(entry)
    }

    pub fn wait_limit(&self, timeout: Duration) -> bool {
        let mut s = self.state.lock().unwrap();
        if s.events == 0 && !timeout.is_zero() {
            s = self
                .changed
                .wait_timeout_while(s, timeout, |s| s.events == 0)
                .unwrap()
                .0;
        }
        if s.events == 0 {
            return false;
        }
        s.events -= 1;
        true
    }

    pub(crate) fn contains(&self, predicate: impl FnMut(&T) -> bool) -> bool {
        self.state.lock().unwrap().posted.iter().any(predicate)
    }

    pub(crate) fn flush(&self) -> usize {
        let mut s = self.state.lock().unwrap();
        let n = s.posted.len();
        s.posted.clear();
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{Arc, Barrier},
        thread,
    };

    #[test]
    fn fifo_rejected_receive_and_one_shot_limit() {
        assert!(SharedReceiveQueue::<u64>::new(0, 0).is_err());
        assert!(SharedReceiveQueue::<u64>::new(65, 0).is_err());
        assert!(SharedReceiveQueue::<u64>::new(2, 3).is_err());
        let s = SharedReceiveQueue::new(3, 2).unwrap();
        assert_eq!(s.consume(|_| Ok(())), Err(Status::ReceiverNotReady));
        s.post_batch(0..3).unwrap();
        assert_eq!(s.post(9), Err(Status::QueueFull));
        assert_eq!(s.consume(|_| Ok(())), Ok(0));
        assert_eq!(s.modify(4), Err(Status::LocalLengthErr));
        assert_eq!(
            s.consume(|_| Err(Status::LocalLengthErr)),
            Err(Status::LocalLengthErr)
        );
        assert_eq!(s.len(), 2);
        assert!(!s.wait_limit(Duration::ZERO));
        assert_eq!(s.consume(|_| Ok(())), Ok(1));
        s.post(3).unwrap();
        assert_eq!(s.consume(|_| Ok(())), Ok(2));
        assert!(s.wait_limit(Duration::ZERO));
        assert!(!s.wait_limit(Duration::ZERO));
        s.modify(1).unwrap();
        assert_eq!(s.consume(|_| Ok(())), Ok(3));
        assert!(s.wait_limit(Duration::ZERO));
        s.modify(0).unwrap();
        s.post(4).unwrap();
        assert_eq!(s.consume(|_| Ok(())), Ok(4));
        assert!(!s.wait_limit(Duration::from_millis(1)));
    }

    #[test]
    fn concurrent_consumers_take_each_slot_once_and_wake_one_waiter() {
        let s = Arc::new(SharedReceiveQueue::new(DEPTH, 1).unwrap());
        s.post_batch(0..DEPTH).unwrap();
        let barrier = Arc::new(Barrier::new(5));
        let waiter = {
            let s = s.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                s.wait_limit(Duration::from_secs(2))
            })
        };
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let s = s.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    (0..DEPTH / 4)
                        .map(|_| s.consume(|_| Ok(())).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut all = Vec::new();
        for w in workers {
            let items = w.join().unwrap();
            assert!(items.is_sorted());
            all.extend(items);
        }
        all.sort_unstable();
        assert_eq!(all, (0..DEPTH).collect::<Vec<_>>());
        assert!(waiter.join().unwrap());
        assert!(s.is_empty() && !s.wait_limit(Duration::ZERO));
    }
}
