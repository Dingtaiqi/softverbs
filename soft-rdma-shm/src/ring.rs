// SPDX-License-Identifier: MIT OR Apache-2.0
use std::cell::UnsafeCell;
use std::sync::atomic::{
    AtomicU32,
    Ordering::{Acquire, Relaxed, Release},
};

pub const DEPTH: usize = 64;

/// Private SPSC queue. Each side owns exactly one endpoint and mutating
/// operations require &mut Endpoint. The peer only reads published entries.
#[repr(C, align(64))]
pub(crate) struct Ring<T: Copy> {
    head: AtomicU32,
    pub tail: AtomicU32,
    slots: [UnsafeCell<T>; DEPTH],
}

impl<T: Copy> Ring<T> {
    pub fn available(&self) -> usize {
        let used = self
            .tail
            .load(Relaxed)
            .wrapping_sub(self.head.load(Acquire));
        DEPTH.saturating_sub(used as usize)
    }
    pub fn full(&self) -> bool {
        self.tail
            .load(Relaxed)
            .wrapping_sub(self.head.load(Acquire))
            >= DEPTH as u32
    }
    pub fn push(&self, value: T) -> bool {
        if self.full() {
            return false;
        }
        let i = self.tail.load(Relaxed);
        // SAFETY: only the producer writes, and the consumer released this slot.
        unsafe {
            *self.slots[i as usize % DEPTH].get() = value;
        }
        self.tail.store(i.wrapping_add(1), Release);
        true
    }
    pub fn peek(&self) -> Option<T> {
        let i = self.head.load(Relaxed);
        if self.tail.load(Acquire) == i {
            return None;
        }
        // SAFETY: producer published the entry and cannot reuse it until pop.
        Some(unsafe { *self.slots[i as usize % DEPTH].get() })
    }
    pub fn pop(&self) -> Option<T> {
        let value = self.peek()?;
        self.head
            .store(self.head.load(Relaxed).wrapping_add(1), Release);
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wrap_backpressure_and_fifo() {
        let q = Ring {
            head: AtomicU32::new(u32::MAX - 1),
            tail: AtomicU32::new(u32::MAX - 1),
            slots: std::array::from_fn(|_| UnsafeCell::new(0)),
        };
        for _ in 0..16 {
            for i in 0..DEPTH {
                assert!(q.push(i))
            }
            assert!(!q.push(1));
            for i in 0..DEPTH {
                assert_eq!(q.pop(), Some(i))
            }
            assert_eq!(q.pop(), None)
        }
    }
}

#[cfg(test)]
#[path = "../../proto-proptest/src/ring.rs"]
mod contracts;
