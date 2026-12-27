// SPDX-License-Identifier: MIT OR Apache-2.0
//! Loss evidence shared by the SRD2 sender and deterministic simulation.
//! Ordinals identify first transmissions within one direction of one QP.
//! A retransmitted packet is never a timing or reordering sample.
use std::time::Duration;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CcMode {
    Fixed,
    #[default]
    V4,
    V5,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Loss {
    Isolated,
    Pressure,
}

const MIN_REORDER: u64 = 1_600_000;
const MAX_REORDER: u64 = 4_000_000;
const CLEAN_FLIGHT: usize = 32;

/// RACK-style time threshold plus a three-packet displacement guard.
/// An original packet filling an old hole widens the time tolerance.
/// Sustained in-order delivery gradually decays the estimate.
#[derive(Clone, Copy, Debug)]
pub struct LossTracker {
    newest: u64,
    reorder_ns: u64,
    clean: usize,
}

impl Default for LossTracker {
    fn default() -> Self {
        Self {
            newest: 0,
            reorder_ns: MIN_REORDER,
            clean: CLEAN_FLIGHT,
        }
    }
}

impl LossTracker {
    /// Record only newly acknowledged, unambiguous transmissions. Return
    /// whether a newer packet had already been acknowledged.
    pub fn delivered(&mut self, ordinal: u64, rtt_ns: u64, smooth_ns: u64) -> bool {
        self.clean = (self.clean + 1).min(CLEAN_FLIGHT);
        if ordinal < self.newest {
            let late = rtt_ns.saturating_sub(smooth_ns);
            self.reorder_ns = self
                .reorder_ns
                .max(late.saturating_add(late / 4))
                .min(MAX_REORDER);
            true
        } else {
            self.newest = ordinal;
            self.reorder_ns -= (self.reorder_ns - MIN_REORDER).div_ceil(128);
            false
        }
    }

    /// The ordinary retransmit deadline remains an upper bound. A missing
    /// tail has no later delivery evidence and must use that deadline.
    pub fn early_retry(&self, ordinal: u64, smooth_ns: u64) -> Option<Duration> {
        if self.newest.saturating_sub(ordinal) < 3 || smooth_ns == 0 {
            return None;
        }
        Some(Duration::from_nanos(
            smooth_ns.saturating_add(self.reorder_ns.max(smooth_ns / 4)),
        ))
    }

    /// A single loss on a stable path still needs repair, but is weak
    /// evidence for shrinking the queue. A second loss before the next
    /// clean flight or sustained delay pressure is stronger evidence.
    pub fn classify(&mut self, delayed: bool) -> Loss {
        let kind = if delayed || self.clean < CLEAN_FLIGHT {
            Loss::Pressure
        } else {
            Loss::Isolated
        };
        self.clean = 0;
        kind
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn displacement_and_time_are_both_required_and_reordering_ages() {
        let mut t = LossTracker::default();
        assert_eq!(t.early_retry(0, 100_000), None);
        assert!(!t.delivered(4, 100_000, 100_000));
        assert_eq!(t.early_retry(2, 100_000), None);
        assert_eq!(t.early_retry(1, 100_000), Some(Duration::from_micros(1700)));
        assert!(t.delivered(1, 2_100_000, 100_000));
        assert_eq!(t.early_retry(1, 100_000), Some(Duration::from_micros(2600)));
        assert!(t.delivered(3, u64::MAX, 100_000));
        assert_eq!(t.early_retry(1, 100_000), Some(Duration::from_micros(4100)));
        for i in 5..4000 {
            t.delivered(i, 100_000, 100_000);
        }
        assert_eq!(t.early_retry(1, 100_000), Some(Duration::from_micros(1700)));
        assert_eq!(t.early_retry(4000, 100_000), None);
    }

    #[test]
    fn repeated_loss_requires_a_clean_flight_before_forgiveness() {
        let mut t = LossTracker::default();
        assert_eq!(t.classify(false), Loss::Isolated);
        for i in 1..32 {
            t.delivered(i, 0, 0);
        }
        assert_eq!(t.classify(false), Loss::Pressure);
        for i in 32..64 {
            t.delivered(i, 0, 0);
        }
        assert_eq!(t.classify(false), Loss::Isolated);
        let mut t = LossTracker::default();
        assert_eq!(t.classify(true), Loss::Pressure);
    }
}
