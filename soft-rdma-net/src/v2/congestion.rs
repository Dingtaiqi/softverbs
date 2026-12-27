// SPDX-License-Identifier: MIT OR Apache-2.0
//! Sender-side RTT gradient feedback. The bound is in unacknowledged
//! fragments, shared by every independent message on the same QP.
use super::{CcMode, MAX_INFLIGHT, wire::CHUNK};
use soft_rdma_core::congestion::{Loss, LossTracker};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// Set false at both endpoints for a constant-window comparison.
    pub congestion_control: bool,
}

impl From<Config> for CcMode {
    fn from(config: Config) -> Self {
        if config.congestion_control {
            Self::V4
        } else {
            Self::Fixed
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            congestion_control: true,
        }
    }
}

pub(super) const FLOOR: usize = 2;
const LOW_NS: u64 = 300_000;
const HIGH_NS: u64 = 1_500_000;

/// One per transmitting data QP. Call on_ack only for an unambiguous RTT
/// (Karn's rule). The wire path and deterministic simulator use this type.
#[derive(Debug, Clone, Copy)]
pub struct Gradient {
    mode: CcMode,
    tracker: LossTracker,
    delayed: usize,
    window: usize,
    base: u64,
    smooth: u64,
    previous: u64,
    samples: usize,
    recovery: usize,
}

impl Gradient {
    pub fn new(enabled: bool) -> Self {
        Self::with_mode(
            Config {
                congestion_control: enabled,
            }
            .into(),
        )
    }

    pub fn with_mode(mode: CcMode) -> Self {
        Self {
            mode,
            tracker: LossTracker::default(),
            delayed: 0,
            window: MAX_INFLIGHT,
            base: 0,
            smooth: 0,
            previous: 0,
            samples: 0,
            recovery: 0,
        }
    }

    pub fn window(&self) -> usize {
        self.window
    }

    /// Nominal payload bits per second for the current window and smoothed
    /// RTT. This is a control estimate, not a measured goodput counter.
    pub fn rate_bps(&self) -> u64 {
        ((self.window * CHUNK * 8) as u64 * 1_000_000_000)
            .checked_div(self.smooth)
            .unwrap_or(0)
    }

    pub fn mode(&self) -> CcMode {
        self.mode
    }

    pub fn early_retry(&self, ordinal: u64) -> Option<Duration> {
        // Delay growth makes an ACK gap ambiguous. Keep the normal RTO
        // while there is queue pressure instead of adding a burst of probes.
        if self.mode == CcMode::V5
            && self.delayed < 2
            && self.smooth <= (2 * LOW_NS).max(self.base * 2)
        {
            self.tracker.early_retry(ordinal, self.smooth)
        } else {
            None
        }
    }

    pub fn on_ack(&mut self, rtt: Duration) {
        self.delivered(0, rtt);
    }

    pub fn delivered(&mut self, ordinal: u64, rtt: Duration) -> bool {
        // Bound all intermediates even for arbitrary caller-provided samples.
        let ns = rtt.as_nanos().clamp(1, 60_000_000_000) as u64;
        let reordered = self.mode == CcMode::V5 && self.tracker.delivered(ordinal, ns, self.smooth);
        // A late original is useful to estimate reordering, but one such
        // ACK should not be treated as evidence of persistent queue growth.
        let ns = if reordered {
            ns.min(self.smooth + (2 * LOW_NS).max(self.base * 2))
        } else {
            ns
        };
        if self.base == 0 {
            self.base = ns;
            self.smooth = ns;
            self.previous = ns;
        } else {
            // Let a changed path's minimum age upward very slowly.
            self.base = ns.min(self.base + (self.base / 4096).max(1));
            self.smooth = (7 * self.smooth + ns) / 8;
        }
        if self.mode == CcMode::Fixed {
            return false;
        }
        if self.mode == CcMode::V5 {
            self.delayed = if ns > (2 * LOW_NS).max(self.base * 2) {
                (self.delayed + 1).min(MAX_INFLIGHT)
            } else {
                self.delayed.saturating_sub(1)
            };
        }
        self.recovery = self.recovery.saturating_sub(1);
        self.samples += 1;
        // One update per window of samples. This filters isolated scheduler
        // jitter and avoids repeated cuts for a single burst of delayed ACKs.
        if self.samples < self.window {
            return reordered;
        }
        self.samples = 0;
        let low = LOW_NS.max(self.base * 5 / 4);
        let high = HIGH_NS.max(self.base * 3);
        let rising = self.smooth > self.previous + self.base.max(LOW_NS) / 8;
        if self.smooth >= high && (self.mode == CcMode::V4 || self.delayed >= 2) {
            self.window = (self.window * 3 / 4).max(FLOOR);
        } else if self.smooth > low && rising {
            self.window = (self.window * 7 / 8).max(FLOOR);
        } else if self.recovery == 0 && (self.smooth <= low || self.smooth < self.previous) {
            self.window = (self.window + 1).min(MAX_INFLIGHT);
        }
        self.previous = self.smooth;
        reordered
    }

    /// At most one loss cut per flight of clean ACKs. Outstanding packets
    /// retain their slots and retry timers when the target shrinks.
    pub fn on_loss(&mut self) {
        self.loss();
    }

    pub(super) fn loss(&mut self) -> Option<Loss> {
        let loss = match self.mode {
            CcMode::Fixed => return None,
            CcMode::V4 => Loss::Pressure,
            CcMode::V5 => self.tracker.classify(self.delayed >= 3),
        };
        if loss == Loss::Pressure && self.recovery == 0 {
            self.window = (self.window / 2).max(FLOOR);
            self.recovery = self.window;
            self.samples = 0;
        }
        Some(loss)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gradient_throttles_before_loss_and_recovers_at_low_delay() {
        let mut cc = Gradient::new(true);
        for _ in 0..32 {
            cc.on_ack(Duration::from_micros(60));
        }
        let clean_rate = cc.rate_bps();
        assert_eq!(cc.window(), 32);
        for _ in 0..32 {
            cc.on_ack(Duration::from_micros(820));
        }
        assert_eq!(cc.window(), 28);
        assert!(cc.rate_bps() < clean_rate);
        for _ in 0..120 {
            cc.on_ack(Duration::from_millis(4));
            assert!((2..=32).contains(&cc.window()));
        }
        assert_eq!(cc.window(), FLOOR);
        for _ in 0..1024 {
            cc.on_ack(Duration::from_micros(60));
        }
        assert_eq!(cc.window(), 32);
        cc.on_loss();
        cc.on_loss();
        assert_eq!(cc.window(), 16);
    }

    #[test]
    fn v5_repairs_an_isolated_loss_without_a_cut_but_reacts_to_repetition_and_delay() {
        let mut cc = Gradient::with_mode(CcMode::V5);
        for i in 1..=32 {
            cc.delivered(i, Duration::from_micros(90));
        }
        assert_eq!(cc.loss(), Some(Loss::Isolated));
        assert_eq!(cc.window(), MAX_INFLIGHT);
        assert!(cc.delivered(2, Duration::from_millis(4)));
        assert_eq!(cc.loss(), Some(Loss::Pressure));
        assert_eq!(cc.window(), 16);
        for i in 33..=1024 {
            cc.delivered(i, Duration::from_micros(90));
        }
        assert_eq!(cc.window(), MAX_INFLIGHT);
        for i in 1025..=1027 {
            cc.delivered(i, Duration::from_millis(2));
        }
        assert_eq!(cc.loss(), Some(Loss::Pressure));
        assert_eq!(cc.window(), 16);
        for i in 1028..=1280 {
            cc.delivered(i, Duration::from_millis(4));
        }
        assert_eq!(cc.window(), FLOOR);
        assert_eq!(Gradient::new(true).early_retry(0), None);
        assert_eq!(Gradient::new(false).early_retry(0), None);
    }

    #[test]
    fn sustained_queueing_suppresses_early_repair_and_recovery_reenables_it() {
        let mut g = Gradient::with_mode(CcMode::V5);
        for i in 1..=64 {
            g.delivered(i, Duration::from_micros(90));
        }
        assert!(g.early_retry(1).is_some());
        for i in 65..=70 {
            g.delivered(i, Duration::from_millis(2));
        }
        assert_eq!(g.early_retry(1), None);
        for i in 71..=200 {
            g.delivered(i, Duration::from_micros(90));
        }
        assert!(g.early_retry(1).is_some());
    }
    #[test]
    fn fixed_window_still_measures_rate() {
        let mut cc = Gradient::new(false);
        assert_eq!(cc.rate_bps(), 0);
        for i in 0..1024 {
            cc.on_ack([Duration::MAX, Duration::ZERO, Duration::from_micros(17)][i % 3]);
            cc.on_loss();
            assert_eq!(cc.window(), MAX_INFLIGHT);
            assert!(cc.rate_bps() > 0);
        }
    }
}
