// SPDX-License-Identifier: MIT OR Apache-2.0
//! Sender-side RTT gradient feedback. The bound is in unacknowledged
//! fragments, shared by every independent message on the same QP.
use super::{MAX_INFLIGHT, wire::CHUNK};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// Set false at both endpoints for a constant-window comparison.
    pub congestion_control: bool,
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
    enabled: bool,
    window: usize,
    base: u64,
    smooth: u64,
    previous: u64,
    samples: usize,
    recovery: usize,
}

impl Gradient {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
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

    pub fn on_ack(&mut self, rtt: Duration) {
        // Bound all intermediates even for arbitrary caller-provided samples.
        let ns = rtt.as_nanos().clamp(1, 60_000_000_000) as u64;
        if self.base == 0 {
            self.base = ns;
            self.smooth = ns;
            self.previous = ns;
        } else {
            // Let a changed path's minimum age upward very slowly.
            self.base = ns.min(self.base + (self.base / 4096).max(1));
            self.smooth = (7 * self.smooth + ns) / 8;
        }
        if !self.enabled {
            return;
        }
        self.recovery = self.recovery.saturating_sub(1);
        self.samples += 1;
        // One update per window of samples. This filters isolated scheduler
        // jitter and avoids repeated cuts for a single burst of delayed ACKs.
        if self.samples < self.window {
            return;
        }
        self.samples = 0;
        let low = LOW_NS.max(self.base * 5 / 4);
        let high = HIGH_NS.max(self.base * 3);
        let rising = self.smooth > self.previous + self.base.max(LOW_NS) / 8;
        if self.smooth >= high {
            self.window = (self.window * 3 / 4).max(FLOOR);
        } else if self.smooth > low && rising {
            self.window = (self.window * 7 / 8).max(FLOOR);
        } else if self.recovery == 0 && (self.smooth <= low || self.smooth < self.previous) {
            self.window = (self.window + 1).min(MAX_INFLIGHT);
        }
        self.previous = self.smooth;
    }

    /// At most one loss cut per flight of clean ACKs. Outstanding packets
    /// retain their slots and retry timers when the target shrinks.
    pub fn on_loss(&mut self) {
        if self.enabled && self.recovery == 0 {
            self.window = (self.window / 2).max(FLOOR);
            self.recovery = self.window;
            self.samples = 0;
        }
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
