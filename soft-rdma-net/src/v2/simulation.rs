// SPDX-License-Identifier: MIT OR Apache-2.0
//! Deterministic, single-QP, discrete-event model. It shares the production
//! congestion controller, fragment size and retry policy. This is a model
//! of queueing and ordered completion, not a hardware benchmark.
use super::{
    CcMode, Gradient, MAX_INFLIGHT,
    wire::{CHUNK, RETRIES, RTO_MS},
};
use std::{cmp::Reverse, collections::BinaryHeap, io, time::Duration};

pub const SCENARIOS: [&str; 5] = ["loss", "reorder", "jitter", "burst", "mixed"];

#[derive(Clone, Debug, PartialEq)]
pub struct Report {
    pub completed: usize,
    pub retransmits: u64,
    pub drops: u64,
    pub early_retries: u64,
    pub reordered: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
    pub throughput_mbps: f64,
    /// Coefficient of variation of completed bytes per full 10 ms interval.
    pub throughput_cv: f64,
    pub min_cwnd: usize,
    pub final_cwnd: usize,
}

#[derive(Clone, Copy, Debug, Default)]
struct Slot {
    first: u64,
    retries: u8,
    acked: bool,
}

/// The first-attempt fault schedule is independent of either controller.
/// The real loopback harness uses the same sequence-number decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Faults {
    pub loss: bool,
    pub burst: bool,
    pub reorder_us: u64,
    pub jitter_us: u64,
}

pub fn faults(scenario: &str, seed: u64, seq: usize) -> Faults {
    let active = |fault| scenario == "mixed" || scenario == fault;
    let phase = (seq as u64).wrapping_add(seed.wrapping_mul(0x9e3779b97f4a7c15));
    Faults {
        loss: active("loss") && phase % 509 == 127,
        burst: active("burst") && (128..384).contains(&(phase % 1024)),
        reorder_us: if active("reorder") && phase % 17 == 3 {
            500
        } else {
            0
        },
        jitter_us: if active("jitter") {
            phase.wrapping_mul(41).wrapping_add(17) % 231
        } else {
            0
        },
    }
}

#[derive(Default)]
struct Link {
    // Virtual time in microseconds. A dropped attempt consumes no service.
    available: u64,
    events: BinaryHeap<Reverse<(u64, usize, bool, u8)>>,
    seed: u64,
    drops: u64,
}

impl Link {
    fn send(&mut self, scenario: &str, now: u64, seq: usize, retries: u8) {
        let schedule = faults(scenario, self.seed, seq);
        let service = if schedule.burst { 80 } else { 8 };
        let loss = schedule.loss && retries == 0;
        let depart = self.available.max(now) + service;
        let drop = loss || depart - now > 1300;
        let at = if drop {
            self.drops += 1;
            now + (RTO_MS << retries).min(512) * 1000
        } else {
            self.available = depart;
            depart + 100 + schedule.reorder_us + schedule.jitter_us
        };
        self.events.push(Reverse((at, seq, drop, retries)));
    }
}

/// Exclude the partial last bin. Fewer than two complete nonempty
/// observation intervals cannot produce a useful coefficient.
pub fn throughput_cv(bins: &[usize]) -> f64 {
    let bins = &bins[..bins.len().saturating_sub(1)];
    if bins.len() < 2 || bins.iter().sum::<usize>() == 0 {
        return 0.;
    }
    let mean = bins.iter().sum::<usize>() as f64 / bins.len() as f64;
    let variance = bins.iter().map(|&x| (x as f64 - mean).powi(2)).sum::<f64>() / bins.len() as f64;
    variance.sqrt() / mean
}

/// Simulate exactly count 1200-byte messages. An ACK releases wire credit
/// even out of order. No more than 32 unretired messages coexist. Latency
/// includes all retries and outstanding holes before in-order retirement.
pub fn run(scenario: &str, congestion_control: bool, count: usize) -> io::Result<Report> {
    run_seeded(
        scenario,
        if congestion_control {
            CcMode::V4
        } else {
            CcMode::Fixed
        },
        count,
        0,
    )
}

pub fn run_seeded(scenario: &str, mode: CcMode, count: usize, seed: u64) -> io::Result<Report> {
    if !SCENARIOS.contains(&scenario) || !(1..=10_000_000).contains(&count) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut g = Gradient::with_mode(mode);
    let mut min_cwnd = g.window();
    let mut link = Link {
        seed,
        ..Link::default()
    };
    let mut early_retries = 0;
    let mut slots = [Slot::default(); MAX_INFLIGHT];
    let mut now = 0;
    let mut next = 0;
    let mut done = 0;
    let mut outstanding = 0;
    let mut retries = 0;
    let mut reordered = 0;
    let mut samples = Vec::with_capacity(count);
    let mut bins = Vec::<usize>::new();
    while done < count {
        while next < count && next - done < MAX_INFLIGHT && outstanding < g.window() {
            slots[next % MAX_INFLIGHT] = Slot {
                first: now,
                ..Slot::default()
            };
            link.send(scenario, now, next, 0);
            next += 1;
            outstanding += 1;
        }
        // Examine every unacknowledged original, including those which
        // will eventually arrive. The sender has no oracle for a drop.
        let early = if mode == CcMode::V5 {
            (done..next)
                .filter_map(|i| {
                    let s = &slots[i % MAX_INFLIGHT];
                    if s.acked || s.retries != 0 {
                        return None;
                    }
                    let after = g.early_retry(i as u64 + 1)?.as_nanos().div_ceil(1000) as u64;
                    (after < RTO_MS * 1000).then_some(((s.first + after).max(now), i))
                })
                .min()
        } else {
            None
        };
        let Reverse((at, seq, lost, attempt)) =
            *link.events.peek().ok_or(io::ErrorKind::InvalidData)?;
        let (at, seq, lost) = if let Some((due, i)) = early
            && due < at
        {
            early_retries += 1;
            (due, i, true)
        } else {
            link.events.pop();
            // A successful retry can retire a slot before its original
            // timeout. A late original can also beat a retried packet.
            if seq < done
                || slots[seq % MAX_INFLIGHT].acked
                || (lost && slots[seq % MAX_INFLIGHT].retries != attempt)
            {
                continue;
            }
            (at, seq, lost)
        };
        now = at;
        let slot = &mut slots[seq % MAX_INFLIGHT];
        if lost {
            if slot.retries == RETRIES {
                return Err(io::ErrorKind::TimedOut.into());
            }
            g.on_loss();
            slot.retries += 1;
            retries += 1;
            link.send(scenario, now, seq, slot.retries);
        } else {
            if slot.retries == 0 {
                g.delivered(seq as u64 + 1, Duration::from_micros(now - slot.first));
            }
            outstanding -= 1;
            slot.acked = true;
            reordered += u64::from(seq != done);
            let bin = (now / 10_000) as usize;
            bins.resize(bin + 1, 0);
            while done < next && slots[done % MAX_INFLIGHT].acked {
                samples.push(now - slots[done % MAX_INFLIGHT].first);
                bins[bin] += 1;
                done += 1;
            }
        }
        min_cwnd = min_cwnd.min(g.window());
    }
    samples.sort_unstable();
    let rank = |k: usize| samples[(k * count).div_ceil(1000) - 1];
    let throughput_cv = throughput_cv(&bins);
    Ok(Report {
        completed: done,
        retransmits: retries,
        drops: link.drops,
        early_retries,
        reordered,
        p50_us: rank(500),
        p95_us: rank(950),
        p99_us: rank(990),
        p999_us: rank(999),
        throughput_mbps: count as f64 * (CHUNK * 8) as f64 / now as f64,
        throughput_cv,
        min_cwnd,
        final_cwnd: g.window(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_and_conservative_accounting() {
        for scenario in SCENARIOS {
            for enabled in [false, true] {
                let a = run(scenario, enabled, 10_000).unwrap();
                assert_eq!(a, run(scenario, enabled, 10_000).unwrap());
                assert_eq!(a.completed, 10_000);
                assert_eq!(a.drops, a.retransmits);
                assert!(a.p50_us <= a.p95_us && a.p95_us <= a.p99_us && a.p99_us <= a.p999_us);
                assert!(a.throughput_mbps > 0. && a.throughput_cv.is_finite());
                if !enabled {
                    assert_eq!((a.min_cwnd, a.final_cwnd), (32, 32));
                }
                if scenario == "loss" {
                    assert_eq!(a.drops, 20);
                }
                if scenario == "reorder" {
                    assert!(a.reordered > 500);
                    assert_eq!(a.drops, 0);
                }
                eprintln!("{scenario} cc={enabled}: {a:?}");
            }
        }
    }

    #[test]
    fn seeded_repair_uses_later_ack_evidence_and_never_predicts_tail_loss() {
        for seed in [0, 17, u64::MAX] {
            let baseline = run_seeded("loss", CcMode::V4, 20_000, seed).unwrap();
            let adaptive = run_seeded("loss", CcMode::V5, 20_000, seed).unwrap();
            assert_eq!(
                adaptive,
                run_seeded("loss", CcMode::V5, 20_000, seed).unwrap()
            );
            assert_eq!(baseline.drops, adaptive.drops);
            assert_eq!(baseline.early_retries, 0);
            assert!(adaptive.early_retries > 0 && adaptive.p99_us < baseline.p99_us);
            assert!(
                adaptive.min_cwnd >= MAX_INFLIGHT * 7 / 8 && adaptive.min_cwnd > baseline.min_cwnd
            );
            assert_eq!(adaptive.drops, adaptive.retransmits);
            for kind in ["reorder", "jitter"] {
                let r = run_seeded(kind, CcMode::V5, 10_000, seed).unwrap();
                assert_eq!((r.drops, r.early_retries, r.retransmits), (0, 0, 0));
            }
        }
        let tail = run_seeded("loss", CcMode::V5, 128, 0).unwrap();
        assert_eq!((tail.early_retries, tail.retransmits), (0, 1));
        assert!(tail.p999_us >= 8000);
        assert_ne!(faults("mixed", 1, 1), faults("mixed", 2, 1));
    }

    #[test]
    fn gradient_limits_burst_queue_overflow() {
        let fixed = run("burst", false, 100_000).unwrap();
        let controlled = run("burst", true, 100_000).unwrap();
        assert!(controlled.min_cwnd < fixed.min_cwnd);
        assert!(controlled.retransmits < fixed.retransmits);
        assert!(controlled.p99_us < fixed.p99_us);
        assert!(run("unknown", true, 10).is_err());
        assert!(run("mixed", true, 0).is_err());
    }
}
