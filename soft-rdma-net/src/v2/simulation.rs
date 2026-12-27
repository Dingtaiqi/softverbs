// SPDX-License-Identifier: MIT OR Apache-2.0
//! Deterministic, single-QP, discrete-event model. It shares the production
//! congestion controller, fragment size and retry policy. This is a model
//! of queueing and ordered completion, not a hardware benchmark.
use super::{
    Gradient, MAX_INFLIGHT,
    wire::{CHUNK, RETRIES, RTO_MS},
};
use std::{cmp::Reverse, collections::BinaryHeap, io, time::Duration};

pub const SCENARIOS: [&str; 5] = ["loss", "reorder", "jitter", "burst", "mixed"];

#[derive(Clone, Debug, PartialEq)]
pub struct Report {
    pub completed: usize,
    pub retransmits: u64,
    pub drops: u64,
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

#[derive(Default)]
struct Link {
    // Virtual time in microseconds. A dropped attempt consumes no service.
    available: u64,
    events: BinaryHeap<Reverse<(u64, usize, bool)>>,
    drops: u64,
}

impl Link {
    fn send(&mut self, scenario: &str, now: u64, seq: usize, retries: u8) {
        let active = |fault| scenario == "mixed" || scenario == fault;
        // The fault schedule is tied to sequence numbers, independent of
        // controller choices. The finite queue also drops on actual overload.
        let burst = active("burst") && (128..384).contains(&(seq % 1024));
        let service = if burst { 80 } else { 8 };
        let loss = active("loss") && retries == 0 && seq % 509 == 127;
        let depart = self.available.max(now) + service;
        let drop = loss || depart - now > 1300;
        let at = if drop {
            self.drops += 1;
            now + (RTO_MS << retries).min(512) * 1000
        } else {
            self.available = depart;
            let reorder = if active("reorder") && seq % 17 == 3 {
                500
            } else {
                0
            };
            let jitter = if active("jitter") {
                (seq as u64 * 41 + 17) % 231
            } else {
                0
            };
            depart + 100 + reorder + jitter
        };
        self.events.push(Reverse((at, seq, drop)));
    }
}

/// Simulate exactly count 1200-byte messages. An ACK releases wire credit
/// even out of order. No more than 32 unretired messages coexist. Latency
/// includes all retries and outstanding holes before in-order retirement.
pub fn run(scenario: &str, congestion_control: bool, count: usize) -> io::Result<Report> {
    if !SCENARIOS.contains(&scenario) || !(1..=10_000_000).contains(&count) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut g = Gradient::new(congestion_control);
    let mut min_cwnd = g.window();
    let mut link = Link::default();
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
        let Reverse((at, seq, lost)) = link.events.pop().ok_or(io::ErrorKind::InvalidData)?;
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
                g.on_ack(Duration::from_micros(now - slot.first));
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
    // Exclude the final partial interval. A short run has no stable CV.
    bins.pop();
    let throughput_cv = if bins.len() < 2 || bins.iter().sum::<usize>() == 0 {
        0.
    } else {
        let mean = bins.iter().sum::<usize>() as f64 / bins.len() as f64;
        let variance =
            bins.iter().map(|&x| (x as f64 - mean).powi(2)).sum::<f64>() / bins.len() as f64;
        variance.sqrt() / mean
    };
    Ok(Report {
        completed: done,
        retransmits: retries,
        drops: link.drops,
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
