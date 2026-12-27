// SPDX-License-Identifier: MIT OR Apache-2.0
//! One writer per session. Reading counters never sends a transport command
//! or takes a lock on the packet path. Percentiles describe the last 4096
//! unambiguous fragment RTTs, rounded up to microseconds.
use super::{Config, Gradient, HEART, MAX_INFLIGHT};
use std::{
    cell::Cell,
    collections::HashMap,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::*},
    },
    time::Duration,
};

const SAMPLES: usize = 4096;

/// An owned read-only snapshot. Byte counters include SRD2 headers, ACKs
/// and retransmissions. They exclude framing added by the transport.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Metrics {
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub tx_packets: u64,
    pub rx_packets: u64,
    pub retransmits: u64,
    /// ACK frames carrying a nonempty selective bitmap.
    pub sacks: u64,
    /// Fragments newly acknowledged via a selective bitmap.
    pub sack_hits: u64,
    /// Cached atomic results replayed without repeating the operation.
    pub atomic_replays: u64,
    /// Current fragment window. At session scope, last updated data QP.
    pub cwnd: u64,
    pub rate_bps: u64,
    pub cc_decreases: u64,
    /// Total samples since connection or QP creation.
    pub rtt_samples: u64,
    pub rtt_p50_us: u64,
    pub rtt_p95_us: u64,
    pub rtt_p99_us: u64,
    pub rtt_p999_us: u64,
}

impl Metrics {
    pub fn to_json(&self) -> String {
        format!(
            concat!(
                r#"{{"tx_bytes":{},"rx_bytes":{},"tx_packets":{},"rx_packets":{},"#,
                r#""retransmits":{},"sacks":{},"sack_hits":{},"atomic_replays":{},"#,
                r#""cwnd":{},"rate_bps":{},"cc_decreases":{},"rtt_samples":{},"#,
                r#""rtt_p50_us":{},"rtt_p95_us":{},"rtt_p99_us":{},"rtt_p999_us":{}}}"#
            ),
            self.tx_bytes,
            self.rx_bytes,
            self.tx_packets,
            self.rx_packets,
            self.retransmits,
            self.sacks,
            self.sack_hits,
            self.atomic_replays,
            self.cwnd,
            self.rate_bps,
            self.cc_decreases,
            self.rtt_samples,
            self.rtt_p50_us,
            self.rtt_p95_us,
            self.rtt_p99_us,
            self.rtt_p999_us
        )
    }
}

pub(super) struct Counters {
    tx_bytes: AtomicU64,
    rx_bytes: AtomicU64,
    tx_packets: AtomicU64,
    rx_packets: AtomicU64,
    retransmits: AtomicU64,
    sacks: AtomicU64,
    sack_hits: AtomicU64,
    atomic_replays: AtomicU64,
    cwnd: AtomicU64,
    rate_bps: AtomicU64,
    cc_decreases: AtomicU64,
    rtt_samples: AtomicU64,
    samples: Box<[AtomicU64]>,
}

impl Default for Counters {
    fn default() -> Self {
        Self {
            tx_bytes: AtomicU64::new(0),
            rx_bytes: AtomicU64::new(0),
            tx_packets: AtomicU64::new(0),
            rx_packets: AtomicU64::new(0),
            retransmits: AtomicU64::new(0),
            sacks: AtomicU64::new(0),
            sack_hits: AtomicU64::new(0),
            atomic_replays: AtomicU64::new(0),
            cwnd: AtomicU64::new(MAX_INFLIGHT as u64),
            rate_bps: AtomicU64::new(0),
            cc_decreases: AtomicU64::new(0),
            rtt_samples: AtomicU64::new(0),
            samples: (0..SAMPLES).map(|_| AtomicU64::new(0)).collect(),
        }
    }
}

impl Counters {
    pub(super) fn snapshot(&self) -> Metrics {
        let total = self.rtt_samples.load(Acquire);
        let n = total.min(SAMPLES as u64) as usize;
        let mut samples = self.samples[..n]
            .iter()
            .map(|c| c.load(Relaxed))
            .collect::<Vec<_>>();
        samples.sort_unstable();
        let rank = |k: usize| {
            if n == 0 {
                0
            } else {
                samples[(k * n).div_ceil(1000) - 1]
            }
        };
        Metrics {
            tx_bytes: self.tx_bytes.load(Relaxed),
            rx_bytes: self.rx_bytes.load(Relaxed),
            tx_packets: self.tx_packets.load(Relaxed),
            rx_packets: self.rx_packets.load(Relaxed),
            retransmits: self.retransmits.load(Relaxed),
            sacks: self.sacks.load(Relaxed),
            sack_hits: self.sack_hits.load(Relaxed),
            atomic_replays: self.atomic_replays.load(Relaxed),
            cwnd: self.cwnd.load(Relaxed),
            rate_bps: self.rate_bps.load(Relaxed),
            cc_decreases: self.cc_decreases.load(Relaxed),
            rtt_samples: total,
            rtt_p50_us: rank(500),
            rtt_p95_us: rank(950),
            rtt_p99_us: rank(990),
            rtt_p999_us: rank(999),
        }
    }
    fn sample(&self, us: u64) {
        let i = self.rtt_samples.load(Relaxed);
        self.samples[i as usize % SAMPLES].store(us, Relaxed);
        self.rtt_samples.store(i.saturating_add(1), Release);
    }
}

/// A live read handle for one session. Give a clone to serve_observed and
/// keep another on the monitoring thread. Never share it across sessions.
#[derive(Clone, Default)]
pub struct Observer {
    claimed: Arc<AtomicBool>,
    session: Arc<Counters>,
    queues: Arc<Mutex<HashMap<u32, Arc<Counters>>>>,
}

impl Observer {
    pub(super) fn claim(&self) -> std::io::Result<()> {
        if self.claimed.swap(true, AcqRel) {
            return Err(std::io::ErrorKind::AlreadyExists.into());
        }
        Ok(())
    }

    pub fn metrics(&self) -> Metrics {
        self.session.snapshot()
    }
    pub fn qp_metrics(&self, id: u32) -> Option<Metrics> {
        self.lookup(id).map(|c| c.snapshot())
    }
    pub(super) fn lookup(&self, id: u32) -> Option<Arc<Counters>> {
        self.queues.lock().unwrap().get(&id).cloned()
    }
    pub(super) fn open(&self, id: u32, config: Config) -> Rc<Flow> {
        let queue = (!matches!(id, 0 | HEART)).then(|| {
            let c = Arc::new(Counters::default());
            self.queues.lock().unwrap().insert(id, c.clone());
            c
        });
        Rc::new(Flow {
            session: self.session.clone(),
            queue,
            gradient: Cell::new(Gradient::new(config.congestion_control)),
            pending: Cell::new(0),
        })
    }
    pub(super) fn close(&self, id: u32) {
        self.queues.lock().unwrap().remove(&id);
    }
    pub(super) fn clear(&self) {
        self.queues.lock().unwrap().clear();
    }
}

/// The worker owns all fragment reservations. Children of an independent
/// QP share its controller, so depth 32 cannot bypass a reduced window.
pub(super) struct Flow {
    session: Arc<Counters>,
    queue: Option<Arc<Counters>>,
    gradient: Cell<Gradient>,
    pending: Cell<usize>,
}

impl Flow {
    fn both(&self, update: impl Fn(&Counters)) {
        update(&self.session);
        if let Some(q) = &self.queue {
            update(q);
        }
    }

    pub fn available(&self) -> usize {
        self.gradient
            .get()
            .window()
            .saturating_sub(self.pending.get())
    }
    pub fn reserve(&self, n: usize) {
        debug_assert!(n <= self.available());
        self.pending.set(self.pending.get() + n);
    }
    pub fn release(&self, n: usize) {
        debug_assert!(n <= self.pending.get());
        self.pending.set(self.pending.get() - n);
    }
    pub fn send(&self, n: usize) {
        self.both(|c| {
            add(&c.tx_bytes, n as u64);
            add(&c.tx_packets, 1);
        });
    }
    pub fn receive(&self, n: usize, sack: bool) {
        self.both(|c| {
            add(&c.rx_bytes, n as u64);
            add(&c.rx_packets, 1);
            if sack {
                add(&c.sacks, 1);
            }
        });
    }
    pub fn sack_hit(&self) {
        self.both(|c| add(&c.sack_hits, 1));
    }
    pub fn retransmit(&self) {
        self.both(|c| add(&c.retransmits, 1));
        self.update(Gradient::on_loss);
    }
    // A duplicate request alone can be reordering. Only actual retransmit
    // timeouts cause a loss cut.
    pub fn replay(&self, atomics: u64) {
        self.both(|c| {
            add(&c.retransmits, 1);
            add(&c.atomic_replays, atomics);
        });
    }
    pub fn rtt(&self, rtt: Duration) {
        let us = rtt.as_nanos().div_ceil(1000).clamp(1, u64::MAX as u128) as u64;
        self.both(|c| c.sample(us));
        self.update(|g| g.on_ack(rtt));
    }
    fn update(&self, f: impl FnOnce(&mut Gradient)) {
        let mut g = self.gradient.get();
        let old = g.window();
        f(&mut g);
        self.gradient.set(g);
        if self.queue.is_some() {
            let rate = g.rate_bps();
            self.both(|c| {
                c.cwnd.store(g.window() as u64, Relaxed);
                c.rate_bps.store(rate, Relaxed);
                if g.window() < old {
                    add(&c.cc_decreases, 1);
                }
            });
        }
    }
}

// Counters have a single writer and readers only load. No atomic RMW is
// needed on the hot path.
fn add(c: &AtomicU64, n: u64) {
    c.store(c.load(Relaxed).saturating_add(n), Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn snapshot_quantiles_are_nearest_rank_and_rolling() {
        let o = Observer::default();
        let f = o.open(1, Config::default());
        let q = o.lookup(1).unwrap();
        for i in 1..=SAMPLES * 2 {
            f.rtt(Duration::from_micros(i as u64));
        }
        let s = q.snapshot();
        assert_eq!(s.rtt_samples, 8192);
        assert_eq!(
            (s.rtt_p50_us, s.rtt_p95_us, s.rtt_p99_us, s.rtt_p999_us),
            (6144, 7988, 8152, 8188)
        );
        assert_eq!(s, o.metrics());
        assert!(s.to_json().contains(r#""rtt_p999_us":8188}"#));
        o.close(1);
        assert!(o.qp_metrics(1).is_none());
        assert_eq!(s, q.snapshot());
    }
}
