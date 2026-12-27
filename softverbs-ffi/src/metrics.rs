// SPDX-License-Identifier: MIT OR Apache-2.0
//! A version-independent copy, never a pointer into the worker's counters.
use soft_rdma_net::v2::Metrics;

#[derive(Default, Clone, Copy)]
#[repr(C)]
pub(crate) struct Snapshot {
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub tx_packets: u64,
    pub rx_packets: u64,
    pub retransmits: u64,
    pub sacks: u64,
    pub sack_hits: u64,
    pub atomic_replays: u64,
    pub cwnd: u64,
    pub rate_bps: u64,
    pub cc_decreases: u64,
    pub rtt_samples: u64,
    pub rtt_p50_us: u64,
    pub rtt_p95_us: u64,
    pub rtt_p99_us: u64,
    pub rtt_p999_us: u64,
}
const _: () = assert!(size_of::<Snapshot>() == 128);

impl From<Metrics> for Snapshot {
    fn from(m: Metrics) -> Self {
        Self {
            tx_bytes: m.tx_bytes,
            rx_bytes: m.rx_bytes,
            tx_packets: m.tx_packets,
            rx_packets: m.rx_packets,
            retransmits: m.retransmits,
            sacks: m.sacks,
            sack_hits: m.sack_hits,
            atomic_replays: m.atomic_replays,
            cwnd: m.cwnd,
            rate_bps: m.rate_bps,
            cc_decreases: m.cc_decreases,
            rtt_samples: m.rtt_samples,
            rtt_p50_us: m.rtt_p50_us,
            rtt_p95_us: m.rtt_p95_us,
            rtt_p99_us: m.rtt_p99_us,
            rtt_p999_us: m.rtt_p999_us,
        }
    }
}
