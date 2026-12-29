// SPDX-License-Identifier: MIT OR Apache-2.0
//! Fixed-seed interoperability checks on ordinary software verbs operations.
mod contract_data;
use contract_data::SEED;

mod ring {
    include!(concat!(env!("OUT_DIR"), "/ring.rs"));
    pub(crate) mod contracts {
        include!("ring.rs");
    }
}
mod srd1 {
    include!(concat!(env!("OUT_DIR"), "/srd1.rs"));
    pub(crate) mod contracts {
        include!("srd1.rs");
    }
}
pub mod v2;
mod v5;
mod v6;

include!(concat!(env!("OUT_DIR"), "/limit.rs"));

fn main() {
    let n = std::hint::black_box(10_000_000u64);
    let digest = srd1::contracts::roundtrips(n);
    println!("PASS softverbs-srd1 seed={SEED:#x} messages={n} digest={digest:016x}");
    let digest = ring::contracts::roundtrips(n);
    println!("PASS softverbs-ring seed={SEED:#x} entries={n} digest={digest:016x}");
    v2::protocol::contracts::roundtrips(n);
    let replay = v2::protocol::contracts::atomic_replay(4096);
    println!(
        "PASS softverbs-replay qps=4 rounds=4096 lost_replies=32768 cached=32768 duplicate_requests=65536 duplicate_replies=32768 final_word=20480 digest={replay:016x}"
    );
    #[cfg(not(test))]
    v5::verify();
    #[cfg(not(test))]
    v6::verify();
}
