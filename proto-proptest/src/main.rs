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

include!(concat!(env!("OUT_DIR"), "/limit.rs"));

fn main() {
    let n = std::hint::black_box(10_000_000u64);
    let digest = srd1::contracts::roundtrips(n);
    println!("PASS softverbs-srd1 seed={SEED:#x} messages={n} digest={digest:016x}");
    let digest = ring::contracts::roundtrips(n);
    println!("PASS softverbs-ring seed={SEED:#x} entries={n} digest={digest:016x}");
    v2::protocol::contracts::roundtrips(n);
    #[cfg(not(test))]
    v5::verify();
}
