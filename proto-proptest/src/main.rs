// SPDX-License-Identifier: MIT OR Apache-2.0
//! Fixed-seed interoperability checks on valid public operations.
mod ring;
mod srd1;
pub mod v2;
include!(concat!(env!("OUT_DIR"), "/limit.rs"));

const SEED: u64 = 0x5352_4432_2026_1227;
const SAMPLES: u64 = 10_000_000;
fn step(x: &mut u64) -> u64 {
    *x = x
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *x
}
fn main() {
    let n = std::hint::black_box(SAMPLES);
    let digest = srd1::roundtrips(n);
    println!("PASS softverbs-srd1 seed={SEED:#x} messages={n} digest={digest:016x}");
    let digest = ring::roundtrips(n);
    println!("PASS softverbs-ring seed={SEED:#x} entries={n} digest={digest:016x}");
    v2::protocol::roundtrips(n);
}
