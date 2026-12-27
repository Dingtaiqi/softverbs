// SPDX-License-Identifier: MIT OR Apache-2.0
pub(crate) const SEED: u64 = 0x5352_4432_2026_1227;
pub(crate) fn step(x: &mut u64) -> u64 {
    *x = x
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *x
}
