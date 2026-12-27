<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# Softverbs protocol contract checks

The [standalone fixture](proto-proptest) checks SRD1 datagrams, the SHM
ring and a full SRD2 request and reply cycle. It uses the production
`soft-rdma-core` crate, the same `crc32fast` version as the network crate
and a fixed-seed generator implemented with the standard library. The
fixture has its own Cargo workspace and lockfile. Release builds keep
integer overflow checks on.

## What ran

Two runs with seed `0x5352443220261227` produced byte-identical stdout.
The counts below describe one run. The rolling digests summarize selected
values. Each iteration also checks individual fields, payloads and state.

| Production entry points | Work per release run | Digest |
| --- | --- | --- |
| [SRD1 Frame::encode and decode](soft-rdma-net/src/wire.rs) | 10,000,000 datagrams | `f052c2fcf2c406d2` |
| [Ring::push, peek and pop](soft-rdma-shm/src/ring.rs) | 10,000,000 FIFO entries | `9667bdde30570085` |
| [SRD2 Frame and Lane](soft-rdma-net/src/v2/wire.rs), [client encoder](soft-rdma-net/src/v2/client.rs), [Server::execute and batch](soft-rdma-net/src/v2/protocol.rs) | 10,000,000 batches and 30,000,000 operations | `dd5a8792af3bb50a` |

* SRD1 covers both directions, all six opcodes, the eight status values,
  payload placement, big-endian offsets and the 16 KiB payload limit.
* The ring starts at the production test's cursor wrap point. Groups of
  one through 64 entries exercise capacity, backpressure, stable peeks,
  FIFO order and the empty result after draining.
* Each SRD2 batch writes bytes to a registered region, performs one 64-bit
  fetch-and-add or compare-and-swap and reads the same region. The
  fixture checks the old value, both CAS outcomes, wrapping additions,
  and every returned byte against a local model. A response must complete
  both lanes. The test also checks all seven defined error statuses.
* Request and reply sizes include 1,199, 1,200 and 1,201 bytes. Two-fragment
  messages deliver the second fragment first. The receiver must acknowledge
  the gap selectively and publish exactly one complete message. The run
  counted 20,017,094 data fragments and 30,034,188 total frames including
  ACKs. It observed 17,094 selective ACK hits and zero retransmissions.
* Six unit tests passed. A separate test sends one 4 MiB WRITE and one
  4 MiB READ across both lanes and compares the entire result. Those two
  operations are excluded from the release totals.

[build.rs](proto-proptest/build.rs) stages the original private codecs in
Cargo's build directory. It omits socket adapters, the simulator and
upstream network tests. The test client wrapper calls the original
encoder, and two in-memory queues deliver frames to the original decoder
and receiver. The SHM ring source is included directly. The staging step
requires the same source module boundaries as the recorded revision.

The results cover single-process protocol semantics. They do not assess
socket or RIO performance, cross-process mapping, concurrent scheduling,
network loss or recovery from a disconnected peer. Counts are workload
sizes and provide no branch-coverage percentage. No production change
was needed for the exercised cases.

## Reproduce

From the repository root, use Rust and Cargo 1.100.1 with the x86-64
Linux toolchain, the Windows GNU target, and cached `crc32fast` 1.5.0 and
`cfg-if` 1.0.5. Clippy passed on both targets. Tests and release runs
executed on Linux.

```sh
export CARGO_BUILD_JOBS=2
m=proto-proptest/Cargo.toml
cargo fmt --manifest-path "$m" --check
cargo clippy --manifest-path "$m" --offline --locked --all-targets -- -D warnings
cargo clippy --manifest-path "$m" --offline --locked --all-targets --target x86_64-pc-windows-gnu -- -D warnings
cargo test --manifest-path "$m" --offline --locked
cargo run --manifest-path "$m" --release --offline --locked > first.log
cargo run --manifest-path "$m" --release --offline --locked > repeat.log
cmp first.log repeat.log
sha256sum first.log repeat.log Cargo.lock proto-proptest/Cargo.lock
```

| Recorded item | Value |
| --- | --- |
| Production baseline | `349588d606dc6804b4eb1eec4667dd9f9fc8a24e` |
| Test source commit | `7d87379e82424a6b6d5dbfd4bc056ced63cbde12` |
| SHA-256 of each release stdout file, UTF-8 with LF | `3b321bed5590217f7c6dc4fbc1384e6cff7629015675e9d4662e4362a7f985ca` |
| Main lockfile SHA-256 | `3991f854df9abefd97fa4c24f7f73576f009f652b1503c3126abbe430f671e09` |
| Fixture lockfile SHA-256 | `496f76508878aac0207d8e165fc8a0da666310b3fa32d986945feabedd5ce34e` |
