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
* A separate workspace test sends one 4 MiB WRITE and one 4 MiB READ and
  compares every returned byte. These two operations are excluded from the
  ten-million-batch workload.

## 0.6.0 reply replay and concurrency

The [replay check](proto-proptest/src/replay.rs) starts four requests
before execution, rotates their order, loses each original reply and lets
the other QPs update the word before repairing any reply. For each
request it injects two duplicate copies, requires a byte-exact first
cached reply, checks ACK-only handling thereafter and presents the same
reply twice to the requester. The second copy cannot deliver another WC.

The [live-worker check](proto-proptest/src/v6.rs) holds each round at the
responder until all four real client queues have transmitted their CAS
requests. The release order rotates deterministically, so each lane must
win 256 of 1,024 rounds. An independent READ verifies the final value.
A separate shared pool rejects a 64-entry list with a stale last key,
accepts all 64 corrected records, rejects overflow, then serves two
queues and generates exactly one low-water event.

These are fixed-order contract checks. The separate
[contended benchmark](SRD2.md#contended-word-and-latency-histograms)
also verifies unrestricted ordering under real two-process contention
and actual requester retransmission timers.

## V5 compatibility

The [V5 contract](proto-proptest/src/v5.rs) establishes a local SRD2 client
and server over two in-memory channels. For each of the three congestion
modes it posts eight credits to one shared pool with a limit of three.
Two QPs consume six receives. Each polls its own completions in order,
including a partial drain and a zero-capacity poll. The test checks a
one-shot limit event, keeps the remaining credits when one QP closes, then
uses a replacement QP with a distinct queue number. Rearming at one
produces exactly one more event. A full readback checks scatter into the
posted slots and the separate WRITE_WITH_IMM targets. The private queue
posts three receives, delivers one, flushes two and retrieves the published
completion. The responder must report zero remaining resources at FIN.

The core QP test verifies that a send in ERR produces an error completion
without executing its transfer. After draining, the same QP transitions
through RESET, INIT, RTR and RTS and a fresh send executes once. The public
[RC client](softverbs-ffi/tests/ibv_v5.c) also checks that undrained flush
completions keep RESET busy.

For a fixed RTT sample, the deterministic feedback checks expect these
window sizes after two loss indications. A short additional sequence
checks reordering and V5 early retry. The default remains V4.

| Mode | After one loss | After two losses | Isolated / pressure counters |
| --- | ---: | ---: | ---: |
| Fixed | 32 | 32 | 0 / 0 |
| V4 | 16 | 16 | 0 / 2 |
| V5 | 32 | 16 | 1 / 1 |

Workspace tests include the shared sources in their production modules
under `cfg(test)`. In the isolated executable, [build.rs](proto-proptest/build.rs)
stages the same private codecs and SHM ring in Cargo's build directory.
It relies on the current module names and the original unit test modules
following each implementation. The ordinary workspace tests load the
production modules directly.
No new public library API or registry crate is required. Data counts
describe exercised operations. The contract run measures no network or
socket performance. The real transport and process-exit checks are
documented in [SRD2.md](SRD2.md#run-the-two-process-checks).

## Reproduce

From the repository root, use Rust and Cargo 1.100.1 with the x86-64
Linux toolchain, the Windows GNU target, and cached `crc32fast` 1.5.0 and
`cfg-if` 1.0.5. The root workspace uses the original five cached
registry packages. The counts include the new 0.6.0 checks on the 0.4.1 production baseline. Both workspaces passed Clippy and release builds on
Linux and for the cross-compiled Windows GNU target.

```sh
export CARGO_BUILD_JOBS=2 CARGO_NET_OFFLINE=true
cargo fmt --all -- --check
cargo test --offline --locked --workspace
cargo test --offline --locked --workspace -- contracts::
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

The 0.6.0 Linux workspace passed 131 tests including twelve protocol
checks. The isolated workspace passed the same twelve checks. Do not sum
these counts. The final three lines of each long run were

```text
PASS softverbs-replay qps=4 rounds=4096 lost_replies=32768 cached=32768 duplicate_requests=65536 duplicate_replies=32768 final_word=20480 digest=227c21fa813231a9
PASS softverbs-v5 modes=fixed,v4,v5 sessions=3 srq_receives=24 private_receives=3 limit_events=6 immediate=9 qp_recoveries=1
PASS softverbs-v6 qps=4 cas=4096 cas_hits=1024 cas_misses=3072 final_word=1024 srq_batch=64 rx_qps=2 limit_events=1
```

| Recorded item | Value |
| --- | --- |
| V5 production baseline | `2613be9f58c905319195adedb7094ba63ac3849a` |
| V4 fixture commit | `7d87379e82424a6b6d5dbfd4bc056ced63cbde12` |
| Verified 0.4.1 merge | `f66173a3c38f47ccb900009476d73fe4cdf4ee0e` |
| Historical 0.4.1 stdout SHA-256 | `b56c5931650584ea00839ea6628e50e5753fc3aa372b7148528149f764a22828` |
| Historical 0.4.1 main lockfile SHA-256 | `6c8defe24072ba9188e37fe7f5e51824a18ed4b74cfb59148cf3c445556a6399` |
| Historical 0.4.1 fixture lockfile SHA-256 | `012e1d19ab5d4ef2c41dc7ff3015cc8635fe6a097405580662f9929c3422b5ea` |
| 0.6.0 protocol and engine revision | `c896515f886962b57f56242446df4bd71e5acdf7` |
| 0.6.0 SHA-256 of each Linux release stdout file, UTF-8 with LF | `0b1d71251dd74dc14fc951509d37ba0fdac235617c105453d168119ce44ce46f` |
| 0.6.0 main lockfile SHA-256 | `2e60f30d29318808f4cbece6642fd13ec6646911d8d7132f68e0d8765351e596` |
| 0.6.0 fixture lockfile SHA-256 | `99afc7b3fdbe5851835303f3e969fad597bcaf3bcbf0578e6dc96ea748a2d0fa` |
