<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# softverbs

Version 0.6.0 implements software RDMA semantics on Linux and Windows x86_64.
[SRD2](SRD2.md) carries SEND, READ, WRITE, WRITE_WITH_IMM, 64-bit compare
and swap (CAS) and fetch and add (FAA) over a shared-memory channel, UDP,
TCP or Windows Winsock Registered I/O (RIO). It supports multiple registered
regions, independent QPs, overlapping messages and ordered batches on
one QP, scatter/gather, sliding credits for independent 4 MiB operations,
shared receive queues, RTT-gradient feedback and selective retransmission. Use cooperating peers on a
trusted network. This software does not implement hardware RoCE.

## Version 0.6.0

The [C++17 owners](include/softverbs.hpp) wrap the existing library without
adding ABI entry points. The [chain example](softverbs-ffi/tests/chains.c)
connects four QPs to one shared receive FIFO, with one shared send CQ and
four receive CQs subscribed to one completion channel.

```sh
soft-rdma-bench atomic shm 8 2048 --replay --metrics-json --histogram-csv atomic.csv
soft-rdma-bench inflight udp 100000 16 64 --histogram-csv latency.csv
softverbs-chains --rounds 256
```

Use a new filename for each export. Each measured atomic round issues a
fetch-and-add from every QP to one target, followed by competing
compare-and-swaps. Exactly one comparison can succeed per round. The
benchmark checks old values, real-time ordering, returned WC identities
and an independent final read. With `--replay` the responder drops replies
until the requester retransmits each QP's first FAA and CAS. It compares
the repaired response with the first byte image before releasing it.
See [measurement details](SRD2.md#contended-word-and-latency-histograms)
for the latency and retry accounting.

The [C99 interface](include/softverbs.h) retains ABI 1 and the previous
structure layouts. The [V5 client](softverbs-ffi/tests/v5.c) shows two
concurrent producers sharing a receive pool, bulk completion delivery,
asynchronous work submission and shutdown on each supported transport.
Use software of the same version at both ends for the new SRD2 operations.

1. Create a pool with `sv_create_srq` and attach one or more QPs using
   `sv_create_qp_srq`. Post peer buffers through `sv_post_srq_recv`.
   A successful SEND or WRITE_WITH_IMM consumes the oldest receive and
   reports the consuming QP on its own receive CQ. A failed operation
   leaves the receive available. A context supports 16 pools, each with
   1–64 slots. A pool pins every posted region until consumption or
   destruction. Detach QPs by destroying them before destroying the pool.
2. A nonzero limit fires once when occupancy crosses below it. Use
   `sv_wait_srq_event` and rearm with `sv_modify_srq`. Setting the limit
   to zero disables future notifications. A previously fired event remains
   available. Each event goes to a single waiter.
3. `sv_post_send_async` copies the descriptors, validates the request and
   reserves CQ room before returning. A background worker executes the
   sliding batch of up to 64 WRs at depth 1–32. One batch executes at a
   time per context. Other mutations can block behind it. CQ consumers
   and event waits run independently. `sv_wait_cq_events` waits for the
   first event and returns up to the supplied capacity. Acknowledge each
   delivered record on its own CQ. `sv_poll_cq_batch` writes directly to
   caller storage and returns zero entries when empty.
4. `sv_get_trace_json` returns a NUL-terminated snapshot in a
   `SV_TRACE_CAPACITY` buffer. It includes live object counts, CQ and
   event activity, asynchronous work accounting and wire metrics. A
   submission that loses the peer retains terminal accounting until
   `sv_close`. Aborted work may have affected remote bytes. Reconcile
   those effects before using a fresh session.
5. The default controller remains V4. Select `SV_CC_V5` at both ends
   for delay-aware loss classification or `SV_NO_CC` for a fixed window.
   These flags are mutually exclusive. See [the paired measurements](SRD2.md#paired-v4-and-v5-measurements)
   for the deterministic schedule and its limits.

## C99 shared library

The [public header](include/softverbs.h) defines version 1 of the Linux and
Windows x86-64 ABI. [The independent C99 test](softverbs-ffi/tests/c99.c)
links only to the shared library and OS facilities. It checks layout,
separate-process SHM, posted receives, ordered batches, scatter/gather,
4 MiB transfers, atomic results, failures and concurrent teardown.

Build both targets from the workspace root on the Linux builder. The usual
offline Rust dependencies and both C compilers must already be installed.
Use `CARGO_BUILD_JOBS=2` for the validation build.

```sh
cargo build --offline --locked --release -p softverbs-ffi
gcc -std=c99 -pedantic-errors -Wall -Wextra -Werror -O2 -Iinclude \
    softverbs-ffi/tests/c99.c -Ltarget/release -lsoftverbs -pthread \
    -Wl,-rpath,'$ORIGIN' -o target/release/softverbs-c99
target/release/softverbs-c99

export CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc
cargo build --offline --locked --release -p softverbs-ffi --target x86_64-pc-windows-gnu
win=target/x86_64-pc-windows-gnu/release
x86_64-w64-mingw32-gcc -std=c99 -pedantic-errors -Wall -Wextra -Werror -O2 \
    -Iinclude softverbs-ffi/tests/c99.c -L"$win" -lsoftverbs -o "$win/softverbs-c99.exe"
```

On Linux keep `libsoftverbs.so` beside `softverbs-c99`. Copy `softverbs.dll`
and `softverbs-c99.exe` from the Windows target directory to the same folder
on Windows and run `.\softverbs-c99.exe`. The MinGW import library
`libsoftverbs.dll.a` is used only at link time. Both tests launch their
own child server. A successful run exits with status zero and prints
`PASS softverbs C99 conformance`.

### Transports, events and the verbs adapter

`sv_abi_version()` remains 1. The V4 and V5 exports are additive. New consumers
can use `sv_open_transport` and `sv_serve_transport` with a zero-initialized
`sv_transport`. IPv4 fields are four octets. Ports are in host byte order.

| Backend | Client configuration | Server configuration |
| --- | --- | --- |
| `SV_SHM` | Unique name and byte count | Same name and length |
| `SV_UDP` or `SV_RIO` | Both local and peer addresses and ports | Reverse the local and peer fields |
| `SV_TCP` | Peer address and port | Local address and port |
| Any supported backend with `SV_PRIVATE` | Leave the name and endpoints empty | An embedded responder runs on a real loopback pair |

Set `SV_NO_CC` at both ends for a fixed-window control. RIO requires
Windows. The API returns `SV_UNSUPPORTED` on other systems.
`sv_post_send_sliding` handles 1–64 single-SGE WRs, each up to 4 MiB,
with 1–32 outstanding messages. Use `sv_get_metrics(ctx, 0, &snapshot)` for
session totals or pass the QP handle for its own counters.

For asynchronous completion notification, create a `sv_comp_channel`
with `sv_create_comp_channel` and associate it with `sv_create_cq_ex`.
Arm via `sv_req_notify_cq` before polling. A publication generates one event
per armed CQ. Call `sv_get_cq_event` to obtain the CQ and cookie, re-arm
before draining the CQ and acknowledge the delivered events with
`sv_ack_cq_events` on their originating CQ. Pending events and outstanding
acknowledgements keep the CQ busy. A zero timeout polls, `UINT32_MAX` waits
until an event, close or transport failure. The original post calls remain synchronous.

[softverbs_ibv.h](include/softverbs_ibv.h) provides a C99 source-compatible
RC subset with incremental `ibv_*` exports. Select `softverbs_shm`,
`softverbs_udp`, `softverbs_tcp` or, on Windows, `softverbs_rio` from
`ibv_get_device_list`. Use `sv_ibv_open_transport` for an external responder.
Register a live user buffer in a PD and create send/receive CQs and QPs.
New QPs default to self-loopback. Use `IBV_QP_DEST_QPN` to address another
QP in the same context. The [paired-PD example](softverbs-ffi/tests/ibv.c)
covers linked WRs, SGEs, immediate data, atomics and one-shot CQ events.

Keep registered memory live through deregistration and avoid concurrent
access to active ranges. A failed post returns the first bad WR. Earlier
accepted WRs stay committed. After loss of the peer, event retrieval can
report EIO and the session retires pending receives. Release child objects
before closing the context. A failed final FIN can report EIO even though
the context has been released. There is no system libibverbs binary ABI,
device file descriptor or inline data.
The adapter uses SRD2 mirror copies of registered ranges.

#### Atomic completions and channel notifications

Each CAS or wrapping FAA uses one aligned eight-byte SGE and an aligned
eight-byte target. Register the result for local write and the target for
remote atomic access plus local write. CAS returns the original word
even on a comparison miss. The [independent consumer](softverbs-ffi/tests/atomic_events.c)
checks error WCs, preservation of rejected targets and filtered wakeups.

One channel can serve several CQs. A nonzero second argument to
`ibv_req_notify_cq`
selects failed WCs and receives marked by an `IBV_SEND_SOLICITED` SEND
or WRITE_WITH_IMM. Ordinary success keeps this arm active. A successful
send never satisfies a filtered arm. A repeat request keeps the wider
subscription and occupies one slot. Retrieve a CQ and the context supplied
at creation with `ibv_get_cq_event`. Use `sv_ibv_get_cq_event_ms` with zero
to poll or a finite millisecond budget for a bounded wait. Error returns
leave output slots unchanged. Each delivered event must be acknowledged
on its own CQ. Unacknowledged events make teardown return EBUSY. After
releasing the last CQ, channel destruction wakes blocked callers with
EINVAL. Join those threads before closing the device.

The 0.4.1 test program for this adapter explicitly expects a nonzero
filter to fail. Applications relying on that old behavior can set
`SOFTVERBS_IBV_LEGACY_NOTIFY=1` before opening their context. This
process setting only restores rejection of nonzero filters. Leave it unset
for new programs. All 73 public symbols retain their signatures.

For shared receives, use `ibv_create_srq`, set `ibv_qp_init_attr.srq`
on QPs in the same PD and post with `ibv_post_srq_recv`. After
`sv_ibv_wait_srq_event_ms`, rearm with `ibv_modify_srq`. A QP entering ERR
flushes its private RQ while its shared pool remains available to other QPs.
Drain WCs before ERR → RESET → INIT → RTR → RTS. Recovery requires a live
transport. A disconnected session must be released and reopened.

Build the additional independent consumers with the same offline
library and the following C99 checks.

```sh
win=target/x86_64-pc-windows-gnu/release
for test in v4 v5 ibv ibv_v5 atomic_events chains
do
    gcc -std=c99 -pedantic-errors -Wall -Wextra -Werror -O1 -g -fno-omit-frame-pointer \
        -fsanitize=address,undefined -no-pie -Iinclude "softverbs-ffi/tests/$test.c" \
        -Ltarget/release -lsoftverbs -pthread -Wl,-rpath,'$ORIGIN' -o "target/release/softverbs-$test"
    ASAN_OPTIONS=detect_leaks=1 UBSAN_OPTIONS=halt_on_error=1 "target/release/softverbs-$test"
    x86_64-w64-mingw32-gcc -std=c99 -pedantic-errors -Wall -Wextra -Werror -O2 -Iinclude \
        "softverbs-ffi/tests/$test.c" -L"$win" -lsoftverbs -o "$win/softverbs-$test.exe"
done
```

Run `softverbs-v4`, `softverbs-v5`, `softverbs-ibv`, `softverbs-ibv_v5`,
`softverbs-atomic_events` and `softverbs-chains` separately for their private
sessions. For an external pair, start `softverbs-v4 --serve tcp 48103`
and then run `softverbs-ibv --connect tcp 48103` in a second terminal.
Other matching endpoint arguments are `shm NAME`, `udp 48103 48104`
and `rio 48103 48104`. The responder handles one session per invocation.
The same arguments work with `softverbs-v4 --connect`. For a V5 pair use
`softverbs-v5 --serve` and `softverbs-v5 --connect` with matching arguments.

### C++17 header-only ownership

Include [softverbs.hpp](include/softverbs.hpp) and link the same C library.
Each move-only owner occupies one raw handle. Factories return an empty
owner on failure and preserve the C error convention. Declaration order
controls reverse destruction. The [standalone example](softverbs-ffi/tests/raii.cpp)
covers a filtered event, one automatic acknowledgement per event object,
a shared receive pool and an atomic old value.

```cpp
#include "softverbs.hpp"
int main() {
    auto list = softverbs::devices();
    if (!list || !list.get()[0]) return 1;
    auto ctx = softverbs::open(list.get()[0]);
    if (!ctx) return 1;
    auto pd = softverbs::allocate(ctx);
    return pd ? 0 : 1;
}
```

Remember to drain pending work before scope exit. Use `close()` to check
for EBUSY and resolve outstanding references before retrying. A pointer
owner with a still-busy C handle at destruction or move assignment
terminates the program to make a lifetime error visible. Numeric
`softverbs::session` has the original forced `sv_close` semantics.
There is no reference-counting allocation or implicit extension of a
registered user buffer's lifetime.

```sh
g++ -std=c++17 -pedantic-errors -Wall -Wextra -Werror -O2 -Iinclude \
    softverbs-ffi/tests/raii.cpp -Ltarget/release -lsoftverbs \
    -Wl,-rpath,'$ORIGIN' -o target/release/softverbs-raii
target/release/softverbs-raii
x86_64-w64-mingw32-g++ -std=c++17 -pedantic-errors -Wall -Wextra -Werror \
    -O2 -Iinclude softverbs-ffi/tests/raii.cpp -L"$win" -lsoftverbs \
    -static-libgcc -static-libstdc++ -o "$win/softverbs-raii.exe"
```

### Using the C interface

`sv_open` starts a private SRD2 peer. For two local processes, start
`sv_serve_shm` with a unique name and a permission ceiling, then call
`sv_open_shm` from the requester with the same name. Use trusted peers.
The server blocks until session termination or an SRD2 timeout.

The following C99 example adds seven to a fresh remote word. The local
result is the previous value, zero. The close call releases the entire
context, including all child resources, on either success or failure.

```c
#include "softverbs.h"
#include <stdio.h>

int main(void) {
    sv_context ctx;
    sv_cq cq;
    sv_qp qp;
    sv_wr wr = {0};
    sv_wc wc;
    uint64_t old;
    int32_t rc = sv_open(&ctx);
    if (rc != SV_OK) {
        fprintf(stderr, "%s\n", sv_strerror(rc));
        return 1;
    }
    wr.opcode = SV_FAA;
    wr.compare_add = 7;
    wr.len = 8;
    if ((rc = sv_create_cq(ctx, 8, &cq)) == SV_OK &&
        (rc = sv_create_qp(ctx, cq, cq, &qp)) == SV_OK &&
        (rc = sv_reg_mr(ctx, 8, SV_LOCAL_WRITE, &wr.local_mr)) == SV_OK &&
        (rc = sv_reg_remote_mr(ctx, 8, SV_REMOTE_ATOMIC, &wr.remote_mr)) == SV_OK &&
        (rc = sv_post_send(ctx, qp, &wr)) == SV_OK &&
        (rc = sv_wait_cq(ctx, cq, 1000, &wc)) == SV_OK &&
        (rc = wc.status) == SV_OK &&
        (rc = sv_mr_read(ctx, wr.local_mr, 0, &old, 8)) == SV_OK) {
        printf("prior word = %llu\n", (unsigned long long)old);
    }
    if (rc != SV_OK) fprintf(stderr, "%s\n", sv_strerror(rc));
    return sv_close(ctx) != SV_OK || rc != SV_OK;
}
```

- Allocate separate zeroed MRs with `sv_reg_mr` and `sv_reg_remote_mr`.
  Copy local bytes with `sv_mr_write` or `sv_mr_read`. Each call accepts
  up to 4 MiB. No caller buffer remains registered after a call.
- Each side supports 256 MRs of up to 8 MiB each, with a 128 MiB budget.
  A context supports 16 QPs and 32 CQs of depth 1..4096. Each QP can hold
  64 posted receives. A data batch accepts 1..64 WRs subject to the
  [SRD2 message limits](SRD2.md). Use independent output slots in a batch.
- Check both the immediate return code and each completion status. Only
  `sv_post_send_async` separates admission from execution. `sv_wait_cq` bounds waiting for a completion, independent
  of the transport timeout on a posting call. A zero timeout consumes a
  ready entry or returns `SV_TIMEOUT`. Scheduler delays can extend a wait.
- See [ownership and concurrency](ARCHITECTURE.md#c99-interface-and-ownership)
  for shared CQs, failed sessions and shutdown. Close all contexts and join
  all caller threads before unloading the library.

## Version 0.6.0 checks

The [protocol contract checks](PROTOCOL_ROBUSTNESS.md) run as twelve tests
within `cargo test --offline --locked --workspace`. The same checks also
run in the independent `proto-proptest` workspace. Its release program
checks ten million SRD1 datagrams, ten million ring entries and ten million
SRD2 batches, 32,768 cached atomic responses and 4,096 contended CAS calls.
It also checks shared receive ownership and partial CQ
drains under fixed, V4 and V5 feedback. QP recovery runs once per test
program. The [concurrency record](UNSAFE_AUDIT.md) gives the bounded
model's state counts and assumptions. Loom and Miri were unavailable
in the validation toolchain.

Build the release binary below and run these from its directory. Use
`soft-rdma-bench.exe` on Windows. Each pipeline run launches a child responder.
The default payload is 64 bytes and all atomics operate on eight-byte words.

```sh
soft-rdma-bench inflight shm 1000000 1
soft-rdma-bench inflight shm 1000000 8
soft-rdma-bench inflight udp 1000000 16
soft-rdma-bench inflight udp 1000000 32
soft-rdma-bench inflight tcp 256 32 4194304 --metrics-json
soft-rdma-bench inflight shm 1000000 32 4194304 --small-bytes 64 --large-every 1024 --metrics-json
soft-rdma-bench inflight udp 256 32 4194304 --small-bytes 64 --no-cc
soft-rdma-bench --metrics-json
soft-rdma-bench cc-sim 1000000
soft-rdma-bench cc-sim 100000 --compare-v5 --seed 20261227
soft-rdma-bench cc-net udp 4096 --seed 20261227 --metrics-json
soft-rdma-bench pipeline shm 1000000 1
soft-rdma-bench pipeline shm 1000000 8
soft-rdma-bench pipeline udp 1000000 16
soft-rdma-bench pipeline udp 1000000 32
soft-rdma-bench pipeline tcp 1000000 32
soft-rdma-bench chaos udp
soft-rdma-bench idle 1000
soft-rdma-bench session-idle udp 2000
```

Repeat the four depths with each backend. On Windows include
`soft-rdma-bench inflight rio 1000000 32`,
`soft-rdma-bench pipeline rio 1000000 32` and `soft-rdma-bench chaos rio`.
Linux has no RIO backend. Selecting an unsupported backend returns an error.

* `inflight BACKEND COUNT QD [BYTES]` slides 1, 8, 16 or 32 outstanding
  messages over longer lists of independent WRs. Ordered replies return
  individual message slots immediately. Fragment credits are released by
  ACKs and SACKs. Each WR has its own PSN range, reassembly and latency.
  Use `Queue::post_send_sliding` in Rust or `sv_post_send_sliding` from C.
  The older `post_send_inflight` wrapper still accepts up to 32 WRs.
  The benchmark supports 8–4,194,304 nominal bytes. With `--small-bytes N`,
  data/READ pairs alternate between full and small sizes. Add
  `--large-every K` for one full pair every K pairs, starting with pair zero.
  See [the timing model](SRD2.md#single-qp-pipeline) for list sizes,
  `credit_refills`, `peak_inflight` and `peak_unacked_replies`.
* `--histogram-csv FILE` exports nonempty latency bins and exact nearest-rank
  P50, P90, P95, P99, P99.9, P99.99 and maximum in microseconds for
  `atomic`, `inflight`, `pipeline`, `soak`, `run` or `client`. Use a new
  output path for simultaneous JSON and CSV. A trailing flag alone, or
  `--histogram-csv -`, sends only the histogram to stdout.
* `--metrics-json` emits one JSON document on stdout for inflight, pipeline, atomic,
  soak, chaos, cc-net or the congestion simulation. With no workload it runs 4,096
  mixed SHM operations at depth 8. Real workloads include session, peer,
  per-QP and workload data. Use `--no-cc` to switch off RTT feedback at both
  endpoints. Counters include SRD2 overhead. Goodput uses application bytes.
* `cc-sim COUNT` reports deterministic loss, reordering, jitter, burst and
  mixed cases with feedback disabled and enabled. It uses the production
  controller in a discrete-event model. Run `chaos` for on-path fault
  injection with real transports. See [congestion measurements](SRD2.md#rtt-feedback-and-measurements).
* `pipeline BACKEND COUNT QD [BYTES]` sends one ordered request containing
  up to QD real work requests on one QP. It checks payloads, receive IDs,
  immediate data, atomic old values, final words and resource release. The
  CSV reports full completion latency and the throughput contribution of
  each operation in the mix. [Timing and limits](SRD2.md#single-qp-pipeline)
  explain how to compare depths and interpret the final verification READ.
* `chaos BACKEND` drops individual atomic and immediate requests, replies
  and ACKs. It compares cached wire images and checks execution counts,
  reordered fragmented batches and the final remote bytes.
* `idle [MILLISECONDS]` compares busy polling and adaptive `wait_cq` on
  the same completion queue. It measures ready-queue latency and idle CPU
  time for the calling thread.
* `session-idle BACKEND MILLISECONDS` measures the combined CPU time of
  both processes in a live, otherwise idle session. For Windows RIO, use
  `soft-rdma-bench.exe session-idle rio 2000`.
* Use `MemoryRegion::request` to initialize WRs. Struct literals from 0.1
  need the new `compare_add` and `swap` fields. Set both to zero for
  non-atomic operations. `Access::ALL` now also includes `REMOTE_ATOMIC`.
  Use matching 0.3 peers for these extensions.

## Multi-QP and failure regressions

```sh
soft-rdma-bench soak shm 100000 256 4
soft-rdma-bench soak udp 100000 256 4
soft-rdma-bench soak rio 100000 256 4
soft-rdma-bench soak tcp 100000 256 4
soft-rdma-bench regress udp
```

Replace UDP with the desired backend for regressions. RIO requires Windows.
By default these commands emit CSV on stdout and diagnostic evidence on stderr.
Check for exit status zero before accepting a run. See
[ARCHITECTURE.md](ARCHITECTURE.md) for the legacy interfaces and transport map.

## Build and test

The tested toolchain is Rust 1.100.1. Set `CARGO_BUILD_JOBS=2`. The Windows cross target requires
`x86_64-pc-windows-gnu` and `x86_64-w64-mingw32-gcc`. The lockfile pins five
registry packages. Offline builds require their local cache or a vendor tree.

```sh
export CARGO_BUILD_JOBS=2 CARGO_NET_OFFLINE=true
cargo fmt --all --check
cargo clippy --offline --locked --workspace --all-targets -- -D warnings
cargo test --offline --locked --workspace
cargo build --offline --locked --workspace --release
target/release/soft-rdma-bench verify
cargo clippy --offline --locked --workspace --all-targets --target x86_64-pc-windows-gnu -- -D warnings
cargo build --offline --locked --workspace --release --target x86_64-pc-windows-gnu
cargo test --offline --locked --workspace --release --target x86_64-pc-windows-gnu --no-run
```

When using vendor sources, place the Cargo source replacement configuration
in a local `.cargo/config.toml`. The standalone protocol checks use the same
versions of `crc32fast` and `cfg-if` as the root lockfile.

## Manual Windows packaging

The [Windows workflow](.github/workflows/windows-release.yml) accepts only
manual dispatch. Leave `publish_tag` empty for an artifact-only run. Its
default input selects the owner's SoftND repository at a full commit ID.
For another checkout, set `softnd_repository` and `softnd_sha` together.
The selected revision must supply the matching offline build tools. The
workflow provisions the pinned inputs before building with Cargo offline.

The Windows gate runs both Rust test suites, two identical long protocol
runs, seven C99 consumers, the C++17 owner test and the 4 MiB mixed
workload. It checks contended replay and histogram totals on every
transport. The pinned packaging tool accepts `softverbs.hpp`. The candidate
ZIP contains the benchmark, DLL, protocol checker, three public headers,
eight C and C++ test programs, build metadata and their digests. A new
`vMAJOR.MINOR.PATCH` input requests a separate publication job. That job
requires a successful build, verifies the exact archive and rejects a
preexisting tag or release.

## Legacy loopback microbenchmarks

Use the release executable for measurements. On Windows run the matching
`soft-rdma-bench.exe`. The original `verify` and `run` commands retain their SRD1 and alias-mapping
contracts for comparison. Use `atomic`, `inflight`, `pipeline`, `chaos`, `soak` and `regress` for SRD2.

```sh
soft-rdma-bench verify
soft-rdma-bench verify shm
soft-rdma-bench verify udp
soft-rdma-bench verify rio
soft-rdma-bench run shm write_lat 64 16384
soft-rdma-bench run shm-copy read_lat 64 16384
soft-rdma-bench run udp send_lat 64 16384
soft-rdma-bench run rio write_bw 4096 16384
soft-rdma-bench run tcp write_bw 4096 16384
```

* `verify` runs a same-process pair on two threads, two independent processes,
  UDP and (on Windows) RIO. Both SHM configurations check SEND/RECV, READ,
  WRITE, immediate data, key and length failures, permissions, alias isolation
  and receive preservation. Tests finish with a nonzero exit code on failure.
* `rio` requires Winsock Registered I/O. A RIO setup failure is reported.
  Select `udp` explicitly to use the portable socket path.
* `run BACKEND MODE BYTES ITERATIONS` accepts 1–16384 bytes, up to ten
  million iterations, and any of the four modes with every available backend.
  `shm-copy` needs one additional MR byte and therefore accepts at most 16383.
  The endpoint checks final payload contents outside the timed interval.

## Legacy SRD1 two-host CLI

Use two known IPv4 addresses and one UDP port per endpoint on a trusted LAN.
For example, start a responder on host B and then a requester on host A with
the addresses reversed. Replace both documentation addresses with real ones.

```sh
# B, Linux or Windows
soft-rdma-bench serve udp 192.0.2.2:48102 192.0.2.1:48101
# A, Windows (use udp on Linux)
soft-rdma-bench client rio 192.0.2.1:48101 192.0.2.2:48102 write_lat 64 1000
```

Wait for READY before starting the client. Each server accepts one session
and exits after CLOSE. UDP server timeout is 30 seconds. The portable client
and RIO operations use 3 seconds. The RIO peer preposts 64 receives before
issuing any traffic. For a standard 1500-byte MTU, keep payloads below
1433 bytes to avoid IPv4 fragmentation. Larger transfers can time out if a
fragment is lost. SRD1 has no retries or congestion control.

## Reading legacy measurements

The warmup is min(200, iterations). P50, P95 and P99 use nearest ranks in
microseconds. The Windows clock can quantize a single SHM operation to zero.
Both SHM variants time groups of up to 32 operations, divide by the actual
group size, then report percentiles across these averages. Socket samples
contain one full request and reply. MB/s counts decimal application payload
bytes once. Mpps counts millions of completed operations per second. Neither
includes reply bytes or wire headers. Throughput uses the entire timed loop.

| Backend | What a completion measures |
| --- | --- |
| shm | Same-thread issuer and peer views. Whole-region slot alias publication and a CQ poll. SEND includes posting a receive, event signalling and draining its completion. |
| shm-copy | Same harness with a subrange that forces one direct copy between hot mapped slots. |
| rio / udp | Request serialization, transport, peer-thread validation and execution, and the response. READ returns data. |
| tcp | TCP_NODELAY loopback with the same application bytes. Write/send wait for a one-byte reply. Read sends a one-byte request. |

The SHM whole-region result is a **logical transfer rate**. A repeated alias
does not move payload bytes. A later mutation of aliased data causes
copy-on-write. The copy comparison repeatedly uses the same warm buffers.
Neither SHM result estimates physical memory bandwidth or cross-process
scheduling latency. All four benchmark modes are depth one. `write_bw`
reports sustained acknowledged writes at the chosen message size. The
cross-process SHM path is tested for correctness separately.

## Legacy SRD1 and alias-mapping scope

One QP, one registered payload per side, a single SGE and 64-entry SHM rings.
Keys are process-local validation identifiers. They carry no authentication.
The named mapping is for cooperating peers of the same ABI version. Treat a
peer crash as session failure. A Linux creator killed before cleanup may leave
a named object in /dev/shm. Use unique names for subsequent sessions.
The SRD1 software protocol cannot communicate with a hardware RoCE device.

After a send error, timeout or malformed reply, discard the session. The
request may already have taken effect. Local validation failures and valid
remote status errors keep the sequence synchronized. The optional
conformance/stdio_peer.py fixture pairs with cross-stdio.ps1 in the Windows
verification bundle to test SRD1 over a framed SSH stream between loopback
datagrams. It cannot measure direct LAN datagram performance.
