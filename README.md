# softverbs

Version 0.2.0 implements software RDMA semantics on Linux and Windows x86_64.
[SRD2](SRD2.md) carries SEND, READ, WRITE, WRITE_WITH_IMM, 64-bit compare
and swap (CAS) and fetch and add (FAA) over a shared-memory channel, UDP,
TCP or Windows Winsock Registered I/O (RIO). It supports multiple registered
regions, independent QPs, overlapping messages and ordered batches on
one QP, scatter/gather,
4 MiB operations and selective retransmission. Use cooperating peers on a
trusted network. This software does not implement hardware RoCE.

## C99 shared library

The [public header](include/softverbs.h) defines version 1 of the Linux and
Windows x86-64 ABI. [The independent C99 test](softverbs-ffi/tests/c99.c)
links only to the shared library and OS facilities. It checks layout,
separate-process SHM, posted receives, ordered batches, scatter/gather,
4 MiB transfers, atomic results, failures and concurrent teardown.

Build both targets from the workspace root on the Linux builder. The usual
offline Rust dependencies and both C compilers must already be installed.
Use the same `../serial` prefix described under [Build and test](#build-and-test)
on the shared builder.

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
- Check both the immediate return code and each completion status. Posting
  is synchronous. `sv_wait_cq` bounds waiting for a completion, independent
  of the transport timeout on a posting call. A zero timeout consumes a
  ready entry or returns `SV_TIMEOUT`. Scheduler delays can extend a wait.
- See [ownership and concurrency](ARCHITECTURE.md#c99-interface-and-ownership)
  for shared CQs, failed sessions and shutdown. Close all contexts and join
  all caller threads before unloading the library.

## Version 0.2.0 checks

Build the release binary below and run these from its directory. Use
`soft-rdma-bench.exe` on Windows. Each pipeline run launches a child responder.
The default payload is 64 bytes and all atomics operate on eight-byte words.

```sh
soft-rdma-bench inflight shm 1000000 1
soft-rdma-bench inflight shm 1000000 8
soft-rdma-bench inflight udp 1000000 16
soft-rdma-bench inflight udp 1000000 32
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

* `inflight BACKEND COUNT QD [BYTES]` sends up to QD independent messages
  on one QP before reading the first reply. Each WR has its own PSN range,
  response, retransmission state and latency sample. Compare the requester
  `peak_inflight` with the responder `peak_unacked_replies` and verify
  `inflight_requests=COUNT` and `batches=0` in the session statistics.
  Use matching peers with this extension. The Rust entry point is
  `v2::Queue::post_send_inflight`. The C ABI keeps its aggregate batch API.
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
  Use matching 0.2 peers for these extensions.

## Multi-QP and failure regressions

```sh
soft-rdma-bench soak shm 100000 256 4
soft-rdma-bench soak udp 100000 256 4
soft-rdma-bench soak rio 100000 256 4
soft-rdma-bench soak tcp 100000 256 4
soft-rdma-bench regress udp
```

Replace UDP with the desired backend for regressions. RIO requires Windows.
Each command emits CSV on stdout and resource and fault evidence on stderr.
Check for exit status zero before accepting a run. See
[ARCHITECTURE.md](ARCHITECTURE.md) for the legacy interfaces and transport map.

## Build and test

The tested toolchain is Rust 1.100.1. The Windows cross target requires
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

On the shared CT builder, prefix every Cargo compile/test/Clippy command above
with `../serial` to take the global build lock. A local vendor config can be
supplied with `cargo --config target/vendor-config.toml ...`. That directory
is intentionally outside Git and will be removed by cargo clean.

## Legacy loopback microbenchmarks

Use the release executable for measurements. On Windows run the matching
`soft-rdma-bench.exe`. The original `verify` and `run` commands retain their SRD1 and alias-mapping
contracts for comparison. Use `inflight`, `pipeline`, `chaos`, `soak` and `regress` for SRD2.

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
