# soft-rdma-rs

A Rust workspace for experimenting with user-space RDMA semantics on Linux and
Windows x86_64. Two processes can share registered storage without a payload
copy for whole-MR operations. Two hosts can exchange one-sided read/write
requests and two-sided sends over connected IPv4 sockets. See
[ARCHITECTURE.md](ARCHITECTURE.md) for ownership and ordering.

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

## Loopback

Use the release executable for measurements. On Windows run the matching
`soft-rdma-bench.exe`. The exported Windows test bundle includes a
`verify.ps1` script to check SHA-256, run the compiled test executables, and
regenerate the benchmark log and CSV. The executable also supports direct use.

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

## Two hosts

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
and RIO operations use 3 seconds. The RIO peer preposts a receive before
issuing any traffic. For a standard 1500-byte MTU, keep payloads below
1433 bytes to avoid IPv4 fragmentation. Larger transfers can time out if a
fragment is lost. The protocol has no retries or congestion control.

## How to read results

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

## Scope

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
