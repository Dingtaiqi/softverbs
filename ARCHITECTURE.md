# soft-rdma-rs architecture

This is a user-space, two-peer research transport. The data path is written in
Rust. Neither hardware verbs nor a kernel driver are required.

```text
  soft-rdma-bench           verifier, latency, bandwidth, TCP reference
        |          \
        v           v
 soft-rdma-shm    soft-rdma-net --- UDP / Winsock RIO
        \           /
         v         v
       soft-rdma-core       PD / MR / QP / CQ / WR / WC
```

## Contract

A Device allocates protection domains. A PD registers an MR with distinct local
and remote keys and local-write, remote-read and remote-write access bits. A QP
accepts local work only for its PD. Each operation addresses a bounded byte range
relative to the MR base. The offset plus length must fit even on overflow. Reject
bad local access, remote access, receive starvation and queue pressure before
mutating bytes. Failed completions report zero transferred bytes.

A QP follows RESET -> INIT -> RTR -> RTS. Active states can fail to ERR, which
can be reset. A receive can be posted from INIT. Data work needs RTS. Each
submitted operation produces a local completion. SEND and WRITE_WITH_IMM also
consume one posted receive and deliver one peer CQE. Plain READ and WRITE are
one-sided. A full CQ must be drained before more work is submitted. This MVP
uses synchronous ordered requests, one SGE, one MR and one QP per endpoint.

## Shared memory

A unique name identifies one fixed-size mapping. The creator establishes a
versioned layout before a single peer attaches. Linux uses shm_open, mmap and
shared futex wakeups. Windows uses CreateFileMappingW, MapViewOfFile and named
auto-reset events. A mapping is a trust boundary. Only cooperating peers may
attach. Keys validate verbs, they cannot prevent a process with mapping access
from writing raw bytes.

Both endpoints see the same two payload slots. Logical MRs refer to those slots.
Whole-MR transfers can publish a slot alias in constant time. A subsequent write
detaches a shared slot, preserving untouched bytes when necessary. Partial RDMA
operations copy directly between mapped slots with no intermediate buffer.
A short shared guard serializes payload access and alias changes. Posted receives
and completion notifications use bounded SPSC queues with monotonic sequence
numbers, release publication and acquire consumption. Handles remain alive for the
entire endpoint lifetime. Discard the mapping after a peer crash.

## Wire transport

An IPv4 connected datagram pairs a requester with a responder. Windows can use
the RIO backend explicitly, while UDP works on both platforms. A fixed 40-byte
network-order header carries an opcode, status/flags, PSN, destination QP, rkey,
MR-relative VA, length, immediate data and CRC32. The maximum payload is 16 KiB.
The receiver checks framing, checksum, opcode, sequence, QP and MR access before
dispatch. Each request waits for its own response. Timeouts fail the run.
No hardware RoCE interoperability, IP fragmentation handling above UDP, packet
recovery, encryption or authentication is promised. Use an isolated trusted LAN.

## Acceptance plan

* Unit tests for state transitions, PD isolation, access flags, integer overflow,
  bounded CQ/rings, framing corruption and sequence validation.
* In-process and child-process shared memory tests on Linux and Windows, including
  alias isolation, SEND, RECV, WRITE, WRITE_WITH_IMM, READ and failure atomicity.
* Real socket tests for the same data operations and invalid access over UDP and
  Windows RIO. Provide an explicit peer-address path for two-host runs.
* Record P50/P95/P99 in microseconds and decimal MB/s and Mpps for write_lat,
  read_lat, send_lat and write_bw. Compare with TCP loopback. Report what each
  completion times and identify the whole-region alias optimization.
* Run locked offline tests, rustfmt and Clippy with denied warnings. Build Windows
  x86_64 GNU binaries on Linux and rerun on the native Windows host.
