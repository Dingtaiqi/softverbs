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

## Reliable sessions

[SRD2](SRD2.md) is the shared implementation behind the soak and regression
commands. The `soft-rdma-core` crate owns `Registry`, `Verbs` and the `Transport`
trait. The `soft-rdma-net::v2` module owns the protocol and worker, with a
connected UDP or RIO socket, a framed TCP stream or a `soft-rdma-shm::Channel`
as its endpoint. The two SHM layouts use separate names and sizes. The
reliable channel copies frames between processes. The original alias layout
below remains available for whole-region zero-copy experiments.

## Legacy verbs contract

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

## Legacy shared memory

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

## SRD1 wire transport

An IPv4 connected datagram pairs a requester with a responder. Windows can use
the RIO backend explicitly, while UDP works on both platforms. A fixed 40-byte
network-order header carries an opcode, status/flags, PSN, destination QP, rkey,
MR-relative VA, length, immediate data and CRC32. The maximum payload is 16 KiB.
The receiver checks framing, checksum, opcode, sequence, QP and MR access before
dispatch. Each request waits for its own response. Timeouts fail the run.
No hardware RoCE interoperability, IP fragmentation handling above UDP, packet
recovery, encryption or authentication is promised. Use an isolated trusted LAN.

## Legacy regression coverage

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

## SRD1 byte layout

All multibyte fields are unsigned big-endian. Ranges are half-open.

| Bytes | Interpretation |
| --- | --- |
| 0..4 | ASCII SRD1 |
| 4 | HELLO 0, SEND 1, WRITE 3, WRITE_WITH_IMM 4, READ 5, CLOSE 6 |
| 5..8 | reply flag, WC status number, reserved zero |
| 8..12 | PSN, initially zero, increments modulo 2^32 after each exchange |
| 12..16 | destination QP, requester 1 or responder 2 |
| 16..20 | rkey, advertised by the HELLO reply |
| 20..28 | MR-relative byte offset |
| 28..32 | requested payload length |
| 32..36 | immediate data |
| 36..40 | CRC32 over bytes 0..36 followed by payload |
| 40.. | payload on SEND/WRITE/WRITE_WITH_IMM requests and successful READ replies |

The responding QP posts one receive and reposts after each successful SEND or
WRITE_WITH_IMM. The software completion records the immediate data separately.
A malformed datagram or an out-of-sequence reply terminates the session.
Permission and bounds failures produce status replies while preserving the MR.

## Windows buffer ownership

RIO owns separate RX and TX buffers and completion queues. A buffer is stable
from registration through completion. The 64 receive slots are posted before
the first send. A timeout leaves them posted and each consumed slot is rearmed. On teardown the socket closes first,
then outstanding CQEs are drained before deregistration. If cancellation
cannot be confirmed, the affected allocation is retained until process exit
to avoid invalidating a live kernel I/O buffer.
