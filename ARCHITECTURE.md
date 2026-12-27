# softverbs architecture

This is a user-space, two-peer research transport. The data path is written in
Rust. Neither hardware verbs nor a kernel driver are required.

```text
  soft-rdma-bench          softverbs-ffi (C99)
           |                      |
           +----------+-----------+
                      |
           +----------+-----------+
           v                      v
    soft-rdma-shm           soft-rdma-net --- UDP / TCP / Winsock RIO
           |                      |
           +----------+-----------+
                      v
                soft-rdma-core      PD / MR / QP / CQ / WR / WC
```

## C99 interface and ownership

[softverbs.h](include/softverbs.h) defines ABI version 1. The dynamic library
uses the platform C calling convention and fixed-width fields with default
packing. Integer handles are allocated from one checked, monotonically
increasing counter for the lifetime of the library. A context owns its local
MR table, remote key table, QPs and CQs. Looking up a stale handle cannot
dereference a caller pointer. An unknown MR used inside a WR maps to key zero
so the usual local or remote access checks produce the appropriate WC.
The status of a resource-management call is returned directly.

Each context contains an SRD2 client with a local Registry. Its peer runs
the standard SRD2 server and Verbs registry. The embedded and separate-process
configurations both send real packets over Channel. Only the requester
configures resources and posts work. The server supplies an access ceiling.
The C interface currently exposes SHM. Network backends remain available
through the Rust transport API.

- A context serializes submissions, MR copies and lifecycle operations. The
  global table is locked only to look up, insert or retire a context. A CQ
  consumer takes an independent reference and never waits with a submission
  lock held. Consumers may share a CQ. One WC goes to one consumer.
- A C completion includes its originating QP and an explicit immediate flag.
  The C queue has a close predicate in addition to the FIFO and condition
  variable. Space for the whole send batch and all possible successful
  receives is checked before a WR can commit. The bound uses the number of
  posted receives and the SEND and WRITE_WITH_IMM count. For a shared CQ the
  two requirements are summed. All writers use the same submission lock.
  A concurrent poll can only make more space available.
- Receive posting provisions the responder through SRD2. After a successful
  SEND or WRITE_WITH_IMM, the binding drains exactly the corresponding
  remote CQEs in one extra RPC before publishing local completions. No
  background polling thread or raw C buffer is required. Inputs to a batch
  are gathered before transmission. Local results arrive in WR order.
- A QP with posted receives or unread local completions cannot be destroyed.
  A referenced CQ cannot be destroyed. Closing a context first removes its
  ID, waits for any owner of the submission lock, invalidates children,
  discards queued completions and wakes all waiters. FIN and joining the
  worker and any embedded responder happen outside the global table lock.
  Calls that already acquired a resource may finish during close.
- Rust unwinding is caught at the ABI boundary. A submission panic or a
  transport failure also retires all of that context's queues. Call
  `sv_close` even on these errors. A disconnected peer may have committed
  work. C callers must guarantee live, aligned, correctly sized storage
  throughout each call. Null, arithmetic overflow and misalignment checks
  cannot validate arbitrary addresses. Abort-mode failures, process faults
  and concurrent unloading of the library are outside this contract.

## Reliable sessions

[SRD2](SRD2.md) is shared by the inflight, pipeline, chaos, soak and regression
commands. The `soft-rdma-core` crate owns `Registry`, `Verbs` and the `Transport`
trait. The `soft-rdma-net::v2` module owns the protocol and worker, with a
connected UDP or RIO socket, a framed TCP stream or a `soft-rdma-shm::Channel`
as its endpoint. The two SHM layouts use separate names and sizes. The
reliable channel copies frames between processes. The original alias layout
below remains available for whole-region zero-copy experiments.

## Execution, ownership and completion

The core defines the WR, completion, key validation and the shared 64-bit
arithmetic operation. The registered storage has two implementations.

* The direct SHM `Endpoint` serializes payload mutations with the mapping's
  cross-process guard. Atomic operations first detach aliases. They update
  the peer word and place its prior value in the local MR under one guard.
  Competing loads, stores and remote verbs use that guard too.
* An SRD2 responder owns one `Verbs` registry for all session QPs. The single
  owner executes each complete message with an exclusive borrow. The
  compare, conditional store or wrapping addition and snapshot of the old
  word therefore form a single operation across QPs. Each returned word
  is part of the immutable reply image. The client scatters successful
  results into registered memory before reporting completion.

The replay key is the session epoch, QP number and message start PSN. A
new session cannot recover results from an old session. A duplicate request
can prompt a fast resend of a cached fragment, and the original reply timers
continue to run. Ordinary operations retain one outstanding reply per QP.

### Independent messages on one QP

`Queue::post_send_inflight` gives one worker job up to 32 individually
encoded requests. The worker starts all of them before reading the first
response. A window uses one data QP, one receive queue and one session.
Each message owns its fragment, retransmit and reply cache state. The QP
reserves 64 PSNs per message in each direction. No results depend on the
length of another message or on which of its siblings succeeded. The frame
header distinguishes this bounded window from an ordinary request.

Incoming fragments are routed by QP, direction, width, ordinal and PSN.
Completed requests wait for a contiguous prefix. A later request within
the same window cannot acknowledge its predecessors' replies. Individual
ACKs release those replies. Starting a subsequent window or ordinary
operation on that QP also confirms delivery of the complete prior window.
A per-QP deadline covers the whole window, including any missing first
fragment. The server can dispatch unrelated QPs while a gap is open.

The worker publishes ordered replies to a bounded channel. The submitting
thread scatters each result and records its latency independently. This
is a fixed window with a drain between calls. A transport error invalidates
the session. A prefix may have reached local memory and additional work may
have executed remotely. There is no rollback or automatic replay across
sessions.

### Aggregate messages and completion queues

A data batch holds up to 64 WRs and consumes a single request/reply round trip
on one QP. The server preflights the framing and response space, then processes
each WR in sequence. Per-WR failures preserve ordering and have zero bytes.
Earlier successful WRs remain committed. The application must use independent
local output slots until it receives the response. Receive provisioning checks
all entries and capacity before publishing any of them. Completion polling
preserves FIFO order. See [the protocol](SRD2.md) for the size bounds.

A shareable core `CompletionQueue` uses a mutex and condition variable.
`wait_cq` consumes an available completion immediately. An empty queue gets
32 spin hints before a timed predicate wait. The producer enqueues under the
same lock, then wakes one waiter. The elapsed-time check applies across
spurious wakes. A caller with exclusive QP ownership can post and poll its
private CQ without taking a lock. Direct SHM receive waiting spins briefly
before its shared futex or named event. SRD2 receive polling is an explicit
operation on the remote queue.

## Legacy verbs contract

A Device allocates protection domains. A PD registers an MR with distinct local
and remote keys and independent local-write, remote-read, remote-write and
remote-atomic access bits. A QP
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
SRD1 supports its original opcodes only. Its client rejects atomic requests.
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

RIO owns separate RX and TX buffers and completion queues. Each CQ has a
private auto-reset event. A ready dequeue bypasses notification. After
roughly 64 microseconds of empty polling, the owner arms `RIONotify` once
and waits on its event. Timeouts preserve the outstanding notification.
A later hot dequeue can leave the event signalled. The next wait consumes
that signal and checks the CQ again before rearming. A zero timeout polls
once. The event stays alive until the CQ is closed.

A buffer is stable
from registration through completion. The 64 receive slots are posted before
the first send. A timeout leaves them posted and each consumed slot is rearmed. On teardown the socket closes first,
then outstanding CQEs are drained before deregistration. If cancellation
cannot be confirmed, the affected allocation is retained until process exit
to avoid invalidating a live kernel I/O buffer.
