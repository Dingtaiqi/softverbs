<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# softverbs architecture

Version 0.6.0 is a user-space, two-peer research transport. The data path is written in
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
                soft-rdma-core      PD / MR / QP / SRQ / CQ / WR / WC
```

## Atomic memory and CQ edge selection

An MR owns an aligned logical byte range. Copy-on-write snapshots receive
the same alignment after relocation. In the mapped alias transport a shared
critical section detaches aliases before the operation. SRD2 uses one
ordered responder across the QPs and the exclusive registration borrow
covers each read-modify-write. On both x86-64 targets CAS and FAA execute
on the registered word through `AtomicU64`. A failed CAS returns the
observed old value and still completes successfully. The locks also
serialize ordinary data copies with the word instruction. The adapter
continues to mirror user buffers while holding its per-context writer
lock, with user permissions checked before any mirror transfer.
The atomic guarantee covers operations posted to one responder. It does
not coordinate independent application writes to a borrowed C buffer.

A filtered CQ arm holds one reserved slot until a solicited receive or
any error WC arrives. Only entries added by that publication determine
eligibility. The existing FIFO, cookie and event debt remain per CQ.
A waiter clones its channel before blocking. On wake the adapter checks
object identity again before publishing pointers. Closing the last free
channel therefore wakes sleepers without waiting on the owner mutex.

## Protocol checks

The production crates load [shared contract sources](proto-proptest/src)
under `cfg(test)` only. SRD1, the ring and SRD2 each run assertions within
their own module boundary. The SRD2 client encoder has module-level
visibility inside `v2`. It stays private to the crate. The
[standalone build](proto-proptest/build.rs) also stages those private
implementations for a longer fixed-seed run without adding a library
entry point. Neither these tests nor the packaging workflow add exported
ABI symbols.

The V5 contract sessions use channel pairs that implement `Transport` and
the production client and server workers. The test fixes post order and
checks observable completions independently of worker scheduling. A separate
core QP state machine checks recovery on the same local QP. The C99 tests
exercise the public adapter against real endpoints. See [protocol
evidence](PROTOCOL_ROBUSTNESS.md) for the scope and reproduction commands.

## C99 interface and ownership

[softverbs.h](include/softverbs.h) defines ABI version 1. The dynamic library
uses the platform C calling convention and fixed-width fields with default
packing. Integer handles are allocated from one checked, monotonically
increasing counter for the lifetime of the library. A context owns its local
MR table, remote key table, QPs, SRQs and CQs. Looking up a stale handle cannot
dereference a caller pointer. An unknown MR used inside a WR maps to key zero
so the usual local or remote access checks produce the appropriate WC.
The status of a resource-management call is returned directly.

Each context contains an SRD2 client with a local Registry. Its peer runs
the standard SRD2 server and Verbs registry. The embedded and separate-process
configurations use a real Channel, paired UDP/RIO sockets or a framed TCP
stream. The requester provisions resources within the responder's access
ceiling. The 128-byte `sv_transport` stores the selected backend, a fixed
name or IPv4 endpoints, and private-peer and congestion flags. Ports are in
host order. The connection timeout is available for external TCP only.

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
- A QP with private posted receives or unread local completions cannot be destroyed.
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

### Shared receive ownership

The core [receive FIFO](soft-rdma-core/src/srq.rs) holds validated receive
descriptors. Private queues and shared pools use the same bounded queue.
The responder registry owns each pool once, separately from QP references.
The registered-memory pin check visits a shared pool even when no QPs are
attached. Allocation counts include each posted WR exactly once. QP
closure releases the attachment, while SRQ destruction releases remaining
receives and refuses to run with a live attachment.

The responder serializes registry access. The queue lock covers the head
check, SEND scatter and dequeue. A bad target, insufficient capacity, bad
receive length or full destination CQ cannot consume a descriptor. After
WRITE_WITH_IMM target validation, the remaining payload copy and completion
commit run under exclusive registry ownership. The CQ belongs to the
consuming QP. No server-side QP may post privately to a shared queue.
`Channel::pair` uses the same SRD2 path as separate SHM processes. The
descriptor FIFO stays on the responder and the SHM mailbox layout is unchanged.

A nonzero limit is consumed only at a downward crossing. The responder
maintains the pollable count. Each C binding mirrors successful admissions
and retirements under its session lock, so a whole batch crossing the
threshold also signals once. A separate reference-counted condition
variable permits waiting without the writer lock. A closed pool wakes all
waiters. The transport's heartbeat makes a silent peer failure observable.
The RC adapter also retains each validated destination span for copyback
to registered caller memory. A failed post neither pins new spans nor
changes the limit.

### Submission and shutdown

`sv_post_send_async` uses one lazily created worker per context. Submission
copies the bounded descriptor list into a one-slot channel. The worker
takes the session lock, validates descriptors and checks CQ capacity.
It confirms admission before entering the sliding transport operation.
The locked registry serializes all later writes and deregistrations until
ordered completion publication. There is one executing batch per session.
An admission may block behind earlier work. The worker retains no caller
addresses. The existing synchronous path uses the same admission checks.

Close removes the public context handle, closes worker admission and joins
the worker before retiring queues. Private receives are flushed and QPs,
shared pools and remote registrations are released in dependency order
before FIN. A previous-generation peer can reject the new flush opcode,
in which case FIN still releases its session. A transport failure retires
queues immediately. The terminal JSON snapshot counts locally abandoned
receives and admitted asynchronous WRs without claiming their remote
effects were rolled back.

### Completion events and RC source compatibility

Each completion channel contains a condition variable, a FIFO of originating
CQ IDs and a subscription record per attached CQ. The submission lock precedes
the CQ lock and then the channel lock. An arm reserves capacity for its event
before a WR can complete. The total of armed and queued events is bounded at
4096. Publishing a batch consumes an arm once, even if multiple WCs became
ready. Getting an event changes it from pending to borrowed. Acknowledgement
retires exactly that count. Polling WCs is independent. Event waits release
the context lock, recheck the channel identity on return and observe the
worker's closed flag on idle wakeups. Teardown broadcasts an error.
`sv_wait_cq_events` drains the available prefix under one lock, including
the transition from pending to borrowed. `sv_poll_cq_batch` drains into
possibly uninitialized caller slots with no intermediate vector. Neither
operation consumes the other queue. The JSON trace aggregates per-live-CQ
and per-live-channel counters. A concurrent consumer can advance between
individual observations.

[The verbs adapter](include/softverbs_ibv.h) exposes stable C projections
owned by a per-context Rust state. The directory maps live pointers to
owners. Each PD and MR has its own identity. An SGE is resolved using the PD,
key, access flags and checked address range before the corresponding offset
is used. Caller memory is borrowed through deregistration. The adapter stages
input and output via a local registration and a peer mirror. Additional
SRD2 transfers synchronize the mirror and application memory before
completion becomes visible. RC QPs use their own destination number by
default, or another QP number in the same context. On a transport failure
the owner retires event subscriptions, stops CQs and releases posted receives.
A first cleanup after an idle disconnect can release the QP and MR.
The adapter keeps the established self-loopback RTS initial state. An ERR
transition flushes private receive IDs and retains excess flush completions
until CQ space is available. RESET requires draining previous completions.
Reactivation uses INIT, RTR and RTS in order. An individual QP error never
flushes a shared receive pool. Transport loss invalidates the session.

### Linked WR aggregation

The [C adapter](softverbs-ffi/src/ibv/submit/batch.rs) plans bounded
single-SGE lists before committing them. Private receive chains use
POST_BATCH. Shared receives use the equivalent all-or-none
[POST_SRQ_BATCH](SRD2.md#shared-receive-queues-and-private-rq-drain).
The slot limit, posted records, local covers and caller lifetimes remain
attached to their original queue or pool.

Eligible SEND chains use three ordered calls, an aggregate SEND,
POLL_BATCH and an aggregate READ of the mirror results. The receiver
publishes completions only after copying the corresponding returned bytes.
A shared CQ retains alternating send and receive order for signaled WRs.
A filtered arm is evaluated for each receive. The transport test
[captures the actual batches](softverbs-ffi/src/ibv/completions/batch.rs)
to distinguish coalescing from a scalar loop with the same final WCs.

A chain falls back before execution when a short queue, unusable descriptor,
large aggregate, overlapping source and target, dependency or mixed opcode
requires the original prefix semantics. A detected scalar post failure
returns the first bad node and earlier completions stay available.
Once a batch can have affected the peer, a transport error retires the
session. The adapter does not submit a second copy as individual WRs.

The [C++17 owners](include/softverbs.hpp) store exactly one raw pointer or
one numeric session ID. Ownership moves without incrementing a reference
count. The caller controls dependency order and can check `close()` before
destroying a busy object. An event owner acknowledges one delivered event
on its originating CQ. The underlying library still allocates and
synchronizes its own resources.

## Reliable sessions

[SRD2](SRD2.md) is shared by the atomic, inflight, pipeline, chaos, soak and regression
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

`Queue::post_send_sliding` validates an ordered WR list and snapshots
readable inputs. Single-SGE snapshots retain their registration through
copy-on-write storage. The worker materializes only the active transmissions,
up to 32 message slots per QP. A 4 MiB WR uses the same logical credit as
an 8-byte atomic. Each direction reserves 4096 PSNs per logical message.
Sequence `s` occupies slot `s % width`. The MORE flag on a message reserves
a successor in the same slot. Its checked start PSN must advance by exactly
`4096 × width`.

The receiver retains an ordered prefix and independent reassembly, reply
and retry state per slot. A later sibling cannot retire an earlier missing
reply. The requester refills the slot as soon as it retires that ordered
result, before handing the result to the caller. For an in-order, one-fragment
reply immediately followed by a one-fragment replacement, that replacement
also acknowledges the reply. A congested requester with no free credit
sends an explicit ACK. Gaps, final slots and segmented responses keep their
separate ACKs. Timers still cover lost replacements. A delayed reply is
acknowledged again without a second completion. Only when all active packets
are fully sent single fragments can the worker skip a scan until the earliest
retry deadline. A blocked credit or segmented send invalidates this hint.

ACKs and selective bitmaps release transmission credits at the fragment
level. The sender bounds the resulting budget across all messages of the QP.
Widening a message list cannot multiply its congestion window. An unresolved
head has a 15-second deadline, renewed by ordered progress. Unrelated QPs can
continue. A bounded channel returns results for scatter in submission order.
A very slow consumer can eventually apply back-pressure to this worker.
A session failure may leave a visible local prefix and additional remote
effects. The application must reconcile before resubmission.

### Feedback and observability

`Gradient` keeps one smoothed RTT, an aging minimum and a congestion
window per sending data QP. Timed samples exclude retransmitted fragments.
V5 additionally assigns an increasing ordinal to each original transmission
in one direction of that QP, shared by all its message slots. A later ACK
can advance the repair deadline of an older hole. The sender invalidates
its cached short-message deadline on that evidence. Replayed or retried
fragments retain the bounded timeout path. The [loss tracker](soft-rdma-core/src/congestion.rs)
is used by the wire sender and the deterministic simulator.
The worker owns the state. Active-session and per-QP observers read atomic
counters and independently sort a rolling ring of up to 4096 RTTs. Snapshots
are observational and may span concurrent updates. The session's window
and estimated rate refer to the last updated data QP. The application's
delivered bytes and durations are measured separately in the benchmark.
See [SRD2](SRD2.md#rtt-feedback-and-measurements) for thresholds, simulation
assumptions and counter definitions.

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
