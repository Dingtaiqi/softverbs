# SRD2 sessions

SRD2 is a user-space protocol for trusted peers with a compatible software
endpoint. It runs over connected IPv4 UDP, Windows Winsock RIO, a framed TCP
stream or a private duplex named mapping. It provides no authentication,
encryption, congestion control or hardware RoCE interoperability. Keep both
endpoints and all shared pages on trusted networks and machines.

## Run the two-process checks

Build the release binary as described in [README.md](README.md). Run each
command separately, retain its exit status and capture stdout as CSV and stderr
as diagnostics. The command launches the same executable as a child. The
Windows RIO backend fails explicitly if Registered I/O is unavailable.

```sh
soft-rdma-bench soak shm 100000 256 4
soft-rdma-bench soak udp 100000 256 4
soft-rdma-bench soak rio 100000 256 4
soft-rdma-bench soak tcp 100000 256 4
soft-rdma-bench regress shm
soft-rdma-bench regress udp
soft-rdma-bench regress rio
soft-rdma-bench regress tcp
```

On Windows append `.exe`. In PowerShell, use separate output files to preserve
native stream encoding and keep diagnostics out of the CSV.

```powershell
$p = Start-Process -FilePath .\soft-rdma-bench.exe -ArgumentList 'soak','rio','100000','256','4' -WindowStyle Hidden -Wait -PassThru -RedirectStandardOutput rio.csv -RedirectStandardError rio.log
if ($p.ExitCode -ne 0) { throw "RIO failed with exit code $($p.ExitCode)" }
```

## Single-QP pipeline

Run the following matrix from the release executable's directory. Include
`rio` on Windows, where the same commands work with the `.exe` suffix.
Selecting RIO on Linux returns an unsupported-backend error. Each invocation
uses a new peer. The SHM backend uses the reliable `Channel` mapping.

```sh
for backend in shm udp tcp
do
  for depth in 1 8 16 32
  do
    ./soft-rdma-bench inflight "$backend" 1000000 "$depth" 64
    ./soft-rdma-bench pipeline "$backend" 1000000 "$depth" 64
  done
  ./soft-rdma-bench chaos "$backend"
done
./soft-rdma-bench idle 1000
```

`inflight BACKEND COUNT QD [BYTES]` and `pipeline BACKEND COUNT QD [BYTES]`
accept a multiple of eight from 8 × QD to 10,000,000, QD in {1, 8, 16, 32}
and 8–65,536 payload bytes, default 64. After a separate warmup of 16 × QD
operations, the measured process pair uses one QP. Each round posts eight
homogeneous bursts. The final round may contain fewer WRs per burst.

| Mode | One burst on a single QP | What the CSV reports as `peak_inflight` |
| --- | --- | --- |
| `inflight` | Up to QD independent requests, each with its own response, PSNs and retry state | Maximum messages issued before starting to read responses |
| `pipeline` | One aggregate request and one response covering up to QD WRs | Maximum WRs in one encoded batch |

In `inflight` mode the client transmits an initial fragment window for every
message before entering the receive loop. The peer can reply as soon as an
ordered prefix is ready. The requester drains the window before starting
the next burst. Keep the per-process diagnostics for independent evidence.
`peak_pending` counts active QPs and remains one in these runs. Requester
`peak_inflight` counts issued messages and responder
`peak_unacked_replies` counts the most replies queued concurrently before
their ACKs arrived. With reordering or different transport timing the latter
can be lower. The endpoints compare the exact numbers of independent
requests and windows and require zero data batches. At COUNT 1,000,000 and
QD 32 this means 1,000,000 request/reply pairs and 31,256 windows, including
eight short windows of eight WRs each.

In `pipeline` mode the endpoints compare the number of batches and their
maximum WR count (`peak_batch`). The protocol's independent message
counters stay zero. In both modes `peak_window` is the highest fragment
window of any one message.

| Ordered burst | Checked effect |
| --- | --- |
| WRITE, READ | Each slot contains the exact generated payload |
| SEND, READ | Each posted target contains the payload and returns the expected receive ID |
| WRITE_WITH_IMM, READ | The addressed MR contains the payload and the one-byte receive credit yields the correct 32-bit value |
| FAA, CAS | Per-slot old words match the model, including wraparound and intentional CAS misses |

One million measured WRs include 125,000 each of WRITE, SEND, WRITE_WITH_IMM,
FAA and CAS, plus 375,000 READs. The receive CQ supplies 250,000 completions.
A final independent READ checks every atomic word outside the measured run.
Thus both session totals include exactly one extra operation. The command
fails on any discrepancy, retained registration, pending CQE or growth in
the tracked resources. Use exit status zero and retain stderr with the CSV.

For `inflight`, each message has its own timestamp immediately before its
first transmission. Its sample ends after the submitting thread accepts
its ordered result and scatters any returned bytes. This includes delays
behind a missing earlier response and excludes initial input preparation,
encoding and job handoff. The API returns the vector after the window
drains. The CSV `windows` column counts bursts, and `iterations` counts
individually timed WRs.

For `pipeline`, the timer around `post_send_batch` includes encoding, worker handoff,
reassembly, execution and result scatter. A burst exposes its completions
together, so every WR in it records the full elapsed time. No latency is
divided by QD. Percentiles use nearest rank over these WR samples. The
`batches` column gives the number of independent timing intervals.
The two modes have different latency boundaries. Compare end-to-end rates
using their shared workload and wall-clock interval.

In both modes the
`bytes` column is total logical bytes for the row, counting each atomic as
eight. Rates use the full wall time including data generation, provisioning,
polling and validation. Per-opcode rows describe contributions to mixed
throughput. The `mixed` row is the total.

The `errors` column records failed work completions. A nonzero count
terminates the measurement, as do data mismatches, missing CQEs and
transport failures. Only complete passing runs produce a full CSV.

### Replay and idle checks

`chaos BACKEND` applies deterministic faults after SRD2 encoding in both
processes. It targets an FAA, a matching CAS, a mismatching CAS and an
immediate write. For each, the first request, first reply and first reply ACK
are lost. It also duplicates the first retransmitted request, compares every
retry byte for byte with the first image and waits for a second ACK before
issuing new work. Two further batches each combine 31 atomics with a
1,536-byte READ. In both directions the second fragment is sent twice before
the first. A passing run checks all 65 prior words, the final word 379,
the immediate CQE and exactly 69 executed data WRs. The
[atomic integration tests](soft-rdma-net/tests/atomic.rs) also hold a reply
across another QP's mutation and require the original old value on replay.

The [independent message tests](soft-rdma-net/tests/inflight.rs) intercept
the encoded UDP traffic on both directions. They require 32 distinct ordered
starts on one QP before the first client receive, release the initial packets
in reverse order, drop selected FAA and CAS requests and replies, drop an ACK,
duplicate individual messages and inject stale packets after switching back
to ordinary framing. They compare retry images, old values and final state.
A separate test holds one QP's head response across 32 updates from another
QP. A deterministic disconnect test cuts off a window after four results and
verifies that visible memory contains only the retired prefix and the failed
session rejects reuse.

`idle [MILLISECONDS]` runs busy polling and `CompletionQueue::wait_cq` on
the same local CQ. Choose 10 through 60,000 milliseconds per method, default
1,000. The hot test alternates method order for 1,000 warmup and 20,000
measured pairs. Each sample divides the time to consume 64 ready CQEs by
64 and excludes enqueue time. The empty-CQ test reads the calling thread's
runtime from Linux `/proc/thread-self/schedstat` or Windows `GetThreadTimes`.
The reported CPU percent is that runtime divided by elapsed wall time.
Counter granularity may round short waits down to zero. This measures one CQ
consumer without any traffic or transport worker.

`session-idle BACKEND MILLISECONDS` accepts 1,000 through 60,000 ms. It
checks a four-operation cycle before and after the idle interval, keeping
heartbeat traffic active. CPU time covers the entire requester and responder,
including transport workers. Linux sums task runtimes from
`/proc/<pid>/task/<tid>/schedstat` and Windows uses `GetProcessTimes`.
Total CPU percent is normalized to one logical core and can exceed 100%.
A reported zero means that no increment was visible at the measurement
resolution. Use a longer interval when interpreting small changes.

## Multi-QP soak and regressions

### Reading a soak

* `soak BACKEND COUNT [BYTES] [QPS]` defaults to 256 bytes and four QPs.
  COUNT must be a positive multiple of 4 × QPS, with a maximum of 10,000,000.
  BYTES can be 4 through 4,194,304. QPS can be 1 through 16.
* The warmup runs 16 operations per QP in a separate session. All measured
  operations run on one uninterrupted session with one child process and one
  connection or duplex mapping. A short TCP rendezvous exchanges local ports or
  signals readiness. For TCP the same stream subsequently carries SRD2 frames.
  The other transports close that control connection before the data workload.
* Each submitting thread owns a QP, two local registrations, three discontiguous
  local SGEs, and one remote registration with an unaligned offset. Each cycle
  issues WRITE, READ, SEND, READ. Two destination SGEs receive the SEND.
  A run of 100,000 operations contains 25,000 WRITEs, 50,000 READs and 25,000
  SENDs. Each READ starts with poisoned destination bytes and verifies the full
  previous payload. The validator checks every local completion, every peer
  receive ID and byte count, and matching process totals.
* Each sample times a single synchronous `Queue::submit` from the calling thread
  through validation, worker handoff, wire traffic and completion, including
  scatter on successful READ. Sampling excludes payload generation, receive
  posting, CQ polling and byte comparison. The wall time includes those actions
  and the barrier at the start, ending at the last worker's completion. Each
  rate divides the row's operation count or decimal application MB by that same
  wall time. Individual opcode rows describe their contributions to the mix.
* The CSV contains a header and four rows. Percentiles use nearest ranks on
  individual samples. The maximum and P50, P95, P99 and P99.9 are microseconds.
  Retain the stderr evidence of successful teardown and require exit code zero
  before accepting any CSV. The short fault run exercises correctness. Its
  eight samples do not establish a tail latency distribution.

### Faults and cleanup

`regress BACKEND` exercises 1,048,589-byte operations and applies deterministic
faults after encoding on each actual outbound path. Both directions discard
three consecutive attempts at fragment 2, lose one cumulative ACK and one selective ACK with a nonzero bitmap, hold fragment
3 until after 4, duplicate fragment 5 and the final fragment, and flip a payload
bit after CRC calculation. The responder loses the initial HELLO reply and the
requester loses the first FIN acknowledgment. Recovery requires selective ACK
hits, backoff reaching at least 64 ms, retransmission, duplicate detection,
successful reassembly, idle heartbeats, matching counts, unique CQEs and exact
readback. Duplicate messages never invoke the verbs engine twice.

Two fresh sessions test actual process termination. One pauses the sender after
transmitting the first fragment of a large WRITE, kills and reaps the peer, then
resumes transmission. The second kills an idle peer after valid operations.
Both must reject reuse and observe session failure within six seconds. Four more
sessions repeat registration, traffic and teardown. Startup, receive, retry and
normal child shutdown waits are bounded. The child guard also reaps a child on
early errors.

The parent samples process handles on Windows or open descriptors on Linux,
plus live Rust allocation counts and requested bytes, after warmup and after
teardown. It allows up to one second for counts to settle and fails if any grew.
The executable's counting allocator wraps System and adds accounting overhead.
The child checks explicit release of registrations, QPs, posted receives and CQEs
before returning its totals. Both processes require zero live SRD2 SHM mappings
and, on Windows, zero active RIO registrations, completion queues and quarantined
buffers at normal teardown. A forcibly terminated child relies on OS cleanup.
These checks bound the evidence to observed runs and tracked resources. They
cannot rule out every driver, allocator or kernel leak or prove deadlock freedom
for every schedule.

## API and ownership

See [the concurrent UDP integration test](soft-rdma-net/tests/srd2.rs) and
[the two-process harness](soft-rdma-bench/src/stress/mod.rs) for complete code.

1. Construct connected `soft_rdma_net::Socket`, `soft_rdma_net::v2::Stream`
   or `soft_rdma_shm::Channel` endpoints. Each implements
   `soft_rdma_core::verbs::Transport`. Pass the responder to `v2::serve` with an
   access ceiling and the requester to `v2::Client::connect`. Explicitly bind
   and connect reciprocal IPv4 addresses to use UDP or RIO across hosts.
2. Use `Client::register` and `Client::deregister` to manage remote keys. This
   trusted provisioning service allocates bounded peer storage. Each local
   `Registry` owns an independent PD, registration table and backing bytes.
   Closing a registration removes both key indices. A replacement receives
   fresh process-local keys. A posted receive pins every referenced registration.
3. Call `Client::open` once per active QP. A queue is movable and has one
   synchronous submitter. Separate queues progress concurrently through a
   common worker. Control commands serialize on QP 0. The heartbeat has its own
   reserved QP. A mutable queue and registry borrow keep local buffers stable
   through completion.
4. `Registry::scatter` and `gather` operate on registered SGEs. For
   `Queue::submit`, the SGE list replaces the legacy single local key and offset.
   Its total must equal the WR length. All SGEs are validated before a write.
   `Queue::post_receive` takes an ID and remote key ranges. It requires local
   write and remote write permissions. SEND and WRITE_WITH_IMM each consume one
   receive and enqueue one completion returned by `poll_receive`. READ and
   WRITE leave that queue untouched. Work errors return zero completed bytes.
5. Drain receives, close each QP, deregister storage and call `Client::finish`
   after joining submitters. Dropping the last client also joins the worker.
   A transport failure invalidates the whole session and releases blocked
   callers. A request whose reply was lost may have taken effect. Reconcile
   with the application before replaying work on any new session.

| Limit | Value |
| --- | --- |
| Registered storage per registry | 256 MRs, 8 MiB each, 128 MiB aggregate |
| Single work request | 32 SGEs, 4 MiB total, one 8-byte SGE for atomics |
| Batch | Up to 64 WRs, one SGE per WR |
| Encoded request and reply | Each at most 4 MiB + 64 bytes including record headers |
| Active data QPs | 16 per session |
| Receive and completion queues | 64 entries each per QP |
| Ordinary fragment window | 12 fragments per QP and direction |
| Independent message window | 1–32 WRs per QP, single SGE and up to 64 KiB per WR |
| Independent fragment credits | Per message and direction, min(12, floor(32 / width)) |
| SHM mailbox | 64 frames per direction |

### Access and status

The access bits are LOCAL_WRITE (1), REMOTE_READ (2), REMOTE_WRITE (4) and
REMOTE_ATOMIC (8). `Access::ALL` grants all four. The server can limit
registration with the access ceiling given to `serve`. Keys are scoped to
their owning registry. A revoked key cannot be reused.

| Operation | Local memory | Remote requirement | Receive CQ |
| --- | --- | --- | --- |
| SEND | Readable source | Posted writable capacity | One completion without immediate |
| READ | LOCAL_WRITE destination | REMOTE_READ | None |
| WRITE | Readable source | REMOTE_WRITE | None |
| WRITE_WITH_IMM | Readable source | REMOTE_WRITE and a receive credit | One completion with `Some(immediate)`, including zero |
| CAS, FAA | One LOCAL_WRITE destination | REMOTE_ATOMIC | None |

Remote provisioning of a receive via SRD2 additionally requires REMOTE_WRITE
on the receive buffer. An immediate write uses its target offset and rkey,
leaves the receive buffer alone and reports the actual write length. A failed
operation leaves the receive posted. Missing credit, a full CQ and an
undersized SEND target return `ReceiverNotReady`, `QueueFull` and
`LocalLengthErr` respectively.

An atomic WR has length eight and both offsets are multiples of eight.
MR words use little-endian byte order. For CAS the current word is compared
to `compare_add` and replaced by `swap` only for a match. FAA adds
`compare_add` modulo 2^64. Both return the original word in the local MR
and report eight completed bytes. A CAS mismatch is successful. A bad
local key or unwritable result returns `LocalAccessErr`. A bad local size,
alignment or range returns `LocalLengthErr`. An unknown rkey, absent remote
permission, misaligned remote word, overflow or out-of-range target returns
`RemAccessErr`. Work failures report zero bytes.

### Independent requests

`Queue::post_send_inflight(&mut registry, &wrs)` returns ordered
`TimedCompletion` values. Each has a `completion` and an `elapsed` duration.
One call snapshots all readable inputs. Use independent local result slots
and consume their contents after return. Internal remote dependencies are
ordered, so a later READ sees the effects of earlier successful WRs on that
QP. Local validation errors are included in the result vector with zero
wire time and never occupy a transmitted slot. More than 32 entries rejects
the whole call, and an empty list sends no messages. A WR longer than 64 KiB
gets `LocalLengthErr`. Use `submit` or the aggregate API for larger WRs.
The extension supports data verbs only. Receive posting, polling and control
operations remain ordinary messages.

Use matching peers with independent-message support. No capability negotiation
or automatic retry using another wire format is performed. If communication
fails, a prefix may already have been scattered and the peer may have
executed additional operations. The session becomes unusable. Check the
application state before attempting work on a new session.

### Batches

* `Queue::post_send_batch(&mut registry, &wrs)` uses each WR's local key and
  offset. Inputs are gathered before transmission. Use distinct output slots
  and submit dependent local work in a later batch. Only locally valid WRs
  travel. The result includes one completion per original WR in input order.
  Remote operations execute in list order, including accesses to a shared
  remote word. Framing errors reject the batch before execution. Individual
  work errors allow later WRs to execute. A transport failure can leave
  results unknown.
* `Queue::post_recv_batch(&[(id, RemoteSge)])` validates the full list before
  posting. `Queue::poll_cq_batch(max)` returns up to 64 receive completions
  in FIFO order. An empty poll yields an empty vector. Use `post_receive`
  for a receive spanning multiple SGEs.
* The direct SHM endpoint uses `post_send_batch`, `post_recv_batch`,
  `poll_cq_batch` for local sends and `poll_recv_batch` for peer arrivals.
  `wait_receive(timeout)` uses its platform wake mechanism. A shared local
  `CompletionQueue` can be placed in an `Arc`. A producer calls `push`
  and the consumer calls `wait_cq(timeout)` to consume one CQE or return
  `None` at timeout. A zero timeout performs one poll.

## Ordering and recovery

Each QP has independent 64-bit request and response PSN sequences starting at
zero. A fragment's PSN is its message start plus its index. Ordinary messages
consume consecutive PSNs, one per fragment. Independent message windows
reserve a fixed number of PSNs per slot. Checked overflow fails the
session. A per-connection epoch filters stale datagrams. It is an identifier
with no authentication properties.

All multibyte fields use unsigned network byte order. TCP adds a two-byte frame
length and retains partial frames across read timeouts. Datagrams are at most
1,240 bytes including the header. CRC32 covers bytes 0..36 and the payload.

| Bytes | Field |
| --- | --- |
| 0..4 | ASCII SRD2 |
| 4 | 0 for requester, 1 for responder, including ACKs |
| 5 | 0 for data, 1 for ACK |
| 6 | Independent window width 1–32, zero for ordinary framing |
| 7 | Zero-based message ordinal below width, zero for ordinary framing |
| 8..16 | Epoch |
| 16..20 | Queue pair number |
| 20..28 | Start PSN |
| 28..32 | Total encoded message size |
| 32..34 | Fragment index or first missing fragment |
| 34..36 | Selective ACK bitmap relative to the first missing fragment |
| 36..40 | CRC32 |
| 40.. | Up to 1,200 data bytes, empty for ACKs |

Independent messages use the same QP, epoch and data opcodes as ordinary
requests. Both fields at 6 and 7 are copied into ACKs. Each direction
reserves 64 × width PSNs beginning at its own next free PSN. Message `i`
starts at `base + 64 × i`. At most 55 fragments are needed for 65,536
bytes and the normal header. Unused PSNs are retired with the slot. The
identical slot widths let both sides place out-of-order requests, responses
and ACKs even if earlier messages return shorter errors. A mismatched width,
ordinal or start cannot replace an active window. The fixed message bound
limits body storage in either direction to 32 × (65,536 + 21) bytes per QP,
plus bookkeeping and application-owned copies. Each window has an absolute
15-second deadline covering even a missing initial fragment.

Within the window, completed requests wait behind earlier holes and can
be acknowledged while queued. Only the ordered prefix enters the verbs
engine. Replies have independent timers and keep their original result
images. Later siblings cannot clear a missing reply. Delivery is confirmed
by that reply's ACK or implicitly when the requester advances to its next
window or ordinary request after draining all its replies. On the client,
reordered responses are acknowledged and buffered until all earlier
results can be published. Retired packets receive another ACK without
a second execution or second completion.

The receive window accepts out-of-order fragments once. A contiguous prefix
advances the window. The sender releases the acknowledged prefix and skips
selectively acknowledged slots when individual timers expire. Initial timeout
is 8 ms, doubling to a 512 ms cap, with at most eight retries. OS scheduling can
delay wakeups. The receiver executes only a completely reassembled request.
Within an epoch, (QP, starting PSN) identifies a message. The receiver rejects
older starts before dispatch, even after clearing a reply. The outstanding
reply retains the original READ snapshots, CAS and FAA old values and statuses
until acknowledged or superseded after the entire window drains. A reply implicitly
acknowledges its request. A duplicate completed request can trigger one fast
resend of a cached fragment. Further resends use the existing timers. Duplicate
replies are acknowledged without producing a second completion. After FIN the client
waits up to 100 ms to re-acknowledge duplicate closing replies.

The idle requester sends a heartbeat after 250 ms without submitted work.
The server allows 30 seconds for initial HELLO. An established peer expires
after three seconds of silence. Individual operations and incomplete assemblies
also have a 15-second deadline. These limits trade recovery time for bounded
failure. A fresh mapping or connected socket pair is needed for a new session.
On Linux, the first SRD2 endpoint to close retires the shared name. A surviving
endpoint can reclaim it even after the creator receives SIGKILL. A later close
from the old session cannot unlink a replacement. Use unique names. If no
endpoint can finish cleanup (for example, both processes die or the creator
dies before attachment), the named object can remain until manual cleanup.

## Version 0.2 data messages

All numeric header fields and operands use big-endian byte order. MR payload
and result bytes travel unchanged. An atomic old word is therefore eight
little-endian bytes. The opcode values 6 through 13 remain reserved for the
existing control operations. Use matching software versions for the extensions.

| Data request field | Bytes |
| --- | --- |
| Opcode | 0..1, SEND 1, WRITE 3, WRITE_WITH_IMM 4, READ 5, CAS 14 or FAA 15 |
| Remote key | 1..5 |
| Remote byte offset | 5..13 |
| Length | 13..17 |
| Immediate value | 17..21 |
| Body | Source bytes for SEND and writes, empty for READ |
| Atomic body | 21..29 compare/add, 29..37 swap, ignored for FAA |

Each single reply starts with a one-byte status. Only successful READ,
CAS and FAA replies append MR data. A batch message begins with a one-byte
opcode and one-byte count. A successful batch reply starts with zero status
and uses the layout below. A failed batch returns one status byte.

| Opcode | Records in request | Successful reply after status |
| --- | --- | --- |
| 16, data batch | Each record has a four-byte length and one complete data request | Count followed by length-prefixed single replies in order |
| 17, post receives | Each record carries ID (8), rkey (4), offset (8) and length (4) | Empty |
| 18, poll receives | Count is the requested maximum, no records | Actual count and records containing ID (8), length (4), immediate-present (1) and immediate (4) |

A batch may contain 1–64 entries and may not nest. The receiver validates all
record boundaries and bounds the maximum reply before executing any WR.
