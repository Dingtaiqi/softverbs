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
| Work request | 32 SGEs, 4 MiB total |
| Active data QPs | 16 per session |
| Receive and completion queues | 64 entries each per QP |
| In-flight data | 12 fragments per QP and direction |
| SHM mailbox | 64 frames per direction |

## Ordering and recovery

Each QP has independent 64-bit request and response PSN sequences starting at
zero. A fragment's PSN is its message start plus its index. The next message
starts immediately after that message's final PSN. Checked overflow fails the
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
| 6..8 | Reserved zeros |
| 8..16 | Epoch |
| 16..20 | Queue pair number |
| 20..28 | Start PSN |
| 28..32 | Total encoded message size |
| 32..34 | Fragment index or first missing fragment |
| 34..36 | Selective ACK bitmap relative to the first missing fragment |
| 36..40 | CRC32 |
| 40.. | Up to 1,200 data bytes, empty for ACKs |

The receive window accepts out-of-order fragments once. A contiguous prefix
advances the window. The sender releases the acknowledged prefix and skips
selectively acknowledged slots when individual timers expire. Initial timeout
is 8 ms, doubling to a 512 ms cap, with at most eight retries. OS scheduling can
delay wakeups. The receiver executes only a completely reassembled request.
The reply retains the read snapshot or status until acknowledged or superseded
by the next request. A reply implicitly acknowledges its request. Duplicate
completed messages are acknowledged without re-execution. After FIN the client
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
