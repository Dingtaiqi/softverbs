<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# SRD2 sessions

Version 0.6.0 retains the SRD2 user-space protocol for trusted peers with a compatible software
endpoint. It runs over connected IPv4 UDP, Windows Winsock RIO, a framed TCP
stream or a private duplex named mapping. It implements software credit
control and reliable ordering. It provides no authentication, encryption
or hardware RoCE interoperability. Keep both
endpoints and all shared pages on trusted networks and machines.

## Deterministic regression checks

From the workspace root run `cargo test --offline --locked --workspace -- contracts::`.
The [SRD2 contract](proto-proptest/src/srd2.rs) sends ordered batches
through the actual request and reply lanes. The [V5 session
checks](proto-proptest/src/v5.rs) use two attached QPs and a replacement
QP on one shared pool, verify partial CQ polls, and prove the remaining
credits can be consumed after detaching a QP. They repeat the same verbs
with fixed credits, V4 feedback and V5 feedback. An independent sequence
of ACKs and losses checks the mode-specific decisions without relying on
elapsed wall time. See [the measured workload](PROTOCOL_ROBUSTNESS.md).

## TCP readiness and terminal errors

A TCP frame consists of a two-byte length followed by one SRD2 packet.
The benchmark finishes its blocking rendezvous before handing ownership
of that socket to the single transport worker. Complete frames already
buffered are returned immediately. A receive deadline leaves any partial
prefix, partial body or following frame in the assembler for the next call.
A peer half-close drains readable tail frames before reporting EOF.

Microsoft Learn's [SOL_SOCKET options](https://learn.microsoft.com/en-us/windows/win32/winsock/sol-socket-socket-options)
describe an indeterminate connection state after a blocking socket
operation times out. Windows TCP therefore uses nonblocking I/O.
Each stream registers one [read and close event](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsaeventselect).
A direct receive runs first. After `WouldBlock` the worker waits for the
event, [enumerates and clears the recorded indications](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsaenumnetworkevents)
and checks actual read progress. A stale indication is harmless. An
ordinary wait timeout leaves no data operation pending. Linux retains
the socket timeout implementation without allocating event objects.

When close or read failure accompanies readable bytes, the worker saves
the terminal indication before rechecking the original deadline. Complete
buffered frames and readable tail bytes are delivered first. When both
bits are present, this adapter prioritizes the recorded close error, then
the read error, then a clean EOF. Only signaled slots count. An actual
receive error overrides the indication. A confirmed end is stable across
calls without another read or wait. Errors that would otherwise resemble
a recoverable wait timeout or interruption use `ConnectionAborted` with
the underlying socket error as the inner cause. A clean read half-close
does not disable an independent write.

A blocked write uses [WSAPoll](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsapoll)
for writable readiness. Each read or write keeps its original monotonic
budget through interruptions and partial progress. The protocol retry
timers are independent of the readiness mechanism.

A short write advances the cursor by exactly the accepted byte count.
On Windows all writes of one frame share a two-second budget. A failed
write, including a timeout in the middle of a frame, ends the session.
An ambiguous result such as Windows error 997 is never treated as
`WouldBlock` or permission to reissue the same bytes. This transport
rule is separate from replay of an intact SRD2 frame by the protocol.

## Contended word and latency histograms

`soft-rdma-bench atomic BACKEND QPS ROUNDS` creates a responder process
and a single eight-byte target with only remote-read and remote-atomic
permissions. Use 1–16 QPs, at least one round and at most 10 million
timed operations. Each round has two waves. Every queue has its own
submitting thread, result MR and work identity.

1. All QPs add one to a common word. For a zero-based round `r` and
   queue count `k`, the old values must be a permutation of
   `r × (k + 1)` through `r × (k + 1) + k − 1`.
2. Every QP compares the same next value and proposes the same increment.
   Exactly one observes the expected old value. Every other comparison
   succeeds as a verb but observes the successor. Comparison misses do
   not modify the word.

The coordinator records invocation and completion tickets. The ordering
chosen by old values must respect operations that completed before another
began. Each QP must occur exactly once in each wave. `peak_concurrent` and
`overlapping_waves` are measured from those intervals. `peak_pending`
is a separate transport-side high-water mark. An additional QP checks
the final word against `ROUNDS × (QPS + 1)`. The timed count is
`2 × QPS × ROUNDS`. Session operations include the extra verification READ.

With `--replay` the responder records the first FAA and CAS reply on
every QP. It withholds those bytes, including timer retries, until each
corresponding request has arrived a second time from the real requester.
The repeated request and cached response must be byte-identical. The
client must report at least `2 × QPS` retransmissions, and the server
must record at least that many cached atomic results. A multi-QP replay
run fails without observed overlap. This schedule tests application-level
repair on the real SHM, UDP, RIO and TCP transports. TCP packet loss
below the stream layer is outside its scope.

```sh
soft-rdma-bench atomic udp 8 2048 --replay --metrics-json --histogram-csv atomic-udp.csv
soft-rdma-bench atomic tcp 16 2048 --replay --no-cc --histogram-csv -
soft-rdma-bench inflight shm 100000 32 64 --histogram-csv inflight.csv
```

The [histogram exporter](soft-rdma-bench/src/histogram.rs) runs after
measurement and validates output creation. Positive values through 15 ns
use single-nanosecond bins. Larger powers of two are subdivided into eight
equal-width intervals. Lower and upper nanosecond bounds are inclusive.
Only nonempty intervals are printed. `count` is the frequency, `cumulative`
the inclusive running count and `samples` the total for that opcode. Each
row repeats exact nearest-rank P50, P90, P95, P99, P99.9, P99.99 and maximum
in microseconds, computed from the original samples before binning. Small
samples make P99.99 indistinguishable from the maximum.

The mixed row and per-opcode rows describe the same calls. Never sum both.
The inflight timer runs from first transmission through ordered scatter,
and pipeline repeats the batch barrier time for each WR. Soak and atomic
time synchronous submit. Atomic throughput includes synchronization and
history verification, while individual WR samples exclude those costs.
Legacy `run` and `client` use the existing group means rounded to nanoseconds,
including up to 32 operations per grouped SHM measurement. Warm-up and
the independent final READ do not enter the histogram.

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
accept a multiple of eight from 8 × QD to 10,000,000 and QD in {1, 8, 16, 32}.
Payload defaults to 64 bytes. Independent WRs accept 8–4,194,304 bytes in
the benchmark and aggregate bursts accept 8–65,536. A separate pair warms up
with 16 × QD operations, using 4096 bytes for nominal sizes above 64 KiB.
One measured process pair uses one QP.

| Mode | Submission | CSV `peak_inflight` |
| --- | --- | --- |
| `inflight` | A list of mixed, independently acknowledged WRs | Largest number of occupied message slots |
| `pipeline` | An aggregate request and response for each homogeneous burst | Maximum WRs in one encoded batch |

The independent workload submits `min(32, floor(96 MiB / (3 × BYTES)))`
eight-WR cycles per list, shortened for the final remainder. The limits
come from 64 posted receives and 96 MiB of distinct READ destinations.
A full list contains 64–256 WRs. For each list the number of refills is
`max(valid WRs − QD, 0)`. The count of lists is `inflight_windows` in the
session and `windows` in the mixed CSV row. At 1,000,000 WRs, 64 B and QD 32,
there are 3,907 lists and 874,976 refills. The 0.2 implementation drained
31,256 short or full bursts for the same operation mix. Byte and operation
counts match across versions, while receive provisioning and draining
frequency differ.

The payload options `--small-bytes N --large-every K` issue a full-size
data/READ pair at zero-based pair positions divisible by K and N-byte pairs
elsewhere. K defaults to two. At one million WRs, 4 MiB, N=64 and K=1024,
367 of the 375,000 data pairs use 4 MiB. Including atomic operands, this
checks 3,128,572,160 logical bytes. The corresponding JSON separates
`large_p99_us` and `small_p99_us` plus P99.9. The two sizes share credits
and ordering on the same QP.

`peak_pending` counts active QPs. `peak_unacked_replies` is the largest
number of response images held for acknowledgement. It can be below QD
because of ACK timing, fragmentation and the congestion limit. Each
endpoint checks the exact request, list and refill counts. Independent
messages require zero aggregate batches.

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
encoding and job handoff. The API returns the vector after the entire
list retires. The CSV `windows` column counts lists containing the opcode,
and `iterations` counts individually timed WRs.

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

### RTT feedback and measurements

By default both transmitters use a per-QP RTT-gradient controller. Pass
`--no-cc` to use a fixed 32-fragment budget at both ends of a benchmark.
The Rust equivalents are `Client::connect_with` and `serve_with` with
`Config { congestion_control: false }`. For a live server-side view use
`serve_observed` with a clone of a fresh `Observer`. Read its `metrics()`
or `qp_metrics(id)`. The requester exposes `Client::metrics()` and
`Queue::metrics()`.

* Each clean ACK contributes one unambiguous fragment RTT. Retransmitted
  or replayed fragments never supply the sample. The smoothed RTT has a
  1/8 weight for the new observation. The minimum rises by at most about
  one part in 4096 per sample and drops immediately on a smaller sample.
* Once per window of samples, a smoothed RTT at least the larger of 1.5 ms
  and three times the minimum cuts the budget to 3/4. Above the larger of
  300 µs and 1.25 times the minimum, a rise exceeding one eighth of
  `max(minimum, 300 µs)` cuts it to 7/8. Low or falling delay permits
  additive recovery by one. Timeout halves the window once per recovery
  interval. A cut never discards already sent fragments. The budget is
  clamped to 2–32. The 12-fragment limit per message still applies.
* `--metrics-json` writes JSON to stdout. Diagnostic evidence remains on
  stderr. `tx_bytes` and `rx_bytes` include the SRD2 headers, ACKs and
  retransmissions, excluding any TCP length prefix. `sacks` records
  nonempty selective bitmaps and `sack_hits` counts newly acknowledged
  fragments in those bitmaps. `atomic_replays` counts returned cached
  atomic results. `cwnd` is a fragment count. `rate_bps` estimates
  `cwnd × 1200 × 8 / smoothed_RTT_seconds`. The controller enforces a
  window, without a separate pacing timer. Application throughput is
  measured using the workload's own payload and elapsed time.
* `rtt_samples` is cumulative. P50, P95, P99 and P99.9 use nearest rank
  over the most recent 4096 samples rounded up to microseconds. The
  session includes control traffic and reports the most recently updated
  data QP's current window and rate. Per-QP counters exclude other QPs.
  Polling counters issues no new wire requests.

```sh
soft-rdma-bench --metrics-json
soft-rdma-bench inflight udp 1000000 32 4194304 --small-bytes 64 --large-every 1024 --metrics-json
soft-rdma-bench inflight tcp 256 32 4194304 --no-cc --metrics-json
soft-rdma-bench cc-sim 1000000
soft-rdma-bench cc-sim 1000000 --metrics-json
```

The deterministic [simulator](soft-rdma-net/src/v2/simulation.rs) reuses
the production controller, 1200-byte fragment size, retry counts and RTO
schedule. Each row completes COUNT messages. At most 32 ordered results
are outstanding. Link service normally takes 8 µs, propagation contributes
100 µs and a queue above 1300 µs drops traffic. The loss case discards the
first attempt at `seq % 509 == 127`. Reordering delays `seq % 17 == 3`
by 500 µs. Jitter adds `(41 × seq + 17) % 231` µs. Burst raises service
time to 80 µs for positions 128 through 383 of each 1024-message interval.
Mixed combines all four schedules. The frame number fixes the fault
schedule in both arms. Queueing losses can change with actual load.

`retransmit_pct` is 100 × retries / (completed + retries).
`throughput_cv` is the population standard deviation divided by the mean
over completed payload per full 10 ms bucket. Latency includes retries
and time waiting behind earlier gaps. The simulator models one link.
Use `chaos` and `regress` to exercise real transport fault paths separately.
Pure jitter or isolated packet loss may show little benefit from feedback.

### Paired V4 and V5 measurements

Version 0.6.0 keeps V4 as the default. Use `Client::connect_mode` and
`serve_mode` or `serve_observed_mode` with `CcMode::V5` at both ends.
The C selector is `SV_CC_V5`. Fixed and V5 mode together are rejected.
There is no new header field or mode negotiation.

V5 maintains a monotonically increasing first-send ordinal per direction
of each QP. A clean ACK for a transmission at least three positions beyond
a hole can schedule earlier repair for that hole. The packet must be at
least the smoothed RTT plus the larger of one quarter of that RTT and an
adaptive reordering allowance old. The allowance starts at 1.6 ms. A
late original raises it to at least 1.25 times the excess over smoothed
RTT, capped at 4 ms. An in-order sample removes 1/128 of the excess over
the floor, rounded up. A tail loss with no later delivery evidence still
waits for the ordinary RTO. Early repair never delays the RTO or bypasses
the retry limit. Replayed and retransmitted packets are ineligible.

To keep occasional reordering from dominating delay feedback, V5 bounds
a late sample at the previous smoothed RTT plus the larger of 600 µs and
twice the path minimum. Raw RTT counters retain the original sample. A
pressure score rises by one for each sample above the larger of 600 µs
and twice the minimum and falls by one otherwise, within 0–32. A score
of two or a smoothed RTT above this threshold suppresses early repair.
The strong 3/4 window cut requires both high RTT and a score of at least
two. A score of three or another loss before 32 clean samples enables a
loss cut. Other isolated losses are repaired without halving the window.
The V4 recovery guard and 2–32 fragment bounds still apply. JSON includes
`early_retries`, `isolated_losses`, `pressure_losses`, `reordered_acks` and
`min_cwnd`. The fixed-size version 1 C metrics structure is unchanged.

```sh
soft-rdma-bench cc-sim 100000 --compare-v5 --seed 20261227
soft-rdma-bench cc-net udp 4096 --seed 20261227 --metrics-json
soft-rdma-bench cc-net tcp 4096 --seed 20261227
soft-rdma-bench cc-net rio 4096 --seed 20261227
python3 conformance/cc_matrix.py target/release/soft-rdma-bench results sim shm udp tcp
```

The [collector](conformance/cc_matrix.py) produces CSV and JSON from
one run per backend. Include `rio` on Windows. Paired runs replace the
sequence in the deterministic schedule with
`seq + seed × 0x9e3779b97f4a7c15` using wrapping 64-bit arithmetic. The
simulator includes finite-queue overflow from the offered load. These
measurements used seed 20261227 with 100,000 simulated messages per arm.

| Scenario | V4 / V5 P99 (µs) | V4 / V5 payload (Mbit/s) | V4 / V5 retransmissions |
| --- | ---: | ---: | ---: |
| Isolated loss | 8068 / 1917 | 415.57 / 869.18 | 196 / 196 |
| Reordering | 624 / 624 | 523.05 / 523.05 | 0 / 0 |
| Jitter | 360 / 360 | 962.65 / 962.65 | 0 / 0 |
| Burst | 8812 / 8812 | 307.02 / 307.02 | 1455 / 1455 |
| Mixed | 8228 / 8221 | 186.58 / 198.33 | 299 / 535 |

The isolated-loss case benefits from earlier repair. Reordering, jitter
and burst have equal P99 in these runs. The mixed result trades extra
retransmissions and slightly higher P99.9 for more throughput. Results
depend on the fault process and operating point.

The [real experiment](soft-rdma-bench/src/stress/compare.rs) uses one new
loopback session per arm, one 32-deep stream and 1024–8192 distinct 512-byte
WRITEs. It validates every byte with a separate READ after timing. Complete
first-attempt SRD2 requests are dropped or held before transport framing.
A burst adds 80 µs of service per selected request. The actual socket or
mapping provides other queueing effects. Retries bypass the injector.
TCP faults occur above the TCP stream. Delayed sends are flushed before
the next receive. Polling, scheduling, clock granularity and OS coalescing
affect the results. The same seed fixes which requests are selected, while
actual arrival order and timing can differ. This loopback experiment does
not measure physical network congestion or guarantee better tail latency.

Throughput covers application submission through the last scattered
result. Per-WR latency starts at first transmission and includes in-order
retirement. `throughput_cv` uses completion counts per full 10 ms bucket,
with zero reported when fewer than two full buckets exist or the mean is
zero. The `scheduled_*` columns count selected first attempts, including
overlapping faults. `drops` counts simulated drops or real injected
losses. `reordered` counts out-of-order ACK arrivals in the model or
complete requests held behind gaps by the real responder.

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
| Independent message credits | 1–32 outstanding WRs per QP, single SGE and up to 4 MiB per WR |
| Fragment credits | 2–32 shared across the QP per direction, ≤12 per message, first burst ≤floor(32 / width) |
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

A responder binds the current session epoch, QP and start PSN to one
execution. While the result is awaiting acknowledgement, a duplicate of
that request can prompt an immediate retransmission of the saved reply.
The reply carries the old value observed by the first operation, even
after a different QP has changed the word. Later repair uses the
ordinary fragment timers. An older PSN never enters the execution engine
again. This scope ends at session loss. Applications must reconcile any
unconfirmed effects before reconnecting.

### Independent requests

`Queue::post_send_sliding(&mut registry, &wrs, depth)` returns ordered
`TimedCompletion` values. Each has a `completion` and an `elapsed` duration.
One call snapshots all readable inputs. Use independent local result slots
and consume their contents after return. Internal remote dependencies are
ordered, so a later READ sees the effects of earlier successful WRs on that
QP. Local validation errors are included in the result vector with zero
wire time and never occupy a transmitted slot. An empty list sends no
messages. Depth must be 1–32. The compatibility wrapper `post_send_inflight`
accepts up to 32 WRs and uses depth 32. A single WR may carry up to 4 MiB.
The extension supports data verbs only. Receive posting, polling and control
operations remain ordinary messages.

Use matching peers with independent-message support. No capability negotiation
or automatic retry using another wire format is performed. If communication
fails, a prefix may already have been scattered and the peer may have
executed additional operations. The session becomes unusable. Check the
application state before attempting work on a new session.

### Shared receive queues and private RQ drain

V5 adds session controls on QP zero and a private receive flush on each
data QP. Requests begin with a one-byte opcode. The table gives subsequent
fields in order, with widths in bytes. All multi-byte values are big-endian.
Responses begin with the usual one-byte status. Successful responses append
the indicated fields. Existing single-byte OPEN remains the private RQ form.

| Opcode | Request after opcode | Successful reply after status |
| --- | --- | --- |
| 9, OPEN with SRQ | SRQ number (4) | QP number (4) |
| 19, CREATE_SRQ | Depth (4), limit (4) | New session-local SRQ number (4) |
| 20, POST_SRQ | SRQ (4), WR ID (8), 1–32 entries of rkey (4), offset (8), length (4) | Empty |
| 21, MODIFY_SRQ | SRQ (4), limit (4) | Empty |
| 22, DESTROY_SRQ | SRQ (4) | Empty |
| 23, POLL_SRQ_LIMIT | SRQ (4) | Consumed one pending event (1, zero or one) |
| 24, FLUSH_RECV on a data QP | Empty | Number of private receives retired (1) |
| 25, POST_SRQ_BATCH on QP zero | SRQ (4), count (1), 1–64 records of WR ID (8), rkey (4), offset (8), length (4) | Empty |

`Client::post_srq_recv_batch` adds this operation in 0.6.0. The responder
validates every input and available pool capacity before appending in
FIFO order. A rejected request leaves the previous queue contents intact.
The RC adapter can therefore submit the same list by the scalar prefix
path on a definite work rejection, including BadOpcode from an older
peer. A transport failure never retries as a different operation.

A session has at most 16 shared queues. Depth is 1–64 and limit is
0–depth. A successful dequeue from limit to limit minus one queues one
event and disarms the limit. A zero limit disables future events. Rearming
does not erase a previously queued event. Every posted SGE must be locally
writable on the responder and authorized for remote write. An attached
QP rejects private receive posts. SEND and WRITE_WITH_IMM dequeue only on
successful execution. Pending receives pin memory until consumed, flushed
on their private QP or released by destroying an unattached SRQ. FLUSH_RECV
on an attached QP returns zero and preserves the pool.

Use the [C API](include/softverbs.h) for waiting on limits and batch CQ
events. The worker owns all transport activity. C limit waiters observe a
local mirror of successful receive consumption and require no polling RPC.
`sv_get_trace_json` synchronizes with the current submission and includes
the session transport counters. A failed asynchronous batch may already
have produced remote effects before the local result became unavailable.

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
length. A 16 KiB receive buffer preserves following frames and incomplete
prefixes and bodies across reads or deadlines. Datagrams are at most
1,240 bytes including the header. CRC32 covers bytes 0..36 and the payload.

| Bytes | Field |
| --- | --- |
| 0..4 | ASCII SRD2 |
| 4 | 0 for requester, 1 for responder, including ACKs |
| 5 | 0 for data, 1 for ACK |
| 6 | Low 7 bits carry width 1–32. Bit 7 is MORE. Ordinary messages use zero |
| 7 | Slot index below width, equal to sequence modulo width. Zero for ordinary messages |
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
initially reserves 4096 × width PSNs. Logical message `i` starts at
`base + 4096 × i`. A 4 MiB data operation with a 21-byte header needs at
most 3496 fragments. Advancing the ordered prefix past a MORE message
reserves one additional stride in each direction. A successor must use
the same slot with a start exactly one full window ahead. Unused PSNs
retire permanently. A mismatched width, index, MORE flag or old PSN cannot
replace the live slot. Use matching 0.3 peers for independent messages.
A full window may hold 32 × (4 MiB + 21) bytes per direction on one QP,
in addition to caller registrations, deferred inputs and overhead.

Only contiguous completed requests enter the verbs engine. Out-of-order
complete requests are acknowledged while awaiting earlier operations.
Responses use individual timers and retain immutable data until acknowledged.
A matching replacement confirms delivery of its own slot's previous reply.
The client combines the ACK with this replacement for a one-fragment,
in-order response when the next request fits one fragment and credit remains.
A lost replacement triggers retry, and the old image is re-ACKed on receipt.
Final slots, gaps and segmented responses retain explicit ACKs. A different
slot cannot release a missing response. Timeout for a stalled ordered prefix
is 15 seconds from the most recent forward progress. A subsequent ordinary
message or new list can retire the prior list only after all replies have
been processed.

With independent width one, a data message has both credits even at the
controller floor. In-order intermediate fragments can share one cumulative
ACK per pair. Reordering, gap closure and duplicates trigger immediate ACKs.
The final reply is acknowledged even for odd fragment counts. Multi-slot
windows keep the per-fragment policy because another message may own the
second credit. Ordinary requests are unaffected.

The receive window accepts out-of-order fragments once. A contiguous prefix
advances the window. The sender releases the acknowledged prefix and skips
selectively acknowledged slots when individual timers expire. Initial timeout
is 8 ms, doubling to a 512 ms cap, with at most eight retries. OS scheduling can
delay wakeups. The receiver executes only a completely reassembled request.
Within an epoch, (QP, starting PSN) identifies a message. The receiver rejects
older starts before dispatch, even after clearing a reply. The outstanding
reply retains the original READ snapshots, CAS and FAA old values and statuses
until acknowledged or superseded by a validated successor in the same slot. A reply implicitly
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

## Data messages inherited from version 0.2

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
