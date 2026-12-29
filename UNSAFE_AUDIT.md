<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# Concurrent ownership and Rust boundary checks

This record covers the 0.3.0 tree at `0f02f7f4a61b2ef59a194c5e56e2a8b1b144ee09`. It assumes the documented two cooperating participants for each shared mapping, valid C allocations and an available OS transport. The checks exercise ordering, release and ownership under the documented contract.

## 0.6.0 Windows TCP readiness

[The stream adapter](soft-rdma-net/src/v2/transport.rs) gives one worker
exclusive ownership of each Windows TCP stream after the handshake.
[WSAEventSelect](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsaeventselect)
sets nonblocking mode and registers `FD_READ | FD_CLOSE` with one owned
event. Registration failure drops the event immediately. Destruction
disassociates the socket while both handles are live. The socket then
drops before the single `WSACloseEvent` call. No waiter can outlive the
exclusive receive or own a separate copy of the event.

[WSAWaitForMultipleEvents](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsawaitformultipleevents)
receives the address of one live handle and a bounded non-alertable wait.
[WSAEnumNetworkEvents](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsaenumnetworkevents)
uses the registered event and a local record to consume notifications
and reset the signal atomically. No data buffer is loaned to the wait.
Cached read errors and clean half-close notifications survive a deadline
and complete buffered tail frames. Actual receive failures, including
error 997, end the read path without resubmission.

Writes that encounter backpressure borrow the socket for one bounded
`WSAPoll` call with a single initialized local descriptor. Winsock errors
are read on the calling thread immediately on failure. A partial failed
frame prevents subsequent submission or reception on that stream.

[Contract tests](soft-rdma-net/src/v2/transport/event_tests.rs) script
notification order, partial data, deadlines and terminal precedence.
The Windows suite exercises real event clearing, rearming, fragmented
input and reverse writes after half-close. A separate process measures
handle counts across 128 connection lifetimes after eight warm-ups.

## 0.6.0 linked lists

The [linked submission planner](softverbs-ffi/src/ibv/submit/batch.rs)
borrows initialized caller descriptors and captures checked MR spans.
It never retains the list nodes after posting returns. The C contract
keeps the actual receive ranges live while posted. Traversal stops at
the declared queue limit even for a cyclic list. Descriptors and payloads
must reside in valid application storage. Timed C++ waiters use the same
C ownership rules. The [TCP adapter test](softverbs-ffi/src/ibv/completions/batch.rs)
keeps independent arrays alive through all post, poll and cleanup calls.

## 0.5.0 additions

Two narrowly scoped byte-to-atomic views are used in
[the mapped endpoint](soft-rdma-shm/src/lib.rs) and the
[SRD2 responder](soft-rdma-net/src/v2/protocol.rs). Both issue a native
operation only on a validated eight-byte word. Compile-time alignment
checks cover mapped slot offsets and stride. The registry ensures
eight-byte base alignment on initial allocation and every clone.
The reference remains local to a single operation, with an exclusive MR
borrow or the mapping lock held until it returns. Byte-oriented readers
and writers use the same ownership boundary. No pointer from a C work
request is reinterpreted as an atomic object.

The inventory and numeric evidence below refer to the earlier revision
identified in the introduction.

## Model and production checks

The [integration suite](soft-rdma-shm/tests/concurrency.rs) combines a bounded, deterministic enumerator with independent runs on the production types. The enumerator models a capacity of two and five frames starting at cursor `u32::MAX - 2`. Each participant checks a cursor, copies one slot and publishes its cursor. An acquire can observe a previous release or a newer one. Repeated observations with no state change are collapsed. The producer can close after its last publication, including before the final consumer copy. Each step checks capacity, exclusive slot reuse, sequence order and eventual drain. Monotone observation and fair progress are explicit assumptions. Weak-memory compiler transformations and an indefinite sequence of identical stale reads are outside this model.

| Case | Measured result on Linux |
| --- | --- |
| Bounded model | 127 distinct states, 1,118,040 complete paths. Both counts are regression assertions. |
| Two live Channel endpoints | 256 rounds of 64 messages per side. 32,768 verified 32-byte frames. |
| Attachment and peer shutdown | Eight entrants compete for one peer. One succeeds. All 64 pending records arrive before EOF. A subsequent send reports BrokenPipe. |
| Production shared CQ | Four producers submit 8,192 completions into depth eight. One waiter verifies per-producer FIFO order. 16,384 registration keys are distinct and nonzero. |

The real mailbox retains its 64-entry SPSC layout. The owner of a `Channel` serializes calls through a mutable reference. A producer checks the released head, writes its own slot and release-stores the tail. A consumer checks the published tail before copying and release-stores the head only after reading. When the mailbox is full the channel may discard a frame and rely on SRD2 recovery. The duplex test synchronizes after both peers have drained a full round, so an intentional overflow cannot obscure an ordering error. A close publishes the closed flag and wakes the peer. Receive drains published frames before returning EOF.

The Linux attachment claim uses an atomic retire state. A delayed opener must fail after retirement. A newly created mapping with the same name has its own claim. The existing `opening_a_retired_mapping_cannot_claim_or_remove_a_reused_name` test exercises the delayed-open schedule. The native Windows branch uses named events and kernel handle ownership.

### Checked atomic updates

- [soft-rdma-core/src/lib.rs](soft-rdma-core/src/lib.rs) allocates PD, local and remote identities with a relaxed `AtomicU32::try_update` and checked increment. Its only job is uniqueness. A registry or queue lock supplies publication. The concurrent CQ test collects every exposed key without assuming contiguous assignment.
- [softverbs-ffi/src/lib.rs](softverbs-ffi/src/lib.rs) uses a separate relaxed 64-bit checked counter for opaque handles. The FFI directory and context locks publish the records. The existing four-producer test checks shared CQ delivery and the resulting remote word. Integer exhaustion has different API contracts in the two allocators. The core's internal id requires capacity, while the C path returns a queue-full error.

## Rust ownership inventory

Line numbers identify every explicit Rust `unsafe { ... }` block at the revision above. A means a native ABI boundary. B means an ownership or publication contract outside the Rust type system. C means a test-only call with fixture-owned storage. Every listed block currently needs a native call, a raw representation or an unsafe callee. This pass leaves the production data path unchanged. Function-pointer types and attributes such as `#[unsafe(no_mangle)]` are excluded from the block count.

| Rust source | Class and block start lines | Required lifetime or ordering |
| --- | --- | --- |
| `soft-rdma-shm/src/ring.rs` | B 38, 50 | One writer and reader. Slot access follows the opposite side's release. The entry is Copy. |
| `soft-rdma-shm/src/lib.rs` | B 59, 69, 143 | The owner publishes a descriptor once. Payload mutation is guarded by the cross-process busy flag until the guard drops. |
| `soft-rdma-shm/src/linux.rs` | A 19, 43, 92, 108, 132. B 88 | The mapping outlives view references and futex waits. The owning endpoint releases OS resources once. |
| `soft-rdma-shm/src/windows.rs` | A 21, 44, 82, 95, 104. B 78 | The mapped view and the associated wake event outlive each call. |
| `soft-rdma-net/src/rio.rs` | A 59, 79, 159, 238, 242, 253, 259, 292, 310, 322, 341, 387. B 208 | The CQ and its event precede posting. Stable registered buffers stay live until dequeue or controlled retirement. The copy reads only the completed slot. |
| `soft-rdma-bench/src/idle.rs` | A 22 | Query the calling thread's clock into local output storage. |
| `soft-rdma-bench/src/stress/process.rs` | A 428, 436 | Process identity and an owned process handle delimit the accounting interval. |
| `soft-rdma-bench/src/stress/resources.rs` | A 38. B 17, 27 | Preserve the exact allocation layout and System ownership. Account only successful allocations. |
| `softverbs-ffi/src/lib.rs` | B 167, 174, 180, 193, 199, 205, 211, 218, 226, 237, 247, 275, 294, 303, 309, 330, 360, 381, 396, 402, 409, 427, 436, 443, 460, 475, 496, 507 | Callers provide valid nonoverlapping arrays for the full call. Conversion checks counts and alignment. Output slots remain live through return. |
| `softverbs-ffi/src/transport.rs` | B 105 | The inline name array remains part of the borrowed configuration throughout decoding. |
| `softverbs-ffi/src/ibv.rs` | A 55. B 211, 225, 284, 425, 480 | Thread-local error slot, exactly paired list allocation and release, and stable C descriptors. |
| `softverbs-ffi/src/ibv/submit.rs` | B 44, 68, 75, 154, 195, 212, 218, 371, 378, 389, 404 | Registered application ranges remain allocated and exclusively accessible until completion. Descriptor chains stay live through posting. The opcode determines the union member. |
| `softverbs-ffi/src/ibv/completions.rs` | B 171, 184, 215. C 299 | Delivered events hold their CQs through acknowledgement. A caller supplies distinct output slots and a live completion array. |
| `softverbs-ffi/src/tests.rs` | C 70, 130, 141, 170, 175, 196, 222, 276 | Test frames own the arrays across all calls and join workers before releasing shared contexts. |

The inventory covers 94 explicit blocks. The zero-layout contract belongs to the two shared-memory representations. The mailbox and alias layout are zero-initializable and mutate only through their synchronization protocols. Moving a Channel transfers its sole endpoint. The adapter state uses a per-context mutex and the application retains its registered allocations. The benchmark allocator preserves the System allocator contract. Unsafe function declarations in these files carry the same per-call lifetime requirements as the block groups above.

## Reproduction and limits

Run these commands in a clean checkout of the revision above with the locked packages available locally.

```sh
export CARGO_BUILD_JOBS=2
cargo fmt --all --check
cargo test --workspace --offline --locked
cargo test --offline --locked -p soft-rdma-shm --test concurrency --release -- --nocapture --test-threads=1
cargo clippy --workspace --all-targets --offline --locked -- -D warnings
cargo clippy --workspace --all-targets --offline --locked --target x86_64-pc-windows-gnu -- -D warnings
cargo test --offline --locked -p soft-rdma-shm --test concurrency --target x86_64-pc-windows-gnu --release --no-run
```

The full Linux run passed 91 tests, including the four new tests. Both Clippy targets and the formatting check passed. The release concurrency executable passed 32 additional runs under the test runner's default parallelism. Windows compilation passed. The Windows run is tracked separately from these Linux measurements.

Loom was not run. The local registry cache contained zero Loom packages. Miri was not run. The installed toolchains had no nightly and `cargo miri --version --offline --locked` reported that the component was unavailable. The bounded model covers the listed transitions only. It cannot establish full memory-model coverage or prove all unsafe operations correct.
