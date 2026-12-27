// SPDX-License-Identifier: MIT OR Apache-2.0
//! Independent messages, each with its own wire sequence, reply and timer.
//! Every cycle has the same 3 data/READ pairs and 2 atomic WRs as pipeline.
//! Keep the next phase in the same submit list. Drain the receive CQ only
//! at a genuine resource boundary, never after filling one window.
use super::*;
use soft_rdma_core::{
    WorkRequest,
    verbs::{DEPTH, MAX_MR},
};

const PAIRS: usize = 3;
const WR_PER_CYCLE: usize = 8;
const OPERATIONS: [Opcode; PAIRS] = [RdmaWrite, Send, RdmaWriteWithImm];

// At most 64 receive credits, 96 MiB in disjoint, verifiable READ results,
// 8 MiB in immutable write sources and at most 32 MiB at the responder.
// Even at 4 MiB this admits 64 independent WRs, twice the largest QD.
fn capacity(bytes: usize) -> usize {
    (DEPTH / 2).min((96 << 20) / (bytes * PAIRS))
}

impl Case<'_> {
    fn every(&self) -> usize {
        self.opts.large_every.unwrap_or(2)
    }
    fn pair_len(&self, pair: usize) -> usize {
        match self.opts.small {
            Some(small) if !pair.is_multiple_of(self.every()) => small,
            _ => self.bytes,
        }
    }
}

// Classify before sorting the aggregate latency series. A pair consists of
// the original operation and its matching READ. Exclude the atomic samples.
pub(super) fn mix_summary(case: &Case<'_>, samples: &[u64]) -> String {
    let mut large = Vec::new();
    let mut small = Vec::new();
    for (i, cycle) in samples.as_chunks::<WR_PER_CYCLE>().0.iter().enumerate() {
        for (j, times) in cycle[..PAIRS * 2].as_chunks::<2>().0.iter().enumerate() {
            let group = if case.pair_len(i * PAIRS + j) == case.bytes {
                &mut large
            } else {
                &mut small
            };
            group.extend_from_slice(times);
        }
    }
    let summarize = |group: &mut [u64]| {
        group.sort_unstable();
        let n = group.len();
        let p = |k: usize| {
            if n == 0 {
                0.0
            } else {
                group[(n * k).div_ceil(1000) - 1] as f64 / 1000.0
            }
        };
        (n / 2, p(990), p(999))
    };
    let (lp, l99, l999) = summarize(&mut large);
    let (sp, s99, s999) = summarize(&mut small);
    format!(
        r#","large_every":{},"large_pairs":{lp},"small_pairs":{sp},"large_p99_us":{l99:.3},"large_p99_9_us":{l999:.3},"small_p99_us":{s99:.3},"small_p99_9_us":{s999:.3}"#,
        case.every()
    )
}

struct Buffers {
    source: MemoryRegion,
    stride: usize,
    layout: Vec<(usize, usize)>,
    data: Vec<u8>,
    poisoned: Vec<u8>,
    reads: Vec<MemoryRegion>,
    remote: Vec<u32>,
    words: MemoryRegion,
    remote_words: u32,
    model: Vec<u64>,
}

impl Buffers {
    fn new(c: &Client, memory: &mut Registry, bytes: usize, qd: usize) -> io::Result<Self> {
        let cycles = capacity(bytes);
        let pairs = cycles * PAIRS;
        // Wide payloads can overlap within one immutable source bank. The
        // actual write and reply images on the wire still carry every byte.
        let stride = bytes.min((MAX_MR - bytes) / (pairs - 1));
        let src = bytes + stride * (pairs - 1);
        let source = memory
            .register(src as u32, Access::LOCAL_WRITE)
            .map_err(status)?;
        let mut reads = Vec::with_capacity(pairs);
        for _ in 0..pairs {
            reads.push(
                memory
                    .register(bytes as u32, Access::LOCAL_WRITE)
                    .map_err(status)?,
            );
        }
        let words = memory
            .register((cycles * 2).max(qd) as u32 * 8, Access::LOCAL_WRITE)
            .map_err(status)?;
        let mut remote = Vec::with_capacity(cycles);
        for _ in 0..cycles {
            remote.push(c.register(bytes as u32, Access::ALL)?.rkey);
        }
        let remote_words = c.register((qd * 8 + 1) as u32, Access::ALL)?.rkey;
        Ok(Self {
            source,
            stride,
            layout: Vec::with_capacity(pairs),
            data: vec![0; src],
            poisoned: vec![0x5a; bytes],
            reads,
            remote,
            words,
            remote_words,
            model: vec![0; qd],
        })
    }
    fn close(self, c: &Client, memory: &mut Registry) -> io::Result<()> {
        for key in self.remote {
            c.deregister(key)?;
        }
        c.deregister(self.remote_words)?;
        for mr in self.reads.into_iter().chain([self.source, self.words]) {
            memory.deregister(mr).map_err(status)?;
        }
        check(memory.allocated() == (0, 0), "live local MR")
    }
    fn prepare(
        &mut self,
        memory: &mut Registry,
        case: Case<'_>,
        base: usize,
        cycles: usize,
    ) -> io::Result<()> {
        // Pack short messages contiguously. A short-only submission touches
        // just cycles * 3 * max(8, small) bytes of the immutable source bank.
        self.layout.clear();
        let mut n = 0;
        for i in 0..cycles * PAIRS {
            let len = case.pair_len(base * PAIRS + i);
            self.layout.push((n, len));
            n += len.max(8);
        }
        if n > self.data.len() {
            // Dense, very wide transfers use overlapping read-only slices.
            n = 0;
            for (i, (pos, len)) in self.layout.iter_mut().enumerate() {
                *pos = i * self.stride;
                n = n.max(*pos + (*len).max(8));
            }
        }
        let mut seed = (base as u64 + 1).wrapping_mul(0x9e3779b97f4a7c15);
        for byte in &mut self.data[..n] {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            *byte = (seed >> 56) as u8;
        }
        for (i, &(pos, _)) in self.layout.iter().enumerate() {
            self.data[pos..pos + 8].copy_from_slice(&((base * PAIRS + i) as u64).to_le_bytes());
            // Even a one-byte small package must differ from the poison.
            self.data[pos] |= 0x80;
        }
        // A bank spans up to 8 MiB. Even local staging is subject to
        // the per-call 4 MiB limit, independent of the registration size.
        for (i, part) in self.data[..n].chunks(MAX_TRANSFER).enumerate() {
            memory
                .scatter(
                    &[self
                        .source
                        .sge((i * MAX_TRANSFER) as u64, part.len() as u32)],
                    part,
                )
                .map_err(status)?;
        }
        Ok(())
    }
}

struct Submission {
    work: Vec<WorkRequest>,
    receives: Vec<(u64, RemoteSge)>,
    expected: Vec<u8>,
    cas_miss: usize,
}
impl Submission {
    fn new(cycles: usize) -> Self {
        Self {
            work: Vec::with_capacity(cycles * WR_PER_CYCLE),
            receives: Vec::with_capacity(cycles * 2),
            expected: Vec::with_capacity(cycles * 16),
            cas_miss: 0,
        }
    }
    fn prepare(
        &mut self,
        memory: &mut Registry,
        buf: &mut Buffers,
        case: Case<'_>,
        base: usize,
        cycles: usize,
    ) -> io::Result<()> {
        self.work.clear();
        self.receives.clear();
        self.expected.clear();
        buf.prepare(memory, case, base, cycles)?;
        for i in 0..cycles {
            let round = base + i;
            let mut id = (round * WR_PER_CYCLE) as u64;
            for (k, op) in OPERATIONS.into_iter().enumerate() {
                let position = i * PAIRS + k;
                let (offset, n) = buf.layout[position];
                let mut update = buf.source.request(id + 1, op, n as u32);
                update.local_offset = offset as u64;
                update.rkey = buf.remote[i];
                if op == Send {
                    self.receives.push((
                        update.id,
                        RemoteSge {
                            rkey: update.rkey,
                            offset: 0,
                            len: n as u32,
                        },
                    ));
                } else if op == RdmaWriteWithImm {
                    update.immediate = (update.id as u32).wrapping_mul(0x85ebca6b);
                    // Receiving the immediate consumes a credit, and must
                    // never redirect the data into this one-byte sentinel.
                    self.receives.push((
                        update.id,
                        RemoteSge {
                            rkey: buf.remote_words,
                            offset: (case.qd * 8) as u64,
                            len: 1,
                        },
                    ));
                }
                let dest = buf.reads[position];
                memory
                    .scatter(&[dest.sge(0, n as u32)], &buf.poisoned[..n])
                    .map_err(status)?;
                let mut read = dest.request(id + 2, RdmaRead, n as u32);
                read.rkey = update.rkey;
                self.work.extend([update, read]);
                id += 2;
            }
            let slot = round % case.qd;
            let word = &mut buf.model[slot];
            for op in [AtomicFetchAndAdd, AtomicCmpAndSwp] {
                id += 1;
                let mut wr = buf.words.request(id, op, 8);
                wr.local_offset = self.expected.len() as u64;
                wr.rkey = buf.remote_words;
                wr.remote_offset = slot as u64 * 8;
                self.expected.extend_from_slice(&word.to_le_bytes());
                if op == AtomicFetchAndAdd {
                    wr.compare_add = id.wrapping_mul(0x9e3779b97f4a7c15);
                    *word = word.wrapping_add(wr.compare_add);
                } else {
                    wr.compare_add = *word;
                    wr.swap = id.rotate_left(39) ^ 0xd1b54a32d192ed03;
                    if (round / case.qd + slot) % 4 == 3 {
                        wr.compare_add ^= 1;
                        self.cas_miss += 1;
                    } else {
                        *word = wr.swap;
                    }
                }
                self.work.push(wr);
            }
        }
        self.expected.iter_mut().for_each(|b| *b = !*b);
        memory
            .scatter(
                &[buf.words.sge(0, self.expected.len() as u32)],
                &self.expected,
            )
            .map_err(status)?;
        self.expected.iter_mut().for_each(|b| *b = !*b);
        Ok(())
    }

    fn verify(&self, memory: &Registry, buf: &Buffers, q: &mut Queue) -> io::Result<usize> {
        let recv = q.poll_cq_batch(DEPTH)?;
        check(
            recv.len() == self.receives.len(),
            "missing or duplicate receive",
        )?;
        let mut rx = recv.iter();
        let mut verified = self.expected.len();
        for chunk in self.work.as_chunks::<WR_PER_CYCLE>().0 {
            for [update, read] in chunk[..PAIRS * 2].as_chunks::<2>().0 {
                let start = update.local_offset as usize;
                let dst = Sge {
                    lkey: read.lkey,
                    offset: 0,
                    len: read.len,
                };
                let output = memory.gather(&[dst]).map_err(status)?;
                check(
                    output == buf.data[start..start + read.len as usize],
                    "payload readback mismatch",
                )?;
                verified += output.len();
                if matches!(update.opcode, Send | RdmaWriteWithImm) {
                    verify_completion(
                        rx.next().ok_or(io::ErrorKind::InvalidData)?,
                        update.id,
                        Recv,
                        update.len,
                        (update.opcode == RdmaWriteWithImm).then_some(update.immediate),
                    )?;
                }
            }
        }
        check(rx.next().is_none(), "unexpected receive CQE")?;
        let words = memory
            .gather(&[buf.words.sge(0, self.expected.len() as u32)])
            .map_err(status)?;
        check(words == self.expected, "atomic old value mismatch")?;
        Ok(verified)
    }
}

pub(super) fn execute(case: Case<'_>, client: &Client, q: &mut Queue) -> io::Result<Outcome> {
    let mut memory = Registry::default();
    let mut buffers = Buffers::new(client, &mut memory, case.bytes, case.qd)?;
    let max = buffers.remote.len();
    let mut submission = Submission::new(max);
    let mut samples = Samples::new();
    let total = case.count / WR_PER_CYCLE;
    let mut checked = 0;
    let mut refills = 0;
    let start = Instant::now();
    for base in (0..total).step_by(max) {
        let cycles = (total - base).min(max);
        submission.prepare(&mut memory, &mut buffers, case, base, cycles)?;
        q.post_recv_batch(&submission.receives)?;
        let list = &submission.work;
        let completions = q.post_send_sliding(&mut memory, list, case.qd)?;
        check(
            completions.len() == list.len(),
            "missing independent completion",
        )?;
        refills += list.len().saturating_sub(case.qd);
        for (result, wr) in completions.iter().zip(list) {
            verify_completion(&result.completion, wr.id, wr.opcode, wr.len, None)?;
            for ix in [0, index(wr.opcode)] {
                samples.nanos[ix].push(result.elapsed.as_nanos() as u64);
                samples.bytes[ix] += wr.len as usize;
            }
        }
        // Every complete submission contains all six opcode classes.
        for count in &mut samples.batches {
            *count += 1;
        }
        checked += submission.verify(&memory, &buffers, q)?;
    }
    let elapsed = start.elapsed();
    let pairs = total * PAIRS;
    let large = if case.opts.small.is_some() {
        pairs.div_ceil(case.every())
    } else {
        pairs
    };
    let data_bytes = large * case.bytes + (pairs - large) * case.opts.small.unwrap_or(case.bytes);
    let atomics = total * 16;
    check(
        samples.bytes[0] == data_bytes * 2 + atomics && checked == data_bytes + atomics,
        "mixed-byte accounting mismatch",
    )?;
    let mut read = buffers
        .words
        .request(case.count as u64 + 1, RdmaRead, (case.qd * 8) as u32);
    read.rkey = buffers.remote_words;
    let sg = [buffers.words.sge(0, read.len)];
    let wc = q.submit(&mut memory, read, &sg)?;
    verify_completion(&wc, read.id, RdmaRead, read.len, None)?;
    let words = memory.gather(&sg).map_err(status)?;
    check(
        words
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(u64::from_le_bytes)
            .eq(buffers.model.iter().copied()),
        "atomic final word mismatch",
    )?;
    buffers.close(client, &mut memory)?;
    Ok(Outcome {
        samples,
        elapsed,
        checked,
        cas_miss: submission.cas_miss,
        refills,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn enough_space_for_more_than_one_max_depth_window() {
        for n in [8, 257, 65536, 1 << 20, MAX_TRANSFER] {
            let cycles = capacity(n);
            assert!(cycles * WR_PER_CYCLE > v2::MAX_INFLIGHT);
            assert!(cycles * 2 <= DEPTH);
            assert!(cycles * PAIRS * n <= 96 << 20);
        }
    }
}
