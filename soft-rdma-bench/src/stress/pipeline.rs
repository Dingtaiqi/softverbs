//! Same workload for a coalesced batch and independent, ordered requests on one QP.
use super::*;
use Opcode::*;
use soft_rdma_core::WorkCompletion;

const PHASES: [Opcode; 8] = [
    RdmaWrite,
    RdmaRead,
    Send,
    RdmaRead,
    RdmaWriteWithImm,
    RdmaRead,
    AtomicFetchAndAdd,
    AtomicCmpAndSwp,
];
const LABELS: [&str; 7] = ["mixed", "write", "read", "send", "write_imm", "faa", "cas"];

fn index(op: Opcode) -> usize {
    match op {
        RdmaWrite => 1,
        RdmaRead => 2,
        Send => 3,
        RdmaWriteWithImm => 4,
        AtomicFetchAndAdd => 5,
        AtomicCmpAndSwp => 6,
        Recv => unreachable!(),
    }
}

struct Samples {
    // Aggregation repeats one reply-barrier time. Independent messages use
    // their individual send-to-scatter durations from the worker.
    nanos: [Vec<u64>; 7],
    bytes: [usize; 7],
    batches: [usize; 7],
    errors: [usize; 7],
}
impl Samples {
    fn new() -> Self {
        Self {
            nanos: std::array::from_fn(|_| Vec::new()),
            bytes: [0; 7],
            batches: [0; 7],
            errors: [0; 7],
        }
    }
    fn record(&mut self, op: Opcode, count: usize, bytes: usize, time: Duration) {
        for i in [0, index(op)] {
            self.nanos[i].extend(std::iter::repeat_n(time.as_nanos() as u64, count));
            self.bytes[i] += count * bytes;
            self.batches[i] += 1;
        }
    }
    fn record_inflight(&mut self, op: Opcode, n: usize, results: &[v2::TimedCompletion]) {
        for i in [0, index(op)] {
            self.nanos[i].extend(results.iter().map(|r| r.elapsed.as_nanos() as u64));
            self.bytes[i] += n * results.len();
            self.batches[i] += 1;
        }
    }
    fn check_statuses(&mut self, op: Opcode, wcs: impl Iterator<Item = Status>) -> io::Result<()> {
        let errors = wcs.filter(|&s| s != Status::Success).count();
        self.errors[0] += errors;
        self.errors[index(op)] += errors;
        if errors != 0 {
            return Err(io::Error::other(format!(
                "opcode={op:?} window_errors={errors} errors={}",
                self.errors[0]
            )));
        }
        Ok(())
    }
    fn report(&mut self, mode: &str, backend: &str, qd: usize, elapsed: Duration, peak: usize) {
        let seconds = elapsed.as_secs_f64();
        let groups = if mode == "inflight" {
            "windows"
        } else {
            "batches"
        };
        println!(
            "backend,mode,qps,qd,peak_inflight,opcode,iterations,{groups},bytes,seconds,p50_us,p95_us,p99_us,p99_9_us,max_us,ops_s,MB_s,errors"
        );
        for (i, label) in LABELS.iter().enumerate() {
            let samples = &mut self.nanos[i];
            samples.sort_unstable();
            let n = samples.len();
            let rank = |k: usize| samples[(k * n).div_ceil(1000) - 1] as f64 / 1000.;
            println!(
                "{backend},{mode},1,{qd},{peak},{label},{n},{},{},{seconds:.6},{:.3},{:.3},{:.3},{:.3},{:.3},{:.2},{:.3},{}",
                self.batches[i],
                self.bytes[i],
                rank(500),
                rank(950),
                rank(990),
                rank(999),
                rank(1000),
                n as f64 / seconds,
                self.bytes[i] as f64 / seconds / 1e6,
                self.errors[i]
            );
        }
    }
}

fn verify_completion(
    wc: &WorkCompletion,
    id: u64,
    op: Opcode,
    n: u32,
    imm: Option<u32>,
) -> io::Result<()> {
    if *wc
        != (WorkCompletion {
            id,
            opcode: op,
            status: Status::Success,
            bytes: n,
            immediate: imm,
        })
    {
        return Err(io::Error::other(format!(
            "expected id={id} op={op:?} bytes={n} imm={imm:?}, got {wc:?}"
        )));
    }
    Ok(())
}

fn run(
    mode: &str,
    backend: &str,
    count: usize,
    qd: usize,
    bytes: usize,
    report: bool,
) -> io::Result<()> {
    let (peer, client) = Peer::connect(backend, false, None)?;
    let mut q = client.open()?;
    let mut reg = Registry::default();
    let local = reg
        .register((qd * bytes) as u32, Access::LOCAL_WRITE)
        .map_err(status)?;
    let atomic_base = (qd * bytes).next_multiple_of(8);
    let remote = client.register((atomic_base + 8 * qd + 1) as u32, Access::ALL)?;
    let mut model = vec![0u64; qd];
    let mut data = vec![0; qd * bytes];
    let mut samples = Samples::new();
    let mut wrs = Vec::with_capacity(qd);
    let mut receives = Vec::with_capacity(qd);
    let mut expected = Vec::with_capacity(qd);
    let mut counts = [0usize; 7];
    let mut id = 0u64;
    let mut cas_miss = 0;
    let mut checked = 0usize;
    let mut round = 0;
    let start = Instant::now();
    while id < count as u64 {
        // Every slot goes through all eight phases, even in the final short burst.
        let width = qd.min((count - id as usize) / PHASES.len());
        for op in PHASES {
            let n = if op.is_atomic() { 8 } else { bytes };
            let total = n * width;
            let local_sg = [local.sge(0, total as u32)];
            wrs.clear();
            receives.clear();
            expected.clear();
            for (j, word) in model.iter_mut().take(width).enumerate() {
                id += 1;
                let mut wr = local.request(id, op, n as u32);
                wr.rkey = remote.rkey;
                wr.local_offset = (j * n) as u64;
                wr.remote_offset = if op.is_atomic() {
                    (atomic_base + 8 * j) as u64
                } else {
                    wr.local_offset
                };
                if op.is_atomic() {
                    expected.push(*word);
                    if op == AtomicFetchAndAdd {
                        wr.compare_add = id.wrapping_mul(0x9e3779b97f4a7c15);
                        *word = word.wrapping_add(wr.compare_add);
                    } else {
                        wr.compare_add = *word;
                        wr.swap = id.rotate_left(39) ^ 0xd1b54a32d192ed03;
                        if (round + j) % 4 == 3 {
                            wr.compare_add ^= 1;
                            cas_miss += 1;
                        } else {
                            *word = wr.swap;
                        }
                    }
                } else if op != RdmaRead {
                    let mut seed = id.wrapping_mul(0x9e3779b97f4a7c15);
                    for b in &mut data[j * n..(j + 1) * n] {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        *b = (seed >> 56) as u8;
                    }
                }
                if matches!(op, Send | RdmaWriteWithImm) {
                    let mut sg = RemoteSge {
                        rkey: remote.rkey,
                        offset: wr.remote_offset,
                        len: n as u32,
                    };
                    if op == RdmaWriteWithImm {
                        wr.immediate = (id as u32).wrapping_mul(0x85ebca6b);
                        // The receive provides a credit, never the write target.
                        sg.offset = (atomic_base + 8 * qd) as u64;
                        sg.len = 1;
                    }
                    receives.push((id, sg));
                }
                wrs.push(wr);
            }
            if op.returns_data() {
                // Poison all destinations before the timed issue.
                for b in &mut data[..total] {
                    *b = !*b;
                }
                reg.scatter(&local_sg, &data[..total]).map_err(status)?;
                for b in &mut data[..total] {
                    *b = !*b;
                }
            } else {
                reg.scatter(&local_sg, &data[..total]).map_err(status)?;
            }
            if !receives.is_empty() {
                q.post_recv_batch(&receives)?;
            }
            if mode == "inflight" {
                let results = q.post_send_inflight(&mut reg, &wrs)?;
                samples.record_inflight(op, n, &results);
                check(results.len() == width, "missing independent completion")?;
                samples.check_statuses(op, results.iter().map(|r| r.completion.status))?;
                for (r, wr) in results.iter().zip(&wrs) {
                    verify_completion(&r.completion, wr.id, op, n as u32, None)?;
                }
            } else {
                let sent = Instant::now();
                let completions = q.post_send_batch(&mut reg, &wrs)?;
                samples.record(op, width, n, sent.elapsed());
                check(completions.len() == width, "missing send completion")?;
                samples.check_statuses(op, completions.iter().map(|wc| wc.status))?;
                for (wc, wr) in completions.iter().zip(&wrs) {
                    verify_completion(wc, wr.id, op, n as u32, None)?;
                }
            }
            counts[index(op)] += width;
            if op.returns_data() {
                let result = reg.gather(&local_sg).map_err(status)?;
                if op.is_atomic() {
                    let actual = result
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .copied()
                        .map(u64::from_le_bytes);
                    check(
                        actual.eq(expected.iter().copied()),
                        "atomic old value mismatch",
                    )?;
                } else {
                    check(result == data[..total], "payload readback mismatch")?;
                }
                checked += total;
            }
            if !receives.is_empty() {
                let completions = q.poll_cq_batch(64)?;
                check(completions.len() == width, "missing or duplicate receive")?;
                for (wc, wr) in completions.iter().zip(&wrs) {
                    verify_completion(
                        wc,
                        wr.id,
                        Recv,
                        n as u32,
                        (op == RdmaWriteWithImm).then_some(wr.immediate),
                    )?;
                }
            }
        }
        round += 1;
    }
    let elapsed = start.elapsed();
    // This independent read is outside both the requested count and timer.
    let mut read = local.request(id + 1, RdmaRead, (qd * 8) as u32);
    read.remote_offset = atomic_base as u64;
    read.rkey = remote.rkey;
    let sg = [local.sge(0, read.len)];
    let wc = q.submit(&mut reg, read, &sg)?;
    verify_completion(&wc, id + 1, RdmaRead, read.len, None)?;
    let final_bytes = reg.gather(&sg).map_err(status)?;
    check(
        final_bytes
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(u64::from_le_bytes)
            .eq(model),
        "atomic final word mismatch",
    )?;
    check(q.poll_cq_batch(64)?.is_empty(), "undrained receive CQ")?;
    q.close()?;
    client.deregister(remote.rkey)?;
    reg.deregister(local).map_err(status)?;
    check(reg.allocated() == (0, 0), "live local MR")?;
    drop(q);
    let stats = client.finish()?;
    let peak = if mode == "inflight" {
        check(
            stats.batches == 0
                && stats.inflight_windows == samples.batches[0] as u64
                && stats.inflight_requests == count as u64,
            "wrong independent request count",
        )?;
        stats.peak_inflight
    } else {
        check(
            stats.inflight_requests == 0 && stats.batches == samples.batches[0] as u64,
            "wrong batch count",
        )?;
        stats.peak_batch
    };
    check(
        stats.operations == count as u64 + 1
            && stats.receives == count as u64 / 4
            && stats.peak_pending == 1
            && peak == qd,
        "client depth or completion totals",
    )?;
    peer.verify(&stats, report)?;
    resources::released()?;
    if report {
        eprintln!(
            "parent_pid={} client={stats:?} qps=1 peak_inflight={} measured={count} verification_reads=1 verified_bytes={checked} readbacks={} send={} imm={} faa={} cas={} cas_miss={cas_miss} final_words={qd} errors={}",
            std::process::id(),
            peak,
            counts[2],
            counts[3],
            counts[4],
            counts[5],
            counts[6],
            samples.errors[0]
        );
        samples.report(mode, backend, qd, elapsed, peak);
    }
    Ok(())
}

pub(crate) fn pipeline(
    mode: &str,
    backend: &str,
    count: &str,
    depth: &str,
    rest: &[&str],
) -> io::Result<()> {
    let count: usize = parse(count)?;
    let qd: usize = parse(depth)?;
    let bytes: usize = parse(rest.first().unwrap_or(&"64"))?;
    check(
        rest.len() <= 1
            && matches!(qd, 1 | 8 | 16 | 32)
            && (8 * qd..=10_000_000).contains(&count)
            && count.is_multiple_of(8)
            && (8..=65536).contains(&bytes),
        "expected QD 1/8/16/32, COUNT a multiple of 8 from 8*QD to 10000000, BYTES 8..65536",
    )?;
    run(mode, backend, 16 * qd, qd, bytes, false)?;
    resources::measure(|| run(mode, backend, count, qd, bytes, true))
}
