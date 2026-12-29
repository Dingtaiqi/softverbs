//! Same workload for a coalesced batch and independent, ordered requests on one QP.
mod sliding;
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
    fn report(
        &mut self,
        case: &Case<'_>,
        elapsed: Duration,
        peak: usize,
        stats: &v2::Stats,
        peer: &str,
        queue: (u32, v2::Metrics),
    ) {
        let Case {
            mode,
            backend,
            qd,
            opts,
            ..
        } = *case;
        let seconds = elapsed.as_secs_f64();
        if opts.json {
            let mix = if opts.small.is_some() {
                sliding::mix_summary(case, &self.nanos[0])
            } else {
                String::new()
            };
            let samples = &mut self.nanos[0];
            samples.sort_unstable();
            let n = samples.len();
            let tails = crate::histogram::tails_json(samples);
            let workload = format!(
                r#""iterations":{n},"qd":{qd},"peak_inflight":{peak},"payload":{},"small_bytes":{},"bytes":{},"seconds":{seconds:.6},"ops_s":{:.2},"MB_s":{:.3},{tails},"errors":{},"verified":true{mix}"#,
                case.bytes,
                opts.small.unwrap_or(case.bytes),
                self.bytes[0],
                n as f64 / seconds,
                self.bytes[0] as f64 / seconds / 1e6,
                self.errors[0]
            );
            report::metrics(backend, mode, opts, stats, peer, &[queue], &workload);
            return;
        }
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

#[derive(Clone, Copy)]
struct Case<'a> {
    mode: &'a str,
    backend: &'a str,
    count: usize,
    qd: usize,
    bytes: usize,
    opts: Options<'a>,
}

struct Outcome {
    samples: Samples,
    elapsed: Duration,
    cas_miss: usize,
    checked: usize,
    refills: usize,
}

fn run(case: Case<'_>, report: bool) -> io::Result<()> {
    let Case {
        mode,
        backend,
        count,
        qd,
        opts,
        ..
    } = case;
    let (peer, client) = Peer::configured(backend, opts.config)?;
    let mut q = client.open()?;
    let Outcome {
        mut samples,
        elapsed,
        cas_miss,
        checked,
        refills,
    } = if mode == "inflight" {
        sliding::execute(case, &client, &mut q)?
    } else {
        coalesced(case, &client, &mut q)?
    };
    check(q.poll_cq_batch(64)?.is_empty(), "undrained receive CQ")?;
    let queue = (q.id(), q.metrics());
    q.close()?;
    drop(q);
    let stats = client.finish()?;
    let peak = if mode == "inflight" {
        check(
            stats.batches == 0
                && stats.inflight_windows == samples.batches[0] as u64
                && stats.inflight_requests == count as u64
                && stats.credit_refills == refills as u64
                && refills > 0,
            "wrong independent request count or missed refill",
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
    let remote = peer.verify(&stats, report)?;
    resources::released()?;
    if report {
        let counts = samples.nanos.each_ref().map(Vec::len);
        eprintln!(
            "parent_pid={} client={stats:?} qps=1 peak_inflight={peak} measured={count} verification_reads=1 verified_bytes={checked} readbacks={} send={} imm={} faa={} cas={} cas_miss={cas_miss} final_words={qd} errors={} cc={} refills={refills}",
            std::process::id(),
            counts[2],
            counts[3],
            counts[4],
            counts[5],
            counts[6],
            samples.errors[0],
            opts.config.congestion_control
        );
        if let Some(path) = opts.histogram {
            crate::histogram::write(
                path,
                backend,
                mode,
                LABELS
                    .into_iter()
                    .zip(samples.nanos.iter().map(Vec::as_slice)),
            )?;
            if path == "-" {
                return Ok(());
            }
        }
        samples.report(&case, elapsed, peak, &stats, &remote, queue);
    }
    Ok(())
}

fn coalesced(case: Case<'_>, client: &Client, q: &mut Queue) -> io::Result<Outcome> {
    let Case {
        count, qd, bytes, ..
    } = case;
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
            let sent = Instant::now();
            let completions = q.post_send_batch(&mut reg, &wrs)?;
            samples.record(op, width, n, sent.elapsed());
            check(completions.len() == width, "missing send completion")?;
            samples.check_statuses(op, completions.iter().map(|wc| wc.status))?;
            for (wc, wr) in completions.iter().zip(&wrs) {
                verify_completion(wc, wr.id, op, n as u32, None)?;
            }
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
    client.deregister(remote.rkey)?;
    reg.deregister(local).map_err(status)?;
    check(reg.allocated() == (0, 0), "live local MR")?;
    Ok(Outcome {
        samples,
        elapsed,
        checked,
        cas_miss,
        refills: 0,
    })
}

pub(crate) fn pipeline(
    mode: &str,
    backend: &str,
    count: &str,
    depth: &str,
    rest: &[&str],
    opts: Options<'_>,
) -> io::Result<()> {
    let count: usize = parse(count)?;
    let qd: usize = parse(depth)?;
    let bytes: usize = parse(rest.first().unwrap_or(&"64"))?;
    let limit = if mode == "inflight" {
        MAX_TRANSFER
    } else {
        65536
    };
    check(
        rest.len() <= 1
            && matches!(qd, 1 | 8 | 16 | 32)
            && (8 * qd..=10_000_000).contains(&count)
            && count.is_multiple_of(8)
            && (8..=limit).contains(&bytes)
            && opts.small.is_none_or(|n| n > 0 && n < bytes),
        "expected QD 1/8/16/32, COUNT a multiple of 8 from 8*QD to 10000000, BYTES 8..4194304 (pipeline up to 65536), optional small bytes 1..BYTES-1",
    )?;
    let case = Case {
        mode,
        backend,
        count,
        qd,
        bytes,
        opts,
    };
    // Keep warm-up bounded even for a full 4 MiB run.
    let warm = if bytes > 65536 {
        Case {
            count: 16 * qd,
            bytes: 4096,
            opts: Options {
                small: None,
                large_every: None,
                ..opts
            },
            ..case
        }
    } else {
        Case {
            count: 16 * qd,
            ..case
        }
    };
    run(warm, false)?;
    resources::measure(|| run(case, true))
}
