// SPDX-License-Identifier: MIT OR Apache-2.0
//! Paired, seeded comparisons. Inject complete SRD2 request frames before
//! handing them to the actual socket, stream or shared memory transport.
//! For TCP this models message impairment above the stream framing layer.
use super::*;
use soft_rdma_core::verbs::Transport;
use soft_rdma_net::{
    Socket,
    v2::{
        CcMode, Stream,
        simulation::{self, Report},
    },
};
use soft_rdma_shm::Channel;
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    net::{Ipv4Addr, TcpListener, TcpStream},
    sync::mpsc::{self, SyncSender},
};

const BYTES: usize = 512;
const STRIDE: u64 = 4096;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    seen: usize,
    dropped: u64,
    reordered: u64,
    jittered: u64,
    burst: u64,
}

impl Counts {
    fn observe(&mut self, f: simulation::Faults) {
        self.seen += 1;
        self.dropped += u64::from(f.loss);
        self.reordered += u64::from(f.reorder_us > 0);
        self.jittered += u64::from(f.jitter_us > 0);
        self.burst += u64::from(f.burst);
    }
}

type Pending = Reverse<(Instant, usize, Vec<u8>)>;

struct FaultLink<T> {
    io: T,
    kind: &'static str,
    seed: u64,
    sent: Vec<bool>,
    scheduled: BinaryHeap<Pending>,
    available: Instant,
    counts: Counts,
    done: SyncSender<Counts>,
}

impl<T> Drop for FaultLink<T> {
    fn drop(&mut self) {
        let _ = self.done.try_send(self.counts);
    }
}

impl<T: Transport> FaultLink<T> {
    fn flush_due(&mut self) -> io::Result<()> {
        while let Some(Reverse((at, _, _))) = self.scheduled.peek()
            && *at <= Instant::now()
        {
            let Reverse((_, _, p)) = self.scheduled.pop().unwrap();
            self.io.transmit(&p)?;
        }
        Ok(())
    }
}

impl<T: Transport> Transport for FaultLink<T> {
    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        self.flush_due()?;
        if p[4..6] != [0, 0] || p[6] == 0 {
            return self.io.transmit(p);
        }
        // Only a single, fresh sliding write stream is injected. PSN and
        // sent[] identify the original independently of retry timing.
        let psn = u64::from_be_bytes(p[20..28].try_into().unwrap());
        let i = (psn / STRIDE) as usize;
        check(
            psn.is_multiple_of(STRIDE)
                && i < self.sent.len()
                && p.len() == 40 + 21 + BYTES
                && p[40] == Opcode::RdmaWrite as u8,
            "unexpected injected packet geometry",
        )?;
        if std::mem::replace(&mut self.sent[i], true) {
            return self.io.transmit(p);
        }
        let faults = simulation::faults(self.kind, self.seed, i);
        self.counts.observe(faults);
        if faults.loss {
            return Ok(());
        }
        let now = Instant::now();
        self.available =
            self.available.max(now) + Duration::from_micros(if faults.burst { 80 } else { 0 });
        let at = self.available + Duration::from_micros(faults.jitter_us + faults.reorder_us);
        if at <= now {
            return self.io.transmit(p);
        }
        self.scheduled.push(Reverse((at, i, p.to_vec())));
        Ok(())
    }

    fn receive(&mut self, dst: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let start = Instant::now();
        // A socket timeout can be coarser than an injected sub-ms delay.
        // Flush this bounded transmit burst before resuming receive. The
        // measured latency therefore includes local polling/scheduling cost.
        while !self.scheduled.is_empty() {
            self.flush_due()?;
            if start.elapsed() >= timeout {
                return Err(io::ErrorKind::TimedOut.into());
            }
            std::hint::spin_loop();
        }
        let remaining = timeout
            .checked_sub(start.elapsed())
            .ok_or(io::ErrorKind::TimedOut)?;
        self.io
            .receive(dst, remaining.max(Duration::from_micros(1)))
    }
}

fn real<T: Transport + 'static>(
    pair: (T, T),
    kind: &'static str,
    seed: u64,
    count: usize,
    mode: CcMode,
    expected: Counts,
) -> io::Result<Report> {
    let (done, observed) = mpsc::sync_channel(1);
    let (io, peer) = pair;
    let link = FaultLink {
        io,
        kind,
        seed,
        sent: vec![false; count],
        scheduled: BinaryHeap::new(),
        available: Instant::now(),
        counts: Counts::default(),
        done,
    };
    let server = thread::spawn(move || v2::serve_mode(peer, Access::ALL, mode));
    let client = Client::connect_mode(link, mode)?;
    let mut q = client.open()?;
    let n = (BYTES * count) as u32;
    let mut mem = Registry::default();
    let source = mem.register(n, Access::ALL).map_err(status)?;
    let dest = mem.register(n, Access::ALL).map_err(status)?;
    let remote = client.register(n, Access::ALL)?;
    let mut pattern = vec![0; n as usize];
    let mut wrs = Vec::with_capacity(count);
    for (i, part) in pattern.as_chunks_mut::<BYTES>().0.iter_mut().enumerate() {
        for (j, b) in part.iter_mut().enumerate() {
            *b = (i ^ (i >> 8) ^ (j * 37)) as u8;
        }
        part[..8].copy_from_slice(&(i as u64).to_be_bytes());
        let mut wr = source.request(i as u64, Opcode::RdmaWrite, BYTES as u32);
        wr.rkey = remote.rkey;
        wr.remote_offset = (i * BYTES) as u64;
        wr.local_offset = wr.remote_offset;
        wrs.push(wr);
    }
    mem.scatter(&[source.sge(0, n)], &pattern).map_err(status)?;
    let mut bins = Vec::new();
    let start = Instant::now();
    let results = q.post_send_traced(&mut mem, &wrs, v2::MAX_INFLIGHT, |_| {
        let bin = (start.elapsed().as_millis() / 10) as usize;
        bins.resize(bin + 1, 0);
        bins[bin] += 1;
    })?;
    let elapsed = start.elapsed();
    let snapshot = q.metrics();
    check(
        results.len() == count && bins.iter().sum::<usize>() == count,
        "wrong completion count",
    )?;
    let mut us = Vec::with_capacity(count);
    for (i, r) in results.iter().enumerate() {
        let wc = r.completion;
        check(
            wc.status == Status::Success && wc.bytes == BYTES as u32 && wc.id == i as u64,
            "incomplete or reordered workload",
        )?;
        us.push(r.elapsed.as_nanos().div_ceil(1000) as u64);
    }
    us.sort_unstable();
    let rank = |k: usize| us[(k * count).div_ceil(1000) - 1];
    // Verify every distinct written byte after the timed interval.
    let mut read = dest.request(count as u64, Opcode::RdmaRead, n);
    read.rkey = remote.rkey;
    let output = [dest.sge(0, n)];
    check(
        q.submit(&mut mem, read, &output)?.status == Status::Success
            && mem.gather(&output).map_err(status)? == pattern,
        "injected readback mismatch",
    )?;
    q.close()?;
    client.deregister(remote.rkey)?;
    client.finish()?;
    let stats = server
        .join()
        .map_err(|_| io::Error::other("responder failed"))??;
    check(
        stats.operations == count as u64 + 1 && stats.remaining == (0, 0, 0, 0, 0),
        "peer did not drain",
    )?;
    check(
        observed.recv().map_err(|_| io::ErrorKind::BrokenPipe)? == expected,
        "fault schedule mismatch",
    )?;
    resources::released()?;
    Ok(Report {
        completed: count,
        retransmits: snapshot.retransmits,
        early_retries: snapshot.early_retries,
        drops: expected.dropped,
        reordered: stats.reordered_messages,
        p50_us: rank(500),
        p95_us: rank(950),
        p99_us: rank(990),
        p999_us: rank(999),
        throughput_mbps: n as f64 * 8. / elapsed.as_secs_f64() / 1e6,
        throughput_cv: simulation::throughput_cv(&bins),
        min_cwnd: snapshot.min_cwnd as usize,
        final_cwnd: snapshot.cwnd as usize,
    })
}

fn measure(
    backend: &str,
    kind: &'static str,
    seed: u64,
    count: usize,
    mode: CcMode,
    expected: Counts,
) -> io::Result<Report> {
    match backend {
        "sim" => simulation::run_seeded(kind, mode, count, seed),
        "shm" => real(
            Channel::pair(&format!("cmp_{}", std::process::id()))?,
            kind,
            seed,
            count,
            mode,
            expected,
        ),
        "tcp" => {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            let a = TcpStream::connect(listener.local_addr()?)?;
            let (b, source) = listener.accept()?;
            check(source == a.local_addr()?, "unexpected peer")?;
            real(
                (Stream::new(a)?, Stream::new(b)?),
                kind,
                seed,
                count,
                mode,
                expected,
            )
        }
        "udp" | "rio" => real(Socket::pair(backend)?, kind, seed, count, mode, expected),
        _ => Err(io::ErrorKind::InvalidInput.into()),
    }
}

pub(crate) fn compare(backend: &str, n: &str, seed: &str, json: bool) -> io::Result<()> {
    let count: usize = parse(n)?;
    let seed: u64 = parse(seed)?;
    let real = backend != "sim";
    let bytes = if real { BYTES } else { 1200 };
    check(
        if real {
            (1024..=8192).contains(&count)
        } else {
            (1..=10_000_000).contains(&count)
        },
        "invalid comparison count",
    )?;
    let columns = "backend,scenario,cc,seed,bytes,completed,scheduled_drops,scheduled_reorders,scheduled_jitter,scheduled_burst,drops,reordered,retransmits,early_retries,retransmit_pct,throughput_mbps,throughput_cv,p50_us,p95_us,p99_us,p99_9_us,min_cwnd,final_cwnd";
    let mut rows = Vec::new();
    if !json {
        println!("{columns}");
    }
    for kind in simulation::SCENARIOS {
        let mut expected = Counts::default();
        for i in 0..count {
            expected.observe(simulation::faults(kind, seed, i));
        }
        for mode in [CcMode::V4, CcMode::V5] {
            let r = measure(backend, kind, seed, count, mode, expected)?;
            check(
                r.completed == count
                    && r.throughput_mbps.is_finite()
                    && r.throughput_cv.is_finite(),
                "invalid measurements",
            )?;
            let pct = 100. * r.retransmits as f64 / (count as u64 + r.retransmits) as f64;
            let row = format!(
                "{backend},{kind},{mode:?},{seed},{bytes},{count},{},{},{},{},{},{},{},{},{pct:.8},{:.6},{:.8},{},{},{},{},{},{}",
                expected.dropped,
                expected.reordered,
                expected.jittered,
                expected.burst,
                r.drops,
                r.reordered,
                r.retransmits,
                r.early_retries,
                r.throughput_mbps,
                r.throughput_cv,
                r.p50_us,
                r.p95_us,
                r.p99_us,
                r.p999_us,
                r.min_cwnd,
                r.final_cwnd
            );
            if json {
                // The first three columns are closed sets of short labels.
                // The rest are finite decimal numbers from the same CSV row.
                let fields = columns
                    .split(',')
                    .zip(row.split(','))
                    .enumerate()
                    .map(|(i, (k, v))| {
                        if i < 3 {
                            format!(r#""{k}":"{v}""#)
                        } else {
                            format!(r#""{k}":{v}"#)
                        }
                    })
                    .collect::<Vec<_>>();
                rows.push(format!("{{{}}}", fields.join(",")));
            } else {
                println!("{row}");
            }
        }
    }
    if json {
        println!(r#"{{"sample_period_ms":10,"rows":[{}]}}"#, rows.join(","));
    }
    Ok(())
}
