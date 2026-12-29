//! Native two-process SRD2 soak and fault acceptance.
mod atomic;
pub(super) use atomic::atomic;
mod chaos;
mod compare;
pub(super) use chaos::chaos;
pub(super) use compare::compare;
mod pipeline;
pub(super) use pipeline::pipeline;
mod process;
mod report;
pub(super) use report::{Options, simulate};
mod resources;
use super::{check, status};
use process::Peer;
pub(super) use process::{session_idle, worker};
use soft_rdma_core::{
    Access, MemoryRegion, Opcode, Status,
    verbs::{MAX_QPS, MAX_TRANSFER},
};
use soft_rdma_net::v2::{self, Client, Queue, Registry, RemoteSge, Sge};
use std::{
    io,
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

fn parse<T: std::str::FromStr>(s: &str) -> io::Result<T> {
    s.parse().map_err(|_| io::ErrorKind::InvalidInput.into())
}

struct Task {
    client: Client,
    q: Queue,
    memory: Registry,
    local: [MemoryRegion; 2],
    sg: [Sge; 3],
    remote: u32,
    posted: [RemoteSge; 2],
    data: Vec<u8>,
}

impl Task {
    fn create(client: Client, n: usize) -> io::Result<Self> {
        let q = client.open()?;
        let remote = client.register(n as u32 + 32, Access::ALL)?.rkey;
        let mut memory = Registry::default();
        let a = memory.register(n as u32 + 8, Access::ALL).map_err(status)?;
        let b = memory.register(n as u32 + 8, Access::ALL).map_err(status)?;
        let m = n as u32 / 3;
        let sg = [
            a.sge(1, m),
            b.sge(2, m),
            a.sge(u64::from(m) + 3, n as u32 - 2 * m),
        ];
        let posted = [
            RemoteSge {
                rkey: remote,
                offset: 17,
                len: m + 1,
            },
            RemoteSge {
                rkey: remote,
                offset: u64::from(m) + 18,
                len: n as u32 - m - 1,
            },
        ];
        Ok(Self {
            client,
            q,
            memory,
            local: [a, b],
            sg,
            remote,
            posted,
            data: vec![0; n],
        })
    }
    fn mix(&mut self, count: usize) -> io::Result<Vec<u64>> {
        let n = self.data.len() as u32;
        let mut samples = Vec::with_capacity(count);
        for i in 0..count {
            let opcode = match i % 4 {
                0 => Opcode::RdmaWrite,
                2 => Opcode::Send,
                _ => Opcode::RdmaRead,
            };
            let id = u64::from(self.q.id()) << 32 | i as u64;
            if opcode == Opcode::Send {
                self.q.post_receive(id, &self.posted)?;
            }
            if opcode != Opcode::RdmaRead {
                let mut seed = id.wrapping_mul(0x9e3779b97f4a7c15).wrapping_add(71);
                for b in &mut self.data {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    *b = (seed >> 55) as u8;
                }
                self.memory.scatter(&self.sg, &self.data).map_err(status)?;
            } else {
                // Poison all read destinations to catch a missing scatter.
                for v in &mut self.data {
                    *v = !*v;
                }
                self.memory.scatter(&self.sg, &self.data).map_err(status)?;
                for v in &mut self.data {
                    *v = !*v;
                }
            }
            let mut wr = self.local[0].request(id, opcode, n);
            wr.rkey = self.remote;
            wr.remote_offset = 17;
            let mark = Instant::now();
            let wc = self.q.submit(&mut self.memory, wr, &self.sg)?;
            samples.push(mark.elapsed().as_nanos() as u64);
            check(
                wc.status == Status::Success && wc.id == id && wc.opcode == opcode && wc.bytes == n,
                "work completion mismatch",
            )?;
            match opcode {
                Opcode::RdmaRead => check(
                    self.memory.gather(&self.sg).map_err(status)? == self.data,
                    "full readback mismatch",
                )?,
                Opcode::Send => {
                    let wc = self.q.poll_receive()?;
                    check(
                        wc.id == id && wc.bytes == n && wc.immediate.is_none(),
                        "missing or duplicate receive CQE",
                    )?;
                }
                _ => {}
            }
        }
        Ok(samples)
    }
    fn close(mut self) -> io::Result<()> {
        self.q.close()?;
        self.client.deregister(self.remote)?;
        for mr in self.local {
            self.memory.deregister(mr).map_err(status)?;
        }
        check(self.memory.allocated() == (0, 0), "live local MR")
    }
}

fn validate_recovery(stats: &v2::Stats) -> io::Result<()> {
    check(
        stats.retransmits >= 3
            && stats.sack_hits > 0
            && stats.max_rto_ms >= 64
            && stats.duplicates >= 2
            && stats.peak_window > 1
            && stats.reassembled > 0
            && stats.heartbeats > 0,
        "missing recovery evidence",
    )
}

struct Run<'a> {
    backend: &'a str,
    count: usize,
    size: usize,
    qps: usize,
    inject: bool,
    verbose: bool,
    opts: Options<'a>,
}

impl Run<'_> {
    fn run(&self) -> io::Result<()> {
        let (peer, client) = if self.inject {
            Peer::connect(self.backend, true, None)?
        } else {
            Peer::configured(self.backend, self.opts.config)?
        };
        if self.inject {
            thread::sleep(Duration::from_millis(550));
        }
        let mut tasks = Vec::new();
        for _ in 0..self.qps {
            tasks.push(Task::create(client.clone(), self.size)?);
        }
        let barrier = Arc::new(Barrier::new(self.qps + 1));
        let mut jobs = Vec::new();
        for mut task in tasks {
            let b = barrier.clone();
            let count = self.count / self.qps;
            jobs.push(thread::spawn(move || -> io::Result<_> {
                b.wait();
                let samples = task.mix(count)?;
                Ok((samples, task, Instant::now()))
            }));
        }
        let start = Instant::now();
        barrier.wait();
        let mut elapsed = Duration::ZERO;
        let mut all = Vec::with_capacity(self.count);
        let mut completed = Vec::new();
        let joined: Vec<_> = jobs.into_iter().map(|t| t.join()).collect();
        for result in joined {
            let (samples, task, stop) =
                result.map_err(|_| io::Error::other("QP worker panic"))??;
            elapsed = elapsed.max(stop.duration_since(start));
            all.extend(samples);
            completed.push(task);
        }
        let mut queues = Vec::new();
        for task in completed {
            if self.opts.json && self.verbose {
                queues.push((task.q.id(), task.q.metrics()));
            }
            task.close()?;
        }
        let stats = client.finish()?;
        check(
            stats.operations == self.count as u64 && stats.receives == self.count as u64 / 4,
            "client completion totals",
        )?;
        if self.inject {
            validate_recovery(&stats)?;
        }
        let remote = peer.verify(&stats, self.verbose)?;
        resources::released()?;
        if self.verbose {
            eprintln!(
                "parent_pid={} client={stats:?} verified_bytes={} full_readbacks={} qps={}",
                std::process::id(),
                self.count * self.size / 2,
                self.count / 2,
                self.qps
            );
            if let Some(path) = self.opts.histogram {
                let mut groups: [Vec<u64>; 3] = Default::default();
                for (i, &ns) in all.iter().enumerate() {
                    groups[[0, 1, 2, 1][i % 4]].push(ns);
                }
                crate::histogram::write(
                    path,
                    self.backend,
                    "soak",
                    [
                        ("mixed", all.as_slice()),
                        ("write", &groups[0]),
                        ("read", &groups[1]),
                        ("send", &groups[2]),
                    ],
                )?;
                if path == "-" {
                    return Ok(());
                }
            }
            if self.opts.json {
                all.sort_unstable();
                let tails = crate::histogram::tails_json(&all);
                let workload = format!(
                    r#""iterations":{},"bytes":{},"seconds":{:.6},"verified":true,{tails}"#,
                    self.count,
                    self.count * self.size,
                    elapsed.as_secs_f64()
                );
                report::metrics(
                    self.backend,
                    "soak",
                    self.opts,
                    &stats,
                    &remote,
                    &queues,
                    &workload,
                );
            } else {
                self.csv(&all, elapsed.as_secs_f64());
            }
        }
        Ok(())
    }
    fn csv(&self, all: &[u64], seconds: f64) {
        println!(
            "backend,mode,qps,bytes,opcode,iterations,seconds,p50_us,p95_us,p99_us,p99_9_us,max_us,ops_s,MB_s"
        );
        for op in ["mixed", "write", "read", "send"] {
            let mut samples: Vec<_> = all
                .iter()
                .enumerate()
                .filter_map(|(i, &x)| {
                    (op == "mixed" || op == ["write", "read", "send", "read"][i % 4]).then_some(x)
                })
                .collect();
            samples.sort_unstable();
            let n = samples.len();
            let q = |k: usize| samples[(k * n).div_ceil(1000) - 1] as f64 / 1000.;
            let rate = n as f64 / seconds;
            println!(
                "{},{},{},{},{op},{n},{seconds:.6},{:.3},{:.3},{:.3},{:.3},{:.3},{rate:.2},{:.3}",
                self.backend,
                if self.inject { "fault" } else { "soak" },
                self.qps,
                self.size,
                q(500),
                q(950),
                q(990),
                q(999),
                q(1000),
                rate * self.size as f64 / 1e6
            );
        }
    }
}

fn warm(backend: &str, qps: usize) -> io::Result<()> {
    Run {
        backend,
        count: 16 * qps,
        size: 256,
        qps,
        inject: false,
        verbose: false,
        opts: Options::default(),
    }
    .run()
}

pub(super) fn soak(backend: &str, count: &str, rest: &[&str], opts: Options<'_>) -> io::Result<()> {
    let size = parse(rest.first().unwrap_or(&"256"))?;
    let qps = parse(rest.get(1).unwrap_or(&"4"))?;
    let count: usize = parse(count)?;
    check(
        rest.len() <= 2
            && (4..=MAX_TRANSFER).contains(&size)
            && (1..=MAX_QPS).contains(&qps)
            && (4 * qps..=10_000_000).contains(&count)
            && count.is_multiple_of(4 * qps),
        "expected 4..4194304 bytes, 1..16 QPs and count divisible by 4*qps (up to 10000000)",
    )?;
    warm(backend, qps)?;
    resources::measure(|| {
        Run {
            backend,
            count,
            size,
            qps,
            inject: false,
            verbose: true,
            opts,
        }
        .run()
    })
}

fn crash(backend: &str, idle: bool) -> io::Result<()> {
    let (hit, wait) = std::sync::mpsc::sync_channel(1);
    let (resume, go) = std::sync::mpsc::sync_channel(1);
    let cut = (!idle).then_some(process::Cut { hit, resume: go });
    let (mut peer, c) = Peer::connect(backend, false, cut)?;
    let mut task = Task::create(c.clone(), if idle { 128 } else { 1_048_589 })?;
    let start = if idle {
        task.mix(4)?;
        let start = Instant::now();
        peer.crash()?;
        while !c.is_closed() && start.elapsed() < Duration::from_secs(6) {
            thread::sleep(Duration::from_millis(5));
        }
        start
    } else {
        thread::scope(|scope| -> io::Result<_> {
            // Isolate the single interrupted WRITE. An unrelated READ or a
            // later CQ check must not mask a false successful completion.
            task.data.fill(0x5e);
            task.memory.scatter(&task.sg, &task.data).map_err(status)?;
            let mut wr = task.local[0].request(7, Opcode::RdmaWrite, task.data.len() as u32);
            wr.rkey = task.remote;
            wr.remote_offset = 17;
            let task_ref = &mut task;
            let posted =
                scope.spawn(move || task_ref.q.submit(&mut task_ref.memory, wr, &task_ref.sg));
            wait.recv_timeout(Duration::from_secs(4))
                .map_err(|_| io::Error::other("no initial WRITE fragment"))?;
            let start = Instant::now();
            peer.crash()?;
            resume
                .send(())
                .map_err(|_| io::Error::other("peer crash barrier"))?;
            let Err(error) = posted
                .join()
                .map_err(|_| io::Error::other("submitter panic"))?
            else {
                return Err(io::Error::other("in-flight WRITE completed after crash"));
            };
            eprintln!(
                "interrupted WRITE id=7 result=transport_error kind={:?}",
                error.kind()
            );
            Ok(start)
        })?
    };
    let limit = Instant::now();
    while !c.is_closed() && limit.elapsed() < Duration::from_millis(100) {
        thread::yield_now();
    }
    check(
        c.is_closed() && c.open().is_err() && start.elapsed() < Duration::from_secs(6),
        "session remained usable after crash",
    )?;
    eprintln!(
        "crash backend={backend} idle={idle} mid_write={} closed_ms={} reuse_rejected=true",
        !idle,
        start.elapsed().as_millis()
    );
    drop(task);
    drop(c);
    resources::released()
}

pub(super) fn regress(backend: &str) -> io::Result<()> {
    warm(backend, 2)?;
    resources::measure(|| {
        Run {
            backend,
            count: 8,
            size: 1_048_589,
            qps: 1,
            inject: true,
            verbose: true,
            opts: Options::default(),
        }
        .run()?;
        crash(backend, false)?;
        crash(backend, true)?;
        for _ in 0..4 {
            warm(backend, 2)?;
        }
        Ok(())
    })?;
    eprintln!(
        "PASS backend={backend} regressions=loss,reorder,duplicate,corruption,peer_exit,heartbeat,teardown"
    );
    Ok(())
}
