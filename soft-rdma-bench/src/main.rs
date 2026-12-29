//! Per-operation software RDMA microbenchmarks. See README for timing boundaries.
mod histogram;
mod idle;
mod stress;
mod verify;
use soft_rdma_core::{Access, Opcode, Status};
use soft_rdma_net::{Client, MAX_PAYLOAD, Socket, serve};
use soft_rdma_shm::Endpoint;
use std::{
    io::{self, Read, Write},
    net::{TcpListener, TcpStream},
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn check(condition: bool, msg: &str) -> io::Result<()> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::other(msg))
    }
}
fn status(s: Status) -> io::Error {
    io::Error::other(s.name())
}
fn join<T>(handle: JoinHandle<io::Result<T>>) -> io::Result<T> {
    handle
        .join()
        .map_err(|_| io::Error::other("peer panicked"))?
}
fn unique() -> String {
    format!(
        "bench_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    )
}
struct Bench<'a> {
    backend: &'a str,
    mode: &'a str,
    opcode: Opcode,
    bytes: usize,
    iterations: usize,
}

impl<'a> Bench<'a> {
    fn new(backend: &'a str, mode: &'a str, bytes: &str, iterations: &str) -> io::Result<Self> {
        let opcode = match mode {
            "read_lat" => Opcode::RdmaRead,
            "write_lat" | "write_bw" => Opcode::RdmaWrite,
            "send_lat" => Opcode::Send,
            _ => return Err(io::Error::other("invalid mode")),
        };
        let bytes = bytes.parse().map_err(|_| io::ErrorKind::InvalidInput)?;
        let iterations = iterations
            .parse()
            .map_err(|_| io::ErrorKind::InvalidInput)?;
        check(
            (1..=MAX_PAYLOAD).contains(&bytes) && (1..=10_000_000).contains(&iterations),
            "expected bytes in 1..=16384 and iterations in 1..=10000000",
        )?;
        Ok(Self {
            backend,
            mode,
            opcode,
            bytes,
            iterations,
        })
    }
    fn warmup(&self) -> usize {
        self.iterations.min(200)
    }
    // Group very fast SHM operations to avoid quantizing Windows samples to zero.
    fn batch(&self) -> usize {
        if matches!(self.backend, "shm" | "shm-copy") {
            32.min(self.iterations)
        } else {
            1
        }
    }
    fn measure(&self, mut op: impl FnMut() -> io::Result<()>) -> io::Result<Stats> {
        for _ in 0..self.warmup() {
            op()?
        }
        let batch = self.batch();
        let mut samples = Vec::with_capacity(self.iterations.div_ceil(batch));
        let start = Instant::now();
        for index in (0..self.iterations).step_by(batch) {
            let count = batch.min(self.iterations - index);
            let t = Instant::now();
            for _ in 0..count {
                op()?
            }
            samples.push(t.elapsed().as_secs_f64() * 1e6 / count as f64);
        }
        let elapsed = start.elapsed().as_secs_f64();
        samples.sort_unstable_by(f64::total_cmp);
        let quantile = |q: usize| samples[(q * samples.len()).div_ceil(100) - 1];
        let mpps = self.iterations as f64 / elapsed / 1e6;
        Ok(Stats {
            p50: quantile(50),
            p95: quantile(95),
            p99: quantile(99),
            mbps: mpps * self.bytes as f64,
            mpps,
            samples,
        })
    }

    fn shm(&self) -> io::Result<Stats> {
        let n = self.bytes as u32;
        let len = n + u32::from(self.backend == "shm-copy");
        check(len <= MAX_PAYLOAD as u32, "shm-copy requires bytes < 16384")?;
        let name = unique();
        let mut a = Endpoint::create(&name, len, Access::ALL)?;
        let mut b = Endpoint::open(&name, len, Access::ALL)?;
        let expected = vec![0xa5; self.bytes];
        let read = self.opcode == Opcode::RdmaRead;
        if read {
            b.store(0, &expected)
        } else {
            a.store(0, &expected)
        }
        .map_err(status)?;
        let mut wr = a.mr().request(1, self.opcode, n);
        wr.rkey = b.mr().remote().rkey;
        let rx = b.mr().request(2, Opcode::Recv, n);
        let send = self.opcode == Opcode::Send;
        let stats = self.measure(|| {
            if send {
                b.post_receive(rx).map_err(status)?
            }
            a.post(wr).map_err(status)?;
            check(
                a.poll()
                    .is_some_and(|wc| wc.status == Status::Success && wc.bytes == n),
                "SHM completion error",
            )?;
            if send {
                check(
                    b.poll_receive().is_some_and(|wc| wc.bytes == n),
                    "missing peer CQE",
                )?
            }
            Ok(())
        })?;
        let mut out = vec![0; self.bytes];
        if read {
            a.load(0, &mut out)
        } else {
            b.load(0, &mut out)
        }
        .map_err(status)?;
        check(out == expected, "SHM verification failed")?;
        Ok(stats)
    }

    fn network(&self, socket: Socket) -> io::Result<Stats> {
        let mut c = Client::start(socket)?;
        let key = c.rkey();
        let mut data = vec![0xa5; self.bytes];
        if self.opcode == Opcode::RdmaRead {
            check(
                c.request(Opcode::RdmaWrite, key, 0, &mut data, 0)? == Status::Success,
                "network initial write failed",
            )?;
            data.fill(0);
        }
        let stats = self.measure(|| {
            check(
                c.request(self.opcode, key, 0, &mut data, 0)? == Status::Success,
                "network execution failed",
            )
        })?;
        if self.opcode != Opcode::RdmaRead {
            data.fill(0);
            check(
                c.request(Opcode::RdmaRead, key, 0, &mut data, 0)? == Status::Success,
                "network read failed",
            )?;
        }
        check(
            data.iter().all(|b| *b == 0xa5),
            "network verification failed",
        )?;
        c.finish()?;
        Ok(stats)
    }
    fn tcp(&self) -> io::Result<Stats> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let mut a = TcpStream::connect(listener.local_addr()?)?;
        let (mut b, _) = listener.accept()?;
        for s in [&a, &b] {
            s.set_nodelay(true)?;
            s.set_read_timeout(Some(Duration::from_secs(3)))?;
            s.set_write_timeout(Some(Duration::from_secs(3)))?;
        }
        let count = self.iterations + self.warmup();
        let n = self.bytes;
        let read = self.opcode == Opcode::RdmaRead;
        let peer = thread::spawn(move || {
            let mut data = vec![if read { 0xa5 } else { 0 }; n];
            for _ in 0..count {
                if read {
                    b.read_exact(&mut [0])?;
                    b.write_all(&data)?
                } else {
                    b.read_exact(&mut data)?;
                    b.write_all(&[1])?
                }
            }
            check(
                data.iter().all(|v| *v == 0xa5),
                "TCP peer verification failed",
            )
        });
        let mut data = vec![if read { 0 } else { 0xa5 }; n];
        let stats = self.measure(|| {
            if read {
                a.write_all(&[1])?;
                a.read_exact(&mut data)
            } else {
                a.write_all(&data)?;
                a.read_exact(&mut [0])
            }
        })?;
        join(peer)?;
        check(
            data.iter().all(|v| *v == 0xa5),
            "TCP client verification failed",
        )?;
        Ok(stats)
    }

    fn run(&self) -> io::Result<Stats> {
        match self.backend {
            "shm" | "shm-copy" => self.shm(),
            "tcp" => self.tcp(),
            backend => {
                let (a, b) = Socket::pair(backend)?;
                let peer = thread::spawn(move || serve(b, Access::ALL));
                let stats = self.network(a)?;
                let report = join(peer)?;
                check(
                    report.operations == (self.iterations + self.warmup() + 1) as u64,
                    "unexpected network count",
                )?;
                Ok(stats)
            }
        }
    }
    fn print(&self, s: Stats, histogram: Option<&str>) -> io::Result<()> {
        if let Some(path) = histogram {
            // SHM reports a mean per measured group, as does the public
            // microbenchmark. Round each mean to the nearest nanosecond.
            let ns: Vec<u64> = s
                .samples
                .iter()
                .map(|x| (x * 1000.).round() as u64)
                .collect();
            let label = match self.opcode {
                Opcode::Send => "send",
                Opcode::RdmaRead => "read",
                _ => "write",
            };
            histogram::write(path, self.backend, self.mode, [(label, ns.as_slice())])?;
            if path == "-" {
                return Ok(());
            }
        }
        println!(
            "backend={} mode={} bytes={} iterations={} warmup={} batch={} p50_us={:.3} p95_us={:.3} p99_us={:.3} MB_s={:.3} Mpps={:.6} verified=true",
            self.backend,
            self.mode,
            self.bytes,
            self.iterations,
            self.warmup(),
            self.batch(),
            s.p50,
            s.p95,
            s.p99,
            s.mbps,
            s.mpps
        );
        Ok(())
    }
}
struct Stats {
    p50: f64,
    p95: f64,
    p99: f64,
    mbps: f64,
    mpps: f64,
    samples: Vec<f64>,
}

const HELP:&str="soft-rdma-bench --metrics-json    (default: inflight shm 4096 8 64)
    --histogram-csv FILE on inflight, pipeline, soak, run, client or atomic
    chooses a new CSV file. Use - or omit FILE for CSV only on stdout.
soft-rdma-bench atomic <shm|udp|rio|tcp> <qps> <rounds> [--replay] [--metrics-json] [--no-cc]
    Each round issues one FAA then one contended CAS per QP to one word.
    --replay suppresses replies until each QP retries both operations once.
soft-rdma-bench cc-sim [count] [--metrics-json]
soft-rdma-bench cc-sim <count> --compare-v5 --seed N [--metrics-json]
soft-rdma-bench cc-net <shm|udp|rio|tcp> <count> --seed N [--metrics-json]
    Compare V4 and V5 on identical first-attempt fault schedules.
    cc-net uses 512-byte WRs, QD 32, 1024..8192 operations per arm.
soft-rdma-bench chaos <shm|udp|rio|tcp>
soft-rdma-bench idle [milliseconds]
soft-rdma-bench session-idle <shm|udp|rio|tcp> <milliseconds>
soft-rdma-bench inflight <shm|udp|rio|tcp> <count> <qd> [bytes] [--small-bytes N [--large-every K]]
    Independent WRs up to 4194304 bytes, QD 1,8,16,32. Optional N alternates sizes
    between successive data operations (each followed by a same-size READ).
    With --large-every K use the full payload on pairs 0,K,2K,... (default K=2).
    inflight, pipeline, soak and chaos accept --no-cc and --metrics-json.
    --no-cc selects the fixed fragment window at both endpoints.
soft-rdma-bench pipeline <shm|udp|rio|tcp> <count> <qd> [bytes]
soft-rdma-bench soak <shm|udp|rio|tcp> <count> [bytes] [qps]
soft-rdma-bench regress <shm|udp|rio|tcp>
soft-rdma-bench verify [shm|udp|rio]
soft-rdma-bench run <shm|shm-copy|udp|rio|tcp> <write_lat|read_lat|send_lat|write_bw> <bytes> <iterations>
soft-rdma-bench serve <udp|rio> <local-ip:port> <peer-ip:port>
soft-rdma-bench client <udp|rio> <local-ip:port> <peer-ip:port> <mode> <bytes> <iterations>";
fn socket(backend: &str, local: &str, peer: &str) -> io::Result<Socket> {
    let mut s = Socket::bind(
        backend,
        local.parse().map_err(|_| io::ErrorKind::InvalidInput)?,
    )?;
    s.connect(peer.parse().map_err(|_| io::ErrorKind::InvalidInput)?)?;
    Ok(s)
}
fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let words: Vec<_> = args.iter().map(String::as_str).collect();
    let (options, words) = stress::Options::parse(&words)?;
    match words.as_slice() {
        ["--help"] | ["-h"] | [] => println!("{HELP}"),
        ["v2-peer", backend, port, addr, mode, cc] => {
            stress::worker(backend, port, addr, mode, cc)?
        }
        ["cc-sim", n, "--compare-v5", "--seed", seed] => {
            stress::compare("sim", n, seed, options.json)?
        }
        [
            "cc-net",
            backend @ ("shm" | "udp" | "rio" | "tcp"),
            n,
            "--seed",
            seed,
        ] => stress::compare(backend, n, seed, options.json)?,
        ["cc-sim", rest @ ..] => stress::simulate(rest, options.json)?,
        [
            mode @ ("pipeline" | "inflight"),
            backend,
            count,
            qd,
            rest @ ..,
        ] => stress::pipeline(mode, backend, count, qd, rest, options)?,
        ["atomic", backend, qps, rounds] => stress::atomic(backend, qps, rounds, options)?,
        ["chaos", backend] => stress::chaos(backend, options)?,
        ["session-idle", backend, ms] => stress::session_idle(backend, ms)?,
        ["idle"] => idle::measure(1000)?,
        ["idle", ms] => idle::measure(ms.parse().map_err(|_| io::ErrorKind::InvalidInput)?)?,
        ["soak", backend, count, rest @ ..] => stress::soak(backend, count, rest, options)?,
        ["regress", backend] => stress::regress(backend)?,
        ["verify"] => {
            verify::shm()?;
            verify::network("udp")?;
            #[cfg(windows)]
            verify::network("rio")?
        }
        ["verify", "shm"] => verify::shm()?,
        ["verify", backend] => verify::network(backend)?,
        ["shm-peer", name, access] => verify::worker(name, *access == "deny")?,
        ["run", backend, mode, bytes, n] => {
            let bench = Bench::new(backend, mode, bytes, n)?;
            bench.print(bench.run()?, options.histogram)?;
        }
        ["serve", backend, local, peer] => {
            let sock = socket(backend, local, peer)?;
            sock.server_timeout()?;
            println!("READY backend={backend} local={local} peer={peer}");
            let report = serve(sock, Access::ALL)?;
            println!(
                "PASS operations={} receives={}",
                report.operations, report.receives
            );
        }
        ["client", backend, local, peer, mode, bytes, n] => {
            let bench = Bench::new(backend, mode, bytes, n)?;
            bench.print(
                bench.network(socket(backend, local, peer)?)?,
                options.histogram,
            )?;
        }
        _ => return Err(io::Error::other(HELP)),
    }
    Ok(())
}
