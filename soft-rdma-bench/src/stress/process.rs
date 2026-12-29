use super::*;
use soft_rdma_core::verbs::Transport;
use soft_rdma_net::Socket;
use soft_rdma_shm::Channel;
use std::{
    io::{ErrorKind, Read, Write},
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    sync::Mutex,
};

fn local(port: u16) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
}

type Shared = Arc<Mutex<Injection>>;
#[derive(Default, Debug, Clone, Copy)]
struct Injection {
    dropped: u8,
    ack_loss: u8,
    sack_mask: u16,
    sack_base: usize,
    reordered: u8,
    duplicates: u32,
    corrupted: u8,
    fin_sent: bool,
    control_loss: u8,
}

impl Injection {
    fn validate(self) -> io::Result<()> {
        eprintln!(
            "faults pid={} data_dropped={} cumulative_ack_dropped={} sack_dropped={} sack_base={} sack_mask={:#06x} reordered={} duplicated={} crc_corrupted={} control_loss={}",
            std::process::id(),
            self.dropped,
            self.ack_loss,
            u8::from(self.sack_mask != 0),
            self.sack_base,
            self.sack_mask,
            self.reordered,
            self.duplicates,
            self.corrupted,
            self.control_loss
        );
        check(
            self.dropped == 3
                && self.ack_loss == 1
                && self.sack_mask != 0
                && self.reordered == 1
                && self.duplicates >= 2
                && self.corrupted == 1
                && self.control_loss == 1,
            "incomplete on-path fault coverage",
        )
    }
}

/// Faults are applied to complete wire frames on the sender side, then sent on
/// the real socket or mapping. Both the client and responder use this adapter.
struct Link {
    cut: Option<Cut>,
    io: Box<dyn Transport>,
    fault: Option<Shared>,
    held: Option<Vec<u8>>,
}

pub(super) struct Cut {
    pub hit: std::sync::mpsc::SyncSender<()>,
    pub resume: std::sync::mpsc::Receiver<()>,
}

impl Transport for Link {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
        // The crash regression kills the actual process after sending the
        // first fragment, before issuing any of the remaining WRITE frames.
        if packet.len() > 1000
            && let Some(cut) = self.cut.take()
        {
            self.io.transmit(packet)?;
            cut.hit.send(()).map_err(|_| ErrorKind::BrokenPipe)?;
            cut.resume
                .recv_timeout(Duration::from_secs(4))
                .map_err(|_| ErrorKind::TimedOut)?;
            return Ok(());
        }
        let Some(fault) = self.fault.as_ref() else {
            return self.io.transmit(packet);
        };
        let mut f = fault.lock().unwrap();
        let n = u32::from_be_bytes(packet[28..32].try_into().unwrap()) as usize;
        let i = u16::from_be_bytes([packet[32], packet[33]]) as usize;
        if packet[16..20] == [0; 4] {
            // Lose the first HELLO response and the first final FIN ACK.
            if packet[4..6] == [0, 0] && packet[40..] == [6] {
                f.fin_sent = true;
            }
            let hello = packet[4..6] == [1, 0] && packet[20..28] == [0; 8];
            let fin = f.fin_sent && packet[4..6] == [0, 1];
            if f.control_loss == 0 && (hello || fin) {
                f.control_loss = 1;
                return Ok(());
            }
        }
        if n > 100_000 {
            if packet[5] == 1 {
                // Lose a genuinely selective ACK as well as a plain
                // cumulative one. The first ACK normally has no gap.
                let mask = u16::from_be_bytes([packet[34], packet[35]]);
                if mask != 0 && f.sack_mask == 0 {
                    f.sack_base = i;
                    f.sack_mask = mask;
                    return Ok(());
                }
                if mask == 0 && f.ack_loss == 0 {
                    f.ack_loss += 1;
                    return Ok(());
                }
            } else {
                match i {
                    2 if f.dropped < 3 => {
                        f.dropped += 1;
                        return Ok(());
                    }
                    3 if f.reordered == 0 => {
                        self.held = Some(packet.to_vec());
                        return Ok(());
                    }
                    4 if self.held.is_some() => {
                        self.io.transmit(packet)?;
                        self.io.transmit(&self.held.take().unwrap())?;
                        f.reordered += 1;
                        return Ok(());
                    }
                    6 if f.corrupted == 0 => {
                        f.corrupted += 1;
                        let mut bad = packet.to_vec();
                        bad[40] ^= 1;
                        return self.io.transmit(&bad);
                    }
                    5 => {
                        self.io.transmit(packet)?;
                        f.duplicates += 1;
                    }
                    _ if i + 1 == n.div_ceil(1200) => {
                        self.io.transmit(packet)?;
                        f.duplicates += 1;
                    }
                    _ => {}
                }
            }
        }
        self.io.transmit(packet)
    }
    fn receive(&mut self, into: &mut [u8], timeout: Duration) -> io::Result<usize> {
        self.io.receive(into, timeout)
    }
}

fn link(io: Box<dyn Transport>, inject: bool) -> (Link, Option<Shared>) {
    let fault = inject.then(|| Arc::new(Mutex::new(Injection::default())));
    (
        Link {
            io,
            fault: fault.clone(),
            held: None,
            cut: None,
        },
        fault,
    )
}

pub(crate) fn worker(
    backend: &str,
    port: &str,
    peer: &str,
    mode: &str,
    cc: &str,
) -> io::Result<()> {
    let config = v2::Config {
        congestion_control: match cc {
            "on" => true,
            "off" => false,
            _ => return Err(ErrorKind::InvalidInput.into()),
        },
    };
    let mut control =
        TcpStream::connect_timeout(&local(parse(port)?).into(), Duration::from_secs(4))?;
    // Finish the blocking rendezvous before Stream takes sole ownership
    // and enables nonblocking I/O on Windows. Socket clones share this flag.
    let io: Box<dyn Transport> = if backend == "tcp" {
        control.write_all(b"OK")?;
        Box::new(v2::Stream::new(control)?)
    } else {
        let endpoint: Box<dyn Transport> = if backend == "shm" {
            Box::new(Channel::open(peer)?)
        } else {
            let mut s = Socket::bind(backend, local(0))?;
            s.connect(local(parse(peer)?))?;
            control.write_all(&s.local_addr()?.port().to_be_bytes())?;
            Box::new(s)
        };
        control.write_all(b"OK")?;
        drop(control);
        endpoint
    };
    let (endpoint, stats) = link(io, mode == "inject");
    let result = if let Some(qps) = mode.strip_prefix("word-replay-") {
        super::atomic::serve(endpoint, parse(qps)?, config)?
    } else if mode == "atomic" {
        let (io, faults) = chaos::wrap(endpoint, true);
        let result = v2::serve_with(io, Access::ALL, config)?;
        faults.validate(true, &result)?;
        result
    } else {
        v2::serve_with(endpoint, Access::ALL, config)?
    };
    if let Some(f) = stats {
        f.lock().unwrap().validate()?;
    }
    resources::released()?;
    check(
        result.remaining == (0, 0, 0, 0, 0),
        "live peer verbs at close",
    )?;
    if mode == "inject" {
        validate_recovery(&result)?;
    }
    println!(
        "{} {} {} {} {} {} {} {result:?}",
        result.operations,
        result.receives,
        result.peak_batch,
        result.batches,
        result.inflight_requests,
        result.inflight_windows,
        result.credit_refills
    );
    println!("{}", result.metrics.to_json());
    Ok(())
}

pub(super) struct Peer {
    child: Child,
    cut: Option<Cut>,
    faults: Option<Shared>,
    pub atomic: Option<chaos::Faults>,
    config: v2::Config,
}

impl Drop for Peer {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Peer {
    pub fn connect(backend: &str, inject: bool, cut: Option<Cut>) -> io::Result<(Self, Client)> {
        Self::spawn(
            backend,
            if inject { "inject" } else { "normal" },
            cut,
            v2::Config::default(),
        )
    }
    pub fn configured(backend: &str, config: v2::Config) -> io::Result<(Self, Client)> {
        Self::spawn(backend, "normal", None, config)
    }
    pub fn word_replay(
        backend: &str,
        qps: usize,
        config: v2::Config,
    ) -> io::Result<(Self, Client)> {
        Self::spawn(backend, &format!("word-replay-{qps}"), None, config)
    }
    pub fn chaos(backend: &str, config: v2::Config) -> io::Result<(Self, Client)> {
        Self::spawn(backend, "atomic", None, config)
    }
    fn spawn(
        backend: &str,
        mode: &str,
        cut: Option<Cut>,
        config: v2::Config,
    ) -> io::Result<(Self, Client)> {
        let listener = TcpListener::bind(local(0))?;
        let name = super::super::unique();
        let mapping = if backend == "shm" {
            Some(Channel::create(&name)?)
        } else {
            None
        };
        let socket = match backend {
            "udp" | "rio" => Some(Socket::bind(backend, local(0))?),
            "shm" | "tcp" => None,
            _ => return Err(io::Error::other("backend must be shm, udp, rio or tcp")),
        };
        let address = if let Some(s) = &socket {
            s.local_addr()?.port().to_string()
        } else {
            name
        };
        let child = Command::new(std::env::current_exe()?)
            .args([
                "v2-peer",
                backend,
                &listener.local_addr()?.port().to_string(),
                &address,
                mode,
                if config.congestion_control {
                    "on"
                } else {
                    "off"
                },
            ])
            .stdout(Stdio::piped())
            .stdin(Stdio::null())
            .spawn()?;
        let mut peer = Self {
            child,
            cut,
            faults: None,
            atomic: None,
            config,
        };
        let start = Instant::now();
        listener.set_nonblocking(true)?;
        let mut stream = loop {
            match listener.accept() {
                Ok((s, _)) => break s,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    check(peer.child.try_wait()?.is_none(), "peer exited before ready")?;
                    check(
                        start.elapsed() < Duration::from_secs(8),
                        "peer startup timeout",
                    )?;
                    thread::sleep(Duration::from_millis(2));
                }
                Err(e) => return Err(e),
            }
        };
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let mut word = [0u8; 2];
        if let Some(mut s) = socket {
            stream.read_exact(&mut word)?;
            s.connect(local(u16::from_be_bytes(word)))?;
            stream.read_exact(&mut word)?;
            check(&word == b"OK", "peer startup")?;
            return peer.start(Box::new(s), mode);
        }
        stream.read_exact(&mut word)?;
        check(&word == b"OK", "peer startup")?;
        if let Some(m) = mapping {
            peer.start(Box::new(m), mode)
        } else {
            peer.start(Box::new(v2::Stream::new(stream)?), mode)
        }
    }
    fn start(mut self, io: Box<dyn Transport>, mode: &str) -> io::Result<(Self, Client)> {
        let (mut endpoint, stats) = link(io, mode == "inject");
        endpoint.cut = self.cut.take();
        self.faults = stats;
        let client = if mode == "atomic" {
            let (io, faults) = chaos::wrap(endpoint, false);
            self.atomic = Some(faults);
            Client::connect_with(io, self.config)?
        } else {
            Client::connect_with(endpoint, self.config)?
        };
        Ok((self, client))
    }
    pub fn verify(mut self, stats: &v2::Stats, verbose: bool) -> io::Result<String> {
        let start = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait()? {
                break status;
            }
            check(
                start.elapsed() < Duration::from_secs(6),
                "peer shutdown timeout",
            )?;
            thread::sleep(Duration::from_millis(2));
        };
        // The peer writes its own fault counters to our inherited stderr.
        // Wait for exit before formatting ours, so each line stays intact
        // even when the runtime writes individual fields separately.
        if let Some(f) = self.faults.take() {
            f.lock().unwrap().validate()?;
        }
        check(status.success(), "peer returned failure")?;
        let mut report = String::new();
        self.child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut report)?;
        check(
            report.starts_with(&format!(
                "{} {} {} {} {} {} {} ",
                stats.operations,
                stats.receives,
                stats.peak_batch,
                stats.batches,
                stats.inflight_requests,
                stats.inflight_windows,
                stats.credit_refills
            )),
            "peer completion totals differ",
        )?;
        let (status, metrics) = report
            .trim()
            .split_once('\n')
            .ok_or(ErrorKind::InvalidData)?;
        let metrics = metrics.trim();
        check(
            metrics.starts_with('{') && metrics.ends_with('}'),
            "missing peer metrics",
        )?;
        if verbose {
            eprintln!("peer_pid={} peer={}", self.child.id(), status.trim());
        }
        Ok(metrics.to_owned())
    }
    pub fn crash(&mut self) -> io::Result<()> {
        self.child.kill()?;
        check(!self.child.wait()?.success(), "peer did not exit abruptly")
    }
}

#[cfg(windows)]
fn session_cpu(child: &Child) -> io::Result<[u64; 2]> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::{
        Foundation::{FILETIME, HANDLE},
        System::Threading::{GetCurrentProcess, GetProcessTimes},
    };
    let measure = |process: HANDLE| -> io::Result<u64> {
        let [mut start, mut end, mut kernel, mut user] = [FILETIME::default(); 4];
        // SAFETY: both process handles are live during sampling. Each pointer
        // uniquely addresses an initialized FILETIME until the call returns.
        if unsafe { GetProcessTimes(process, &mut start, &mut end, &mut kernel, &mut user) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let ticks = |t: FILETIME| (u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime);
        Ok((ticks(kernel) + ticks(user)) * 100)
    };
    // SAFETY: the pseudo-handle denotes this live process.
    Ok([
        measure(unsafe { GetCurrentProcess() })?,
        measure(child.as_raw_handle())?,
    ])
}
#[cfg(target_os = "linux")]
fn session_cpu(child: &Child) -> io::Result<[u64; 2]> {
    let measure = |pid: u32| -> io::Result<u64> {
        let mut sum = 0;
        for task in std::fs::read_dir(format!("/proc/{pid}/task"))? {
            let info = std::fs::read_to_string(task?.path().join("schedstat"))?;
            sum += info
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or(ErrorKind::InvalidData)?;
        }
        Ok(sum)
    };
    Ok([measure(std::process::id())?, measure(child.id())?])
}

pub(crate) fn session_idle(backend: &str, ms: &str) -> io::Result<()> {
    let ms: u64 = parse(ms)?;
    check(
        (1000..=60_000).contains(&ms),
        "session-idle takes 1000..60000 ms",
    )?;
    warm(backend, 1)?;
    resources::measure(|| {
        let (peer, c) = Peer::connect(backend, false, None)?;
        let mut task = Task::create(c.clone(), 64)?;
        task.mix(4)?;
        let before = session_cpu(&peer.child)?;
        let start = Instant::now();
        thread::sleep(Duration::from_millis(ms));
        let elapsed = start.elapsed().as_secs_f64() * 1000.;
        let after = session_cpu(&peer.child)?;
        let [parent, child] =
            std::array::from_fn(|i| after[i].saturating_sub(before[i]) as f64 / 1e6);
        task.mix(4)?;
        task.close()?;
        let stats = c.finish()?;
        check(
            stats.heartbeats >= 2 && stats.operations == 8,
            "session failed to stay live",
        )?;
        peer.verify(&stats, true)?;
        println!("backend,wall_ms,requester_cpu_ms,responder_cpu_ms,total_cpu_pct,heartbeats");
        println!(
            "{backend},{elapsed:.3},{parent:.3},{child:.3},{:.3},{}",
            (parent + child) * 100. / elapsed,
            stats.heartbeats
        );
        Ok(())
    })
}
