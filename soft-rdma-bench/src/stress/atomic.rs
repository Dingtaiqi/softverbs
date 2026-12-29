// SPDX-License-Identifier: MIT OR Apache-2.0
//! Synchronized waves on one actual remote word. Every QP has an
//! independent submitter. Replies are checked against a sequential history
//! that must respect the observed invocation/response intervals.
use super::*;
use crate::histogram;
use soft_rdma_core::verbs::Transport;
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
    mpsc,
};

#[derive(Default)]
struct Evidence {
    request: Option<Vec<u8>>,
    reply: Option<Vec<u8>>,
    requests: usize,
    drops: usize,
    released: bool,
}

struct Hold<T> {
    io: T,
    probes: Arc<Mutex<Vec<Evidence>>>,
}

// A single eight-byte atomic consumes one request PSN and one response
// PSN. Only the first FAA and the first CAS on each data QP are selected.
// Ignore control, ACK and heartbeat traffic. The final READ uses a new QP.
fn selected(p: &[u8], direction: u8) -> Option<usize> {
    if p.len() < 40 || &p[..4] != b"SRD2" || p[4..8] != [direction, 0, 0, 0] {
        return None;
    }
    let qp = u32::from_be_bytes(p[16..20].try_into().unwrap());
    let psn = u64::from_be_bytes(p[20..28].try_into().unwrap());
    if !(1..=MAX_QPS as u32).contains(&qp) || psn > 1 {
        return None;
    }
    Some(2 * (qp as usize - 1) + psn as usize)
}

impl<T: Transport> Transport for Hold<T> {
    fn receive(&mut self, out: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let n = self.io.receive(out, timeout)?;
        let p = &out[..n];
        if let Some(i) = selected(p, 0)
            && let Some(probe) = self.probes.lock().unwrap().get_mut(i)
        {
            check(
                p.len() == 77 && p[40] == [15, 14][i % 2],
                "unexpected atomic request",
            )?;
            check(
                probe.request.get_or_insert_with(|| p.to_vec()) == p,
                "request image changed",
            )?;
            probe.requests += 1;
        }
        Ok(n)
    }

    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        if let Some(i) = selected(p, 1)
            && let Some(probe) = self.probes.lock().unwrap().get_mut(i)
        {
            check(p.len() == 49 && p[40] == 0, "unexpected atomic reply")?;
            check(
                probe.reply.get_or_insert_with(|| p.to_vec()) == p,
                "cached old value changed",
            )?;
            // Suppress even timer-based reply retries until the actual
            // requester retransmits. A later client retry must not execute.
            if probe.requests < 2 {
                probe.drops += 1;
                return Ok(());
            }
            probe.released = true;
        }
        self.io.transmit(p)
    }
}

pub(super) fn serve(io: impl Transport, qps: usize, config: v2::Config) -> io::Result<v2::Stats> {
    check((1..=MAX_QPS).contains(&qps), "invalid replay QP count")?;
    let probes = Arc::new(Mutex::new(
        (0..2 * qps).map(|_| Evidence::default()).collect(),
    ));
    let result = v2::serve_with(
        Hold {
            io,
            probes: probes.clone(),
        },
        Access::ALL,
        config,
    )?;
    let state = probes.lock().unwrap();
    check(
        state
            .iter()
            .all(|p| p.requests >= 2 && p.drops >= 1 && p.released),
        "missing real request retry or result release",
    )?;
    let min_replays = state.len() as u64;
    check(
        result.replays >= min_replays && result.metrics.atomic_replays >= min_replays,
        "missing cached atomic replay",
    )?;
    eprintln!(
        "atomic_faults targets={} response_drops={} requests={} identical_replies=true atomic_replays={}",
        state.len(),
        state.iter().map(|p| p.drops).sum::<usize>(),
        state.iter().map(|p| p.requests).sum::<usize>(),
        result.metrics.atomic_replays
    );
    Ok(result)
}

#[derive(Clone, Copy)]
struct Wave {
    index: usize,
    expected: u64,
    cas: bool,
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    qp: usize,
    old: u64,
    begin: u64,
    end: u64,
    ns: u64,
}

// Peak overlap of the actual calls, without counting time spent
// waiting at the phase boundary. Each endpoint is a unique ticket.
fn overlap(events: &[Sample]) -> usize {
    events
        .iter()
        .map(|x| {
            events
                .iter()
                .filter(|y| y.begin <= x.begin && x.begin < y.end)
                .count()
        })
        .max()
        .unwrap_or(0)
}

// Every update succeeds once per FAA. The first compare in a wave wins,
// every other compare observes exactly its successor. Since the waves
// have a barrier, the resulting per-wave orders concatenate. For a fixed
// order there must be a point inside each operation's interval no earlier
// than the maximum invocation ticket of its predecessors.
fn linearize(wave: Wave, samples: &mut [Sample]) -> io::Result<()> {
    samples.sort_unstable_by_key(|s| (s.old, s.begin));
    let mut seen = 0u32;
    let mut last = 0;
    for (rank, s) in samples.iter().enumerate() {
        let delta = if wave.cas {
            u64::from(rank != 0)
        } else {
            rank as u64
        };
        check(
            s.old == wave.expected + delta,
            "old values violate atomic linearization",
        )?;
        check(
            (1..=samples.len()).contains(&s.qp) && seen & (1 << s.qp) == 0,
            "missing or duplicate QP",
        )?;
        seen |= 1 << s.qp;
        last = last.max(s.begin);
        check(last < s.end, "atomic history violates real-time order")?;
    }
    Ok(())
}

struct Submitter {
    q: Queue,
    remote: u32,
    mem: Registry,
    result: MemoryRegion,
}

impl Submitter {
    fn new(c: &Client, remote: u32) -> io::Result<Self> {
        let mut mem = Registry::default();
        let result = mem.register(8, Access::LOCAL_WRITE).map_err(status)?;
        Ok(Self {
            q: c.open()?,
            remote,
            mem,
            result,
        })
    }
    fn issue(&mut self, wave: Wave, clock: &AtomicU64) -> io::Result<Sample> {
        let op = if wave.cas {
            Opcode::AtomicCmpAndSwp
        } else {
            Opcode::AtomicFetchAndAdd
        };
        let id = (wave.index as u64) << 32 | u64::from(self.q.id());
        let mut wr = self.result.request(id, op, 8);
        wr.rkey = self.remote;
        wr.compare_add = if wave.cas { wave.expected } else { 1 };
        wr.swap = if wave.cas { wave.expected + 1 } else { 0 };
        let sg = [self.result.sge(0, 8)];
        self.mem
            .scatter(&sg, &u64::MAX.to_le_bytes())
            .map_err(status)?;
        let begin = clock.fetch_add(1, Ordering::SeqCst);
        let start = Instant::now();
        let wc = self.q.submit(&mut self.mem, wr, &sg)?;
        let ns = start.elapsed().as_nanos() as u64;
        let end = clock.fetch_add(1, Ordering::SeqCst);
        check(
            wc.status == Status::Success
                && wc.opcode == op
                && wc.bytes == 8
                && wc.id == id
                && wc.immediate.is_none(),
            "atomic work completion mismatch",
        )?;
        let old = u64::from_le_bytes(self.mem.gather(&sg).map_err(status)?.try_into().unwrap());
        Ok(Sample {
            qp: self.q.id() as usize,
            old,
            begin,
            end,
            ns,
        })
    }
    fn close(mut self) -> io::Result<(u32, v2::Metrics)> {
        check(
            self.q.poll_cq_batch(1)?.is_empty(),
            "atomic consumed a receive",
        )?;
        let counters = (self.q.id(), self.q.metrics());
        self.q.close()?;
        self.mem.deregister(self.result).map_err(status)?;
        check(self.mem.allocated() == (0, 0), "live atomic MR")?;
        Ok(counters)
    }
}

struct Timings {
    mixed: Vec<u64>,
    faa: Vec<u64>,
    cas: Vec<u64>,
    elapsed: Duration,
    peak_concurrent: usize,
    overlapping_waves: usize,
    hits: usize,
}

fn waves(workers: &mut [Submitter], rounds: usize) -> io::Result<Timings> {
    let clock = &AtomicU64::new(0);
    let qps = workers.len();
    let count = qps * rounds;
    let mut timings = Timings {
        mixed: Vec::with_capacity(2 * count),
        faa: Vec::with_capacity(count),
        cas: Vec::with_capacity(count),
        elapsed: Duration::ZERO,
        peak_concurrent: 0,
        overlapping_waves: 0,
        hits: 0,
    };
    thread::scope(|scope| -> io::Result<()> {
        let (replies, rx) = mpsc::sync_channel(qps);
        let mut commands = Vec::new();
        for worker in workers {
            let (tx, issue) = mpsc::sync_channel(1);
            let results = replies.clone();
            commands.push(tx);
            scope.spawn(move || {
                for wave in issue {
                    let result = worker.issue(wave, clock);
                    let failed = result.is_err();
                    if results.send(result).is_err() || failed {
                        break;
                    }
                }
            });
        }
        drop(replies);
        // The coordinator drops every sender on error. No peer thread can
        // be left blocked on a barrier that has lost a participant.
        let mut records = Vec::with_capacity(qps);
        let start = Instant::now();
        for index in 0..2 * rounds {
            let cas = index % 2 != 0;
            let expected = ((index / 2) * (qps + 1) + if cas { qps } else { 0 }) as u64;
            let wave = Wave {
                index,
                expected,
                cas,
            };
            for command in &commands {
                command
                    .send(wave)
                    .map_err(|_| io::Error::other("atomic worker stopped"))?;
            }
            records.clear();
            for _ in 0..qps {
                let s = rx
                    .recv_timeout(Duration::from_secs(18))
                    .map_err(|_| io::Error::other("atomic completion deadline"))??;
                timings.mixed.push(s.ns);
                if cas {
                    timings.cas.push(s.ns)
                } else {
                    timings.faa.push(s.ns)
                }
                records.push(s);
            }
            linearize(wave, &mut records)?;
            let concurrent = overlap(&records);
            timings.peak_concurrent = timings.peak_concurrent.max(concurrent);
            timings.overlapping_waves += usize::from(concurrent >= 2);
            if cas {
                timings.hits += records.iter().filter(|x| x.old == expected).count();
            }
        }
        timings.elapsed = start.elapsed();
        Ok(())
    })?;
    Ok(timings)
}

pub(crate) fn atomic(
    backend: &str,
    queues: &str,
    steps: &str,
    opts: Options<'_>,
) -> io::Result<()> {
    let qps: usize = parse(queues)?;
    let rounds: usize = parse(steps)?;
    check(
        (1..=MAX_QPS).contains(&qps) && (1..=5_000_000 / qps).contains(&rounds),
        "atomic needs 1..16 QPs, at least one wave pair, <= 10000000 total operations",
    )?;
    warm(backend, qps)?;
    resources::measure(|| exercise(backend, qps, rounds, opts))
}

fn exercise(backend: &str, qps: usize, rounds: usize, opts: Options<'_>) -> io::Result<()> {
    let (peer, client) = if opts.replay {
        Peer::word_replay(backend, qps, opts.config)?
    } else {
        Peer::configured(backend, opts.config)?
    };
    let remote = client.register(8, Access::REMOTE_ATOMIC | Access::REMOTE_READ)?;
    let mut workers = (0..qps)
        .map(|_| Submitter::new(&client, remote.rkey))
        .collect::<io::Result<Vec<_>>>()?;
    let mut times = waves(&mut workers, rounds)?;
    let mut metrics = Vec::new();
    for w in workers {
        metrics.push(w.close()?);
    }
    // Use an independent queue for the final READ. The remote registration
    // deliberately lacks REMOTE_WRITE. Only atomics could have updated it.
    let mut observer = Submitter::new(&client, remote.rkey)?;
    let mut rd = observer.result.request(0, Opcode::RdmaRead, 8);
    rd.rkey = remote.rkey;
    let sg = [observer.result.sge(0, 8)];
    let wc = observer.q.submit(&mut observer.mem, rd, &sg)?;
    check(
        wc.status == Status::Success && wc.bytes == 8 && wc.opcode == Opcode::RdmaRead,
        "final READ failed",
    )?;
    let word = u64::from_le_bytes(
        observer
            .mem
            .gather(&sg)
            .map_err(status)?
            .try_into()
            .unwrap(),
    );
    observer.close()?;
    let expected = rounds * (qps + 1);
    let lost = (expected as u64).saturating_sub(word);
    let duplicate = word.saturating_sub(expected as u64);
    check(
        word == expected as u64,
        "atomic count lost or applied twice",
    )?;
    client.deregister(remote.rkey)?;
    let stats = client.finish()?;
    let count = times.faa.len();
    let submitted = times.mixed.len();
    let concurrent = times.peak_concurrent;
    let overlapping_waves = times.overlapping_waves;
    let hits = times.hits;
    check(
        count == qps * rounds
            && times.cas.len() == count
            && hits == rounds
            && submitted == 2 * count,
        "missing phase or CAS winner",
    )?;
    check(
        !opts.replay || qps == 1 || overlapping_waves > 0,
        "no concurrent retry measurements",
    )?;
    let targets = if opts.replay { qps * 2 } else { 0 };
    check(
        stats.operations == submitted as u64 + 1
            && stats.receives == 0
            && stats.retransmits >= targets as u64,
        "unexpected atomic operation or retry count",
    )?;
    let remote = peer.verify(&stats, true)?;
    resources::released()?;
    let seconds = times.elapsed.as_secs_f64();
    let rate = submitted as f64 / seconds;
    let misses = times.cas.len() - hits;
    let peak = stats.peak_pending;
    eprintln!(
        "PASS atomic backend={backend} qps={qps} rounds={rounds} faa={count} cas={count} cas_hits={hits} cas_misses={misses} final_word={word} peak_pending={peak} peak_concurrent={concurrent} overlapping_waves={overlapping_waves} replay_targets={targets} linearized={submitted}"
    );
    if let Some(path) = opts.histogram {
        histogram::write(
            path,
            backend,
            "atomic",
            [
                ("mixed", times.mixed.as_slice()),
                ("faa", &times.faa),
                ("cas", &times.cas),
            ],
        )?;
        if path == "-" {
            return Ok(());
        }
    }
    times.mixed.sort_unstable();
    let tails = histogram::tails_json(&times.mixed);
    if opts.json {
        let workload = format!(
            r#""iterations":{submitted},"qps":{qps},"rounds":{rounds},"faa":{count},"cas":{count},"cas_hits":{hits},"cas_misses":{misses},"final_word":{word},"expected_word":{expected},"lost_updates":{lost},"duplicate_updates":{duplicate},"linearized":{submitted},"peak_pending":{peak},"peak_concurrent":{concurrent},"overlapping_waves":{overlapping_waves},"replay_targets":{targets},"seconds":{seconds:.6},"ops_s":{rate:.2},{tails},"errors":0,"verified":true"#
        );
        report::metrics(
            backend, "atomic", opts, &stats, &remote, &metrics, &workload,
        );
    } else {
        println!(
            "backend={backend} mode=atomic qps={qps} rounds={rounds} faa={count} cas={count} cas_hits={hits} cas_misses={misses} final_word={word} expected_word={expected} peak_pending={peak} peak_concurrent={concurrent} overlapping_waves={overlapping_waves} replay_targets={targets} linearized={submitted} ops_s={rate:.2} lost_updates={lost} duplicate_updates={duplicate} verified=true"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn event(qp: usize, old: u64, begin: u64, end: u64) -> Sample {
        Sample {
            qp,
            old,
            begin,
            end,
            ns: 1,
        }
    }
    #[test]
    fn overlap_uses_call_boundaries() {
        assert_eq!(
            overlap(&[event(2, 41, 1, 5), event(1, 42, 2, 4), event(3, 43, 3, 6)]),
            3
        );
        assert_eq!(overlap(&[event(2, 41, 1, 2), event(1, 42, 3, 4)]), 1);
    }
    #[test]
    fn arithmetic_alone_does_not_establish_linearizability() {
        let mut wave = Wave {
            index: 0,
            expected: 41,
            cas: false,
        };
        assert!(linearize(wave, &mut [event(2, 41, 1, 6), event(1, 42, 2, 3)]).is_ok());
        assert!(linearize(wave, &mut [event(2, 41, 3, 4), event(1, 42, 1, 2)]).is_err());
        assert!(linearize(wave, &mut [event(2, 41, 1, 4), event(1, 41, 2, 3)]).is_err());
        assert!(linearize(wave, &mut [event(1, 41, 1, 2), event(1, 42, 3, 4)]).is_err());
        wave.cas = true;
        assert!(
            linearize(
                wave,
                &mut [event(2, 41, 1, 6), event(1, 42, 2, 4), event(3, 42, 3, 5)]
            )
            .is_ok()
        );
        assert!(linearize(wave, &mut [event(2, 41, 1, 2), event(1, 41, 3, 4)]).is_err());
        assert!(linearize(wave, &mut [event(2, 42, 1, 2), event(1, 42, 3, 4)]).is_err());
    }
}
