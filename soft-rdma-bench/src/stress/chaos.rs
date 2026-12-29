//! Deterministic frame faults on both sides of the actual two-process link.
use super::*;
use soft_rdma_core::{WorkRequest, verbs::Transport};
use std::sync::Mutex;

#[derive(Default)]
struct State {
    first: [Option<Vec<u8>>; 4],
    copies: [usize; 4],
    acks: [usize; 4],
    reordered: [bool; 2],
}
#[derive(Clone, Default)]
pub(super) struct Faults(Arc<Mutex<State>>);

struct Disrupt<T> {
    io: T,
    state: Faults,
    responder: bool,
    held: Option<Vec<u8>>,
}
pub(super) fn wrap(io: impl Transport, responder: bool) -> (impl Transport, Faults) {
    let state = Faults::default();
    (
        Disrupt {
            io,
            responder,
            state: state.clone(),
            held: None,
        },
        state,
    )
}

impl<T: Transport> Transport for Disrupt<T> {
    fn receive(&mut self, out: &mut [u8], t: Duration) -> io::Result<usize> {
        self.io.receive(out, t)
    }
    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        // QP 1 is the sole data QP. Control traffic and heartbeat stay intact.
        if p[16..20] != 1u32.to_be_bytes() {
            return self.io.transmit(p);
        }
        let start = u64::from_be_bytes(p[20..28].try_into().unwrap());
        let i = u16::from_be_bytes([p[32], p[33]]);
        let mut f = self.state.0.lock().unwrap();
        // Symmetric request/reply PSN ranges: FAA, CAS hit, CAS miss,
        // two 2-fragment atomic batches, POST, WRITE_WITH_IMM, POLL, READ.
        if let Some(j) = [0, 1, 2, 8].iter().position(|x| *x == start) {
            if p[5] == 0 {
                if !self.responder {
                    check(p[40] == [15, 14, 14, 4][j], "wrong fault target opcode")?;
                }
                f.copies[j] += 1;
                if let Some(first) = &f.first[j] {
                    check(first == p, "retry differs from first wire image")?;
                } else {
                    // Discard the initial request and the initial reply.
                    f.first[j] = Some(p.to_vec());
                    return Ok(());
                }
                if !self.responder && f.copies[j] == 2 {
                    self.io.transmit(p)?; // duplicate at the responder
                }
            } else if !self.responder {
                f.acks[j] += 1;
                if f.acks[j] == 1 {
                    return Ok(());
                } // force a timer-based resend
            }
        }
        if p[5] == 0
            && let Some(j) = [3, 5].iter().position(|x| *x == start)
            && !f.reordered[j]
        {
            if i == 0 {
                self.held = Some(p.to_vec());
                return Ok(());
            }
            if i == 1
                && let Some(first) = self.held.take()
            {
                self.io.transmit(p)?;
                self.io.transmit(p)?;
                f.reordered[j] = true;
                return self.io.transmit(&first);
            }
        }
        self.io.transmit(p)
    }
}

impl Faults {
    fn wait_reack(&self, j: usize) -> io::Result<()> {
        // Do not accidentally acknowledge a reply by issuing new work.
        // Idle heartbeats keep the worker consuming duplicate frames.
        let start = Instant::now();
        while self.0.lock().unwrap().acks[j] < 2 {
            check(
                start.elapsed() < Duration::from_secs(3),
                "missing duplicate response ACK",
            )?;
            thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }
    pub(super) fn validate(&self, responder: bool, stats: &v2::Stats) -> io::Result<()> {
        let f = self.0.lock().unwrap();
        let role = if responder { "responder" } else { "requester" };
        check(
            f.copies.iter().all(|n| *n >= if responder { 3 } else { 2 })
                && f.reordered == [true; 2]
                && (if responder {
                    stats.replays >= 1
                } else {
                    f.acks.iter().all(|n| *n >= 2)
                })
                && stats.retransmits >= 4
                && stats.duplicates >= 4
                && stats.reassembled >= 2,
            "missing atomic fault evidence",
        )?;
        eprintln!(
            "atomic_faults role={role} pid={} data_drops=4 ack_drops={} reorder=2 duplicate={} identical_retries=true attempts={:?} acks={:?} fast_replays={}",
            std::process::id(),
            if responder { 0 } else { 4 },
            if responder { 2 } else { 6 },
            f.copies,
            f.acks,
            stats.replays
        );
        Ok(())
    }
}

pub(crate) fn chaos(backend: &str, opts: Options<'_>) -> io::Result<()> {
    warm(backend, 1)?;
    resources::measure(|| exercise(backend, opts))
}

fn exercise(backend: &str, opts: Options<'_>) -> io::Result<()> {
    use Opcode::*;
    let (peer, c) = Peer::chaos(backend, opts.config)?;
    let trace = peer.atomic.as_ref().unwrap();
    let mut q = c.open()?;
    check(q.id() == 1, "chaos QP number")?;
    let mut reg = Registry::default();
    let m = reg.register(1792, Access::ALL).map_err(status)?;
    let r = c.register(1536, Access::ALL)?;
    let word = [m.sge(0, 8)];
    let mut wr = m.request(1, AtomicFetchAndAdd, 8);
    wr.rkey = r.rkey;
    wr.compare_add = 1;
    for (i, old) in [0u64, 1, 7].into_iter().enumerate() {
        if i != 0 {
            wr.opcode = AtomicCmpAndSwp;
            wr.swap = 6 + i as u64;
        }
        wr.id = i as u64 + 1;
        reg.scatter(&word, &[0xa5; 8]).map_err(status)?;
        let wc = q.submit(&mut reg, wr, &word)?;
        check(
            wc.id == wr.id
                && wc.status == Status::Success
                && wc.bytes == 8
                && reg.gather(&word).map_err(status)? == old.to_le_bytes(),
            "replayed atomic returned wrong old value",
        )?;
        trace.wait_reack(i)?;
    }
    let mut value = 7u64;
    for op in [AtomicFetchAndAdd, AtomicCmpAndSwp] {
        let mut batch = Vec::new();
        let mut expected = Vec::new();
        for i in 0..31 {
            let next = value + if op == AtomicFetchAndAdd { 1 } else { 11 };
            batch.push(WorkRequest {
                id: i,
                local_offset: 8 * i,
                opcode: op,
                compare_add: if op == AtomicFetchAndAdd { 1 } else { value },
                swap: next,
                ..wr
            });
            expected.extend_from_slice(&value.to_le_bytes());
            value = next;
        }
        batch.push(WorkRequest {
            opcode: RdmaRead,
            id: 31,
            local_offset: 256,
            len: 1536,
            ..wr
        });
        let cq = q.post_send_batch(&mut reg, &batch)?;
        check(
            cq.len() == 32
                && cq.iter().zip(&batch).all(|(wc, wr)| {
                    wc.id == wr.id && wc.status == Status::Success && wc.bytes == wr.len
                }),
            "invalid reordered batch completions",
        )?;
        check(
            reg.gather(&[m.sge(0, 248)]).map_err(status)? == expected,
            "reordered batch old values",
        )?;
        let mut snapshot = vec![0u8; 1536];
        snapshot[..8].copy_from_slice(&value.to_le_bytes());
        check(
            reg.gather(&[m.sge(256, 1536)]).map_err(status)? == snapshot,
            "reordered batch final state",
        )?;
    }
    q.post_receive(
        99,
        &[RemoteSge {
            rkey: r.rkey,
            offset: 1024,
            len: 1,
        }],
    )?;
    reg.scatter(&word, b"exactly1").map_err(status)?;
    wr.opcode = RdmaWriteWithImm;
    wr.remote_offset = 8;
    wr.immediate = 0xfeedbeef;
    check(
        q.submit(&mut reg, wr, &word)?.bytes == 8,
        "immediate completion",
    )?;
    trace.wait_reack(3)?;
    let wc = q.poll_receive()?;
    check(
        wc.id == 99 && wc.bytes == 8 && wc.immediate == Some(wr.immediate),
        "wrong immediate data",
    )?;
    wr.opcode = RdmaRead;
    wr.len = 16;
    wr.remote_offset = 0;
    let sg = [m.sge(0, 16)];
    check(q.submit(&mut reg, wr, &sg)?.bytes == 16, "final READ")?;
    let data = reg.gather(&sg).map_err(status)?;
    check(
        data[..8] == value.to_le_bytes() && &data[8..] == b"exactly1",
        "wrong final bytes",
    )?;
    let queue = (q.id(), q.metrics());
    q.close()?;
    c.deregister(r.rkey)?;
    reg.deregister(m).map_err(status)?;
    drop(q);
    let stats = c.finish()?;
    check(
        stats.operations == 69
            && stats.receives == 1
            && stats.peak_batch == 32
            && stats.batches == 2,
        "execution count mismatch",
    )?;
    trace.validate(false, &stats)?;
    let remote = peer.verify(&stats, true)?;
    if opts.json {
        let workload = format!(
            r#""atomic_old_values":65,"cas_miss":1,"immediate_cqe":1,"final_word":{value},"verified":true"#
        );
        report::metrics(backend, "chaos", opts, &stats, &remote, &[queue], &workload);
        return Ok(());
    }
    println!(
        "PASS backend={backend} request_loss=4 response_loss=4 ack_loss=4 reordered=4 duplicated=8 atomic_old_values=65 cas_miss=1 immediate_cqe=1 final_word={value} operations=69"
    );
    Ok(())
}
