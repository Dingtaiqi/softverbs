//! Validate single/batch agreement, independent permissions and a shared word.
use soft_rdma_core::{Access, Opcode::*, Status, WorkRequest};
use soft_rdma_net::{
    Socket,
    v2::{self, Client, Fault, Registry, RemoteSge},
};
use std::{io, thread};

#[test]
fn a_single_qp_batches_wr_errors_without_losing_receive_credits() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    let mut q = c.open()?;
    let dst = c.register(16, Access::ALL)?;
    let denied = c.register(
        8,
        Access::REMOTE_READ | Access::REMOTE_WRITE | Access::LOCAL_WRITE,
    )?;
    let atomic = c.register(8, Access::REMOTE_ATOMIC)?;
    let mut reg = Registry::default();
    let m = reg.register(256, Access::ALL).unwrap();
    let readonly = reg.register(8, Access::REMOTE_READ).unwrap();
    let mut faa = m.request(1, AtomicFetchAndAdd, 8);
    faa.rkey = dst.rkey;
    faa.compare_add = u64::MAX;
    let send = m.request(2, Send, 8);
    let imm = WorkRequest {
        opcode: RdmaWriteWithImm,
        immediate: u32::MAX,
        remote_offset: 8,
        ..faa
    };
    let recv = RemoteSge {
        rkey: dst.rkey,
        offset: 8,
        len: 8,
    };
    assert!(matches!(
        q.post_recv_batch(&[(33, recv), (34, RemoteSge { rkey: 0, ..recv })]),
        Err(Fault::Work(Status::RemAccessErr))
    ));
    assert_eq!(
        q.post_send_batch(&mut reg, &[send, imm])?
            .iter()
            .map(|w| w.status)
            .collect::<Vec<_>>(),
        [Status::ReceiverNotReady; 2]
    );
    q.post_recv_batch(&[(7, recv), (8, recv)])?;
    let bad = [
        (
            WorkRequest {
                rkey: denied.rkey,
                ..faa
            },
            Status::RemAccessErr,
        ),
        (WorkRequest { rkey: 0, ..faa }, Status::RemAccessErr),
        (
            WorkRequest {
                remote_offset: 1,
                ..faa
            },
            Status::RemAccessErr,
        ),
        (
            WorkRequest {
                remote_offset: 16,
                ..faa
            },
            Status::RemAccessErr,
        ),
        (
            WorkRequest {
                remote_offset: u64::MAX - 7,
                ..faa
            },
            Status::RemAccessErr,
        ),
        (
            WorkRequest {
                lkey: readonly.lkey(),
                ..faa
            },
            Status::LocalAccessErr,
        ),
        (
            WorkRequest {
                local_offset: 1,
                ..faa
            },
            Status::LocalLengthErr,
        ),
        (WorkRequest { len: 4, ..faa }, Status::LocalLengthErr),
        (
            WorkRequest {
                opcode: RdmaRead,
                rkey: atomic.rkey,
                ..faa
            },
            Status::RemAccessErr,
        ),
        (
            WorkRequest {
                opcode: RdmaWrite,
                rkey: atomic.rkey,
                ..faa
            },
            Status::RemAccessErr,
        ),
        (WorkRequest { rkey: 0, ..imm }, Status::RemAccessErr),
    ];
    assert_eq!(
        q.submit(&mut reg, faa, &[m.sge(0, 4), m.sge(4, 4)])?.status,
        Status::LocalLengthErr
    );
    let cas = WorkRequest {
        id: 3,
        opcode: AtomicCmpAndSwp,
        swap: 7,
        local_offset: 8,
        ..faa
    };
    let mut list = bad.map(|(w, _)| w).to_vec();
    list.extend([
        faa,
        cas,
        WorkRequest {
            local_offset: 16,
            ..cas
        },
        send,
        imm,
    ]);
    reg.scatter(&[m.sge(0, 256)], &[0xcc; 256]).unwrap();
    let cw = q.post_send_batch(&mut reg, &list)?;
    assert_eq!(cw.len(), list.len());
    for ((wr, status), wc) in bad.iter().zip(&cw) {
        assert_eq!((wc.status, wc.bytes, wc.opcode), (*status, 0, wr.opcode));
    }
    assert!(
        cw[bad.len()..]
            .iter()
            .all(|w| w.status == Status::Success && w.bytes == 8)
    );
    for (i, n) in [0, u64::MAX, 7].into_iter().enumerate() {
        assert_eq!(
            reg.gather(&[m.sge(i as u64 * 8, 8)]).unwrap(),
            n.to_le_bytes()
        );
    }
    assert!(q.poll_cq_batch(0)?.is_empty());
    let recv1 = q.poll_cq_batch(1)?;
    assert_eq!((recv1[0].id, recv1[0].immediate), (7, None));
    let recv2 = q.poll_cq_batch(64)?;
    assert_eq!((recv2[0].id, recv2[0].immediate), (8, Some(u32::MAX)));
    assert!(q.poll_cq_batch(64)?.is_empty());
    assert_eq!(
        q.submit(
            &mut reg,
            WorkRequest {
                rkey: atomic.rkey,
                ..faa
            },
            &[m.sge(0, 8)]
        )?
        .bytes,
        8
    );
    c.deregister(atomic.rkey)?;
    assert_eq!(
        q.submit(
            &mut reg,
            WorkRequest {
                rkey: atomic.rkey,
                ..faa
            },
            &[m.sge(0, 8)]
        )?
        .status,
        Status::RemAccessErr
    );
    q.close()?;
    c.deregister(dst.rkey)?;
    c.deregister(denied.rkey)?;
    let client = c.finish()?;
    let server = peer.join().unwrap()?;
    for s in [client, server] {
        assert_eq!((s.operations, s.receives), (6, 2));
        assert_eq!(s.peak_batch, list.len() - 3);
    }
    Ok(())
}

#[test]
fn cross_qp_fetch_add_returns_each_old_word_exactly_once() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    let dst = c.register(8, Access::REMOTE_ATOMIC)?;
    let mut jobs = Vec::new();
    for _ in 0..4 {
        let mut q = c.open()?;
        jobs.push(thread::spawn(move || -> io::Result<Vec<u64>> {
            let mut reg = Registry::default();
            let m = reg.register(256, Access::LOCAL_WRITE).unwrap();
            let mut wr = m.request(0, AtomicFetchAndAdd, 8);
            wr.rkey = dst.rkey;
            wr.compare_add = 1;
            let list: Vec<_> = (0..32)
                .map(|i| WorkRequest {
                    id: i,
                    local_offset: i * 8,
                    ..wr
                })
                .collect();
            let mut values = Vec::new();
            for _ in 0..16 {
                let cq = q.post_send_batch(&mut reg, &list)?;
                assert_eq!(cq.len(), 32);
                assert!(cq.iter().all(|x| x.status == Status::Success));
                let bytes = reg.gather(&[m.sge(0, 256)]).unwrap();
                values.extend(
                    bytes
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .copied()
                        .map(u64::from_le_bytes),
                );
            }
            q.close()?;
            Ok(values)
        }));
    }
    let mut all = Vec::new();
    for job in jobs {
        all.extend(job.join().unwrap()?);
    }
    all.sort_unstable();
    assert!(all.into_iter().eq(0..2048));
    c.deregister(dst.rkey)?;
    assert_eq!(c.finish()?.peak_batch, 32);
    assert_eq!(peer.join().unwrap()?.operations, 2048);
    Ok(())
}

#[test]
fn lost_result_replays_original_data_even_after_another_qp_changed_the_word() -> io::Result<()> {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering::SeqCst},
            mpsc,
        },
        time::Duration,
    };
    use v2::Transport;
    struct Gate {
        io: Socket,
        closed: Arc<AtomicBool>,
        executed: Option<mpsc::Sender<()>>,
        saved: Option<Vec<u8>>,
    }
    impl Transport for Gate {
        fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
            if p[4..6] == [1, 0] && p[16..20] == 1u32.to_be_bytes() {
                if let Some(saved) = &self.saved {
                    assert_eq!(saved, p, "the original reply must be replayed verbatim");
                } else {
                    self.saved = Some(p.to_vec());
                    self.executed.take().unwrap().send(()).unwrap();
                }
                if self.closed.load(SeqCst) {
                    return Ok(());
                }
            }
            self.io.transmit(p)
        }
        fn receive(&mut self, out: &mut [u8], timeout: Duration) -> io::Result<usize> {
            self.io.receive(out, timeout)
        }
    }
    for op in [AtomicCmpAndSwp, AtomicFetchAndAdd] {
        let (a, b) = Socket::pair("udp")?;
        let (tx, rx) = mpsc::channel();
        let closed = Arc::new(AtomicBool::new(true));
        let gate = Gate {
            io: b,
            closed: closed.clone(),
            executed: Some(tx),
            saved: None,
        };
        let peer = thread::spawn(move || v2::serve(gate, Access::ALL));
        let c = Client::connect(a)?;
        let mut first = c.open()?;
        let mut second = c.open()?;
        let dst = c.register(8, Access::ALL)?;
        let job = thread::spawn(move || -> io::Result<()> {
            let mut reg = Registry::default();
            let m = reg.register(8, Access::LOCAL_WRITE).unwrap();
            let word = [m.sge(0, 8)];
            reg.scatter(&word, &[0xaa; 8]).unwrap();
            let mut wr = m.request(7, op, 8);
            wr.rkey = dst.rkey;
            wr.compare_add = if op == AtomicCmpAndSwp { 0 } else { 11 };
            wr.swap = 11;
            assert_eq!(first.submit(&mut reg, wr, &word)?.bytes, 8);
            assert_eq!(reg.gather(&word).unwrap(), 0u64.to_le_bytes());
            first.close()?;
            Ok(())
        });
        rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let mut reg = Registry::default();
        let m = reg.register(8, Access::LOCAL_WRITE).unwrap();
        let word = [m.sge(0, 8)];
        let mut wr = m.request(8, AtomicFetchAndAdd, 8);
        wr.rkey = dst.rkey;
        wr.compare_add = 31;
        assert_eq!(second.submit(&mut reg, wr, &word)?.bytes, 8);
        assert_eq!(reg.gather(&word).unwrap(), 11u64.to_le_bytes());
        closed.store(false, SeqCst);
        job.join().unwrap()?;
        wr.opcode = RdmaRead;
        assert_eq!(second.submit(&mut reg, wr, &word)?.bytes, 8);
        assert_eq!(reg.gather(&word).unwrap(), 42u64.to_le_bytes());
        second.close()?;
        c.deregister(dst.rkey)?;
        assert_eq!(c.finish()?.operations, 3);
        let stats = peer.join().unwrap()?;
        assert!(stats.retransmits > 0);
        assert_eq!(stats.operations, 3);
    }
    Ok(())
}
