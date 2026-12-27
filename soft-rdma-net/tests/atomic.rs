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
