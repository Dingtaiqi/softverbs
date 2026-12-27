// SPDX-License-Identifier: MIT OR Apache-2.0
//! Concurrent QPs must all consume from one responder FIFO on a real
//! mapping. Each successful receive must belong to its issuing QP.
use soft_rdma_core::{Access, Opcode, Status};
use soft_rdma_net::v2::{self, Client, Fault, Registry, RemoteSge};
use soft_rdma_shm::Channel;
use std::{
    io,
    sync::{Arc, Barrier},
    thread,
};

#[test]
fn shared_mapping_four_qps_one_receive_pool() -> io::Result<()> {
    let (a, b) = Channel::pair(&format!("srq_{}", std::process::id()))?;
    let server = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    let pool = c.create_srq(64, 8)?;
    let mr = c.register(64, Access::ALL)?;
    let target = |offset| RemoteSge {
        rkey: mr.rkey,
        offset,
        len: 1,
    };
    for i in 0..64 {
        c.post_srq_receive(pool, 100 + i, &[target(i)])?;
    }
    assert!(matches!(
        c.post_srq_receive(pool, 999, &[target(0)]),
        Err(Fault::Work(Status::QueueFull))
    ));
    assert!(matches!(
        c.deregister(mr.rkey),
        Err(Fault::Work(Status::InvalidState))
    ));
    assert!(!c.poll_srq_limit(pool)?);
    let barrier = Arc::new(Barrier::new(4));
    let mut workers = Vec::new();
    for rank in 1..=4 {
        let mut q = c.open_srq(pool)?;
        let barrier = barrier.clone();
        workers.push(thread::spawn(move || -> io::Result<_> {
            let mut mem = Registry::default();
            let local = mem.register(1, Access::ALL).unwrap();
            let sg = [local.sge(0, 1)];
            mem.scatter(&sg, &[rank]).unwrap();
            let send = local.request(rank as u64, Opcode::Send, 1);
            barrier.wait();
            let mut ids = Vec::new();
            for _ in 0..16 {
                assert_eq!(q.submit(&mut mem, send, &sg)?.status, Status::Success);
                ids.push(q.poll_receive()?.id);
            }
            assert!(ids.is_sorted());
            q.close()?;
            Ok((rank, ids))
        }));
    }
    let mut bytes = [0u8; 64];
    for task in workers {
        let (rank, ids) = task.join().unwrap()?;
        for id in ids {
            let index = (id - 100) as usize;
            assert_eq!(bytes[index], 0);
            bytes[index] = rank;
        }
    }
    assert!(bytes.iter().all(|b| *b > 0));
    assert!(c.poll_srq_limit(pool)?);
    assert!(!c.poll_srq_limit(pool)?);
    let mut q = c.open()?;
    let mut mem = Registry::default();
    let local = mem.register(64, Access::ALL).unwrap();
    let sg = [local.sge(0, 64)];
    let mut read = local.request(4, Opcode::RdmaRead, 64);
    read.rkey = mr.rkey;
    assert_eq!(q.submit(&mut mem, read, &sg)?.status, Status::Success);
    assert_eq!(mem.gather(&sg).unwrap(), bytes);
    q.close()?;
    c.destroy_srq(pool)?;
    c.deregister(mr.rkey)?;
    c.finish()?;
    let stats = server.join().unwrap()?;
    assert_eq!(stats.remaining, (0, 0, 0, 0, 0));
    assert_eq!(stats.receives, 64);
    assert_eq!(Channel::live_mappings(), 0);
    Ok(())
}
