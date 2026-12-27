// SPDX-License-Identifier: MIT OR Apache-2.0
use soft_rdma_core::{Access, Opcode, Status};
use soft_rdma_net::{
    Socket,
    v2::{self, Client, Fault, Registry, RemoteSge},
};
use std::{io, thread};

#[test]
fn srq_control_errors_rearm_and_flush_are_isolated() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    let rkey = c.register(16, Access::ALL)?.rkey;
    let sg = RemoteSge {
        rkey,
        offset: 0,
        len: 4,
    };
    let other = RemoteSge { offset: 4, ..sg };
    let bad = RemoteSge { offset: 13, ..sg };
    for (depth, limit) in [(0, 0), (65, 1), (3, 4)] {
        assert!(matches!(
            c.create_srq(depth, limit),
            Err(Fault::Work(Status::LocalLengthErr))
        ));
    }
    let pool = c.create_srq(2, 1)?;
    assert!(matches!(
        c.modify_srq(pool, 3),
        Err(Fault::Work(Status::LocalLengthErr))
    ));
    assert!(matches!(
        c.post_srq_receive(pool, 10, &[]),
        Err(Fault::Work(Status::LocalLengthErr))
    ));
    assert!(matches!(
        c.post_srq_receive(pool, 10, &[sg, bad]),
        Err(Fault::Work(Status::RemAccessErr))
    ));
    c.post_srq_receive(pool, 11, &[sg, other])?;
    let mut a = c.open_srq(pool)?;
    let mut b = c.open_srq(pool)?;
    assert!(matches!(
        a.post_receive(0, &[sg]),
        Err(Fault::Work(Status::InvalidState))
    ));
    assert!(matches!(
        b.post_recv_batch(&[(0, sg)]),
        Err(Fault::Work(Status::InvalidState))
    ));
    assert!(matches!(
        c.destroy_srq(pool),
        Err(Fault::Work(Status::InvalidState))
    ));
    assert_eq!(a.flush_receives()?, 0);
    let mut mem = Registry::default();
    let local = mem.register(16, Access::ALL).unwrap();
    let send = local.request(1, Opcode::Send, 8);
    let src = [local.sge(0, 8)];
    mem.scatter(&src, b"abcdefgh").unwrap();
    assert_eq!(b.submit(&mut mem, send, &src)?.status, Status::Success);
    assert_eq!(b.poll_receive()?.id, 11);
    assert!(c.poll_srq_limit(pool)?);
    assert!(!c.poll_srq_limit(pool)?);
    assert_eq!(
        a.submit(&mut mem, send, &src)?.status,
        Status::ReceiverNotReady
    );
    c.modify_srq(pool, 1)?;
    c.post_srq_receive(pool, 12, &[sg, other])?;
    assert_eq!(a.submit(&mut mem, send, &src)?.status, Status::Success);
    assert_eq!(a.poll_cq_batch(2)?[0].id, 12);
    assert!(c.poll_srq_limit(pool)?);
    c.post_srq_receive(pool, 13, &[sg])?;
    b.close()?;
    a.close()?;
    let mut p = c.open()?;
    p.post_recv_batch(&[(1, sg), (2, sg)])?;
    assert_eq!(p.flush_receives()?, 2);
    assert_eq!(p.flush_receives()?, 0);
    assert!(matches!(
        c.deregister(rkey),
        Err(Fault::Work(Status::InvalidState))
    ));
    p.close()?;
    c.destroy_srq(pool)?;
    assert!(matches!(
        c.open_srq(pool),
        Err(Fault::Work(Status::InvalidState))
    ));
    assert!(matches!(
        c.destroy_srq(pool),
        Err(Fault::Work(Status::InvalidState))
    ));
    c.deregister(rkey)?;
    c.finish()?;
    assert_eq!(peer.join().unwrap()?.remaining, (0, 0, 0, 0, 0));
    Ok(())
}
