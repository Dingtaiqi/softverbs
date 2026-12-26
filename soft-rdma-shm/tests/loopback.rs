use soft_rdma_core::{Access, Opcode, Status};
use soft_rdma_shm::Endpoint;
use std::time::Duration;
fn pair(label: &str) -> (Endpoint, Endpoint) {
    let name = format!("test_{}_{}", std::process::id(), label);
    let a = Endpoint::create(&name, 16, Access::ALL).unwrap();
    let b = Endpoint::open(&name, 16, Access::ALL).unwrap();
    assert!(Endpoint::open(&name, 16, Access::ALL).is_err());
    assert!(Endpoint::create(&name, 16, Access::ALL).is_err());
    (a, b)
}
#[test]
fn receive_is_not_consumed_on_failure() {
    let (mut a, mut b) = pair("imm");
    let mut wr = a.mr().request(1, Opcode::RdmaWriteWithImm, 16);
    wr.rkey = b.mr().remote().rkey;
    a.post(wr).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::ReceiverNotReady);
    b.post_receive(b.mr().request(2, Opcode::Recv, 1)).unwrap();
    wr.remote_offset = u64::MAX;
    a.post(wr).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::RemAccessErr);
    assert!(b.poll_receive().is_none());
    wr.remote_offset = 0;
    wr.immediate = 123;
    a.post(wr).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::Success);
    let wc = b.wait_receive(Duration::from_millis(100)).unwrap();
    assert_eq!((wc.id, wc.bytes, wc.immediate), (2, 16, Some(123)));
    assert_eq!(
        b.wait_receive(Duration::from_millis(1)).unwrap_err().kind(),
        std::io::ErrorKind::TimedOut
    );
}
#[test]
fn alias_isolation_and_subranges() {
    let (mut a, mut b) = pair("alias");
    a.store(0, &[1; 16]).unwrap();
    let mut wr = a.mr().request(1, Opcode::RdmaWrite, 16);
    wr.rkey = b.mr().remote().rkey;
    a.post(wr).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::Success);
    assert!(a.aliased().unwrap());
    b.store(1, &[8, 9]).unwrap();
    assert!(!a.aliased().unwrap());
    let mut bytes = [0; 4];
    a.load(0, &mut bytes).unwrap();
    assert_eq!(bytes, [1; 4]);
    wr.opcode = Opcode::RdmaRead;
    wr.local_offset = 2;
    wr.remote_offset = 1;
    wr.len = 2;
    a.post(wr).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::Success);
    a.load(0, &mut bytes).unwrap();
    assert_eq!(bytes, [1, 1, 8, 9]);
    wr.len = 16;
    wr.local_offset = 0;
    wr.remote_offset = 0;
    a.post(wr).unwrap();
    a.poll().unwrap();
    assert!(a.aliased().unwrap());
    wr.opcode = Opcode::RdmaWrite;
    wr.len = 2;
    wr.local_offset = 1;
    a.post(wr).unwrap();
    a.poll().unwrap();
    b.load(0, &mut bytes).unwrap();
    assert_eq!(bytes, [8, 9, 9, 1]);
    a.load(0, &mut bytes).unwrap();
    assert_eq!(bytes, [1, 8, 9, 1]);
}
#[test]
fn full_queue_rejects_without_overwrite() {
    let (mut a, mut b) = pair("pressure");
    for i in 0..64 {
        b.post_receive(b.mr().request(i, Opcode::Recv, 16)).unwrap()
    }
    assert_eq!(
        b.post_receive(b.mr().request(64, Opcode::Recv, 16)),
        Err(Status::QueueFull)
    );
    for i in 0..64 {
        a.post(a.mr().request(i, Opcode::Send, 16)).unwrap()
    }
    assert_eq!(
        a.post(a.mr().request(64, Opcode::Send, 16)),
        Err(Status::QueueFull)
    );
    for i in 0..64 {
        assert_eq!(a.poll().unwrap().id, i);
        assert_eq!(b.poll_receive().unwrap().id, i)
    }
}

#[test]
fn peer_cq_pressure_preserves_data_and_posted_receive() {
    let (mut a, mut b) = pair("peer_cq");
    a.store(0, &[7; 16]).unwrap();
    for id in 0..64 {
        b.post_receive(b.mr().request(id, Opcode::Recv, 16))
            .unwrap();
        a.post(a.mr().request(id, Opcode::Send, 16)).unwrap();
        assert_eq!(a.poll().unwrap().status, Status::Success);
    }
    b.post_receive(b.mr().request(64, Opcode::Recv, 16))
        .unwrap();
    a.store(0, &[9; 16]).unwrap();
    let wr = a.mr().request(64, Opcode::Send, 16);
    a.post(wr).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::QueueFull);
    let mut data = [0; 16];
    b.load(0, &mut data).unwrap();
    assert_eq!(data, [7; 16]);
    for id in 0..64 {
        assert_eq!(b.poll_receive().unwrap().id, id);
    }
    a.post(wr).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::Success);
    assert_eq!(b.poll_receive().unwrap().id, 64);
    b.load(0, &mut data).unwrap();
    assert_eq!(data, [9; 16]);
}
