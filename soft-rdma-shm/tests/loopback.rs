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

#[test]
fn atomic_alias_detach_compare_and_wrap_return_the_original_word() {
    use Opcode::*;
    let (mut a, b) = pair("atomic");
    let mut wr = a.mr().request(1, RdmaWrite, 16);
    wr.rkey = b.mr().remote().rkey;
    a.store(0, &u64::MAX.to_le_bytes()).unwrap();
    a.post(wr).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::Success);
    assert!(a.aliased().unwrap());
    wr.opcode = AtomicFetchAndAdd;
    wr.len = 8;
    wr.compare_add = 2;
    let cas = soft_rdma_core::WorkRequest {
        opcode: AtomicCmpAndSwp,
        id: 2,
        local_offset: 8,
        compare_add: 1,
        swap: 77,
        ..wr
    };
    a.post_send_batch(&[wr, cas]).unwrap();
    assert!(!a.aliased().unwrap());
    let cq = a.poll_cq_batch(64);
    assert_eq!(cq.len(), 2);
    assert!(
        cq.iter()
            .all(|x| x.status == Status::Success && x.bytes == 8)
    );
    let mut x = [0; 8];
    let mut read = |ep: &Endpoint, off| {
        ep.load(off, &mut x).unwrap();
        u64::from_le_bytes(x)
    };
    assert_eq!(read(&a, 0), u64::MAX);
    assert_eq!(read(&a, 8), 1);
    assert_eq!(read(&b, 0), 77);
    a.post(cas).unwrap();
    assert_eq!(a.poll().unwrap().status, Status::Success);
    assert_eq!(read(&a, 8), 77);
    assert_eq!(read(&b, 0), 77);
    assert_eq!(read(&b, 8), 0);
}

#[test]
fn failed_atomics_and_invalid_batches_have_no_effect() {
    use soft_rdma_core::WorkRequest;
    let (mut a, mut b) = pair("batch");
    let mut wr = a.mr().request(9, Opcode::AtomicFetchAndAdd, 8);
    wr.compare_add = 1;
    wr.rkey = b.mr().remote().rkey;
    let bad = [
        WorkRequest {
            remote_offset: 1,
            ..wr
        },
        WorkRequest {
            remote_offset: u64::MAX - 7,
            ..wr
        },
        WorkRequest { rkey: 0, ..wr },
        WorkRequest {
            local_offset: 1,
            ..wr
        },
        WorkRequest { len: 7, ..wr },
        WorkRequest { lkey: 0, ..wr },
    ];
    a.post_send_batch(&bad).unwrap();
    assert_eq!(
        a.poll_cq_batch(6)
            .iter()
            .map(|w| w.status)
            .collect::<Vec<_>>(),
        [
            Status::RemAccessErr,
            Status::RemAccessErr,
            Status::RemAccessErr,
            Status::LocalLengthErr,
            Status::LocalLengthErr,
            Status::LocalAccessErr
        ]
    );
    let rx = b.mr().request(1, Opcode::Recv, 1);
    assert_eq!(
        b.post_recv_batch(&[rx, WorkRequest { lkey: 0, ..rx }]),
        Err(Status::LocalAccessErr)
    );
    b.post_recv_batch(&[rx; 64]).unwrap();
    assert_eq!(a.post_send_batch(&[wr; 65]), Err(Status::QueueFull));
    let mut data = [9; 16];
    b.load(0, &mut data).unwrap();
    assert_eq!(data, [0; 16]);
    let imm = WorkRequest {
        opcode: Opcode::RdmaWriteWithImm,
        immediate: u32::MAX,
        ..wr
    };
    a.post_send_batch(&[imm; 32]).unwrap();
    assert_eq!(a.poll_cq_batch(32).len(), 32);
    let received = b.poll_recv_batch(64);
    assert_eq!(received.len(), 32);
    assert!(
        received
            .iter()
            .all(|x| x.bytes == 8 && x.immediate == Some(u32::MAX))
    );
}

#[test]
fn hardware_atomics_respect_independent_rights_and_both_slot_offsets() {
    use Opcode::*;
    for (suffix, access, success) in [
        ("atomic_only", Access::REMOTE_ATOMIC, true),
        (
            "ordinary",
            Access::REMOTE_WRITE | Access::REMOTE_READ,
            false,
        ),
    ] {
        let name = format!("{}_{}", std::process::id(), suffix);
        let mut a = Endpoint::create(&name, 25, Access::LOCAL_WRITE).unwrap();
        let b = Endpoint::open(&name, 25, access).unwrap();
        a.store(8, &u64::MAX.to_le_bytes()).unwrap();
        let mut wr = a.mr().request(1, AtomicCmpAndSwp, 8);
        wr.rkey = b.mr().remote().rkey;
        wr.remote_offset = 16;
        wr.local_offset = 8;
        wr.swap = 42;
        for op in [AtomicCmpAndSwp, AtomicFetchAndAdd] {
            wr.opcode = op;
            wr.compare_add = if op == AtomicFetchAndAdd { 9 } else { 0 };
            a.post(wr).unwrap();
            let completion = a.poll().unwrap();
            assert_eq!(completion.opcode, op);
            assert_eq!(
                (completion.status, completion.bytes),
                if success {
                    (Status::Success, 8)
                } else {
                    (Status::RemAccessErr, 0)
                }
            );
        }
        let mut result = [0; 8];
        a.load(8, &mut result).unwrap();
        assert_eq!(
            u64::from_le_bytes(result),
            if success { 42 } else { u64::MAX }
        );
        b.load(16, &mut result).unwrap();
        assert_eq!(u64::from_le_bytes(result), if success { 51 } else { 0 });
    }
}
