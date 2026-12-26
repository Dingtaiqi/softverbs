use soft_rdma_core::{Access, Opcode, Status};
use soft_rdma_net::{Client, MAX_PAYLOAD, Socket, serve};

#[test]
fn denied_remote_access_preserves_destination() {
    let (a, b) = Socket::pair("udp").unwrap();
    let worker = std::thread::spawn(move || serve(b, Access::LOCAL_WRITE | Access::REMOTE_READ));
    let mut c = Client::start(a).unwrap();
    let key = c.rkey();
    let mut bytes = [1; 64];
    assert_eq!(
        c.request(Opcode::RdmaWrite, key, 0, &mut bytes, 0).unwrap(),
        Status::RemAccessErr
    );
    assert_eq!(
        c.request(Opcode::RdmaRead, key, 0, &mut bytes, 0).unwrap(),
        Status::Success
    );
    assert_eq!(bytes, [0; 64]);
    c.finish().unwrap();
    let report = worker.join().unwrap().unwrap();
    assert_eq!(report.operations, 1);
    assert_eq!(report.receives, 0)
}

#[test]
fn max_length_and_immediate() {
    let (a, b) = Socket::pair("udp").unwrap();
    let worker = std::thread::spawn(move || serve(b, Access::ALL));
    let mut c = Client::start(a).unwrap();
    let key = c.rkey();
    let mut bytes = vec![0xab; MAX_PAYLOAD];
    assert_eq!(
        c.request(Opcode::RdmaWriteWithImm, key, 0, &mut bytes, 42)
            .unwrap(),
        Status::Success
    );
    assert_eq!(
        c.request(Opcode::RdmaRead, key, 1, &mut bytes, 0).unwrap(),
        Status::RemAccessErr
    );
    bytes.fill(0);
    assert_eq!(
        c.request(Opcode::RdmaRead, key, 0, &mut bytes, 0).unwrap(),
        Status::Success
    );
    assert!(bytes.iter().all(|b| *b == 0xab));
    c.finish().unwrap();
    let report = worker.join().unwrap().unwrap();
    assert_eq!(report.receives, 1);
    assert_eq!(report.last_receive.unwrap().immediate, Some(42))
}
