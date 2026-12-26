use soft_rdma_core::{Access, Opcode, Status};
use soft_rdma_net::{
    Socket,
    v2::{self, Client, Fault, Registry, RemoteSge},
};
use std::{io, thread, time::Duration};

#[test]
fn simultaneous_queues_large_send_read_and_key_revocation() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    thread::sleep(Duration::from_millis(350));
    let mut threads = Vec::new();
    for idx in 0..2 {
        let client = c.clone();
        threads.push(thread::spawn(move || -> io::Result<()> {
            let n = 1_048_589;
            let mut memory = Registry::default();
            let left = memory.register(n, Access::ALL).unwrap();
            let right = memory.register(n, Access::ALL).unwrap();
            let sg = [left.sge(1, 544), right.sge(0, n - 544)];
            let dst = client.register(n, Access::ALL)?;
            let mut q = client.open()?;
            let source: Vec<u8> = (0..n).map(|i| (i * 31 + idx) as u8).collect();
            memory.scatter(&sg, &source).unwrap();
            q.post_receive(
                111,
                &[RemoteSge {
                    rkey: dst.rkey,
                    offset: 0,
                    len: n,
                }],
            )?;
            assert!(matches!(
                client.deregister(dst.rkey),
                Err(Fault::Work(Status::InvalidState))
            ));
            let mut wr = left.request(1, Opcode::Send, n);
            assert_eq!(q.submit(&mut memory, wr, &sg)?.bytes, n);
            assert_eq!(q.poll_receive()?.id, 111);
            assert!(matches!(
                q.poll_receive(),
                Err(Fault::Work(Status::ReceiverNotReady))
            ));
            memory.scatter(&sg, &vec![0; n as usize]).unwrap();
            wr.opcode = Opcode::RdmaRead;
            wr.rkey = dst.rkey;
            assert_eq!(q.submit(&mut memory, wr, &sg)?.bytes, n);
            assert_eq!(memory.gather(&sg).unwrap(), source);
            client.deregister(dst.rkey)?;
            assert_eq!(q.submit(&mut memory, wr, &sg)?.status, Status::RemAccessErr);
            q.close()?;
            Ok(())
        }));
    }
    for t in threads {
        t.join().unwrap()?;
    }
    let stats = c.finish()?;
    let report = peer.join().unwrap()?;
    assert!(stats.heartbeats > 0);
    assert_eq!(stats.operations, 4);
    assert_eq!(report.operations, 4);
    assert_eq!(report.receives, 2);
    assert_eq!(report.remaining, (0, 0, 0, 0, 0));
    Ok(())
}
