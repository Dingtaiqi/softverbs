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

#[test]
fn immediate_errors_leave_receive_intact_and_read_only_keys_cannot_post() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    let mut q = c.open()?;
    let mut memory = Registry::default();
    let src = memory.register(4, Access::ALL).unwrap();
    let sg = [src.sge(0, 4)];
    let read_only = c.register(4, Access::REMOTE_READ)?;
    let dst = c.register(4, Access::ALL)?;
    let mut receive = RemoteSge {
        rkey: read_only.rkey,
        offset: 0,
        len: 4,
    };
    assert!(matches!(
        q.post_receive(999, &[receive]),
        Err(Fault::Work(Status::RemAccessErr))
    ));
    receive.rkey = dst.rkey;
    q.post_receive(17, &[receive])?;
    assert!(matches!(q.close(), Err(Fault::Work(Status::InvalidState))));
    let mut wr = src.request(5, Opcode::RdmaWriteWithImm, 4);
    wr.immediate = 123;
    wr.rkey = read_only.rkey;
    assert_eq!(q.submit(&mut memory, wr, &sg)?.status, Status::RemAccessErr);
    wr.rkey = dst.rkey;
    wr.remote_offset = u64::MAX;
    assert_eq!(q.submit(&mut memory, wr, &sg)?.bytes, 0);
    wr.remote_offset = 0;
    assert_eq!(q.submit(&mut memory, wr, &sg)?.bytes, 4);
    let wc = q.poll_receive()?;
    assert_eq!((wc.id, wc.immediate), (17, Some(123)));
    q.close()?;
    c.deregister(read_only.rkey)?;
    c.deregister(dst.rkey)?;
    c.finish()?;
    let stats = peer.join().unwrap()?;
    assert_eq!(stats.operations, 1);
    assert_eq!(stats.receives, 1);
    Ok(())
}

#[test]
fn tcp_keeps_partial_prefix_and_body_on_timeout() -> io::Result<()> {
    use std::{
        io::Write,
        net::{TcpListener, TcpStream},
    };
    use v2::Transport;
    let listen = TcpListener::bind(("127.0.0.1", 0))?;
    let mut tx = TcpStream::connect(listen.local_addr()?)?;
    let mut rx = v2::Stream::new(listen.accept()?.0)?;
    let mut out = [0; 8];
    for part in [&[0][..], &[4, b'a', b'b'][..]] {
        tx.write_all(part)?;
        assert!(matches!(
            rx.receive(&mut out, Duration::from_millis(10))
                .unwrap_err()
                .kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        ));
    }
    tx.write_all(b"cd")?;
    assert_eq!(rx.receive(&mut out, Duration::from_secs(1))?, 4);
    assert_eq!(&out[..4], b"abcd");
    Ok(())
}

#[test]
fn tcp_burst_preserves_framing_across_read_boundaries_and_short_final_prefix() -> io::Result<()> {
    use std::{
        io::Write,
        net::{TcpListener, TcpStream},
    };
    use v2::Transport;
    let socket = TcpListener::bind(("127.0.0.1", 0))?;
    let mut tx = TcpStream::connect(socket.local_addr()?)?;
    let mut rx = v2::Stream::new(socket.accept()?.0)?;
    let peer = std::thread::spawn(move || -> io::Result<()> {
        let mut bytes = Vec::new();
        for n in 1..=250u16 {
            let size = (n * 19) % 1199 + 1;
            bytes.extend(size.to_be_bytes());
            bytes.extend(std::iter::repeat_n(n as u8, size as usize));
        }
        bytes.push(0);
        tx.write_all(&bytes)
    });
    let mut out = [0u8; 1240];
    for n in 1..=250u16 {
        let len = rx.receive(&mut out, Duration::from_secs(3))?;
        assert_eq!(len, usize::from((n * 19) % 1199 + 1));
        assert!(out[..len].iter().all(|&b| b == n as u8));
    }
    peer.join().unwrap()?;
    assert_eq!(
        rx.receive(&mut out, Duration::from_secs(3))
            .unwrap_err()
            .kind(),
        io::ErrorKind::UnexpectedEof
    );
    Ok(())
}
