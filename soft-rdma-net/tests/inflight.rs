//! Observe real frames at the transport boundary. The first receive must
//! follow all 32 distinct sends, even if the responder is already replying.
use soft_rdma_core::{Access, Opcode::*, Status, WorkRequest};
use soft_rdma_net::{
    Socket,
    v2::{self, Client, Registry, Transport},
};
use std::{io, thread, time::Duration};

struct Reverse {
    sock: Socket,
    responder: bool,
    images: Vec<Vec<u8>>,
    lost_ack: bool,
}

impl Reverse {
    fn new(sock: Socket, responder: bool) -> Self {
        Self {
            sock,
            responder,
            images: Vec::new(),
            lost_ack: false,
        }
    }
    fn replay_stale(&mut self) -> io::Result<()> {
        if !self.images.is_empty() {
            self.sock.transmit(&self.images[0])?;
            self.sock.transmit(&self.images[31])?;
        }
        Ok(())
    }
}

impl Transport for Reverse {
    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        if p[6] != 32 {
            // Inject copies after a later, ordinary message starts. The old
            // PSNs must stay retired after switching back to legacy framing.
            if p[16..20] == 1u32.to_be_bytes() && p[5] == 0 && self.images.len() == 32 && p[6] == 0
            {
                self.sock.transmit(p)?;
                self.replay_stale()?;
                return Ok(());
            }
            return self.sock.transmit(p);
        }
        assert_eq!(p[16..20], 1u32.to_be_bytes());
        let i = p[7] as usize;
        if p[5] == 1 {
            if !self.responder && i == 31 && !self.lost_ack {
                self.lost_ack = true;
                return Ok(());
            }
            return self.sock.transmit(p);
        }
        assert_eq!(p[4], self.responder as u8);
        assert_eq!(p[32..34], [0; 2]);
        // The preceding 4096-byte ordinary write advances only the request
        // side by four fragments. Responses use their own PSN space.
        let base = if self.responder { 1 } else { 4 };
        assert_eq!(
            u64::from_be_bytes(p[20..28].try_into().unwrap()),
            base + 4096 * i as u64
        );
        if !self.responder {
            assert_eq!(p[40], if i.is_multiple_of(2) { 15 } else { 14 });
        }
        if i < self.images.len() {
            assert_eq!(p, self.images[i], "retransmission changed the first image");
            if self.images.len() == 32 {
                self.sock.transmit(p)?;
                if !self.responder {
                    self.sock.transmit(p)?;
                }
            }
            return Ok(());
        }
        assert_eq!(
            i,
            self.images.len(),
            "protocol executed requests out of order"
        );
        self.images.push(p.to_vec());
        if self.images.len() == 32 {
            let lost = if self.responder { [2, 3] } else { [0, 1] };
            for j in (0..32).rev().filter(|j| !lost.contains(j)) {
                self.sock.transmit(&self.images[j])?;
                if j == 8 || j == 9 {
                    self.sock.transmit(&self.images[j])?;
                }
            }
        }
        Ok(())
    }
    fn receive(&mut self, buf: &mut [u8], t: Duration) -> io::Result<usize> {
        if !self.responder && !self.images.is_empty() {
            assert_eq!(
                self.images.len(),
                32,
                "read before issuing the whole window"
            );
        }
        self.sock.receive(buf, t)
    }
}

#[test]
fn reverse_both_directions_drop_atomic_requests_results_and_ack() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(Reverse::new(b, true), Access::ALL));
    let c = Client::connect(Reverse::new(a, false))?;
    let mut q = c.open()?;
    let r = c.register(4096, Access::ALL)?;
    let mut mem = Registry::default();
    let m = mem.register(4096, Access::ALL).unwrap();
    let mut wr = m.request(0, RdmaWrite, 4096);
    wr.rkey = r.rkey;
    assert_eq!(q.submit(&mut mem, wr, &[m.sge(0, 4096)])?.bytes, 4096);
    mem.scatter(&[m.sge(0, 256)], &[0xa5; 256]).unwrap();
    let mut old = Vec::new();
    let mut value = 0u64;
    let mut list = Vec::new();
    for i in 0u64..32 {
        let opcode = if i.is_multiple_of(2) {
            AtomicFetchAndAdd
        } else {
            AtomicCmpAndSwp
        };
        list.push(WorkRequest {
            id: i,
            opcode,
            len: 8,
            local_offset: i * 8,
            compare_add: if i.is_multiple_of(2) { 1 } else { value },
            swap: value + 3,
            ..wr
        });
        old.extend_from_slice(&value.to_le_bytes());
        value += if i.is_multiple_of(2) { 1 } else { 3 };
    }
    let results = q.post_send_inflight(&mut mem, &list)?;
    assert_eq!(results.len(), 32);
    for (i, x) in results.iter().enumerate() {
        assert_eq!(
            (x.completion.id, x.completion.status, x.completion.bytes),
            (i as u64, Status::Success, 8)
        );
        assert!(!x.elapsed.is_zero());
    }
    assert_eq!(mem.gather(&[m.sge(0, 256)]).unwrap(), old);
    let rd = WorkRequest {
        opcode: RdmaRead,
        len: 8,
        ..wr
    };
    assert_eq!(q.post_send_batch(&mut mem, &[rd])?[0].bytes, 8);
    assert_eq!(mem.gather(&[m.sge(0, 8)]).unwrap(), 64u64.to_le_bytes());
    let tail = q.post_send_inflight(&mut mem, &[list[0], list[1], rd])?;
    assert_eq!(tail.len(), 3);
    // Add one, fail the stale compare, then read. The injected older
    // requests must not execute a second time.
    assert_eq!(mem.gather(&[m.sge(0, 8)]).unwrap(), 65u64.to_le_bytes());
    q.close()?;
    c.deregister(r.rkey)?;
    let client = c.finish()?;
    let server = peer.join().unwrap()?;
    for s in [client, server] {
        assert_eq!(
            (s.operations, s.inflight_requests, s.inflight_windows),
            (37, 35, 2)
        );
        assert!(
            s.retransmits >= 2 && s.duplicates >= 2 && s.reordered_messages >= 25,
            "{s:?}"
        );
    }
    assert_eq!(client.peak_pending, 1);
    assert_eq!(client.peak_inflight, 32);
    assert_eq!(server.peak_unacked_replies, 32);
    assert!(server.replays > 0);
    Ok(())
}

#[test]
fn queued_wr_errors_are_local_and_ordered_amid_large_fragmented_messages() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    let mut q = c.open()?;
    let mut mem = Registry::default();
    let m = mem.register(131072, Access::ALL).unwrap();
    let r = c.register(65536, Access::ALL)?;
    let data: Vec<_> = (0..65536).map(|i| (i * 127) as u8).collect();
    mem.scatter(&[m.sge(0, 65536)], &data).unwrap();
    let mut wr = m.request(8, RdmaWrite, 65536);
    wr.rkey = r.rkey;
    assert!(q.post_send_inflight(&mut mem, &[wr; 33]).is_err());
    let result = q.post_send_inflight(
        &mut mem,
        &[
            WorkRequest { lkey: 0, ..wr },
            wr,
            WorkRequest { rkey: 0, ..wr },
            WorkRequest {
                len: 4_194_305,
                ..wr
            },
            WorkRequest {
                opcode: RdmaRead,
                local_offset: 65536,
                ..wr
            },
        ],
    )?;
    assert_eq!(
        result
            .iter()
            .map(|x| x.completion.status)
            .collect::<Vec<_>>(),
        [
            Status::LocalAccessErr,
            Status::Success,
            Status::RemAccessErr,
            Status::LocalLengthErr,
            Status::Success
        ]
    );
    assert_eq!(result[0].elapsed, Duration::ZERO);
    assert_eq!(result[3].elapsed, Duration::ZERO);
    assert_eq!(mem.gather(&[m.sge(65536, 65536)]).unwrap(), data);
    q.close()?;
    c.deregister(r.rkey)?;
    let client = c.finish()?;
    let server = peer.join().unwrap()?;
    assert_eq!(client.peak_inflight, 3);
    assert_eq!(server.inflight_requests, 3);
    assert_eq!((client.operations, server.operations), (2, 2));
    Ok(())
}

/// Drop all replies for the first QP's head until a second independent
/// window has updated the very same word. No later slot may evict it.
#[test]
fn one_blocked_head_does_not_stall_another_qp_or_lose_its_cached_old_value() -> io::Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
        mpsc,
    };
    struct Hold {
        sock: Socket,
        closed: Arc<AtomicBool>,
        tx: Option<mpsc::Sender<()>>,
    }
    impl Transport for Hold {
        fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
            if p[4..7] == [1, 0, 32] && p[16..20] == 1u32.to_be_bytes() {
                if p[7] == 31
                    && let Some(tx) = self.tx.take()
                {
                    tx.send(()).unwrap();
                }
                if p[7] == 0 && self.closed.load(SeqCst) {
                    return Ok(());
                }
            }
            self.sock.transmit(p)
        }
        fn receive(&mut self, p: &mut [u8], t: Duration) -> io::Result<usize> {
            self.sock.receive(p, t)
        }
    }
    let (a, b) = Socket::pair("udp")?;
    let (tx, rx) = mpsc::channel();
    let closed = Arc::new(AtomicBool::new(true));
    let gate = Hold {
        sock: b,
        closed: closed.clone(),
        tx: Some(tx),
    };
    let peer = thread::spawn(move || v2::serve(gate, Access::ALL));
    let c = Client::connect(a)?;
    let first = c.open()?;
    let second = c.open()?;
    let r = c.register(8, Access::ALL)?;
    let submit = move |mut q: v2::Queue, first: u64| -> io::Result<()> {
        let mut mem = Registry::default();
        let m = mem.register(256, Access::ALL).unwrap();
        let mut add = m.request(0, AtomicFetchAndAdd, 8);
        add.rkey = r.rkey;
        add.compare_add = 1;
        let list: Vec<_> = (0..32)
            .map(|id| WorkRequest {
                id,
                local_offset: id * 8,
                ..add
            })
            .collect();
        mem.scatter(&[m.sge(0, 256)], &[0xbb; 256]).unwrap();
        let result = q.post_send_inflight(&mut mem, &list)?;
        assert_eq!(result.len(), 32);
        assert!(
            result
                .iter()
                .all(|x| x.completion.status == Status::Success)
        );
        let bytes = mem.gather(&[m.sge(0, 256)]).unwrap();
        assert!(
            bytes
                .as_chunks::<8>()
                .0
                .iter()
                .copied()
                .map(u64::from_le_bytes)
                .eq(first..first + 32)
        );
        q.close()?;
        Ok(())
    };
    let job = thread::spawn(move || submit(first, 0));
    rx.recv_timeout(Duration::from_secs(3)).unwrap();
    submit(second, 32)?;
    closed.store(false, SeqCst);
    job.join().unwrap()?;
    c.deregister(r.rkey)?;
    let client = c.finish()?;
    let server = peer.join().unwrap()?;
    assert_eq!((client.peak_pending, client.peak_inflight), (2, 32));
    assert_eq!(server.operations, 64);
    assert!(server.retransmits > 0);
    Ok(())
}

/// Model a disconnect after four visible results. The application may see a
/// scattered prefix. Both the session and the queue must reject reuse.
#[test]
fn disconnect_halfway_through_an_ordered_window_is_terminal() -> io::Result<()> {
    use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
    struct Pipe {
        tx: Sender<Vec<u8>>,
        rx: Receiver<Vec<u8>>,
        cut: bool,
    }
    impl Transport for Pipe {
        fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
            self.tx
                .send(p.to_vec())
                .map_err(|_| io::ErrorKind::BrokenPipe.into())
        }
        fn receive(&mut self, p: &mut [u8], t: Duration) -> io::Result<usize> {
            let data = self.rx.recv_timeout(t).map_err(|e| match e {
                RecvTimeoutError::Timeout => io::ErrorKind::TimedOut,
                RecvTimeoutError::Disconnected => io::ErrorKind::BrokenPipe,
            })?;
            if self.cut && data[4..8] == [1, 0, 8, 4] {
                return Err(io::ErrorKind::ConnectionReset.into());
            }
            p[..data.len()].copy_from_slice(&data);
            Ok(data.len())
        }
    }
    let (send, request) = mpsc::channel();
    let (reply, recv) = mpsc::channel();
    let peer = thread::spawn(move || {
        v2::serve(
            Pipe {
                tx: reply,
                rx: request,
                cut: false,
            },
            Access::ALL,
        )
    });
    let c = Client::connect(Pipe {
        tx: send,
        rx: recv,
        cut: true,
    })?;
    let mut q = c.open()?;
    let mut mem = Registry::default();
    let m = mem.register(64, Access::ALL).unwrap();
    let r = c.register(8, Access::ALL)?;
    let mut wr = m.request(0, AtomicFetchAndAdd, 8);
    wr.rkey = r.rkey;
    wr.compare_add = 1;
    mem.scatter(&[m.sge(0, 64)], &[0xcc; 64]).unwrap();
    let list: Vec<_> = (0..8)
        .map(|id| WorkRequest {
            id,
            local_offset: id * 8,
            ..wr
        })
        .collect();
    assert!(q.post_send_inflight(&mut mem, &list).is_err());
    assert!(c.is_closed() && c.open().is_err());
    assert!(q.post_send_inflight(&mut mem, &list).is_err());
    assert!(q.post_send_batch(&mut mem, &list).is_err());
    let bytes = mem.gather(&[m.sge(0, 64)]).unwrap();
    assert!(
        bytes[..32]
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(u64::from_le_bytes)
            .eq(0..4)
    );
    assert_eq!(bytes[32..], [0xcc; 32]);
    assert!(peer.join().unwrap().is_err());
    Ok(())
}
