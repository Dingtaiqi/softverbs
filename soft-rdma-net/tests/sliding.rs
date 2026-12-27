// SPDX-License-Identifier: MIT OR Apache-2.0
//! Exercise actual packet order, not just the credit bookkeeping counters.
use soft_rdma_core::{Access, Opcode::*, Status, WorkRequest, verbs::MAX_TRANSFER};
use soft_rdma_net::{
    Socket,
    v2::{self, Client, Registry, Transport},
};
use std::{io, thread, time::Duration};

const STRIDE: u64 = 4096;
const DEPTH: usize = 4;

fn independent(p: &[u8]) -> bool {
    p[6] & 0x7f == DEPTH as u8 && p[16..20] == 1u32.to_be_bytes()
}

fn sequence(p: &[u8]) -> u64 {
    let start = u64::from_be_bytes(p[20..28].try_into().unwrap());
    assert!(start.is_multiple_of(STRIDE));
    let seq = start / STRIDE;
    assert_eq!(p[7] as u64, seq % DEPTH as u64);
    seq
}

// Lose the first ACK and keep the last reply of the initial window until
// the responder has already executed a replacement in the first slot.
struct Gate {
    socket: Socket,
    held: Option<Vec<u8>>,
    first: Option<Vec<u8>>,
    replacement: bool,
}
impl Transport for Gate {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
        if independent(packet) && packet[5] == 0 {
            match sequence(packet) {
                0 => self.first = Some(packet.to_vec()),
                3 if !self.replacement => {
                    self.held = Some(packet.to_vec());
                    return Ok(());
                }
                4 if !self.replacement => {
                    self.replacement = true;
                    self.socket.transmit(packet)?;
                    self.socket.transmit(self.first.as_ref().unwrap())?;
                    return self.socket.transmit(self.held.take().as_ref().unwrap());
                }
                _ => {}
            }
        }
        self.socket.transmit(packet)
    }
    fn receive(&mut self, into: &mut [u8], t: Duration) -> io::Result<usize> {
        loop {
            let n = self.socket.receive(into, t)?;
            let p = &into[..n];
            if !independent(p) || p[5] != 1 || sequence(p) != 0 {
                return Ok(n);
            }
        }
    }
}

#[test]
fn credit_reused_before_tail_reply_even_with_a_lost_ack_and_stale_image() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || {
        v2::serve(
            Gate {
                socket: b,
                held: None,
                first: None,
                replacement: false,
            },
            Access::ALL,
        )
    });
    let c = Client::connect(a)?;
    let mut q = c.open()?;
    let mut mem = Registry::default();
    let count = 97;
    let m = mem.register(count * 8, Access::ALL).unwrap();
    let r = c.register(8, Access::ALL)?;
    let mut add = m.request(0, AtomicFetchAndAdd, 8);
    add.rkey = r.rkey;
    add.compare_add = 1;
    let list: Vec<_> = (0..u64::from(count))
        .map(|id| WorkRequest {
            id,
            local_offset: id * 8,
            ..add
        })
        .collect();
    for depth in [0, 33] {
        assert!(q.post_send_sliding(&mut mem, &list, depth).is_err());
    }
    assert!(q.post_send_sliding(&mut mem, &[], DEPTH)?.is_empty());
    let results = q.post_send_sliding(&mut mem, &list, DEPTH)?;
    assert_eq!(results.len(), count as usize);
    for (i, result) in results.iter().enumerate() {
        assert_eq!(result.completion.status, Status::Success);
        assert_eq!(result.completion.id, i as u64);
        assert_eq!(
            mem.gather(&[m.sge(i as u64 * 8, 8)]).unwrap(),
            (i as u64).to_le_bytes()
        );
    }
    let read = WorkRequest {
        opcode: RdmaRead,
        ..add
    };
    assert_eq!(
        q.submit(&mut mem, read, &[m.sge(0, 8)])?.status,
        Status::Success
    );
    assert_eq!(
        mem.gather(&[m.sge(0, 8)]).unwrap(),
        u64::from(count).to_le_bytes()
    );
    q.close()?;
    c.deregister(r.rkey)?;
    let client = c.finish()?;
    let server = peer.join().unwrap()?;
    assert!(client.duplicates > 0 && client.reordered_messages > 0);
    for stats in [client, server] {
        assert_eq!(stats.inflight_requests, u64::from(count));
        assert_eq!(stats.inflight_windows, 1);
        assert_eq!(stats.credit_refills, u64::from(count) - DEPTH as u64);
        assert_eq!(stats.operations, u64::from(count) + 1);
    }
    Ok(())
}

#[test]
fn full_sized_independent_messages_share_a_stream_with_tiny_verbs() -> io::Result<()> {
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    let mut q = c.open()?;
    let mut mem = Registry::default();
    let n = MAX_TRANSFER as u32;
    let source = mem.register(n, Access::ALL).unwrap();
    let result = mem.register(n, Access::ALL).unwrap();
    let small = mem.register(32, Access::ALL).unwrap();
    let remote = c.register(n + 16, Access::ALL)?;
    let data = (0..n)
        .map(|x| x.wrapping_mul(0x9e3779b9).rotate_left(7) as u8)
        .collect::<Vec<_>>();
    mem.scatter(&[source.sge(0, n)], &data).unwrap();
    mem.scatter(&[small.sge(0, 8)], b"original").unwrap();
    let write = WorkRequest {
        rkey: remote.rkey,
        ..source.request(1, RdmaWrite, n)
    };
    let add = WorkRequest {
        id: 2,
        opcode: AtomicFetchAndAdd,
        lkey: small.lkey(),
        len: 8,
        remote_offset: u64::from(n),
        compare_add: 7,
        ..write
    };
    let read = WorkRequest {
        id: 3,
        opcode: RdmaRead,
        lkey: result.lkey(),
        ..write
    };
    let tiny = WorkRequest {
        id: 4,
        opcode: RdmaWrite,
        remote_offset: u64::from(n) + 8,
        ..add
    };
    let list = [
        write,
        add,
        read,
        WorkRequest {
            id: 0,
            len: n + 1,
            ..write
        },
        WorkRequest {
            id: 5,
            local_offset: 8,
            ..add
        },
        // Though the first FAA overwrites the source before this credit is
        // available, this deferred write must use the original input.
        tiny,
        WorkRequest {
            id: 6,
            opcode: RdmaRead,
            local_offset: 16,
            ..tiny
        },
    ];
    let out = q.post_send_sliding(&mut mem, &list, 3)?;
    assert_eq!(out.len(), list.len());
    for (i, r) in out.iter().enumerate() {
        assert_eq!(r.completion.id, list[i].id);
        assert_eq!(
            r.completion.status,
            if i == 3 {
                Status::LocalLengthErr
            } else {
                Status::Success
            }
        );
    }
    assert_eq!(out[3].elapsed, Duration::ZERO);
    assert_eq!(mem.gather(&[result.sge(0, n)]).unwrap(), data);
    assert_eq!(mem.gather(&[small.sge(0, 8)]).unwrap(), [0; 8]);
    assert_eq!(mem.gather(&[small.sge(8, 8)]).unwrap(), 7u64.to_le_bytes());
    assert_eq!(mem.gather(&[small.sge(16, 8)]).unwrap(), b"original");
    // A fresh stream after a full ring, then an ordinary close.
    let out = q.post_send_sliding(&mut mem, &[add; 7], 1)?;
    assert!(out.iter().all(|c| c.completion.status == Status::Success));
    assert_eq!(mem.gather(&[small.sge(0, 8)]).unwrap(), 56u64.to_le_bytes());
    q.close()?;
    c.deregister(remote.rkey)?;
    for stats in [c.finish()?, peer.join().unwrap()?] {
        assert_eq!(stats.inflight_requests, 13);
        assert_eq!(stats.inflight_windows, 2);
        assert_eq!(stats.credit_refills, 9);
        assert_eq!(stats.operations, 13);
        assert!(stats.reassembled > 0);
    }
    Ok(())
}

#[test]
fn lost_replacement_cannot_repeat_the_implicitly_acknowledged_atomic() -> io::Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct Loss {
        io: Socket,
        lost: bool,
        final_ack: Arc<AtomicBool>,
    }
    impl Transport for Loss {
        fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
            if packet[6] & 0x7f == 1 && packet[16..20] == 1u32.to_be_bytes() {
                let seq = u64::from_be_bytes(packet[20..28].try_into().unwrap()) / STRIDE;
                if packet[5] == 1 {
                    // The first in-order response must be acknowledged by the
                    // replacement, not a separate datagram. Re-ACKs after the
                    // deliberate loss remain valid.
                    assert!(self.lost || seq != 0);
                    if seq == 2 {
                        self.final_ack.store(true, Ordering::Release);
                    }
                } else if seq == 1 && !self.lost {
                    self.lost = true;
                    return Ok(());
                }
            }
            self.io.transmit(packet)
        }
        fn receive(&mut self, b: &mut [u8], timeout: Duration) -> io::Result<usize> {
            self.io.receive(b, timeout)
        }
    }
    let (a, b) = Socket::pair("udp")?;
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let final_ack = Arc::new(AtomicBool::new(false));
    let client = Client::connect(Loss {
        io: a,
        lost: false,
        final_ack: final_ack.clone(),
    })?;
    let mut q = client.open()?;
    let mut reg = Registry::default();
    let mr = reg.register(24, Access::ALL).unwrap();
    let remote = client.register(8, Access::ALL)?;
    let ops = [0u64, 1, 2].map(|id| WorkRequest {
        local_offset: id * 8,
        rkey: remote.rkey,
        compare_add: 1,
        ..mr.request(id, AtomicFetchAndAdd, 8)
    });
    let done = q.post_send_sliding(&mut reg, &ops, 1)?;
    assert!(done.iter().all(|c| c.completion.status == Status::Success));
    assert!(final_ack.load(Ordering::Acquire));
    let data = reg.gather(&[mr.sge(0, 24)]).unwrap();
    assert_eq!(
        data,
        [0u64, 1, 2]
            .into_iter()
            .flat_map(u64::to_le_bytes)
            .collect::<Vec<_>>()
    );
    q.close()?;
    client.deregister(remote.rkey)?;
    let stats = client.finish()?;
    assert!(stats.retransmits >= 1);
    let server = peer.join().unwrap()?;
    assert_eq!((server.operations, server.credit_refills), (3, 2));
    Ok(())
}
