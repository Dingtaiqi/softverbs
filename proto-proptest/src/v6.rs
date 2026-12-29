// SPDX-License-Identifier: MIT OR Apache-2.0
//! Exercise live SRD2 submitters with a deterministic transport rendezvous.
//! A CAS cannot execute until all lanes have actually sent that round's
//! request. The server releases them in a rotating order. The history for
//! each word therefore has one known winner and three comparison misses.

use crate::v2::{self, CcMode, Client, Fault, Registry, RemoteSge, Transport};
use soft_rdma_core::{Access, Opcode, Status};
use std::{collections::VecDeque, io, sync::mpsc, thread, time::Duration};
const QPS: usize = 4;

struct End {
    tx: mpsc::Sender<Vec<u8>>,
    rx: mpsc::Receiver<Vec<u8>>,
}

impl Transport for End {
    fn transmit(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.tx
            .send(bytes.to_vec())
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    fn receive(&mut self, buf: &mut [u8], wait: Duration) -> io::Result<usize> {
        let data = self.rx.recv_timeout(wait).map_err(|e| match e {
            mpsc::RecvTimeoutError::Timeout => io::ErrorKind::TimedOut,
            mpsc::RecvTimeoutError::Disconnected => io::ErrorKind::UnexpectedEof,
        })?;
        buf[..data.len()].copy_from_slice(&data);
        Ok(data.len())
    }
}

struct Rendezvous {
    link: End,
    held: [Option<Vec<u8>>; QPS],
    ready: VecDeque<Vec<u8>>,
    wave: u64,
}

impl Transport for Rendezvous {
    fn transmit(&mut self, data: &[u8]) -> io::Result<()> {
        self.link.transmit(data)
    }
    fn receive(&mut self, buf: &mut [u8], wait: Duration) -> io::Result<usize> {
        while self.ready.is_empty() {
            let n = self.link.receive(buf, wait)?;
            let data = &buf[..n];
            if n != 77 || data[4..8] != [0; 4] || data[40] != 14 {
                return Ok(n);
            }
            let psn = u64::from_be_bytes(data[20..28].try_into().unwrap());
            if psn < self.wave {
                return Ok(n);
            }
            assert_eq!(psn, self.wave);
            let lane = u32::from_be_bytes(data[16..20].try_into().unwrap()) as usize - 1;
            let slot = &mut self.held[lane];
            assert_eq!(slot.get_or_insert_with(|| data.to_vec()), data);
            if self.held.iter().all(Option::is_some) {
                for i in 0..QPS {
                    let winner = (self.wave as usize + i) % QPS;
                    self.ready.push_back(self.held[winner].take().unwrap());
                }
                self.wave += 1;
            }
        }
        let packet = self.ready.pop_front().unwrap();
        buf[..packet.len()].copy_from_slice(&packet);
        Ok(packet.len())
    }
}

fn pair() -> (End, End) {
    let (a, b) = mpsc::channel();
    let (c, d) = mpsc::channel();
    (End { tx: a, rx: d }, End { tx: c, rx: b })
}

fn contend(rounds: u64) -> io::Result<()> {
    let (requester, responder) = pair();
    let peer = thread::spawn(move || {
        v2::serve_mode(
            Rendezvous {
                link: responder,
                held: Default::default(),
                ready: VecDeque::new(),
                wave: 0,
            },
            Access::ALL,
            CcMode::Fixed,
        )
    });
    let client = Client::connect_mode(requester, CcMode::Fixed)?;
    let mr = client.register(8, Access::REMOTE_READ | Access::REMOTE_ATOMIC)?;
    let mut queues = Vec::new();
    for i in 0..QPS {
        let q = client.open()?;
        assert_eq!(q.id(), i as u32 + 1);
        queues.push(q);
    }
    let workers = queues
        .into_iter()
        .enumerate()
        .map(|(lane, mut q)| {
            thread::spawn(move || -> io::Result<u64> {
                let mut local = Registry::default();
                let r = local.register(8, Access::LOCAL_WRITE).unwrap();
                let sg = [r.sge(0, 8)];
                let mut wins = 0;
                for wave in 0..rounds {
                    local.scatter(&sg, &u64::MAX.to_le_bytes()).unwrap();
                    let mut wr = r.request(wave, Opcode::AtomicCmpAndSwp, 8);
                    wr.rkey = mr.rkey;
                    wr.compare_add = wave;
                    wr.swap = wave + 1;
                    let wc = q.submit(&mut local, wr, &sg)?;
                    assert_eq!(
                        (wc.id, wc.opcode, wc.status, wc.bytes),
                        (wave, wr.opcode, Status::Success, 8)
                    );
                    let old = u64::from_le_bytes(local.gather(&sg).unwrap().try_into().unwrap());
                    let winner = wave % QPS as u64 == lane as u64;
                    assert_eq!(old, wave + u64::from(!winner));
                    wins += u64::from(old == wave);
                }
                assert!(q.poll_cq_batch(1)?.is_empty());
                q.close()?;
                local.deregister(r).unwrap();
                Ok(wins)
            })
        })
        .collect::<Vec<_>>();
    let mut wins = 0;
    for worker in workers {
        let count = worker.join().unwrap()?;
        assert_eq!(count, rounds / QPS as u64);
        wins += count;
    }
    assert_eq!(wins, rounds);
    let mut q = client.open()?;
    let mut reg = Registry::default();
    let r = reg.register(8, Access::LOCAL_WRITE).unwrap();
    let sg = [r.sge(0, 8)];
    let mut read = r.request(0, Opcode::RdmaRead, 8);
    read.rkey = mr.rkey;
    assert_eq!(q.submit(&mut reg, read, &sg)?.bytes, 8);
    assert_eq!(reg.gather(&sg).unwrap(), rounds.to_le_bytes());
    q.close()?;
    client.deregister(mr.rkey)?;
    let client_stats = client.finish()?;
    let stats = peer.join().unwrap()?;
    assert_eq!(client_stats.peak_pending, QPS);
    assert_eq!(stats.operations, QPS as u64 * rounds + 1);
    assert_eq!(stats.remaining, (0, 0, 0, 0, 0));
    Ok(())
}

fn batch_receive() -> io::Result<()> {
    let (a, b) = pair();
    let peer = thread::spawn(move || v2::serve(b, Access::ALL));
    let c = Client::connect(a)?;
    let pool = c.create_srq(64, 17)?;
    let remote = c.register(512, Access::ALL)?;
    let mut posted = (0..64u64)
        .map(|i| {
            (
                100 + i,
                RemoteSge {
                    rkey: remote.rkey,
                    offset: 8 * i,
                    len: 8,
                },
            )
        })
        .collect::<Vec<_>>();
    posted[63].1.rkey = 0;
    assert!(matches!(
        c.post_srq_recv_batch(pool, &posted),
        Err(Fault::Work(Status::RemAccessErr))
    ));
    posted[63].1.rkey = remote.rkey;
    c.post_srq_recv_batch(pool, &posted)?;
    assert!(matches!(
        c.post_srq_recv_batch(pool, &posted[..1]),
        Err(Fault::Work(Status::QueueFull))
    ));
    assert!(matches!(
        c.deregister(remote.rkey),
        Err(Fault::Work(Status::InvalidState))
    ));
    let mut left = c.open_srq(pool)?;
    let mut right = c.open_srq(pool)?;
    let mut reg = Registry::default();
    let local = reg.register(512, Access::LOCAL_WRITE).unwrap();
    let mut expected = [0; 512];
    let mut list = Vec::new();
    for i in 0..64u64 {
        expected[i as usize * 8..][..8].copy_from_slice(&(0xaa00 + i).to_le_bytes());
        let mut wr = local.request(i, Opcode::Send, 8);
        wr.local_offset = 8 * i;
        list.push(wr);
    }
    let span = [local.sge(0, 512)];
    reg.scatter(&span, &expected).unwrap();
    for i in 0..4 {
        let q = if i % 2 == 0 { &mut left } else { &mut right };
        let base = 16 * i;
        let sent = q.post_send_batch(&mut reg, &list[base..base + 16])?;
        assert_eq!(sent.len(), 16);
        assert!(
            sent.iter()
                .all(|w| w.status == Status::Success && w.bytes == 8)
        );
        let receipts = q.poll_cq_batch(64)?;
        assert_eq!(receipts.len(), 16);
        for (j, r) in receipts.iter().enumerate() {
            assert_eq!(
                (r.id, r.bytes, r.opcode),
                (100 + (base + j) as u64, 8, Opcode::Recv)
            );
        }
        assert_eq!(c.poll_srq_limit(pool)?, i == 2);
    }
    reg.scatter(&span, &[0; 512]).unwrap();
    let mut rd = local.request(201, Opcode::RdmaRead, 512);
    rd.rkey = remote.rkey;
    assert_eq!(left.submit(&mut reg, rd, &span)?.bytes, 512);
    assert_eq!(reg.gather(&span).unwrap(), expected);
    left.close()?;
    right.close()?;
    c.destroy_srq(pool)?;
    c.deregister(remote.rkey)?;
    c.finish()?;
    let stats = peer.join().unwrap()?;
    assert_eq!(
        (stats.receives, stats.operations, stats.batches),
        (64, 65, 4)
    );
    assert_eq!(stats.remaining, (0, 0, 0, 0, 0));
    Ok(())
}

#[cfg(not(test))]
pub(crate) fn verify() {
    contend(1024).unwrap();
    batch_receive().unwrap();
    println!(
        "PASS softverbs-v6 qps=4 cas=4096 cas_hits=1024 cas_misses=3072 final_word=1024 srq_batch=64 rx_qps=2 limit_events=1"
    );
}

#[test]
fn all_queues_compete_before_each_cas_is_released() {
    contend(32).unwrap();
}
#[test]
fn shared_receive_batch_is_transactional_and_ordered() {
    batch_receive().unwrap();
}
