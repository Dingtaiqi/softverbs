// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use crate::contract_data::{SEED, step};

use std::collections::VecDeque;

#[derive(Default)]
struct Pipe(VecDeque<Vec<u8>>);
impl Transport for Pipe {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
        self.0.push_back(packet.to_vec());
        Ok(())
    }
    fn receive(&mut self, _: &mut [u8], _: Duration) -> io::Result<usize> {
        unreachable!("the fixture hands captured packets to the production decoder")
    }
}

struct Peer {
    lane: Lane,
    psn: u64,
    stats: Stats,
}
impl Peer {
    fn new(qp: u32) -> Self {
        Self {
            lane: Lane::new(Observer::default().open(qp, Config::default())),
            psn: 0,
            stats: Stats::default(),
        }
    }
    fn transfer(&mut self, other: &mut Self, qp: u32, reply: bool, bytes: Vec<u8>) -> Vec<u8> {
        let mut data = Pipe::default();
        let mut acks = Pipe::default();
        let len = bytes.len();
        let chunks = len.div_ceil(wire::CHUNK);
        self.lane
            .start(SEED, qp, reply, bytes, &mut data, &mut self.stats)
            .unwrap();
        let mut result = None;
        // The same order is used in all builds. Exercise legal selective
        // acknowledgement when both fragments fit in the initial window.
        if chunks == 2 {
            assert_eq!(data.0.len(), 2);
            data.0.swap(0, 1);
        }
        let mut packets = 0;
        while result.is_none() {
            assert!(!data.0.is_empty());
            while let Some(packet) = data.0.pop_front() {
                let (f, payload) = Frame::decode(&packet).unwrap();
                assert_eq!(
                    (f.start, f.epoch, f.qp, f.len, f.reply, f.ack),
                    (self.psn, SEED, qp, len, reply, false)
                );
                assert_eq!((f.width, f.index, f.more, f.mask), (0, 0, false, 0));
                let expected_i = if chunks == 2 { 1 - packets } else { packets };
                assert_eq!(f.i, expected_i);
                assert_eq!(payload.len(), (len - f.i * wire::CHUNK).min(wire::CHUNK));
                packets += 1;
                result = other
                    .lane
                    .accept(f, payload, &mut acks, &mut other.stats)
                    .unwrap();
                assert_eq!(result.is_some(), packets == chunks);
                while let Some(ack) = acks.0.pop_front() {
                    let (a, empty) = Frame::decode(&ack).unwrap();
                    assert!(a.ack && a.reply != reply && empty.is_empty());
                    assert_eq!((a.start, a.len, a.qp, a.epoch), (self.psn, len, qp, SEED));
                    if chunks == 2 && packets == 1 {
                        assert_eq!((a.i, a.mask), (0, 2));
                    } else {
                        assert_eq!((a.i, a.mask), (packets, 0));
                    }
                    assert!(
                        self.lane
                            .accept(a, empty, &mut data, &mut self.stats)
                            .unwrap()
                            .is_none()
                    );
                }
            }
            if result.is_none() {
                let mut wait = Duration::from_millis(250);
                self.lane
                    .tick(&mut data, &mut self.stats, &mut wait)
                    .unwrap();
            }
        }
        self.psn += chunks as u64;
        assert_eq!(self.lane.busy(), !reply);
        result.unwrap()
    }
}

fn peers(size: u32) -> (Server, u32, RemoteRegion, Peer, Peer) {
    let mut server = Server {
        config: CcMode::default(),
        observer: Observer::default(),
        verbs: Verbs::default(),
        access: Access::ALL,
        lanes: HashMap::new(),
        stats: Stats::default(),
    };
    let qp = server.verbs.open().unwrap();
    let mr = server.verbs.register(size, Access::ALL).unwrap();
    (server, qp, mr, Peer::new(qp), Peer::new(qp))
}

pub(crate) fn roundtrips(n: u64) {
    let mut state = SEED;
    let mut digest = 0u64;
    let (mut server, qp, mr, mut requester, mut responder) = peers(4096);
    let mut memory = Registry::default();
    let local = memory.register(4096, Access::ALL).unwrap();
    let mut data = [0u8; 2048];
    let mut batch = Vec::new();
    for i in 0..n {
        let x = step(&mut state);
        // A batch of WRITE, one atomic and READ has a 93-byte request
        // overhead and a 25-byte response overhead.
        let len = match i % 4096 {
            0 => 1106,
            1 => 1107,
            2 => 1108,
            3 => 1174,
            4 => 1175,
            5 => 1176,
            6 => data.len(),
            _ => 8 + (x >> 57) as usize,
        };
        let payload = &mut data[..len];
        payload.fill((x >> 31) as u8);
        payload[..8].copy_from_slice(&x.to_le_bytes());
        let sg = local.sge(0, len as u32);
        memory.scatter(&[sg], payload).unwrap();
        let offset = (x >> 26) % 256 * 8;
        let mut write = local.request(i, Opcode::RdmaWrite, len as u32);
        write.rkey = mr.rkey;
        write.remote_offset = offset;
        let read = WorkRequest {
            opcode: Opcode::RdmaRead,
            ..write
        };
        let mut atomic = WorkRequest {
            opcode: Opcode::AtomicFetchAndAdd,
            len: 8,
            ..write
        };
        let new = if i & 1 == 0 {
            atomic.compare_add = x.rotate_left(11);
            x.wrapping_add(atomic.compare_add)
        } else {
            atomic.opcode = Opcode::AtomicCmpAndSwp;
            atomic.compare_add = if i & 2 == 0 { x } else { x.wrapping_add(1) };
            atomic.swap = x.rotate_right(17);
            if i & 2 == 0 { atomic.swap } else { x }
        };
        batch.clear();
        batch.extend_from_slice(&[BATCH, 3]);
        for op in [write, atomic, read] {
            let record = client::encode(&memory, op, &[local.sge(0, op.len)]).unwrap();
            append_record(&mut batch, &record);
        }
        assert_eq!(batch.len(), len + 93);
        assert_eq!(atomic_results(&batch), 1);
        let decoded = requester.transfer(&mut responder, qp, false, batch);
        let answer = server.execute(qp, &decoded).unwrap();
        batch = decoded;
        let received = responder.transfer(&mut requester, qp, true, answer);
        assert_eq!(received.len(), len + 25);
        assert_eq!(&received[..2], &[0, 3]);
        let results = split_batch(&received).unwrap();
        assert!(response(results[0]).unwrap().is_empty());
        let old = response(results[1]).unwrap();
        assert_eq!(old, x.to_le_bytes());
        payload[..8].copy_from_slice(&new.to_le_bytes());
        let returned = response(results[2]).unwrap();
        assert_eq!(returned, payload);
        assert!(!requester.lane.busy() && !responder.lane.busy());
        digest = digest.rotate_left(9)
            ^ u64::from_le_bytes(returned[..8].try_into().unwrap())
            ^ len as u64;
    }
    assert_eq!(server.stats.operations, 3 * n);
    assert_eq!(server.stats.batches, n);
    assert_eq!(requester.stats.retransmits + responder.stats.retransmits, 0);
    let fragments = requester.psn + responder.psn;
    let sacks = requester.stats.sack_hits + responder.stats.sack_hits;
    assert_eq!(sacks, fragments - 2 * n);
    let frames = requester.stats.sent + responder.stats.sent;
    println!(
        "PASS softverbs-srd2 seed={SEED:#x} batches={n} operations={} frames={frames} data_fragments={fragments} sack_hits={sacks} digest={digest:016x}",
        server.stats.operations
    );
}

#[cfg(test)]
mod checks {
    use super::*;

    #[test]
    fn flow_metrics_distinguish_fixed_default_and_v5_loss() {
        for (mode, after_first, after_second, counts) in [
            (CcMode::Fixed, 32, 32, (0, 0, 0)),
            (CcMode::V4, 16, 16, (0, 2, 1)),
            (CcMode::V5, 32, 16, (1, 1, 1)),
        ] {
            let observer = Observer::default();
            let flow = observer.open(1, mode);
            flow.rtt(Duration::from_micros(100));
            assert_eq!(flow.adaptive(), mode == CcMode::V5);
            flow.retransmit(false);
            assert_eq!(flow.available(), after_first);
            flow.retransmit(false);
            assert_eq!(flow.available(), after_second);
            let m = observer.qp_metrics(1).unwrap();
            assert_eq!(
                (m.isolated_losses, m.pressure_losses, m.cc_decreases),
                counts
            );
            assert_eq!(m.retransmits, 2);
            assert_eq!(m.rtt_p99_us, 100);
            assert_eq!(observer.metrics(), m);
        }
    }

    #[test]
    fn status_contract() {
        for status in [
            Status::LocalAccessErr,
            Status::RemAccessErr,
            Status::InvalidState,
            Status::ReceiverNotReady,
            Status::LocalLengthErr,
            Status::QueueFull,
            Status::BadOpcode,
        ] {
            assert!(matches!(response(&[status as u8]),Err(Fault::Work(s)) if s==status));
        }
    }

    #[test]
    fn requests_and_replies_span_fragment_boundaries() {
        roundtrips(257);
    }

    #[test]
    fn maximum_single_write_and_read() {
        let len = MAX_TRANSFER as u32;
        let (mut server, qp, remote, mut requester, mut responder) = peers(len);
        let mut memory = Registry::default();
        let local = memory.register(len, Access::ALL).unwrap();
        let sg = local.sge(0, len);
        let data: Vec<_> = (0..len).map(|i| (i.wrapping_mul(137) >> 6) as u8).collect();
        memory.scatter(&[sg], &data).unwrap();
        for op in [Opcode::RdmaWrite, Opcode::RdmaRead] {
            let mut wr = local.request(0, op, len);
            wr.rkey = remote.rkey;
            let bytes = client::encode(&memory, wr, &[sg]).unwrap();
            let request = requester.transfer(&mut responder, qp, false, bytes);
            let answer = server.execute(qp, &request).unwrap();
            let received = responder.transfer(&mut requester, qp, true, answer);
            assert_eq!(
                response(&received).unwrap(),
                if op == Opcode::RdmaRead {
                    &data[..]
                } else {
                    &[]
                }
            );
        }
        assert_eq!(server.stats.operations, 2);
        assert!(!requester.lane.busy() && !responder.lane.busy());
    }
}

include!("replay.rs");
