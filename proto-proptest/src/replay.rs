// SPDX-License-Identifier: MIT OR Apache-2.0
// Included by the private SRD2 contract suite on both build paths.
// Keep the first reply from every queue until all four operations have
// executed against the same word, then inject two duplicate requests.

struct Exchange {
    id: u32,
    tx: Lane,
    rx: Lane,
    request: Vec<u8>,
    dropped: Vec<u8>,
    old: u64,
}

impl Pipe {
    fn one(&mut self) -> Vec<u8> {
        assert_eq!(self.0.len(), 1);
        self.0.pop_front().unwrap()
    }
}

impl Exchange {
    fn replay(&mut self, stats: &mut Stats) -> u64 {
        let mut out = Pipe::default();
        let (f, body) = Frame::decode(&self.request).unwrap();
        assert!(!f.reply && !f.ack && f.qp == self.id && f.epoch == SEED);
        assert!(self.rx.accept(f, body, &mut out, stats).unwrap().is_none());
        assert_eq!(out.0.len(), 2);
        let replay = out.0.pop_front().unwrap();
        assert_eq!(
            replay, self.dropped,
            "a retry must preserve the first old value"
        );
        let ack = out.one();
        let (a, empty) = Frame::decode(&ack).unwrap();
        assert!(a.reply && a.ack && empty.is_empty());
        assert!(self.tx.accept(a, empty, &mut out, stats).unwrap().is_none());
        assert!(out.0.is_empty());

        // One immediate fast repair, then ordinary ACK-only behavior.
        assert!(self.rx.accept(f, body, &mut out, stats).unwrap().is_none());
        assert_eq!(out.one(), ack);

        let (answer, data) = Frame::decode(&replay).unwrap();
        let result = self
            .tx
            .accept(answer, data, &mut out, stats)
            .unwrap()
            .unwrap();
        let previous = u64::from_le_bytes(response(&result).unwrap().try_into().unwrap());
        assert_eq!(previous, self.old);
        let confirmation = out.one();
        let (c, empty) = Frame::decode(&confirmation).unwrap();
        assert!(!c.reply && c.ack && empty.is_empty());
        assert!(self.rx.accept(c, empty, &mut out, stats).unwrap().is_none());
        assert!(!self.tx.busy() && !self.rx.busy());

        // A second copy from the transport cannot publish a second result.
        assert!(
            self.tx
                .accept(answer, data, &mut out, stats)
                .unwrap()
                .is_none()
        );
        assert_eq!(out.one(), confirmation);
        previous
    }
}

pub(crate) fn atomic_replay(rounds: u64) -> u64 {
    let (mut server, first, target, _, _) = peers(8);
    let mut mem = Registry::default();
    let mr = mem.register(8, Access::LOCAL_WRITE).unwrap();
    let observer = Observer::default();
    let mut links: Vec<_> = (0..4)
        .map(|n| {
            let id = if n == 0 {
                first
            } else {
                server.verbs.open().unwrap()
            };
            Exchange {
                id,
                tx: Lane::new(Observer::default().open(id, CcMode::Fixed)),
                rx: Lane::new(observer.open(id, CcMode::Fixed)),
                request: Vec::new(),
                dropped: Vec::new(),
                old: 0,
            }
        })
        .collect();
    let mut stats = Stats::default();
    let mut out = Pipe::default();
    let mut digest = SEED;
    let mut word = 0u64;
    for round in 0..rounds {
        for opcode in [Opcode::AtomicFetchAndAdd, Opcode::AtomicCmpAndSwp] {
            let mut wr = mr.request(round, opcode, 8);
            wr.rkey = target.rkey;
            wr.compare_add = if opcode == Opcode::AtomicFetchAndAdd {
                1
            } else {
                word
            };
            wr.swap = word + 1;
            let data = client::encode(&mem, wr, &[mr.sge(0, 8)]).unwrap();
            for e in &mut links {
                // Every QP starts a request before any responder executes.
                e.tx.start(SEED, e.id, false, data.clone(), &mut out, &mut stats)
                    .unwrap();
                e.request = out.one();
            }
            for rank in 0..4 {
                let e = &mut links[(round as usize + rank) % 4];
                let (f, p) = Frame::decode(&e.request).unwrap();
                let request = e.rx.accept(f, p, &mut out, &mut stats).unwrap().unwrap();
                assert!(out.0.is_empty());
                let bytes = server.execute(e.id, &request).unwrap();
                e.old = word;
                if opcode == Opcode::AtomicFetchAndAdd || rank == 0 {
                    word += 1;
                }
                e.rx.start(SEED, e.id, true, bytes, &mut out, &mut stats)
                    .unwrap();
                e.dropped = out.one();
            }
            for e in links.iter_mut().rev() {
                digest = digest.rotate_left(11) ^ e.replay(&mut stats) ^ u64::from(e.id);
            }
        }
    }
    let count = 8 * rounds;
    assert_eq!(stats.replays, count);
    assert_eq!(stats.duplicates, 3 * count);
    assert_eq!(observer.metrics().atomic_replays, count);
    assert_eq!(server.stats.operations, count);
    let mut read = mr.request(0, Opcode::RdmaRead, 8);
    read.rkey = target.rkey;
    let frame = client::encode(&mem, read, &[mr.sge(0, 8)]).unwrap();
    let result = server.execute(first, &frame).unwrap();
    assert_eq!(response(&result).unwrap(), (5 * rounds).to_le_bytes());
    for e in links {
        server.verbs.close(e.id).unwrap();
    }
    server.verbs.deregister(target.rkey).unwrap();
    assert_eq!(server.verbs.allocated(), (0, 0, 0, 0, 0));
    digest
}

#[test]
fn delayed_atomic_replies_are_immutable_across_other_qps() {
    assert_eq!(atomic_replay(64), atomic_replay(64));
}
