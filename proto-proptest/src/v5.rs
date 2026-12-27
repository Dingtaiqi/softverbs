// SPDX-License-Identifier: MIT OR Apache-2.0
//! The same V5 operations run under cargo test and in the long contract run.
//! Only frame delivery is local. Both endpoints use the production workers.
use crate::{
    contract_data::{SEED, step},
    v2::{self, CcMode, Client, Fault, Gradient, Registry, RemoteSge, Transport},
};
use soft_rdma_core::{Access, Device, Opcode, QpState, Status, WorkCompletion};
use std::{
    io,
    sync::mpsc::{self, Receiver, RecvTimeoutError, Sender},
    thread,
    time::Duration,
};

struct Endpoint {
    tx: Sender<Vec<u8>>,
    rx: Receiver<Vec<u8>>,
}

impl Transport for Endpoint {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
        self.tx
            .send(packet.to_vec())
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    fn receive(&mut self, into: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let packet = self.rx.recv_timeout(timeout).map_err(|e| match e {
            RecvTimeoutError::Timeout => io::ErrorKind::TimedOut,
            RecvTimeoutError::Disconnected => io::ErrorKind::UnexpectedEof,
        })?;
        into[..packet.len()].copy_from_slice(&packet);
        Ok(packet.len())
    }
}

fn receive(id: u64, immediate: Option<u32>) -> WorkCompletion {
    WorkCompletion {
        id,
        opcode: Opcode::Recv,
        status: Status::Success,
        bytes: 8,
        immediate,
    }
}

fn shared_session(mode: CcMode) -> io::Result<()> {
    let (a, b) = mpsc::channel();
    let (c, d) = mpsc::channel();
    let peer = thread::spawn(move || v2::serve_mode(Endpoint { tx: a, rx: d }, Access::ALL, mode));
    let session = Client::connect_mode(Endpoint { tx: c, rx: b }, mode)?;
    let pool = session.create_srq(8, 3)?;
    let mr = session.register(128, Access::ALL)?;
    let remote = |offset, len| RemoteSge {
        rkey: mr.rkey,
        offset,
        len,
    };
    let first = 0x1122_3344_0000_0000u64;
    for i in 0..8 {
        session.post_srq_receive(pool, first + i, &[remote(8 * i, 3), remote(8 * i + 3, 5)])?;
    }
    let mut left = session.open_srq(pool)?;
    let mut right = session.open_srq(pool)?;
    assert_ne!(left.id(), right.id());
    let mut memory = Registry::default();
    let source = memory.register(128, Access::ALL).unwrap();
    let mut expected = [0u8; 128];
    let mut state = SEED;
    let mut requests = Vec::new();
    let mut completions = Vec::new();
    for i in 0..8usize {
        let bytes = step(&mut state).to_le_bytes();
        let immediate = (i % 3 == 1).then_some(0x8877_6600 + i as u32);
        let pos = i * 8;
        let dst = pos + if immediate.is_some() { 64 } else { 0 };
        expected[dst..dst + 8].copy_from_slice(&bytes);
        memory
            .scatter(&[source.sge(pos as u64, 8)], &bytes)
            .unwrap();
        let mut wr = source.request(50 + i as u64, Opcode::Send, 8);
        wr.local_offset = pos as u64;
        if let Some(value) = immediate {
            wr.opcode = Opcode::RdmaWriteWithImm;
            wr.immediate = value;
            wr.remote_offset = dst as u64;
            wr.rkey = mr.rkey;
        }
        requests.push(wr);
        completions.push(receive(first + i as u64, immediate));
    }
    // Each QP receives its own completions, while the shared FIFO spans both.
    for (queue, wrs) in [(&mut left, &requests[..3]), (&mut right, &requests[3..6])] {
        let answers = queue.post_send_batch(&mut memory, wrs)?;
        assert_eq!(answers.len(), wrs.len());
        for (wc, wr) in answers.iter().zip(wrs) {
            assert_eq!(
                (wc.id, wc.opcode, wc.bytes, wc.status),
                (wr.id, wr.opcode, 8, Status::Success)
            );
        }
        assert_eq!(session.poll_srq_limit(pool)?, wrs[0].id == 53);
        assert!(!session.poll_srq_limit(pool)?);
    }
    assert!(left.poll_cq_batch(0)?.is_empty());
    assert_eq!(right.poll_cq_batch(1)?, completions[3..4]);
    assert_eq!(left.poll_cq_batch(2)?, completions[..2]);
    assert_eq!(left.poll_cq_batch(64)?, completions[2..3]);
    assert!(left.poll_cq_batch(1)?.is_empty());
    assert_eq!(left.flush_receives()?, 0);
    left.close()?;
    assert!(matches!(
        left.poll_cq_batch(1),
        Err(Fault::Work(Status::InvalidState))
    ));
    assert!(matches!(
        session.deregister(mr.rkey),
        Err(Fault::Work(Status::InvalidState))
    ));
    // A replacement QP joins the same pool and consumes the next credit.
    session.modify_srq(pool, 1)?;
    let mut replacement = session.open_srq(pool)?;
    assert_ne!(replacement.id(), left.id());
    assert!(replacement.poll_cq_batch(1)?.is_empty());
    for (index, queue) in [(6, &mut replacement), (7, &mut right)] {
        let result = queue.post_send_batch(&mut memory, &requests[index..=index])?;
        assert_eq!(
            (result[0].status, result[0].id),
            (Status::Success, 50 + index as u64)
        );
        assert_eq!(session.poll_srq_limit(pool)?, index == 7);
    }
    assert!(!session.poll_srq_limit(pool)?);
    assert_eq!(replacement.poll_cq_batch(8)?, completions[6..7]);
    assert_eq!(
        right.poll_cq_batch(64)?,
        [completions[4], completions[5], completions[7]]
    );
    assert!(right.poll_cq_batch(1)?.is_empty());
    let mut read = source.request(100, Opcode::RdmaRead, 128);
    read.rkey = mr.rkey;
    let destination = [source.sge(0, 128)];
    memory.scatter(&destination, &[0; 128]).unwrap();
    assert_eq!(
        right.submit(&mut memory, read, &destination)?.status,
        Status::Success
    );
    assert_eq!(memory.gather(&destination).unwrap(), expected);
    right.close()?;
    replacement.close()?;
    session.destroy_srq(pool)?;
    // A flush discards unconsumed private receives only. Published CQEs survive.
    let mut private = session.open()?;
    let slot = remote(0, 8);
    private.post_recv_batch(&[(301, slot), (302, slot), (303, slot)])?;
    let send = source.request(303, Opcode::Send, 8);
    assert_eq!(
        private
            .submit(&mut memory, send, &[source.sge(0, 8)])?
            .status,
        Status::Success
    );
    assert_eq!(private.flush_receives()?, 2);
    assert_eq!(private.flush_receives()?, 0);
    assert_eq!(private.poll_cq_batch(3)?, [receive(301, None)]);
    private.close()?;
    session.deregister(mr.rkey)?;
    session.finish()?;
    let stats = peer.join().unwrap()?;
    assert_eq!(
        (stats.receives, stats.operations, stats.batches),
        (9, 10, 4)
    );
    assert_eq!(stats.remaining, (0, 0, 0, 0, 0));
    Ok(())
}

fn recover() {
    use QpState::{Err as Failed, Init, Reset, Rtr, Rts};
    let pd = Device.alloc_pd();
    let mut qp = pd.queue_pair(4);
    let mr = pd.register(16, Access::ALL);
    qp.activate().unwrap();
    let wr = mr.request(1, Opcode::Send, 8);
    qp.post(mr, wr, |_| Ok(())).unwrap();
    qp.transition(Failed).unwrap();
    assert_eq!(qp.transition(Rts), Err(Status::InvalidState));
    qp.post(mr, mr.request(2, Opcode::Send, 8), |_| unreachable!())
        .unwrap();
    let old = qp.poll_cq_batch(2);
    assert_eq!(
        old.iter()
            .map(|c| (c.id, c.status, c.bytes))
            .collect::<Vec<_>>(),
        [(1, Status::Success, 8), (2, Status::InvalidState, 0)]
    );
    for next in [Reset, Init, Rtr, Rts] {
        qp.transition(next).unwrap();
        assert_eq!(qp.state(), next);
    }
    let fresh = mr.request(3, Opcode::Send, 8);
    let mut effect = 0;
    qp.post(mr, fresh, |range| {
        effect += range.len();
        Ok(())
    })
    .unwrap();
    assert_eq!(effect, 8);
    let wc = qp.poll().unwrap();
    assert_eq!((wc.id, wc.status, wc.bytes), (3, Status::Success, 8));
    assert!(qp.poll().is_none());
}

fn feedback() {
    assert_eq!(CcMode::from(v2::Config::default()), CcMode::V4);
    for (mode, first, second) in [
        (CcMode::Fixed, 32, 32),
        (CcMode::V4, 16, 16),
        (CcMode::V5, 32, 16),
    ] {
        let mut ctrl = Gradient::with_mode(mode);
        assert!(!ctrl.delivered(4, Duration::from_micros(100)));
        assert_eq!(
            ctrl.early_retry(1),
            (mode == CcMode::V5).then_some(Duration::from_micros(1700))
        );
        assert_eq!(
            ctrl.delivered(2, Duration::from_micros(100)),
            mode == CcMode::V5
        );
        ctrl.on_loss();
        assert_eq!(ctrl.window(), first);
        ctrl.on_loss();
        assert_eq!(ctrl.window(), second);
    }
}

#[cfg(not(test))]
pub(crate) fn verify() {
    feedback();
    recover();
    for mode in [CcMode::Fixed, CcMode::V4, CcMode::V5] {
        shared_session(mode).unwrap();
    }
    println!(
        "PASS softverbs-v5 modes=fixed,v4,v5 sessions=3 srq_receives=24 private_receives=3 limit_events=6 immediate=9 qp_recoveries=1"
    );
}

#[test]
fn srq_fifo_cq_batches_rearm_and_private_flush() {
    for mode in [CcMode::Fixed, CcMode::V4, CcMode::V5] {
        shared_session(mode).unwrap();
    }
}

#[test]
fn qp_state_recovery_preserves_status_and_order() {
    recover();
}

#[test]
fn feedback_modes_distinguish_loss_and_reorder() {
    feedback();
}
