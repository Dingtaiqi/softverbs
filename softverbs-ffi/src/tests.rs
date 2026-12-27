use super::*;
use soft_rdma_core::verbs::Transport;
use soft_rdma_net::v2;
use soft_rdma_shm::Channel;
use std::{
    io,
    sync::{Arc, Barrier, atomic::AtomicBool},
    thread,
    time::Duration,
};

#[test]
fn reject_bad_shape_without_forming_references() {
    assert_eq!(check(ptr::null::<Wr>(), 1), Err(ARG));
    assert_eq!(check(ptr::without_provenance::<Wc>(17), 1), Err(ARG));
    assert_eq!(
        check(ptr::without_provenance::<Id>(usize::MAX - 7), 1),
        Err(ARG)
    );
    assert_eq!(check(ptr::dangling::<Wr>(), usize::MAX), Err(ARG));
}

#[test]
fn panic_retires_session_and_wakes_an_existing_consumer() {
    extern "C" fn injected(ctx: Id) -> i32 {
        api(|| session::with(ctx, |_, _| panic!("injected during submission")))
    }
    let ctx = session::open(None).unwrap();
    let id = session::with(ctx, |s, c| s.create_cq(c, 1)).unwrap();
    let consumer = session::cq(ctx, id).unwrap();
    thread::scope(|scope| {
        let waiter = scope.spawn(|| consumer.wait(5000));
        assert_eq!(injected(ctx), PANIC);
        assert_eq!(waiter.join().unwrap().unwrap_err(), PANIC);
    });
    assert_eq!(sv_destroy_cq(ctx, id), HANDLE);
    assert_eq!(sv_close(ctx), 0);
    assert_eq!(sv_close(ctx), HANDLE);
}

// Drop the peer just as a new response would be published. The client has
// no way to distinguish a committed operation from one lost in transit.
struct FailingPeer(Channel, Arc<AtomicBool>);

impl Transport for FailingPeer {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()> {
        if self.1.load(Ordering::Acquire) {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        self.0.transmit(packet)
    }

    fn receive(&mut self, into: &mut [u8], timeout: Duration) -> io::Result<usize> {
        self.0.receive(into, timeout)
    }
}

#[test]
fn lost_peer_invalidates_handles_and_releases_mapping() {
    let name = format!("ffi_drop_{}", std::process::id());
    let fail = Arc::new(AtomicBool::new(false));
    let peer = FailingPeer(Channel::create(&name).unwrap(), fail.clone());
    let server = thread::spawn(move || v2::serve(peer, Access::ALL));
    let ctx = session::open(Some(&name)).unwrap();
    let id = session::with(ctx, |s, c| s.create_cq(c, 1)).unwrap();
    let consumer = session::cq(ctx, id).unwrap();
    fail.store(true, Ordering::Release);
    let mut output = 123;
    // SAFETY: valid writable handle, untouched on failure.
    assert_eq!(unsafe { sv_reg_remote_mr(ctx, 8, 15, &mut output) }, IO);
    assert_eq!(output, 123);
    assert_eq!(consumer.wait(5000).unwrap_err(), IO);
    assert_eq!(sv_destroy_cq(ctx, id), HANDLE);
    assert_eq!(sv_close(ctx), 0);
    assert!(server.join().unwrap().is_err());
    let _reused = Channel::create(&name).unwrap();
}

#[test]
fn idle_event_wait_observes_transport_death_without_a_submission() {
    let name = format!("ffi_event_drop_{}", std::process::id());
    let fail = Arc::new(AtomicBool::new(false));
    let peer = FailingPeer(Channel::create(&name).unwrap(), fail.clone());
    let server = thread::spawn(move || v2::serve(peer, Access::ALL));
    let ctx = session::open(Some(&name)).unwrap();
    let channel = session::with(ctx, |s, r| r.create_channel(s)).unwrap();
    let consumer = session::channel(ctx, channel).unwrap();
    fail.store(true, Ordering::Release);
    assert_eq!(consumer.get(8000), Err(IO));
    assert!(server.join().unwrap().is_err());
    assert_eq!(sv_close(ctx), IO);
}

fn setup() -> (Id, Id, Id, Wr) {
    let ctx = session::open(None).unwrap();
    session::with(ctx, |s, c| {
        let cq = s.create_cq(c, 256)?;
        let qp = s.create_qp(c, cq, cq)?;
        let w = Wr {
            opcode: 15,
            len: 8,
            compare_add: 1,
            local_mr: s.register(2048, Access::LOCAL_WRITE, false)?,
            remote_mr: s.register(8, Access::REMOTE_ATOMIC, true)?,
            ..Wr::default()
        };
        Ok((ctx, cq, qp, w))
    })
    .unwrap()
}

#[test]
fn four_producers_share_a_cq_and_atomic_target() {
    let (ctx, cq, first, w) = setup();
    let mut qps = [first; 4];
    for qp in &mut qps[1..] {
        *qp = session::with(ctx, |s, c| s.create_qp(c, cq, cq)).unwrap();
    }
    thread::scope(|scope| {
        for (index, qp) in qps.into_iter().enumerate() {
            scope.spawn(move || {
                for n in 0..64 {
                    let id = (index * 64 + n) as u64;
                    let wr = Wr {
                        wr_id: id,
                        local_offset: id * 8,
                        ..w
                    };
                    // SAFETY: stable stack input for the whole synchronous call.
                    assert_eq!(unsafe { sv_post_send(ctx, qp, &wr) }, 0);
                }
            });
        }
    });
    let mut ids = Vec::new();
    let mut values = Vec::new();
    for _ in 0..256 {
        let mut wc = Wc::default();
        let mut bytes = [0u8; 8];
        // SAFETY: both outputs are independent, live, and correctly sized.
        unsafe {
            assert_eq!(sv_wait_cq(ctx, cq, 0, &mut wc), 0);
            assert_eq!(wc.status, 0);
            assert_eq!(wc.qp, qps[wc.wr_id as usize / 64]);
            assert_eq!(
                sv_mr_read(ctx, w.local_mr, wc.wr_id * 8, bytes.as_mut_ptr().cast(), 8),
                0
            );
        }
        ids.push(wc.wr_id);
        values.push(u64::from_le_bytes(bytes));
    }
    ids.sort_unstable();
    values.sort_unstable();
    assert!(ids.into_iter().eq(0..256));
    assert!(values.into_iter().eq(0..256));
    assert_eq!(sv_close(ctx), 0);
}

#[test]
fn posting_waiting_and_two_closers_race_without_stale_access() {
    for _ in 0..32 {
        let (ctx, cq, qp, wr) = setup();
        let start = Barrier::new(4);
        thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                let mut wc = Wc::default();
                start.wait();
                // SAFETY: the calling thread owns the result slot.
                unsafe { sv_wait_cq(ctx, cq, 5000, &mut wc) }
            });
            let poster = scope.spawn(|| {
                start.wait();
                // SAFETY: wr stays live until the scope has joined.
                unsafe { sv_post_send(ctx, qp, &wr) }
            });
            let close = || {
                start.wait();
                sv_close(ctx)
            };
            let other = scope.spawn(close);
            let mut results = [close(), other.join().unwrap()];
            results.sort_unstable();
            assert_eq!(results, [HANDLE, 0]);
            assert!(matches!(poster.join().unwrap(), 0 | HANDLE));
            assert!(matches!(waiter.join().unwrap(), 0 | HANDLE));
        });
    }
}

#[test]
fn transport_parameters_reject_ambiguous_fields_before_open() {
    let mut params = transport::Params::shm(None).unwrap();
    let mut id = 42;
    // SAFETY: initialized descriptor, separate output handle.
    unsafe {
        params.local_port = 12000;
        assert_eq!(sv_open_transport(&params, &mut id), ARG);
        params.local_port = 0;
        assert_eq!(sv_serve_transport(&params, 15), ARG);
        params.backend = 99;
        assert_eq!(sv_open_transport(&params, &mut id), ARG);
        params.backend = 2;
        params.flags = 0;
        assert_eq!(sv_open_transport(&params, &mut id), ARG);
        params.backend = 1;
        params.name_len = 97;
        assert_eq!(sv_open_transport(&params, &mut id), ARG);
        assert_eq!(sv_open_transport(ptr::null(), &mut id), ARG);
        assert_eq!(id, 42);
    }
}

#[test]
fn private_transports_slide_and_isolate_snapshots() {
    for backend in [1, 2, 3, 4] {
        let mut p = transport::Params::shm(None).unwrap();
        p.backend = backend;
        let mut c = 0;
        let mut snapshot = metrics::Snapshot::default();
        // SAFETY: all stack inputs, outputs and arrays live through the calls.
        unsafe {
            let rc = sv_open_transport(&p, &mut c);
            if backend == 3 && !cfg!(windows) {
                assert_eq!(rc, UNSUPPORTED);
                continue;
            }
            assert_eq!(rc, 0);
            let mut qp = 0;
            let mut cq = 0;
            let mut wr = Wr {
                opcode: 15,
                compare_add: 1,
                len: 8,
                ..Default::default()
            };
            assert_eq!(sv_create_cq(c, 128, &mut cq), 0);
            assert_eq!(sv_create_qp(c, cq, cq, &mut qp), 0);
            assert_eq!(sv_reg_mr(c, 512, 1, &mut wr.local_mr), 0);
            assert_eq!(sv_reg_remote_mr(c, 8, 8, &mut wr.remote_mr), 0);
            let batch: [Wr; 64] = std::array::from_fn(|i| Wr {
                wr_id: i as u64,
                local_offset: i as u64 * 8,
                ..wr
            });
            assert_eq!(sv_post_send_sliding(c, qp, batch.as_ptr(), 64, 0), ARG);
            assert_eq!(sv_post_send_sliding(c, qp, batch.as_ptr(), 64, 33), ARG);
            assert_eq!(sv_post_send_sliding(c, qp, batch.as_ptr(), 64, 8), 0);
            let mut values = [0u64; 64];
            assert_eq!(
                sv_mr_read(c, wr.local_mr, 0, values.as_mut_ptr().cast(), 512),
                0
            );
            assert!(values.into_iter().eq(0..64));
            assert_eq!(sv_get_metrics(c, qp, &mut snapshot), 0);
            assert!(
                snapshot.tx_packets >= 64 && snapshot.rx_packets >= 64 && snapshot.rtt_samples > 0
            );
            let tx = snapshot.tx_bytes;
            assert_eq!(sv_get_metrics(c, cq, &mut snapshot), HANDLE);
            assert_eq!(snapshot.tx_bytes, tx);
            assert_eq!(sv_get_metrics(c, 0, &mut snapshot), 0);
            assert!(snapshot.tx_bytes > tx);
            assert_eq!(sv_close(c), 0);
            assert_eq!(sv_get_metrics(c, qp, &mut snapshot), HANDLE);
        }
    }
}

#[test]
fn completion_events_are_owned_one_shot_and_independent_of_wc_poll() {
    let c = session::open(None).unwrap();
    let other = session::open(None).unwrap();
    let (mut channel, mut tx, mut rx, mut qp, mut local, mut remote) = (0, 0, 0, 0, 0, 0);
    // SAFETY: descriptors and outputs are distinct live stack objects.
    unsafe {
        assert_eq!(sv_create_comp_channel(c, &mut channel), 0);
        assert_eq!(sv_create_cq_ex(other, 2, channel, 77, &mut tx), HANDLE);
        assert_eq!(tx, 0);
        assert_eq!(sv_create_cq_ex(c, 8, channel, 77, &mut tx), 0);
        assert_eq!(sv_create_cq_ex(c, 8, channel, 88, &mut rx), 0);
        assert_eq!(sv_create_qp(c, tx, rx, &mut qp), 0);
        assert_eq!(sv_destroy_comp_channel(c, channel), 3);
        assert_eq!(sv_reg_mr(c, 8, 1, &mut local), 0);
        assert_eq!(sv_reg_remote_mr(c, 8, 15, &mut remote), 0);
        assert_eq!(sv_req_notify_cq(c, rx), 0);
        assert_eq!(sv_req_notify_cq(c, tx), 0);
        let wr = Wr {
            wr_id: 11,
            local_mr: local,
            remote_mr: remote,
            len: 8,
            opcode: 1,
            ..Wr::default()
        };
        for _ in 0..2 {
            assert_eq!(sv_post_recv(c, qp, &Wr { opcode: 2, ..wr }), 0);
            assert_eq!(sv_post_send(c, qp, &wr), 0);
        }
        for cq in [tx, rx] {
            for _ in 0..2 {
                assert_eq!(sv_wait_cq(c, cq, 0, &mut Wc::default()), 0);
            }
        }
        assert_eq!(sv_destroy_qp(c, qp), 0);
        assert_eq!(sv_destroy_cq(c, tx), 3);
        assert_eq!(sv_ack_cq_events(c, tx, 1), ARG);
        let mut which = 0;
        let mut cookie = 0;
        for (id, k) in [(tx, 77), (rx, 88)] {
            assert_eq!(sv_get_cq_event(c, channel, 0, &mut which, &mut cookie), 0);
            assert_eq!((which, cookie), (id, k));
            assert_eq!(sv_destroy_cq(c, id), 3);
            assert_eq!(sv_ack_cq_events(c, id, 2), ARG);
            assert_eq!(sv_ack_cq_events(c, id, 1), 0);
            assert_eq!(sv_destroy_cq(c, id), 0);
        }
        assert_eq!(
            sv_get_cq_event(c, channel, 0, &mut which, &mut cookie),
            TIMEOUT
        );
        assert_eq!((which, cookie), (rx, 88));
        assert_eq!(sv_destroy_comp_channel(c, channel), 0);
        assert_eq!(sv_close(c), 0);
        assert_eq!(sv_close(other), 0);
    }
}

#[test]
fn close_channel_and_retire_session_wake_all_event_consumers() {
    for reason in [HANDLE, PANIC, 0] {
        let ctx = session::open(None).unwrap();
        let channel = session::with(ctx, |s, resources| resources.create_channel(s)).unwrap();
        let observer = session::channel(ctx, channel).unwrap();
        thread::scope(|scope| {
            let threads = std::array::from_fn::<_, 4, _>(|_| scope.spawn(|| observer.get(2500)));
            match reason {
                HANDLE => assert_eq!(sv_destroy_comp_channel(ctx, channel), 0),
                PANIC => assert_eq!(
                    api(|| session::with(ctx, |_, _| panic!("early shutdown"))),
                    PANIC
                ),
                _ => assert_eq!(sv_close(ctx), 0),
            }
            for t in threads {
                assert_eq!(
                    t.join().unwrap(),
                    Err(if reason == PANIC { PANIC } else { HANDLE })
                );
            }
        });
        if reason != 0 {
            assert_eq!(sv_close(ctx), 0);
        }
    }
}

// Pause the first data reply so admission and transport completion cannot
// accidentally coincide. The caller may reuse the WR array after admission.
struct Gate {
    channel: Channel,
    armed: Arc<AtomicBool>,
    blocked: std::sync::mpsc::SyncSender<()>,
    allow: std::sync::mpsc::Receiver<bool>,
}

impl Transport for Gate {
    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        if p[16..20] == 1u32.to_be_bytes() && self.armed.swap(false, Ordering::AcqRel) {
            self.blocked.send(()).unwrap();
            if !self.allow.recv_timeout(Duration::from_secs(4)).unwrap() {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
        }
        self.channel.transmit(p)
    }
    fn receive(&mut self, p: &mut [u8], timeout: Duration) -> io::Result<usize> {
        self.channel.receive(p, timeout)
    }
}

fn deferred(fail: bool) {
    let name = format!("v5_deferred_{}_{}", std::process::id(), fail);
    let armed = Arc::new(AtomicBool::new(false));
    let (blocked, hit) = std::sync::mpsc::sync_channel(1);
    let (resume, allow) = std::sync::mpsc::sync_channel(1);
    let gate = Gate {
        channel: Channel::create(&name).unwrap(),
        armed: armed.clone(),
        blocked,
        allow,
    };
    let server = thread::spawn(move || v2::serve(gate, Access::ALL));
    let c = session::open(Some(&name)).unwrap();
    let (qp, cq, ch, srq, src, peer) = session::with(c, |s, r| {
        let ch = r.create_channel(s)?;
        let cq = s.create_cq_ex(r, 64, Some((ch, 9)))?;
        let srq = s.create_srq(r, 4, 1)?;
        let src = s.register(16, Access::ALL, false)?;
        let peer = s.register(16, Access::ALL, true)?;
        let qp = s.create_qp(r, cq, cq)?;
        let _attached = s.create_qp_with(r, cq, cq, Some(srq))?;
        let recv = Wr {
            opcode: 2,
            remote_mr: peer,
            len: 4,
            ..Wr::default()
        };
        s.recv(qp, &[recv; 2])?;
        s.post_srq(srq, &recv)?;
        Ok((qp, cq, ch, srq, src, peer))
    })
    .unwrap();
    let channel = session::channel(c, ch).unwrap();
    let consumer = session::cq(c, cq).unwrap();
    let limit = session::limit(c, srq).unwrap();
    assert_eq!(sv_req_notify_cq(c, cq), 0);
    let mut work = [Wr {
        opcode: 3,
        local_mr: src,
        remote_mr: peer,
        len: 8,
        ..Wr::default()
    }; 8];
    armed.store(true, Ordering::Release);
    // SAFETY: the complete stack array stays initialized up to admission.
    assert_eq!(unsafe { sv_post_send_async(c, qp, work.as_ptr(), 8, 8) }, 0);
    work.fill(Wr::default());
    hit.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(consumer.poll(8).unwrap().len(), 0);
    assert_eq!(channel.get(0), Err(TIMEOUT));
    assert_eq!(sv_wait_srq_event(c, srq, 0), TIMEOUT);
    if fail {
        resume.send(false).unwrap();
        assert_eq!(consumer.wait(5000).unwrap_err(), IO);
        assert_eq!(channel.get(1000), Err(IO));
        assert_eq!(limit.wait(1000), Err(IO));
        let trace = session::trace(c).unwrap();
        for value in [
            r#""error":-4"#,
            r#""qps":0"#,
            r#""srqs":0"#,
            r#""mrs":0"#,
            r#""async_admitted":8"#,
            r#""async_completed":0"#,
            r#""async_aborted":8"#,
            r#""retired_receives":3"#,
        ] {
            assert!(trace.contains(value), "{trace}");
        }
        assert_eq!(sv_close(c), 0);
        assert!(server.join().unwrap().is_err());
    } else {
        let close = thread::spawn(move || sv_close(c));
        resume.send(true).unwrap();
        assert_eq!(close.join().unwrap(), 0);
        let stats = server.join().unwrap().unwrap();
        assert_eq!(stats.remaining, (0, 0, 0, 0, 0));
        assert_eq!(stats.operations, 8);
        assert_eq!(limit.wait(1000), Err(HANDLE));
    }
    assert_eq!(session::trace(c), Err(HANDLE));
    let _reused = Channel::create(&name).unwrap();
}

#[test]
fn close_joins_admitted_async_work_and_drains_remote_resources() {
    deferred(false);
}

#[test]
fn forced_disconnect_accounts_for_every_admitted_wr_and_receive() {
    deferred(true);
}

#[test]
fn v5_batch_shape_rejections_leave_outputs_and_channel_credits_intact() {
    let (ctx, cq, qp, wr) = setup();
    let mut output = [Wc::default(); 2];
    let mut count = 91;
    // SAFETY: invalid shapes are rejected before the output is accessed.
    unsafe {
        assert_eq!(sv_post_send_async(ctx, qp, &wr, 1, 33), ARG);
        assert_eq!(sv_post_send_async(ctx, qp, &wr, 0, 1), ARG);
        assert_eq!(sv_post_send_async(ctx, 0, &wr, 1, 1), HANDLE);
        assert_eq!(sv_post_send_async(ctx, qp, &wr, 1, 1), 0);
        assert_eq!(
            sv_poll_cq_batch(ctx, cq, output.as_mut_ptr(), 0, &mut count),
            ARG
        );
        assert_eq!(
            sv_poll_cq_batch(ctx, cq, output.as_mut_ptr(), 1, output.as_mut_ptr().cast()),
            ARG
        );
        assert_eq!(
            sv_poll_cq_batch(ctx, cq, output.as_mut_ptr(), 4097, &mut count),
            ARG
        );
        assert_eq!(count, 91);
        let trace = session::trace(ctx).unwrap();
        assert!(trace.contains(r#""async_completed":1"#), "{trace}");
        assert_eq!(
            sv_poll_cq_batch(ctx, cq, output.as_mut_ptr(), 2, &mut count),
            0
        );
        assert_eq!(count, 1);
        assert_eq!(output[0].qp, qp);
    }
    assert_eq!(sv_close(ctx), 0);
}
