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
