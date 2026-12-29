// SPDX-License-Identifier: MIT OR Apache-2.0
//! Inspect the real SRD2 calls made by the C adapter over TCP. A scalar
//! fallback could produce identical WCs but could not produce these batches.
use super::*;
use soft_rdma_net::v2::{self, Transport};
use std::{io, net::TcpListener, thread, time::Duration};

struct Capture<'a> {
    wire: v2::Stream,
    opcodes: &'a mut Vec<u8>,
}

impl Transport for Capture<'_> {
    fn transmit(&mut self, p: &[u8]) -> io::Result<()> {
        self.wire.transmit(p)
    }
    fn receive(&mut self, out: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let n = self.wire.receive(out, timeout)?;
        if n > 40 && out[4..6] == [0, 0] && out[32..34] == [0, 0] {
            self.opcodes.push(out[40]);
        }
        Ok(n)
    }
}

#[test]
fn linked_chains_aggregate_transport_calls_but_keep_interleaved_shared_cq() {
    for shared in [false, true] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let params = Params {
            backend: 4,
            flags: 0,
            peer_ipv4: [127, 0, 0, 1],
            peer_port: listener.local_addr().unwrap().port(),
            ..Params::shm(None).unwrap()
        };
        let peer = thread::spawn(move || {
            let wire = v2::Stream::new(listener.accept().unwrap().0).unwrap();
            let mut opcodes = Vec::new();
            let stats = v2::serve(
                Capture {
                    wire,
                    opcodes: &mut opcodes,
                },
                Access::ALL,
            )
            .unwrap();
            (stats, opcodes)
        });
        let ctx = open(&params).unwrap();
        let pd = ibv_alloc_pd(ctx);
        let cq = ibv_create_cq(ctx, 8, ptr::null_mut(), ptr::null_mut(), 0);
        let srq_init = SrqInit {
            user: ptr::null_mut(),
            attr: SrqAttr {
                depth: 4,
                sge: 1,
                limit: 0,
            },
        };
        let mut words = [1u64, 2, 3, 4, 0, 0, 0, 0];
        // SAFETY: all registered ranges and descriptor links point to local
        // arrays which stay live and distinct through completion and teardown.
        unsafe {
            let srq = if shared {
                shared::ibv_create_srq(pd, &srq_init)
            } else {
                ptr::null_mut()
            };
            assert_eq!(!srq.is_null(), shared);
            let init = Init {
                user: ptr::null_mut(),
                tx: cq,
                rx: cq,
                srq,
                cap: Cap {
                    send: 4,
                    recv: if shared { 0 } else { 4 },
                    send_sge: 1,
                    recv_sge: if shared { 0 } else { 1 },
                    inline: 0,
                },
                kind: 2,
                sq_sig_all: 1,
            };
            let q = ibv_create_qp(pd, &init);
            let base = words.as_mut_ptr();
            let mr = ibv_reg_mr(pd, base.cast(), 64, 1);
            assert!(!mr.is_null() && !q.is_null());
            let sg: [Segment; 8] = std::array::from_fn(|i| Segment {
                address: base.add(i) as u64,
                length: 8,
                lkey: (*mr.cast::<Mr>()).lkey,
            });
            let mut rx: [RecvWr; 4] = std::array::from_fn(|i| RecvWr {
                id: 100 + i as u64,
                next: ptr::null_mut(),
                list: &sg[4 + i],
                count: 1,
            });
            let mut tx: [SendWr; 4] = std::array::from_fn(|i| SendWr {
                id: i as u64,
                next: ptr::null_mut(),
                list: &sg[i],
                count: 1,
                opcode: 2,
                flags: 0,
                immediate: 0,
                target: Target {
                    atomic: Atomic {
                        address: 0,
                        compare_add: 0,
                        swap: 0,
                        key: 0,
                    },
                },
            });
            let receives = rx.as_mut_ptr();
            let sends = tx.as_mut_ptr();
            for i in 0..3 {
                (*receives.add(i)).next = receives.add(i + 1);
                (*sends.add(i)).next = sends.add(i + 1);
            }
            let rc = if shared {
                submit::ibv_post_srq_recv(srq, receives, ptr::null_mut())
            } else {
                submit::ibv_post_recv(q, receives, ptr::null_mut())
            };
            assert_eq!(rc, 0);
            assert_eq!(submit::ibv_post_send(q, sends, ptr::null_mut()), 0);
            let mut items: [Completion; 8] = std::array::from_fn(|_| Completion::default());
            assert_eq!(ibv_poll_cq(cq, 8, items.as_mut_ptr()), 8);
            for i in 0..4 {
                let a = &items[2 * i];
                let b = &items[2 * i + 1];
                assert_eq!((a.id, a.opcode, a.status, a.bytes), (i as u64, 0, 0, 8));
                assert_eq!(
                    (b.id, b.opcode, b.status, b.bytes),
                    (100 + i as u64, 128, 0, 8)
                );
            }
            assert_eq!(ibv_destroy_qp(q), 0);
            if shared {
                assert_eq!(shared::ibv_destroy_srq(srq), 0);
            }
            assert_eq!(ibv_destroy_cq(cq), 0);
            assert_eq!(ibv_dereg_mr(mr), 0);
            assert_eq!(ibv_dealloc_pd(pd), 0);
            assert_eq!(ibv_close_device(ctx), 0);
        }
        assert_eq!(words, [1, 2, 3, 4, 1, 2, 3, 4]);
        let (stats, opcodes) = peer.join().unwrap();
        assert_eq!(
            (
                stats.batches,
                stats.peak_batch,
                stats.operations,
                stats.receives
            ),
            (2, 4, 8, 4)
        );
        assert_eq!(stats.remaining, (0, 0, 0, 0, 0));
        assert!(opcodes.contains(&if shared { 25 } else { 17 }) && opcodes.contains(&18));
        assert!(!opcodes.iter().any(|p| matches!(*p, 1 | 5 | 11 | 12 | 20)));
    }
}
