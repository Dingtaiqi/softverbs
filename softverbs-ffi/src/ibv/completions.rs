// SPDX-License-Identifier: MIT OR Apache-2.0
//! Share the one-shot notification and FIFO implementation with sv_*.
#[cfg(test)]
mod batch;
use super::*;

#[unsafe(no_mangle)]
extern "C" fn ibv_create_comp_channel(ctx: Ptr) -> Ptr {
    create(|| {
        with(ctx, |owner, s| {
            s.context(ctx)?;
            s.live()?;
            if s.channels.len() >= 2 * MAX_QPS {
                return Err(FULL);
            }
            let header = Box::new(ChannelHeader {
                context: ctx,
                fd: -1,
            });
            let addr = data(&*header);
            s.channels.insert(
                addr as usize,
                Notifications {
                    _header: header,
                    channel: Arc::new(Channel::new(s.live()?)),
                },
            );
            track(owner, addr);
            Ok(addr)
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn ibv_destroy_comp_channel(channel: Ptr) -> i32 {
    op(|| {
        with(channel, |_, s| {
            if s.cqs.values().any(|q| q.header.channel == channel) {
                return Err(BUSY);
            }
            s.channels
                .get(&(channel as usize))
                .ok_or(HANDLE)?
                .channel
                .destroy()?;
            let _keep = s.channels.remove(&(channel as usize)).unwrap();
            untrack(channel);
            Ok(())
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn ibv_create_cq(ctx: Ptr, depth: i32, user: Ptr, channel: Ptr, vector: i32) -> Ptr {
    create(|| {
        with(ctx, |owner, s| {
            s.context(ctx)?;
            s.live()?;
            if !(1..=4096).contains(&depth) || vector != 0 {
                return Err(ARG);
            }
            if s.cqs.len() >= 2 * MAX_QPS {
                return Err(FULL);
            }
            let handle = num()?;
            let header = Box::new(CqHeader {
                context: ctx,
                channel,
                user,
                handle,
                depth,
            });
            let addr = data(&*header);
            let binding = if channel.is_null() {
                None
            } else {
                let ch = s
                    .channels
                    .get(&(channel as usize))
                    .ok_or(HANDLE)?
                    .channel
                    .clone();
                Some(ch.subscribe(u64::from(handle), 0)?)
            };
            s.cqs.insert(
                addr as usize,
                CompletionQueue {
                    header,
                    cq: Arc::new(Cq::new(depth as usize, binding)),
                },
            );
            track(owner, addr);
            Ok(addr)
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn ibv_destroy_cq(cq: Ptr) -> i32 {
    op(|| {
        with(cq, |_, s| {
            if s.qps
                .values()
                .any(|q| q.header.tx == cq || q.header.rx == cq)
            {
                return Err(BUSY);
            }
            let q = s.cqs.get(&(cq as usize)).ok_or(HANDLE)?;
            if !s.failed {
                q.cq.detach()?;
            }
            q.cq.stop(HANDLE);
            let _keep = s.cqs.remove(&(cq as usize)).unwrap();
            untrack(cq);
            Ok(())
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn ibv_req_notify_cq(cq: Ptr, solicited_only: i32) -> i32 {
    op(|| {
        with(cq, |_, s| {
            if solicited_only != 0 && s.legacy_notify {
                return Err(ARG);
            }
            s.cqs
                .get(&(cq as usize))
                .ok_or(HANDLE)?
                .cq
                .binding()?
                .arm_for(solicited_only != 0)
        })
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_ibv_get_cq_event_ms(
    channel: Ptr,
    cq: *mut Ptr,
    user: *mut Ptr,
    timeout_ms: u32,
) -> i32 {
    let rc = call(|| {
        check(cq, 1)?;
        check(user, 1)?;
        if cq == user {
            return Err(ARG);
        }
        let ch = with(channel, |_, s| {
            Ok(s.channels
                .get(&(channel as usize))
                .ok_or(HANDLE)?
                .channel
                .clone())
        })?;
        // Propagate a channel's transport error *under* the owner lock.
        // Do not let an idle disconnect leave posted receives pinning QPs
        // until an unrelated submission happens to observe the same loss.
        let event = match ch.get(timeout_ms) {
            Err(IO) => Err(IO),
            other => Ok(other?),
        };
        // Do not hold the object table across a wait. Delivered events pin
        // their CQs until ack. Confirm identity again after the wait.
        with(channel, |_, s| {
            let current = &s.channels.get(&(channel as usize)).ok_or(HANDLE)?.channel;
            if !Arc::ptr_eq(&ch, current) {
                return Err(HANDLE);
            }
            let (id, _) = event?;
            s.live()?;
            let q = s
                .cqs
                .values()
                .find(|q| u64::from(q.header.handle) == id && q.header.channel == channel)
                .ok_or(HANDLE)?;
            // SAFETY: two caller-owned output slots remain live through get.
            unsafe {
                cq.write(data(&*q.header));
                user.write(q.header.user);
            }
            Ok(())
        })
    });
    if rc.is_ok() { 0 } else { -1 }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibv_get_cq_event(channel: Ptr, cq: *mut Ptr, user: *mut Ptr) -> i32 {
    // SAFETY: the same output-pointer contract as the bounded variant.
    unsafe { sv_ibv_get_cq_event_ms(channel, cq, user, u32::MAX) }
}

#[unsafe(no_mangle)]
extern "C" fn ibv_ack_cq_events(cq: Ptr, count: u32) {
    let _ = op(|| {
        with(cq, |_, s| {
            s.cqs
                .get(&(cq as usize))
                .ok_or(HANDLE)?
                .cq
                .binding()?
                .ack(count)
        })
    });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibv_poll_cq(cq: Ptr, n: i32, out: *mut Completion) -> i32 {
    call(|| {
        with(cq, |_, s| {
            let n = usize::try_from(n).map_err(|_| ARG)?;
            let q = s.cqs.get(&(cq as usize)).ok_or(HANDLE)?;
            if n == 0 {
                return Ok(0);
            }
            check(out, n)?;
            let list = q.cq.poll(n)?;
            for qp in s
                .qps
                .values_mut()
                .filter(|p| p.header.rx == cq && !p.flushed.is_empty())
            {
                qp.publish_flushes(&q.cq)?;
            }
            let count = list.len() as i32;
            for (i, item) in list.into_iter().enumerate() {
                // SAFETY: poll returns at most n items in the caller's array.
                unsafe {
                    out.add(i).write(Completion {
                        id: item.wr_id,
                        opcode: item.opcode,
                        status: item.status,
                        bytes: item.bytes,
                        qp: item.qp as u32,
                        source: item.reserved,
                        flags: item.flags,
                        immediate: item.immediate,
                        ..Completion::default()
                    });
                }
            }
            Ok(count)
        })
    })
    .unwrap_or_else(|code| -code)
}

#[unsafe(no_mangle)]
extern "C" fn ibv_wc_status_str(code: i32) -> *const c_char {
    match code {
        0 => c"success",
        1 => c"local length error",
        2 => c"local QP operation error",
        4 => c"local protection error",
        5 => c"work request flushed",
        10 => c"remote access error",
        13 => c"receiver not ready",
        21 => c"general error",
        _ => c"unknown completion status",
    }
    .as_ptr()
}

#[cfg(test)]
mod tests {
    use super::*;
    use soft_rdma_net::v2::{self, Stream};
    use std::{
        net::{Shutdown, TcpListener},
        sync::mpsc,
        thread,
        time::Duration,
    };

    #[test]
    fn event_error_retires_posted_receives_before_caller_cleanup() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let params = Params {
            backend: 4,
            flags: 0,
            peer_ipv4: [127, 0, 0, 1],
            peer_port: listener.local_addr().unwrap().port(),
            ..Params::shm(None).unwrap()
        };
        let (tx, rx) = mpsc::channel();
        let peer = thread::spawn(move || {
            let stream = listener.accept().unwrap().0;
            tx.send(stream.try_clone().unwrap()).unwrap();
            v2::serve(Stream::new(stream).unwrap(), Access::ALL)
        });
        let ctx = open(&params).unwrap();
        let pd = ibv_alloc_pd(ctx);
        let channel = ibv_create_comp_channel(ctx);
        let cq = ibv_create_cq(ctx, 4, ptr::null_mut(), channel, 0);
        let init = Init {
            user: ptr::null_mut(),
            tx: cq,
            rx: cq,
            srq: ptr::null_mut(),
            cap: Cap {
                send: 1,
                recv: 1,
                send_sge: 1,
                recv_sge: 1,
                inline: 0,
            },
            kind: 2,
            sq_sig_all: 1,
        };
        let mut destination = 0u64;
        // SAFETY: every descriptor and registration stays live until
        // teardown. Only the socket belonging to this test is closed.
        unsafe {
            let qp = ibv_create_qp(pd, &init);
            let mr = ibv_reg_mr(pd, ptr::addr_of_mut!(destination).cast(), 8, 1);
            assert!(!qp.is_null() && !mr.is_null());
            let seg = Segment {
                address: ptr::addr_of!(destination) as u64,
                length: 8,
                lkey: (*mr.cast::<Mr>()).lkey,
            };
            let mut recv = RecvWr {
                id: 7,
                next: ptr::null_mut(),
                list: &seg,
                count: 1,
            };
            assert_eq!(submit::ibv_post_recv(qp, &mut recv, ptr::null_mut()), 0);
            assert_eq!(ibv_destroy_qp(qp), 16);
            assert_eq!(ibv_req_notify_cq(cq, 0), 0);
            let remote = rx.recv_timeout(Duration::from_secs(3)).unwrap();
            remote.shutdown(Shutdown::Both).unwrap();
            let mut result = ptr::null_mut();
            let mut cookie = ptr::null_mut();
            assert_eq!(
                sv_ibv_get_cq_event_ms(channel, &mut result, &mut cookie, 5000),
                -1
            );
            assert!(result.is_null() && cookie.is_null());
            // Even the very first cleanup calls must succeed. The dead
            // transport is reported by polling and by the final FIN attempt.
            assert_eq!(ibv_poll_cq(cq, 1, &mut Completion::default()), -5);
            assert_eq!(ibv_destroy_qp(qp), 0);
            assert_eq!(ibv_dereg_mr(mr), 0);
            assert_eq!(ibv_destroy_cq(cq), 0);
            assert_eq!(ibv_destroy_comp_channel(channel), 0);
            assert_eq!(ibv_dealloc_pd(pd), 0);
            assert_eq!(ibv_close_device(ctx), 5);
            assert!(!OWNERS.lock().unwrap().contains_key(&(ctx as usize)));
        }
        assert!(peer.join().unwrap().is_err());
    }
}
