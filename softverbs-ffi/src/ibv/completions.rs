//! Share the one-shot notification and FIFO implementation with sv_*.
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
            if solicited_only != 0 {
                return Err(ARG);
            }
            s.cqs.get(&(cq as usize)).ok_or(HANDLE)?.cq.binding()?.arm()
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
        let (id, _) = ch.get(timeout_ms)?;
        // Do not hold the object table across a wait. Delivered events pin
        // their CQs until ack. Confirm identity again after the wait.
        with(channel, |_, s| {
            let current = &s.channels.get(&(channel as usize)).ok_or(HANDLE)?.channel;
            if !Arc::ptr_eq(&ch, current) {
                return Err(HANDLE);
            }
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
        10 => c"remote access error",
        13 => c"receiver not ready",
        21 => c"general error",
        _ => c"unknown completion status",
    }
    .as_ptr()
}
