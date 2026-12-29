// SPDX-License-Identifier: MIT OR Apache-2.0
//! Context-owned receive pools. The responder owns the posted buffers.
//! The local FIFO retains descriptors for delivery into registered memory.
use super::*;
use crate::{Wc, srq::Limit};

pub(super) struct Pool {
    pub header: Box<SrqHeader>,
    pub remote: u32,
    pub depth: usize,
    pub sge: usize,
    pub limit: Arc<Limit>,
    pub posted: VecDeque<submit::Receive>,
}

impl Pool {
    pub(super) fn take(&mut self) -> Result<submit::Receive> {
        let before = self.posted.len();
        let received = self.posted.pop_front().ok_or(IO)?;
        self.limit.consume(before, self.posted.len());
        Ok(received)
    }
}

impl Pair {
    pub(super) fn publish_flushes(&mut self, cq: &Cq) -> Result<()> {
        while !self.flushed.is_empty() {
            match cq.reserve(1) {
                Err(FULL) => break,
                result => result?,
            }
            cq.publish(std::iter::once(Wc {
                wr_id: self.flushed.pop_front().unwrap(),
                qp: self.header.num.into(),
                status: 5, // IBV_WC_WR_FLUSH_ERR
                opcode: 128,
                ..Wc::default()
            }));
        }
        Ok(())
    }
}

#[unsafe(no_mangle)]
pub(super) unsafe extern "C" fn ibv_create_srq(pd: Ptr, init: *const SrqInit) -> Ptr {
    create(|| {
        with(pd, |owner, s| {
            // SAFETY: the caller keeps one initialized descriptor live through create.
            let a = &unsafe { input(init, 1, 1)? }[0];
            let context = s.pds.get(&(pd as usize)).ok_or(HANDLE)?.context;
            let depth = a.attr.depth as usize;
            let sge = a.attr.sge as usize;
            if !(1..=DEPTH).contains(&depth)
                || !(1..=MAX_SGE).contains(&sge)
                || a.attr.limit > a.attr.depth
            {
                return Err(ARG);
            }
            let header = Box::new(SrqHeader {
                context,
                user: a.user,
                pd,
                handle: num()?,
            });
            let ptr = data(&*header);
            let client = s.live()?;
            let limit = Arc::new(Limit::new(client, a.attr.limit));
            let remote = client
                .create_srq(a.attr.depth, a.attr.limit)
                .map_err(fault)?;
            s.srqs.insert(
                ptr as usize,
                Pool {
                    header,
                    remote,
                    depth,
                    sge,
                    limit,
                    posted: VecDeque::with_capacity(depth),
                },
            );
            track(owner, ptr);
            Ok(ptr)
        })
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibv_modify_srq(srq: Ptr, attr: *const SrqAttr, mask: i32) -> i32 {
    op(|| {
        with(srq, |_, s| {
            // SAFETY: caller supplies an initialized descriptor, including unused members.
            let a = &unsafe { input(attr, 1, 1)? }[0];
            let pool = s.srqs.get(&(srq as usize)).ok_or(HANDLE)?;
            if mask != 2 || a.limit as usize > pool.depth {
                return Err(ARG);
            }
            s.live()?.modify_srq(pool.remote, a.limit).map_err(fault)?;
            pool.limit.modify(a.limit);
            Ok(())
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn sv_ibv_wait_srq_event_ms(srq: Ptr, ms: u32) -> i32 {
    op(|| {
        let limit = with(srq, |_, s| {
            s.live()?;
            Ok(s.srqs.get(&(srq as usize)).ok_or(HANDLE)?.limit.clone())
        })?;
        limit.wait(ms)
    })
}

#[unsafe(no_mangle)]
pub(super) extern "C" fn ibv_destroy_srq(srq: Ptr) -> i32 {
    op(|| {
        with(srq, |_, s| {
            let k = srq as usize;
            let pool = s.srqs.get(&k).ok_or(HANDLE)?;
            if s.qps.values().any(|p| p.srq == Some(k)) {
                return Err(BUSY);
            }
            if !s.failed {
                s.live()?.destroy_srq(pool.remote).map_err(fault)?;
            }
            pool.limit.stop(HANDLE);
            let _keep = s.srqs.remove(&k);
            untrack(srq);
            Ok(())
        })
    })
}
