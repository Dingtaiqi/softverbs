// SPDX-License-Identifier: MIT OR Apache-2.0
//! Checked caller ranges are translated to local staging SGEs and peer
//! mirrors. Actual SEND, WRITE, READ and atomics execute on SRD2. A receive
//! completion becomes visible only after the peer's returned bytes have
//! reached the caller's registered memory.
mod batch;
use super::*;
use crate::Wc;
use soft_rdma_core::{
    Opcode,
    verbs::{MAX_TRANSFER, Sge},
};
use soft_rdma_net::v2::RemoteSge;

const LOCAL: i32 = Status::LocalAccessErr as i32;
const REMOTE: i32 = Status::RemAccessErr as i32;

const FENCE: u32 = 1;
const SIGNALED: u32 = 2;
const SOLICITED: u32 = 4;

#[derive(Clone, Copy)]
struct Span {
    user: *mut u8,
    local: MemoryRegion,
    peer: u32,
    offset: u64,
    len: u32,
}
pub(super) struct Receive {
    pub(super) id: u64,
    spans: Vec<Span>,
}

impl Region {
    fn span(&self, address: u64, len: u32, denied: i32) -> Result<Span> {
        let offset = address
            .checked_sub(self.header.addr.addr() as u64)
            .ok_or(denied)?;
        if len == 0
            || offset
                .checked_add(u64::from(len))
                .is_none_or(|end| end > self.header.length as u64)
        {
            return Err(denied);
        }
        // SAFETY: the C registration contract covers the entire allocation.
        // Derive the pointer from that registration, never from the numeric
        // address in a WR or directly from a remote key.
        let user = unsafe { self.header.addr.cast::<u8>().add(offset as usize) };
        Ok(Span {
            user,
            local: self.local,
            peer: self.peer,
            offset,
            len,
        })
    }
}
impl Span {
    fn sge(&self) -> Sge {
        self.local.sge(self.offset, self.len)
    }
    fn remote(&self) -> RemoteSge {
        RemoteSge {
            rkey: self.peer,
            offset: self.offset,
            len: self.len,
        }
    }
    fn stage(&self, memory: &mut Registry) -> Result<()> {
        // SAFETY: caller owns an initialized, readable source until completion.
        // The memory registry takes a copy, never the application pointer.
        let bytes = unsafe { std::slice::from_raw_parts(self.user, self.len as usize) };
        memory.scatter(&[self.sge()], bytes).map_err(|e| e as i32)
    }
    fn deliver(&self, memory: &Registry) -> Result<()> {
        let bytes = memory.gather(&[self.sge()]).map_err(|_| IO)?;
        // SAFETY: caller keeps the destination writable up to its completion.
        // The Rust allocation is distinct from registered application memory.
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), self.user, bytes.len());
        }
        Ok(())
    }
    fn mirror(&self, memory: &mut Registry, queue: &mut Queue, upload: bool) -> Result<()> {
        let opcode = if upload {
            Opcode::RdmaWrite
        } else {
            Opcode::RdmaRead
        };
        let mut request = self.local.request(0, opcode, self.len);
        request.rkey = self.peer;
        request.remote_offset = self.offset;
        if upload {
            self.stage(memory)?;
        }
        let reply = queue
            .submit(memory, request, &[self.sge()])
            .map_err(|_| IO)?;
        if reply.status != Status::Success || reply.bytes != self.len {
            return Err(IO);
        }
        if !upload {
            self.deliver(memory)?;
        }
        Ok(())
    }
}

impl State {
    fn spans(&self, pd: Ptr, sg: &[Segment], write: bool) -> Result<(Vec<Span>, u32)> {
        let mut total = 0;
        let mut spans = Vec::with_capacity(sg.len());
        for segment in sg {
            let mr = self
                .mrs
                .values()
                .find(|m| m.header.pd == pd && m.header.lkey == segment.lkey)
                .ok_or(LOCAL)?;
            if write && mr.access & 1 == 0 {
                return Err(LOCAL);
            }
            if segment.length > MAX_TRANSFER as u32 - total {
                return Err(ARG);
            }
            total += segment.length;
            spans.push(mr.span(segment.address, segment.length, LOCAL)?);
        }
        Ok((spans, total))
    }

    fn target(&self, pd: Ptr, key: u32, address: u64, length: u32, opcode: Opcode) -> Result<Span> {
        let rights = match opcode {
            Opcode::RdmaWrite | Opcode::RdmaWriteWithImm => 2,
            Opcode::RdmaRead => 4,
            Opcode::AtomicCmpAndSwp | Opcode::AtomicFetchAndAdd => 8,
            _ => return Err(ARG),
        };
        let mr = self
            .mrs
            .values()
            .find(|m| m.header.pd == pd && m.header.rkey == key && m.access & rights != 0)
            .ok_or(REMOTE)?;
        let span = mr.span(address, length, REMOTE)?;
        if opcode.is_atomic() && (!address.is_multiple_of(8) || !span.offset.is_multiple_of(8)) {
            return Err(REMOTE);
        }
        Ok(span)
    }

    unsafe fn shared_receive(&mut self, srq: Ptr, wr: &RecvWr) -> Result<()> {
        let client = self.live()?;
        let key = srq as usize;
        let pool = self.srqs.get(&key).ok_or(HANDLE)?;
        if pool.posted.len() >= pool.depth {
            return Err(FULL);
        }
        // SAFETY: the same input lifetime and validation as for private WRs.
        let list = unsafe { input(wr.list, wr.count as u32, pool.sge) }?;
        let (spans, _) = self.spans(pool.header.pd, list, true)?;
        let remote = spans.iter().map(Span::remote).collect::<Vec<_>>();
        client
            .post_srq_receive(pool.remote, wr.id, &remote)
            .map_err(fault)?;
        self.srqs
            .get_mut(&key)
            .unwrap()
            .posted
            .push_back(Receive { id: wr.id, spans });
        Ok(())
    }

    unsafe fn receive(&mut self, qp: Ptr, wr: &RecvWr) -> Result<()> {
        self.live()?;
        let q = self.qps.get(&(qp as usize)).ok_or(HANDLE)?;
        if q.srq.is_some() || !matches!(q.header.state, 1..=3) {
            return Err(ARG);
        }
        if q.posted.len() >= q.cap.recv as usize {
            return Err(FULL);
        }
        // SAFETY: caller keeps all WR descriptors and SGE arrays initialized
        // and stable until the posting call returns.
        let list = unsafe { input(wr.list, wr.count as u32, q.cap.recv_sge as usize) }?;
        let (spans, _) = self.spans(q.header.pd, list, true)?;
        let peer = spans.iter().map(Span::remote).collect::<Vec<_>>();
        let q = self.qps.get_mut(&(qp as usize)).unwrap();
        q.queue.post_receive(wr.id, &peer).map_err(fault)?;
        // The remote post pins every mirror MR until this receive is consumed.
        q.posted.push_back(Receive { id: wr.id, spans });
        Ok(())
    }

    unsafe fn send(&mut self, qp: Ptr, wr: &SendWr) -> Result<()> {
        self.live()?;
        let q = self.qps.get(&(qp as usize)).ok_or(HANDLE)?;
        if q.header.state != 3 || wr.flags & !(FENCE | SIGNALED | SOLICITED) != 0 {
            return Err(ARG);
        }
        let signal = q.signal || wr.flags & SIGNALED != 0;
        let sender = q.header.num;
        let dest = q.dest;
        let src_pd = q.header.pd;
        let tx = &self.cqs[&(q.header.tx as usize)].cq;
        let (&target_key, peer) = self
            .qps
            .iter()
            .find(|(_, r)| r.header.num == dest)
            .ok_or(HANDLE)?;
        if !matches!(peer.header.state, 2 | 3) {
            return Err(BUSY);
        }
        let target_pd = peer.header.pd;
        let rx = &self.cqs[&(peer.header.rx as usize)].cq;
        let (op, wcop) = match wr.opcode {
            0 => (Opcode::RdmaWrite, 1),
            1 => (Opcode::RdmaWriteWithImm, 1),
            2 => (Opcode::Send, 0),
            4 => (Opcode::RdmaRead, 2),
            5 => (Opcode::AtomicCmpAndSwp, 3),
            6 => (Opcode::AtomicFetchAndAdd, 4),
            _ => return Err(ARG),
        };
        let receive = matches!(op, Opcode::Send | Opcode::RdmaWriteWithImm);
        let solicited = wr.flags & SOLICITED != 0;
        if (solicited && !receive) || (op.is_atomic() && wr.count != 1) {
            return Err(ARG);
        }
        let mut wc = Wc {
            wr_id: wr.id,
            qp: u64::from(sender),
            opcode: wcop,
            ..Wc::default()
        };
        let failed = |status| {
            // A work error always completes, even for an unsignaled send.
            tx.reserve(1)?;
            tx.publish(std::iter::once(Wc { status, ..wc }));
            Ok(())
        };
        // SAFETY: caller provides a readable SGE array for this WR only.
        let list = unsafe { input(wr.list, wr.count as u32, q.cap.send_sge as usize) }?;
        if op.is_atomic() && (list[0].length != 8 || !list[0].address.is_multiple_of(8)) {
            return failed(1); // IBV_WC_LOC_LEN_ERR
        }
        let (spans, len) = match self.spans(src_pd, list, op.returns_data()) {
            Err(LOCAL) if op.is_atomic() => return failed(4), // IBV_WC_LOC_PROT_ERR
            result => result?,
        };
        if op.is_atomic() && !spans[0].offset.is_multiple_of(8) {
            return failed(1);
        }
        let mut request = spans[0].local.request(wr.id, op, len);
        // The C union arm is chosen only by the validated opcode. Never
        // inspect unused fields of a SEND descriptor.
        let target = if op == Opcode::Send {
            None
        } else if op.is_atomic() {
            // SAFETY: atomic WRs initialize the corresponding union arm.
            let a = unsafe { wr.target.atomic };
            request.compare_add = a.compare_add;
            request.swap = a.swap;
            Some(self.target(target_pd, a.key, a.address, len, op))
        } else {
            // SAFETY: RDMA WRs initialize the corresponding union arm.
            let r = unsafe { wr.target.rdma };
            if op == Opcode::RdmaWriteWithImm {
                request.immediate = wr.immediate;
            }
            Some(self.target(target_pd, r.key, r.address, len, op))
        };

        let target = match target.transpose() {
            Ok(t) => t,
            Err(REMOTE) => return failed(10), // IBV_WC_REM_ACCESS_ERR
            Err(e) => return Err(e),
        };
        let can_receive = receive
            && match peer.srq {
                Some(k) => !self.srqs[&k].posted.is_empty(),
                None => !peer.posted.is_empty(),
            };
        // Even an unsignaled WR can require a failure completion. Reserve the
        // maximum number of simultaneously possible completions before I/O.
        if Arc::ptr_eq(tx, rx) {
            tx.reserve(1 + usize::from(can_receive && signal))?;
        } else {
            tx.reserve(1)?;
            if can_receive {
                rx.reserve(1)?;
            }
        }

        let peer = self.qps.get_mut(&target_key).unwrap();
        if let Some(span) = target {
            request.rkey = span.peer;
            request.remote_offset = span.offset;
            if op.returns_data() {
                span.mirror(&mut self.memory, &mut peer.queue, true)?;
            }
        }
        if !op.returns_data() {
            for span in &spans {
                span.stage(&mut self.memory)?;
            }
        }
        let sg = spans.iter().map(Span::sge).collect::<Vec<_>>();
        let sent = peer
            .queue
            .submit(&mut self.memory, request, &sg)
            .map_err(|_| IO)?;
        if sent.status != Status::Success {
            wc.status = match sent.status {
                Status::LocalLengthErr => 1,
                Status::LocalAccessErr => 4,
                Status::RemAccessErr => 10,
                Status::ReceiverNotReady => 13,
                Status::BadOpcode | Status::InvalidState => 2,
                _ => 21,
            };
            tx.publish([wc].into_iter());
            return Ok(());
        }
        wc.bytes = sent.bytes;
        if op.returns_data() {
            for span in &spans {
                span.deliver(&self.memory)?;
            }
        }
        if let Some(span) = target
            && op != Opcode::RdmaRead
        {
            span.mirror(&mut self.memory, &mut peer.queue, false)?;
        }
        let mut receive_wc = None;
        if receive {
            let result = peer.queue.poll_receive().map_err(|_| IO)?;
            let posted = match peer.srq {
                Some(k) => self.srqs.get_mut(&k).ok_or(IO)?.take()?,
                None => peer.posted.pop_front().ok_or(IO)?,
            };
            if posted.id != result.id
                || result.bytes != len
                || result.immediate.is_some() != (op == Opcode::RdmaWriteWithImm)
            {
                return Err(IO);
            }
            if op == Opcode::Send {
                let mut remain = result.bytes;
                for mut destination in posted.spans {
                    if remain == 0 {
                        break;
                    }
                    destination.len = destination.len.min(remain);
                    destination.mirror(&mut self.memory, &mut peer.queue, false)?;
                    remain -= destination.len;
                }
                if remain != 0 {
                    return Err(IO);
                }
            }
            receive_wc = Some(Wc {
                wr_id: result.id,
                qp: u64::from(dest),
                bytes: result.bytes,
                opcode: if result.immediate.is_some() { 129 } else { 128 },
                flags: if result.immediate.is_some() { 2 } else { 0 },
                immediate: result.immediate.unwrap_or(0),
                reserved: sender,
                ..Wc::default()
            });
        }
        if signal {
            tx.publish([wc].into_iter());
        }
        if let Some(item) = receive_wc {
            rx.publish_receive(item, solicited);
        }
        Ok(())
    }
}

enum QueueKind {
    Send,
    Receive,
    Shared,
}

unsafe fn chain<T>(
    qp: Ptr,
    first: *mut T,
    bad: *mut *mut T,
    kind: QueueKind,
    try_batch: unsafe fn(&mut State, Ptr, *mut T, usize) -> Result<bool>,
    mut post: impl FnMut(&mut State, &T) -> Result<*mut T>,
) -> i32 {
    if !bad.is_null() && check(bad, 1).is_err() {
        set_error(22);
        return 22;
    }
    let mut current = first;
    let rc = op(|| {
        with(qp, |_, s| {
            let key = qp as usize;
            let max = match kind {
                QueueKind::Send => s.qps.get(&key).ok_or(HANDLE)?.cap.send as usize,
                QueueKind::Receive => {
                    let q = s.qps.get(&key).ok_or(HANDLE)?;
                    if q.srq.is_some() {
                        return Err(ARG);
                    }
                    q.cap.recv as usize
                }
                QueueKind::Shared => s.srqs.get(&key).ok_or(HANDLE)?.depth,
            };
            if current.is_null() {
                return Err(ARG);
            }
            // SAFETY: the same unchanged descriptor list is valid until the
            // posting call returns. A false result has no committed prefix.
            if max > 1 && unsafe { try_batch(s, qp, current, max)? } {
                current = ptr::null_mut();
                return Ok(());
            }
            let mut visited = Vec::with_capacity(max);
            while !current.is_null() {
                if visited.len() >= max {
                    return Err(FULL);
                }
                if visited.contains(&current) {
                    return Err(ARG);
                }
                visited.push(current);
                check(current, 1)?;
                // SAFETY: the application owns the linked list for the complete
                // duration of post. Only the first failed node is returned.
                current = post(s, unsafe { &*current })?;
            }
            Ok(())
        })
    });
    if !bad.is_null() {
        // SAFETY: caller supplies a distinct writable pointer when non-null.
        unsafe {
            bad.write(current);
        }
    }
    rc
}

#[unsafe(no_mangle)]
pub(super) unsafe extern "C" fn ibv_post_send(
    qp: Ptr,
    first: *mut SendWr,
    bad: *mut *mut SendWr,
) -> i32 {
    // SAFETY: the submitted list, output slot and active payloads follow
    // the C contract through the complete posting call.
    unsafe {
        chain(qp, first, bad, QueueKind::Send, batch::send, |s, w| {
            s.send(qp, w)?;
            Ok(w.next)
        })
    }
}
#[unsafe(no_mangle)]
pub(super) unsafe extern "C" fn ibv_post_recv(
    qp: Ptr,
    first: *mut RecvWr,
    bad: *mut *mut RecvWr,
) -> i32 {
    // SAFETY: the submitted list and output slot stay live during post,
    // and the application keeps registered destinations until their WC.
    unsafe {
        chain(
            qp,
            first,
            bad,
            QueueKind::Receive,
            batch::receive::<false>,
            |s, w| {
                s.receive(qp, w)?;
                Ok(w.next)
            },
        )
    }
}

#[unsafe(no_mangle)]
pub(super) unsafe extern "C" fn ibv_post_srq_recv(
    srq: Ptr,
    first: *mut RecvWr,
    bad: *mut *mut RecvWr,
) -> i32 {
    // SAFETY: the caller owns the WR chain for this call and keeps the
    // registered buffers until completion or successful SRQ destruction.
    unsafe {
        chain(
            srq,
            first,
            bad,
            QueueKind::Shared,
            batch::receive::<true>,
            |s, w| {
                s.shared_receive(srq, w)?;
                Ok(w.next)
            },
        )
    }
}
