// SPDX-License-Identifier: MIT OR Apache-2.0
//! Coalesce complete, independent single-SGE lists. A chain that does not
//! qualify remains on the scalar prefix path, including overlap, CQ pressure,
//! cycles, malformed descriptors, unsupported opcodes and short receive queues.
use super::*;
use soft_rdma_core::WorkRequest;

// Scan a bounded descriptor chain without reading any payload. The maximum
// also bounds cycles, which cannot terminate in an accepted batch.
unsafe fn collect<T, U>(
    mut node: *mut T,
    limit: usize,
    next: impl Fn(&T) -> *mut T,
    mut capture: impl FnMut(&T) -> Option<U>,
) -> Option<Vec<U>> {
    let mut out = Vec::new();
    while !node.is_null() {
        if out.len() >= limit {
            return None;
        }
        check(node, 1).ok()?;
        // SAFETY: caller keeps all reachable descriptors immutable and live
        // until post returns. Raw descriptors do not escape this loop.
        let wr = unsafe { &*node };
        let following = next(wr);
        if out.is_empty() {
            if following.is_null() {
                return None;
            }
            out.reserve(limit);
        }
        out.push(capture(wr)?);
        node = following;
    }
    (!out.is_empty()).then_some(out)
}

pub(super) unsafe fn receive<const SHARED: bool>(
    s: &mut State,
    handle: Ptr,
    first: *mut RecvWr,
    limit: usize,
) -> Result<bool> {
    s.live()?;
    let key = handle as usize;
    let (pd, free) = if SHARED {
        let pool = s.srqs.get(&key).ok_or(HANDLE)?;
        (pool.header.pd, pool.depth - pool.posted.len())
    } else {
        let q = s.qps.get(&key).ok_or(HANDLE)?;
        if q.srq.is_some() || !matches!(q.header.state, 1..=3) {
            return Ok(false);
        }
        (q.header.pd, q.cap.recv as usize - q.posted.len())
    };
    if free < 2 {
        return Ok(false);
    }
    // SAFETY: these are the original C descriptors. A single validated SGE
    // is copied into owned state. No caller payload is read during planning.
    let batch = unsafe {
        collect(
            first,
            limit.min(free),
            |w| w.next,
            |w| {
                if w.count != 1 {
                    return None;
                }
                let sg = input(w.list, 1, 1).ok()?;
                let (spans, _) = s.spans(pd, sg, true).ok()?;
                Some(Receive { id: w.id, spans })
            },
        )
    };
    let Some(batch) = batch else { return Ok(false) };
    let wire: Vec<_> = batch.iter().map(|w| (w.id, w.spans[0].remote())).collect();
    let posted = if SHARED {
        s.live()?.post_srq_recv_batch(s.srqs[&key].remote, &wire)
    } else {
        s.qps.get_mut(&key).unwrap().queue.post_recv_batch(&wire)
    };
    match posted {
        // Both wire POST_BATCH operations are all-or-none. For example an
        // older peer rejects the shared extension before changing its FIFO.
        Err(Fault::Work(_)) => return Ok(false),
        Err(Fault::Transport(_)) => return Err(IO),
        Ok(()) => {}
    }
    if SHARED {
        s.srqs.get_mut(&key).unwrap().posted.extend(batch);
    } else {
        s.qps.get_mut(&key).unwrap().posted.extend(batch);
    }
    Ok(true)
}

struct Send {
    id: u64,
    source: Span,
    signal: bool,
    solicited: bool,
}

fn overlaps(x: Span, y: Span) -> bool {
    let (a, b) = (x.user.addr(), y.user.addr());
    a < b + y.len as usize && b < a + x.len as usize
}

// An ordinary wire batch snapshots all input first. Preserve scalar
// dependency ordering by falling back whenever ranges might alias.
fn destinations(sends: &[Send], posted: &VecDeque<Receive>) -> Option<Vec<Span>> {
    let mut total = 2;
    let mut out = Vec::with_capacity(sends.len());
    for (op, recv) in sends.iter().zip(posted) {
        let [span] = recv.spans.as_slice() else {
            return None;
        };
        total += 25 + op.source.len as usize;
        if total > MAX_TRANSFER || span.len < op.source.len {
            return None;
        }
        let dst = Span {
            len: op.source.len,
            ..*span
        };
        if sends.iter().any(|other| overlaps(dst, other.source))
            || out.iter().any(|&other| overlaps(dst, other))
        {
            return None;
        }
        out.push(dst);
    }
    (out.len() == sends.len()).then_some(out)
}

fn execute(q: &mut Queue, mem: &mut Registry, wrs: &[WorkRequest]) -> Result<()> {
    let wc = q.post_send_batch(mem, wrs).map_err(|_| IO)?;
    if wc.len() != wrs.len()
        || wc.iter().zip(wrs).any(|(item, wr)| {
            item.status != Status::Success
                || item.bytes != wr.len
                || item.id != wr.id
                || item.opcode != wr.opcode
                || item.immediate.is_some()
        })
    {
        // Preflight checked every mirrored registration, receive and CQ.
        // An inconsistent responder cannot be retried as a fresh prefix.
        return Err(IO);
    }
    Ok(())
}

pub(super) unsafe fn send(
    s: &mut State,
    handle: Ptr,
    first: *mut SendWr,
    limit: usize,
) -> Result<bool> {
    s.live()?;
    let qp = s.qps.get(&(handle as usize)).ok_or(HANDLE)?;
    if qp.header.state != 3 {
        return Ok(false);
    }
    let sender = qp.header.num;
    let destination = qp.dest;
    // SAFETY: the caller-provided initialized list and single SGE remain
    // live for post. The DATA union is never inspected for a SEND.
    let batch = unsafe {
        collect(
            first,
            limit,
            |w| w.next,
            |w| {
                if w.opcode != 2 || w.count != 1 || w.flags & !(FENCE | SIGNALED | SOLICITED) != 0 {
                    return None;
                }
                let sg = input(w.list, 1, 1).ok()?;
                let (spans, _) = s.spans(qp.header.pd, sg, false).ok()?;
                Some(Send {
                    id: w.id,
                    source: spans[0],
                    signal: qp.signal || w.flags & SIGNALED != 0,
                    solicited: w.flags & SOLICITED != 0,
                })
            },
        )
    };
    let Some(batch) = batch else { return Ok(false) };
    let Some((&target, peer)) = s.qps.iter().find(|(_, p)| p.header.num == destination) else {
        return Ok(false);
    };
    if !matches!(peer.header.state, 2 | 3) {
        return Ok(false);
    }
    let posted = match peer.srq {
        Some(k) => &s.srqs[&k].posted,
        None => &peer.posted,
    };
    let Some(destinations) = destinations(&batch, posted) else {
        return Ok(false);
    };
    let count = batch.len();
    let tx = &s.cqs[&(qp.header.tx as usize)].cq;
    let rx = &s.cqs[&(peer.header.rx as usize)].cq;
    let room = if Arc::ptr_eq(tx, rx) {
        tx.reserve(2 * count)
    } else {
        tx.reserve(count).and_then(|_| rx.reserve(count))
    };
    if room.is_err() {
        return Ok(false);
    }
    let mut sends = Vec::with_capacity(count);
    let mut reads = Vec::with_capacity(count);
    for (op, dst) in batch.iter().zip(&destinations) {
        op.source.stage(&mut s.memory)?;
        let mut send = op.source.local.request(op.id, Opcode::Send, op.source.len);
        send.local_offset = op.source.offset;
        sends.push(send);
        let mut read = dst.local.request(op.id, Opcode::RdmaRead, dst.len);
        read.rkey = dst.peer;
        read.local_offset = dst.offset;
        read.remote_offset = dst.offset;
        reads.push(read);
    }

    // One ordered SEND batch, one peer CQ drain and one ordered READ batch
    // replace three synchronous transport calls per descriptor.
    let peer = s.qps.get_mut(&target).unwrap();
    execute(&mut peer.queue, &mut s.memory, &sends)?;
    let receipts = peer.queue.poll_cq_batch(count).map_err(|_| IO)?;
    if receipts.len() != count {
        return Err(IO);
    }
    execute(&mut peer.queue, &mut s.memory, &reads)?;
    for ((op, dst), wc) in batch.into_iter().zip(destinations).zip(receipts) {
        let posted = match peer.srq {
            Some(k) => s.srqs.get_mut(&k).ok_or(IO)?.take()?,
            None => peer.posted.pop_front().ok_or(IO)?,
        };
        if wc.id != posted.id || wc.bytes != dst.len || wc.immediate.is_some() {
            return Err(IO);
        }
        dst.deliver(&s.memory)?;
        if op.signal {
            tx.publish(std::iter::once(Wc {
                wr_id: op.id,
                qp: u64::from(sender),
                bytes: dst.len,
                opcode: 0,
                ..Wc::default()
            }));
        }
        rx.publish_receive(
            Wc {
                wr_id: wc.id,
                qp: u64::from(destination),
                bytes: dst.len,
                opcode: 128,
                reserved: sender,
                ..Wc::default()
            },
            op.solicited,
        );
    }
    Ok(true)
}
