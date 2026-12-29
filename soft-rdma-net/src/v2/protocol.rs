// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use std::result::Result as StdResult;

pub(super) const HELLO: u8 = 0;
pub(super) const FIN: u8 = 6;
pub(super) const REGISTER: u8 = 7;
pub(super) const REMOVE: u8 = 8;
pub(super) const OPEN: u8 = 9;
pub(super) const CLOSE: u8 = 10;
pub(super) const POST: u8 = 11;
pub(super) const POLL: u8 = 12;
pub(super) const PING: u8 = 13;
pub(super) const BATCH: u8 = 16;
pub(super) const POST_BATCH: u8 = 17;
pub(super) const POLL_BATCH: u8 = 18;
pub(super) const CREATE_SRQ: u8 = 19;
pub(super) const POST_SRQ: u8 = 20;
pub(super) const MODIFY_SRQ: u8 = 21;
pub(super) const DESTROY_SRQ: u8 = 22;
pub(super) const POLL_SRQ_LIMIT: u8 = 23;
pub(super) const FLUSH_RECV: u8 = 24;
pub(super) const POST_SRQ_BATCH: u8 = 25;
pub(super) const MAX_MESSAGE: usize = MAX_TRANSFER + 64;

#[derive(Clone, Copy)]
pub struct RemoteSge {
    pub rkey: u32,
    pub offset: u64,
    pub len: u32,
}

pub(super) fn word(p: &[u8], i: usize) -> u32 {
    u32::from_be_bytes(p[i..i + 4].try_into().unwrap())
}
pub(super) fn long(p: &[u8], i: usize) -> u64 {
    u64::from_be_bytes(p[i..i + 8].try_into().unwrap())
}
pub(super) fn response(p: &[u8]) -> Result<&[u8]> {
    let err = match p.first() {
        Some(0) => return Ok(&p[1..]),
        Some(1) => Status::LocalAccessErr,
        Some(2) => Status::RemAccessErr,
        Some(3) => Status::InvalidState,
        Some(4) => Status::ReceiverNotReady,
        Some(5) => Status::LocalLengthErr,
        Some(6) => Status::QueueFull,
        Some(7) => Status::BadOpcode,
        _ => return Err(Error::from(ErrorKind::InvalidData).into()),
    };
    Err(err.into())
}

/// The first byte is an opcode or status. Batches have a one-byte count
/// followed by length-prefixed non-empty records. Never nest batches.
pub(super) fn split_batch(p: &[u8]) -> StdResult<Vec<&[u8]>, Status> {
    if p.len() < 2 || !(1..=DEPTH).contains(&(p[1] as usize)) {
        return Err(Status::LocalLengthErr);
    }
    let mut tail = &p[2..];
    let mut out = Vec::with_capacity(p[1] as usize);
    for _ in 0..p[1] {
        if tail.len() < 4 {
            return Err(Status::LocalLengthErr);
        }
        let n = word(tail, 0) as usize;
        tail = &tail[4..];
        if n == 0 || n > tail.len() {
            return Err(Status::LocalLengthErr);
        }
        out.push(&tail[..n]);
        tail = &tail[n..];
    }
    if !tail.is_empty() {
        return Err(Status::LocalLengthErr);
    }
    Ok(out)
}

pub(super) fn atomic_results(p: &[u8]) -> u64 {
    match p.first() {
        Some(14 | 15) => 1,
        Some(&BATCH) => split_batch(p).map_or(0, |entries| {
            entries.iter().filter(|r| matches!(r[0], 14 | 15)).count() as u64
        }),
        _ => 0,
    }
}

pub(super) fn append_record(out: &mut Vec<u8>, record: &[u8]) {
    out.extend_from_slice(&(record.len() as u32).to_be_bytes());
    out.extend_from_slice(record);
}

fn data_request(p: &[u8]) -> StdResult<(WorkRequest, &[u8]), Status> {
    if p.len() < 21 {
        return Err(Status::LocalLengthErr);
    }
    let opcode = match p[0] {
        1 => Opcode::Send,
        3 => Opcode::RdmaWrite,
        4 => Opcode::RdmaWriteWithImm,
        5 => Opcode::RdmaRead,
        14 => Opcode::AtomicCmpAndSwp,
        15 => Opcode::AtomicFetchAndAdd,
        _ => return Err(Status::BadOpcode),
    };
    let len = word(p, 13);
    let (compare_add, swap, payload) = if opcode.is_atomic() {
        if p.len() != 37 || len != 8 {
            return Err(Status::LocalLengthErr);
        }
        (long(p, 21), long(p, 29), &p[37..])
    } else {
        (0, 0, &p[21..])
    };
    if len as usize > MAX_TRANSFER
        || payload.len()
            != if opcode.returns_data() {
                0
            } else {
                len as usize
            }
    {
        return Err(Status::LocalLengthErr);
    }
    Ok((
        WorkRequest {
            id: 0,
            opcode,
            lkey: 0,
            local_offset: 0,
            rkey: word(p, 1),
            remote_offset: long(p, 5),
            len,
            immediate: word(p, 17),
            compare_add,
            swap,
        },
        payload,
    ))
}

fn receive_list(v: &Verbs, bytes: &[u8]) -> StdResult<Vec<Sge>, Status> {
    if !(16..=16 * MAX_SGE).contains(&bytes.len()) || !bytes.len().is_multiple_of(16) {
        return Err(Status::LocalLengthErr);
    }
    bytes
        .as_chunks::<16>()
        .0
        .iter()
        .map(|entry| v.receive_sge(word(entry, 0), long(entry, 4), word(entry, 12)))
        .collect()
}

fn receive_batch(v: &Verbs, p: &[u8]) -> StdResult<Vec<(u64, Sge)>, Status> {
    let (&count, body) = p.split_first().ok_or(Status::LocalLengthErr)?;
    if !(1..=DEPTH).contains(&(count as usize)) || body.len() != 24 * count as usize {
        return Err(Status::LocalLengthErr);
    }
    body.as_chunks::<24>()
        .0
        .iter()
        .map(|e| {
            let sge = v.receive_sge(word(e, 8), long(e, 12), word(e, 20))?;
            Ok((long(e, 0), sge))
        })
        .collect()
}

// All SRD2 peers, including the mapped transport, operate on a single
// responder-owned MR image. An ordered READ or WRITE sees the completed RMW.
fn atomic_word(wr: WorkRequest, bytes: &mut [u8; 8]) -> StdResult<[u8; 8], Status> {
    use std::sync::atomic::AtomicU64;
    if cfg!(target_endian = "big") {
        return wr.apply_atomic(bytes);
    }
    let ptr = bytes.as_mut_ptr().cast::<u64>();
    debug_assert_eq!(ptr.align_offset(align_of::<AtomicU64>()), 0);
    // SAFETY: the registry aligns every MR to eight bytes, and validates
    // the offset and exact width. Its exclusive borrow forbids mixed access
    // until atomic_rmw has returned and the temporary reference is gone.
    const { assert!(align_of::<AtomicU64>() <= 8) };
    wr.atomic_rmw(unsafe { AtomicU64::from_ptr(ptr) })
}

struct Server {
    config: CcMode,
    observer: Observer,
    verbs: Verbs,
    access: Access,
    lanes: HashMap<u32, Lane>,
    stats: Stats,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.observer.clear();
    }
}

impl Server {
    fn data(&mut self, qp: u32, wr: WorkRequest, payload: &[u8]) -> StdResult<Vec<u8>, Status> {
        let result = self
            .verbs
            .execute_with_atomic(qp, wr, payload, atomic_word)?;
        self.stats.operations += 1;
        if matches!(wr.opcode, Opcode::Send | Opcode::RdmaWriteWithImm) {
            self.stats.receives += 1;
        }
        let mut out = Vec::with_capacity(result.len() + 1);
        out.push(0);
        out.extend_from_slice(&result);
        Ok(out)
    }
    fn batch(&mut self, qp: u32, p: &[u8]) -> StdResult<Vec<u8>, Status> {
        // Preflight every record and the worst-case response before commit.
        let records = split_batch(p)?;
        let mut size = 2 + 5 * records.len();
        let mut ops = Vec::with_capacity(records.len());
        for record in records {
            let (wr, payload) = data_request(record)?;
            if wr.opcode.returns_data() {
                size += wr.len as usize;
            }
            if size > MAX_MESSAGE {
                return Err(Status::LocalLengthErr);
            }
            ops.push((wr, payload));
        }
        self.stats.peak_batch = self.stats.peak_batch.max(ops.len());
        self.stats.batches += 1;
        let mut answer = Vec::with_capacity(size);
        answer.extend_from_slice(&[0, p[1]]);
        for (wr, payload) in ops {
            let record = self.data(qp, wr, payload).unwrap_or_else(|s| vec![s as u8]);
            append_record(&mut answer, &record);
        }
        Ok(answer)
    }
    fn execute(&mut self, qp: u32, p: &[u8]) -> StdResult<Vec<u8>, Status> {
        let mut answer = vec![0];
        let n = p.len();
        let v = &mut self.verbs;
        match (qp, p[0]) {
            (0, HELLO | FIN) if n == 1 => {}
            (HEART, PING) if n == 1 => {
                self.stats.heartbeats += 1;
            }
            (0, OPEN) if n == 1 || n == 5 => {
                let id = if n == 1 {
                    v.open()?
                } else {
                    v.open_srq(word(p, 1))?
                };
                self.lanes
                    .insert(id, Lane::new(self.observer.open(id, self.config)));
                answer.extend_from_slice(&id.to_be_bytes());
            }
            (0, CLOSE) if n == 5 => {
                let id = word(p, 1);
                v.close(id)?;
                self.lanes.remove(&id);
                self.observer.close(id);
            }
            (0, REGISTER) if n == 9 => {
                let access = Access::from_bits(word(p, 5)).ok_or(Status::RemAccessErr)?;
                if !self.access.contains(access) {
                    return Err(Status::RemAccessErr);
                }
                let mr = v.register(word(p, 1), access)?;
                answer.extend_from_slice(&mr.rkey.to_be_bytes());
            }
            (0, REMOVE) if n == 5 => v.deregister(word(p, 1))?,
            (0, CREATE_SRQ) if n == 9 => {
                let srq = v.create_srq(word(p, 1), word(p, 5))?;
                answer.extend_from_slice(&srq.to_be_bytes());
            }
            (0, POST_SRQ) if n >= 13 => {
                let sg = receive_list(v, &p[13..])?;
                v.post_srq_receive(word(p, 1), long(p, 5), sg)?;
            }
            (0, POST_SRQ_BATCH) if n >= 6 => {
                let entries = receive_batch(v, &p[5..])?;
                v.post_srq_recv_batch(word(p, 1), &entries)?;
            }
            (0, MODIFY_SRQ) if n == 9 => v.modify_srq(word(p, 1), word(p, 5))?,
            (0, DESTROY_SRQ) if n == 5 => v.destroy_srq(word(p, 1))?,
            (0, POLL_SRQ_LIMIT) if n == 5 => answer.push(v.poll_srq_limit(word(p, 1))? as u8),
            (0 | HEART, _) => return Err(Status::BadOpcode),
            (_, FLUSH_RECV) if n == 1 => answer.push(v.flush_receives(qp)? as u8),
            (_, POST) if (25..=9 + 16 * MAX_SGE).contains(&n) && (n - 9).is_multiple_of(16) => {
                let sg = receive_list(v, &p[9..])?;
                v.post_receive(qp, long(p, 1), sg)?;
            }
            (_, POLL) if n == 1 => {
                let wc = v.poll(qp)?;
                answer.extend_from_slice(&wc.id.to_be_bytes());
                answer.extend_from_slice(&wc.bytes.to_be_bytes());
                if let Some(imm) = wc.immediate {
                    answer.extend_from_slice(&imm.to_be_bytes());
                }
            }
            (_, POST_BATCH)
                if n >= 2
                    && (1..=DEPTH).contains(&(p[1] as usize))
                    && n == 2 + 24 * p[1] as usize =>
            {
                let entries = receive_batch(v, &p[1..])?;
                v.post_recv_batch(qp, &entries)?;
            }
            (_, POLL_BATCH) if n == 2 && (1..=DEPTH).contains(&(p[1] as usize)) => {
                let completions = v.poll_cq_batch(qp, p[1] as usize)?;
                answer.push(completions.len() as u8);
                for wc in completions {
                    answer.extend_from_slice(&wc.id.to_be_bytes());
                    answer.extend_from_slice(&wc.bytes.to_be_bytes());
                    answer.push(u8::from(wc.immediate.is_some()));
                    answer.extend_from_slice(&wc.immediate.unwrap_or(0).to_be_bytes());
                }
            }
            (_, BATCH) => return self.batch(qp, p),
            (_, 1 | 3..=5 | 14 | 15) => {
                let (wr, payload) = data_request(p)?;
                self.stats.peak_batch = self.stats.peak_batch.max(1);
                return self.data(qp, wr, payload);
            }
            _ => return Err(Status::BadOpcode),
        }
        Ok(answer)
    }
}

/// Serve one session. The peer may provision bounded MRs and receive queues
/// within the supplied access ceiling. Only use on trusted transports.
pub fn serve(io: impl Transport, access: Access) -> io::Result<Stats> {
    serve_with(io, access, Config::default())
}

pub fn serve_with(io: impl Transport, access: Access, config: Config) -> io::Result<Stats> {
    serve_observed(io, access, config, Observer::default())
}

/// Serve one connection while a caller retains a clone of its observer.
pub fn serve_observed(
    io: impl Transport,
    access: Access,
    config: Config,
    observer: Observer,
) -> io::Result<Stats> {
    serve_observed_mode(io, access, config.into(), observer)
}

pub fn serve_mode(io: impl Transport, access: Access, mode: CcMode) -> io::Result<Stats> {
    serve_observed_mode(io, access, mode, Observer::default())
}

pub fn serve_observed_mode(
    mut io: impl Transport,
    access: Access,
    config: CcMode,
    observer: Observer,
) -> io::Result<Stats> {
    observer.claim()?;
    let mut server = Server {
        verbs: Verbs::default(),
        access,
        stats: Stats::default(),
        lanes: HashMap::from([0, HEART].map(|id| (id, Lane::new(observer.open(id, config))))),
        config,
        observer,
    };
    let mut epoch = 0;
    let mut last = Instant::now();
    let mut closing = false;
    let mut buf = [0u8; wire::PACKET + 1];
    loop {
        if closing && !server.lanes[&0].busy() {
            server.stats.remaining = server.verbs.allocated();
            server.stats.metrics = server.observer.metrics();
            return Ok(server.stats);
        }
        if last.elapsed()
            >= if epoch == 0 {
                Duration::from_secs(30)
            } else {
                IDLE
            }
        {
            return Err(Error::new(ErrorKind::TimedOut, "SRD2 session expired"));
        }
        let wait = tick(&mut server.lanes, &mut io, &mut server.stats)?;
        let Some((f, body)) = read_frame(&mut io, &mut buf, wait)? else {
            continue;
        };
        if f.reply {
            continue;
        }
        if epoch == 0 && !f.ack && f.qp == 0 && f.start == 0 && body == [HELLO] {
            epoch = f.epoch;
        }
        if epoch != f.epoch {
            continue;
        }
        let Some(lane) = server.lanes.get_mut(&f.qp) else {
            continue;
        };
        if f.width != 0 {
            lane.accept_inflight(f, body, &mut io, &mut server.stats)?;
            last = Instant::now();
            while let Some((index, _, p)) = server.lanes.get_mut(&f.qp).unwrap().next_ready()? {
                if closing {
                    return Err(ErrorKind::InvalidData.into());
                }
                // Independent slots carry exactly one data operation. A small
                // READ request cannot ask the responder for an unbounded reply.
                let answer = data_request(&p)
                    .and_then(|(wr, payload)| {
                        if wr.len as usize > MAX_INFLIGHT_BYTES {
                            return Err(Status::LocalLengthErr);
                        }
                        server.data(f.qp, wr, payload)
                    })
                    .unwrap_or_else(|s| vec![s as u8]);
                server.lanes.get_mut(&f.qp).unwrap().reply(
                    f.qp,
                    epoch,
                    index,
                    answer,
                    &mut io,
                    &mut server.stats,
                )?;
            }
            continue;
        }
        let packet = lane.accept(f, body, &mut io, &mut server.stats)?;
        last = Instant::now();
        let Some(p) = packet else {
            continue;
        };
        if closing {
            return Err(ErrorKind::InvalidData.into());
        }
        closing = f.qp == 0 && p == [FIN];
        let reply = server.execute(f.qp, &p).unwrap_or_else(|s| vec![s as u8]);
        server.lanes.get_mut(&f.qp).unwrap().start(
            epoch,
            f.qp,
            true,
            reply,
            &mut io,
            &mut server.stats,
        )?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_bad_tail_or_unbounded_reply_before_mutation() {
        let mut server = Server {
            config: CcMode::default(),
            observer: Observer::default(),
            verbs: Verbs::default(),
            access: Access::ALL,
            lanes: HashMap::new(),
            stats: Stats::default(),
        };
        let q = server.verbs.open().unwrap();
        let dst = server
            .verbs
            .register(MAX_TRANSFER as u32, Access::ALL)
            .unwrap();
        let mut add = vec![15];
        add.extend_from_slice(&dst.rkey.to_be_bytes());
        add.extend_from_slice(&0u64.to_be_bytes());
        add.extend_from_slice(&8u32.to_be_bytes());
        add.extend_from_slice(&0u32.to_be_bytes());
        add.extend_from_slice(&1u64.to_be_bytes());
        add.extend_from_slice(&0u64.to_be_bytes());
        let mut p = vec![BATCH, 2];
        append_record(&mut p, &add);
        let mut nested = p.clone();
        append_record(&mut nested, &p);
        assert_eq!(server.execute(q, &nested), Err(Status::BadOpcode));
        append_record(&mut p, &add);
        for n in 1..p.len() {
            assert!(server.execute(q, &p[..n]).is_err());
        }
        let mut read = add[..21].to_vec();
        read[0] = 5;
        read[13..17].copy_from_slice(&(MAX_TRANSFER as u32).to_be_bytes());
        p[1] = 4;
        append_record(&mut p, &read);
        append_record(&mut p, &read);
        assert_eq!(server.execute(q, &p), Err(Status::LocalLengthErr));
        assert_eq!(server.stats.operations, 0);
        assert_eq!(server.execute(q, &add).unwrap(), [0; 9]);
    }
}

#[cfg(test)]
#[path = "../../../proto-proptest/src/srd2.rs"]
mod contracts;
