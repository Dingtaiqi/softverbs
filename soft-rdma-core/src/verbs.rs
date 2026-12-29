//! Session-owned memory. A posted receive pins its SGEs until completion.
//! No caller-supplied pointer, offset or key is used before full validation.
use super::*;
use crate::srq::SharedReceiveQueue;
use std::{collections::HashMap, io, sync::Arc, time::Duration};

pub const MAX_MR: usize = 8 << 20;
pub const MAX_TRANSFER: usize = 4 << 20;
pub const MAX_SGE: usize = 32;
pub const MAX_QPS: usize = 16;
pub const DEPTH: usize = 64;
const BUDGET: usize = 128 << 20;

/// One ordered frame at a time on streams, one message at a time on datagrams.
/// Timeouts must preserve the endpoint and any partial stream frame.
pub trait Transport: Send {
    fn transmit(&mut self, packet: &[u8]) -> io::Result<()>;
    fn receive(&mut self, into: &mut [u8], timeout: Duration) -> io::Result<usize>;
}

impl Access {
    pub fn bits(self) -> u32 {
        self.0
    }
    pub fn from_bits(bits: u32) -> Option<Self> {
        (bits & !Self::ALL.0 == 0).then_some(Self(bits))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Sge {
    pub lkey: u32,
    pub offset: u64,
    pub len: u32,
}

impl MemoryRegion {
    pub fn sge(self, offset: u64, len: u32) -> Sge {
        Sge {
            lkey: self.lkey(),
            offset,
            len,
        }
    }
}

// Vec<u8> alone promises byte alignment. Reserve up to seven extra bytes
// and expose only the logical MR so even a snapshot followed by copy-on-write
// keeps the base aligned. The registry itself remains entirely safe Rust.
struct Storage {
    allocation: Vec<u8>,
    first: usize,
}
impl Storage {
    fn new(size: usize) -> Self {
        let mut allocation = vec![0; size + 7];
        let first = allocation.as_ptr().align_offset(8);
        allocation.truncate(size + first);
        Self { allocation, first }
    }
}
impl std::ops::Deref for Storage {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        &self.allocation[self.first..]
    }
}
impl std::ops::DerefMut for Storage {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.allocation[self.first..]
    }
}
impl Clone for Storage {
    fn clone(&self) -> Self {
        let mut next = Self::new(self.len());
        next.copy_from_slice(self);
        next
    }
}

struct Allocation {
    mr: MemoryRegion,
    data: Arc<Storage>,
}

/// A validated read-only range. Holding a snapshot pins the old contents, not
/// the registration. A later scatter or deregistration cannot change the
/// bytes of a request awaiting a transmit credit.
pub struct ReadSnapshot {
    data: Arc<Storage>,
    range: Range<usize>,
}

impl AsRef<[u8]> for ReadSnapshot {
    fn as_ref(&self) -> &[u8] {
        &self.data[self.range.clone()]
    }
}

/// All keys belong to a single PD. Removing a registration invalidates both
/// indices. A new allocation gets fresh keys even if its storage is recycled.
pub struct Registry {
    pd: ProtectionDomain,
    by_local: HashMap<u32, Allocation>,
    by_remote: HashMap<u32, u32>,
    bytes: usize,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            pd: Device.alloc_pd(),
            by_local: HashMap::new(),
            by_remote: HashMap::new(),
            bytes: 0,
        }
    }
}

impl Registry {
    pub fn register(&mut self, len: u32, access: Access) -> Result<MemoryRegion, Status> {
        let n = len as usize;
        if n == 0 || n > MAX_MR {
            return Err(Status::LocalLengthErr);
        }
        if self.bytes + n > BUDGET || self.by_local.len() >= 256 {
            return Err(Status::QueueFull);
        }
        let mr = self.pd.register(len, access);
        self.by_local.insert(
            mr.lkey(),
            Allocation {
                mr,
                data: Arc::new(Storage::new(n)),
            },
        );
        self.by_remote.insert(mr.remote().rkey, mr.lkey());
        self.bytes += n;
        Ok(mr)
    }
    pub fn allocated(&self) -> (usize, usize) {
        (self.by_local.len(), self.bytes)
    }
    pub fn deregister(&mut self, mr: MemoryRegion) -> Result<(), Status> {
        if mr.pd != self.pd {
            return Err(Status::LocalAccessErr);
        }
        let a = self
            .by_local
            .remove(&mr.lkey())
            .ok_or(Status::LocalAccessErr)?;
        self.by_remote.remove(&a.mr.remote().rkey);
        self.bytes -= a.data.len();
        Ok(())
    }
    pub fn resolve(&self, rkey: u32) -> Result<MemoryRegion, Status> {
        let key = self.by_remote.get(&rkey).ok_or(Status::RemAccessErr)?;
        Ok(self.by_local[key].mr)
    }
    fn check(&self, sge: Sge, opcode: Opcode) -> Result<Range<usize>, Status> {
        let mr = self
            .by_local
            .get(&sge.lkey)
            .ok_or(Status::LocalAccessErr)?
            .mr;
        let mut wr = mr.request(0, opcode, sge.len);
        wr.local_offset = sge.offset;
        mr.local_range(&wr)
    }
    pub fn validate(&self, list: &[Sge], opcode: Opcode) -> Result<usize, Status> {
        if list.is_empty() || list.len() > MAX_SGE || (opcode.is_atomic() && list.len() != 1) {
            return Err(Status::LocalLengthErr);
        }
        let mut len = 0;
        for &sge in list {
            len += self.check(sge, opcode)?.len();
            if len > MAX_TRANSFER {
                return Err(Status::LocalLengthErr);
            }
        }
        Ok(len)
    }
    /// Retain input for a deferred, single-SGE SEND or WRITE. Multiple
    /// references to an unchanged MR share the same allocation.
    pub fn snapshot(&self, sge: Sge) -> Result<ReadSnapshot, Status> {
        let range = self.check(sge, Opcode::Send)?;
        if range.len() > MAX_TRANSFER {
            return Err(Status::LocalLengthErr);
        }
        Ok(ReadSnapshot {
            data: self.by_local[&sge.lkey].data.clone(),
            range,
        })
    }
    pub fn gather(&self, list: &[Sge]) -> Result<Vec<u8>, Status> {
        let mut data = Vec::with_capacity(self.validate(list, Opcode::Send)?);
        for &sge in list {
            data.extend_from_slice(&self.by_local[&sge.lkey].data[self.check(sge, Opcode::Send)?]);
        }
        Ok(data)
    }
    /// Scatter only the received prefix, leaving unused receive capacity intact.
    /// Validate every entry before modifying any destination, including the tail.
    pub fn scatter(&mut self, list: &[Sge], mut data: &[u8]) -> Result<(), Status> {
        if data.len() > self.validate(list, Opcode::Recv)? {
            return Err(Status::LocalLengthErr);
        }
        for s in list {
            let n = data.len().min(s.len as usize);
            let start = s.offset as usize;
            Arc::make_mut(&mut self.by_local.get_mut(&s.lkey).unwrap().data)[start..start + n]
                .copy_from_slice(&data[..n]);
            data = &data[n..];
        }
        Ok(())
    }
}

struct Posted {
    id: u64,
    list: Vec<Sge>,
    capacity: usize,
}

struct Lane {
    qp: QueuePair,
    posted: Arc<SharedReceiveQueue<Posted>>,
    srq: Option<u32>,
}

#[derive(Default)]
pub struct Verbs {
    memory: Registry,
    lanes: HashMap<u32, Lane>,
    srqs: HashMap<u32, Arc<SharedReceiveQueue<Posted>>>,
    next_srq: u32,
    next: u32,
}

impl Verbs {
    fn queues(&self) -> impl Iterator<Item = &SharedReceiveQueue<Posted>> {
        self.srqs.values().map(Arc::as_ref).chain(
            self.lanes
                .values()
                .filter(|l| l.srq.is_none())
                .map(|l| l.posted.as_ref()),
        )
    }
    pub fn allocated(&self) -> (usize, usize, usize, usize, usize) {
        let (mrs, bytes) = self.memory.allocated();
        (
            mrs,
            bytes,
            self.lanes.len(),
            self.queues().map(SharedReceiveQueue::len).sum(),
            self.lanes
                .values()
                .map(|l| l.qp.cq.queue.lock().unwrap().len())
                .sum(),
        )
    }
    pub fn register(&mut self, len: u32, access: Access) -> Result<RemoteRegion, Status> {
        self.memory.register(len, access).map(MemoryRegion::remote)
    }
    pub fn deregister(&mut self, rkey: u32) -> Result<(), Status> {
        let mr = self.memory.resolve(rkey)?;
        if self
            .queues()
            .any(|queue| queue.contains(|p| p.list.iter().any(|s| s.lkey == mr.lkey())))
        {
            return Err(Status::InvalidState);
        }
        self.memory.deregister(mr)
    }
    /// Resolve a previously advertised key for a remotely provisioned receive.
    /// Do not let the provisioning interface bypass remote-write restrictions.
    pub fn receive_sge(&self, key: u32, offset: u64, len: u32) -> Result<Sge, Status> {
        let mr = self.memory.resolve(key)?;
        mr.remote().check(Opcode::RdmaWrite, key, offset, len)?;
        Ok(mr.sge(offset, len))
    }
    pub fn create_srq(&mut self, depth: u32, limit: u32) -> Result<u32, Status> {
        if self.srqs.len() >= MAX_QPS {
            return Err(Status::QueueFull);
        }
        let queue = SharedReceiveQueue::new(depth as usize, limit as usize)?;
        self.next_srq = self.next_srq.checked_add(1).ok_or(Status::QueueFull)?;
        self.srqs.insert(self.next_srq, Arc::new(queue));
        Ok(self.next_srq)
    }

    fn srq(&self, id: u32) -> Result<&Arc<SharedReceiveQueue<Posted>>, Status> {
        self.srqs.get(&id).ok_or(Status::InvalidState)
    }

    pub fn modify_srq(&self, id: u32, limit: u32) -> Result<(), Status> {
        self.srq(id)?.modify(limit as usize)
    }

    pub fn poll_srq_limit(&self, id: u32) -> Result<bool, Status> {
        Ok(self.srq(id)?.wait_limit(Duration::ZERO))
    }

    pub fn destroy_srq(&mut self, id: u32) -> Result<(), Status> {
        if self.lanes.values().any(|lane| lane.srq == Some(id)) {
            return Err(Status::InvalidState);
        }
        self.srqs.remove(&id).ok_or(Status::InvalidState)?;
        Ok(())
    }

    pub fn post_srq_receive(&self, srq: u32, id: u64, list: Vec<Sge>) -> Result<(), Status> {
        let queue = self.srq(srq)?;
        let capacity = self.memory.validate(&list, Opcode::Recv)?;
        queue.post(Posted { id, list, capacity })
    }

    pub fn open(&mut self) -> Result<u32, Status> {
        self.open_queue(None)
    }

    pub fn open_srq(&mut self, srq: u32) -> Result<u32, Status> {
        self.open_queue(Some(srq))
    }

    fn open_queue(&mut self, srq: Option<u32>) -> Result<u32, Status> {
        let posted = match srq {
            Some(id) => self.srq(id)?.clone(),
            None => Arc::new(SharedReceiveQueue::new(DEPTH, 0)?),
        };
        if self.lanes.len() >= MAX_QPS || self.next >= u32::MAX - 1 {
            return Err(Status::QueueFull);
        }
        self.next = self.next.checked_add(1).ok_or(Status::QueueFull)?;
        let mut qp = self.memory.pd.queue_pair(DEPTH);
        qp.activate()?;
        self.lanes.insert(self.next, Lane { qp, posted, srq });
        Ok(self.next)
    }
    pub fn close(&mut self, qpn: u32) -> Result<(), Status> {
        let lane = self.lanes.get(&qpn).ok_or(Status::InvalidState)?;
        if (lane.srq.is_none() && !lane.posted.is_empty())
            || !lane.qp.cq.queue.lock().unwrap().is_empty()
        {
            return Err(Status::InvalidState);
        }
        self.lanes.remove(&qpn);
        Ok(())
    }
    /// A QP error retires only its own RQ, never a shared pool.
    pub fn flush_receives(&mut self, qpn: u32) -> Result<usize, Status> {
        let lane = self.lanes.get(&qpn).ok_or(Status::InvalidState)?;
        Ok(if lane.srq.is_some() {
            0
        } else {
            lane.posted.flush()
        })
    }

    fn private_lane(&self, qpn: u32) -> Result<&Lane, Status> {
        self.lanes
            .get(&qpn)
            .filter(|l| l.srq.is_none())
            .ok_or(Status::InvalidState)
    }

    pub fn post_receive(&mut self, qpn: u32, id: u64, list: Vec<Sge>) -> Result<(), Status> {
        let lane = self.private_lane(qpn)?;
        if lane.posted.len() >= DEPTH {
            return Err(Status::QueueFull);
        }
        let capacity = self.memory.validate(&list, Opcode::Recv)?;
        lane.posted.post(Posted { id, list, capacity })
    }
    /// Every SGE and the total queue capacity are checked before publication.
    pub fn post_recv_batch(&mut self, qpn: u32, entries: &[(u64, Sge)]) -> Result<(), Status> {
        let lane = self.private_lane(qpn)?;
        if entries.len() > DEPTH - lane.posted.len() {
            return Err(Status::QueueFull);
        }
        self.post_single_sges(&lane.posted, entries)
    }

    /// Post a complete list to the shared FIFO or leave the pool unchanged.
    pub fn post_srq_recv_batch(&self, srq: u32, entries: &[(u64, Sge)]) -> Result<(), Status> {
        self.post_single_sges(self.srq(srq)?, entries)
    }

    fn post_single_sges(
        &self,
        pool: &SharedReceiveQueue<Posted>,
        entries: &[(u64, Sge)],
    ) -> Result<(), Status> {
        if entries.len() > DEPTH {
            return Err(Status::QueueFull);
        }
        for (_, sg) in entries {
            self.memory
                .validate(std::slice::from_ref(sg), Opcode::Recv)?;
        }
        pool.post_batch(entries.iter().map(|&(id, sg)| Posted {
            id,
            list: vec![sg],
            capacity: sg.len as usize,
        }))
    }
    pub fn poll_cq_batch(&mut self, qpn: u32, max: usize) -> Result<Vec<WorkCompletion>, Status> {
        Ok(self
            .lanes
            .get_mut(&qpn)
            .ok_or(Status::InvalidState)?
            .qp
            .poll_cq_batch(max))
    }
    pub fn poll(&mut self, qpn: u32) -> Result<WorkCompletion, Status> {
        self.lanes
            .get_mut(&qpn)
            .ok_or(Status::InvalidState)?
            .qp
            .poll()
            .ok_or(Status::ReceiverNotReady)
    }
    /// The caller supplies a complete reassembled message. No fragment can
    /// consume a receive or expose a partial write.
    pub fn execute(
        &mut self,
        qpn: u32,
        wr: WorkRequest,
        payload: &[u8],
    ) -> Result<Vec<u8>, Status> {
        self.execute_with_atomic(qpn, wr, payload, WorkRequest::apply_atomic)
    }
    /// Inject the transport's native word primitive only after the same
    /// queue, remote key, permission, alignment and length checks as execute.
    /// The exclusive MR borrow covers both the mutation and capture of its
    /// old value. Other QPs, byte copies and read snapshots cannot race it.
    pub fn execute_with_atomic(
        &mut self,
        qpn: u32,
        wr: WorkRequest,
        payload: &[u8],
        atomic: impl FnOnce(WorkRequest, &mut [u8; 8]) -> Result<[u8; 8], Status>,
    ) -> Result<Vec<u8>, Status> {
        let lane = self.lanes.get_mut(&qpn).ok_or(Status::InvalidState)?;
        let n = wr.len as usize;
        if n > MAX_TRANSFER || payload.len() != if wr.opcode.returns_data() { 0 } else { n } {
            return Err(Status::LocalLengthErr);
        }
        // Validate the target before looking at receive credits, as on SHM.
        let target = if wr.opcode == Opcode::Send {
            None
        } else {
            let mr = self.memory.resolve(wr.rkey)?;
            let r = mr
                .remote()
                .check(wr.opcode, wr.rkey, wr.remote_offset, wr.len)?;
            Some((mr.lkey(), r))
        };
        let receive = matches!(wr.opcode, Opcode::Send | Opcode::RdmaWriteWithImm);
        let posted = if receive {
            if lane.qp.cq.full() {
                return Err(Status::QueueFull);
            }
            Some(lane.posted.consume(|p| {
                if wr.opcode == Opcode::Send {
                    if n > p.capacity {
                        return Err(Status::LocalLengthErr);
                    }
                    self.memory.scatter(&p.list, payload)?;
                }
                Ok(())
            })?)
        } else {
            None
        };
        if let Some((key, r)) = target {
            // One server owns all QPs and the registry. The exclusive borrow
            // spans read, comparison and store, including across different QPs.
            let bytes = &mut self.memory.by_local.get_mut(&key).unwrap().data;
            if wr.opcode == Opcode::RdmaRead {
                return Ok(bytes[r].to_vec());
            }
            let data = &mut Arc::make_mut(bytes)[r];
            if wr.opcode.is_atomic() {
                let word = data.try_into().map_err(|_| Status::RemAccessErr)?;
                return Ok(atomic(wr, word)?.to_vec());
            }
            data.copy_from_slice(payload);
        }
        if let Some(p) = posted {
            lane.qp.cq.push(WorkCompletion {
                id: p.id,
                opcode: Opcode::Recv,
                status: Status::Success,
                bytes: wr.len,
                immediate: (wr.opcode == Opcode::RdmaWriteWithImm).then_some(wr.immediate),
            })?;
        }
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_data_survives_cow_and_rejected_requests_never_enter_rmw() {
        let mut engine = Verbs::default();
        let qp = engine.open().unwrap();
        for n in [8, 9, 15, 16, 1025] {
            let r = engine.register(n, Access::ALL).unwrap();
            let allocation = engine.memory.resolve(r.rkey).unwrap();
            let first = allocation.sge(0, 8);
            let snap = engine.memory.snapshot(first).unwrap();
            assert_eq!(snap.as_ref().as_ptr().align_offset(8), 0);
            let mut wr = allocation.request(0, Opcode::AtomicFetchAndAdd, 8);
            wr.rkey = r.rkey;
            wr.compare_add = 99;
            let old = engine
                .execute_with_atomic(qp, wr, &[], |req, bytes| {
                    assert_eq!(bytes.as_ptr().align_offset(8), 0);
                    req.apply_atomic(bytes)
                })
                .unwrap();
            assert_eq!(old, 0u64.to_le_bytes());
            assert_eq!(snap.as_ref(), 0u64.to_le_bytes());
            assert_eq!(engine.memory.gather(&[first]).unwrap(), 99u64.to_le_bytes());
            assert_eq!(engine.allocated().1, n as usize);
            wr.remote_offset = 1;
            assert_eq!(
                engine.execute_with_atomic(qp, wr, &[], |_, _| unreachable!()),
                Err(Status::RemAccessErr)
            );
            wr.remote_offset = 0;
            engine.deregister(r.rkey).unwrap();
            assert_eq!(
                engine.execute_with_atomic(qp, wr, &[], |_, _| unreachable!()),
                Err(Status::RemAccessErr)
            );
            assert_eq!(engine.allocated().1, 0);
        }
    }

    #[test]
    fn stale_keys_permissions_and_atomic_scatter() {
        let mut memory = Registry::default();
        let a = memory.register(8, Access::ALL).unwrap();
        let b = memory.register(9, Access::REMOTE_READ).unwrap();
        let s = a.sge(1, 3);
        memory.scatter(&[s], b"abc").unwrap();
        assert_eq!(
            memory.scatter(&[s, b.sge(1, 1)], b"test"),
            Err(Status::LocalAccessErr)
        );
        assert_eq!(
            memory.scatter(&[s, a.sge(u64::MAX, 1)], b"test"),
            Err(Status::LocalLengthErr)
        );
        assert_eq!(memory.gather(&[s]).unwrap(), b"abc");
        memory.deregister(a).unwrap();
        let fresh = memory.register(8, Access::ALL).unwrap();
        assert_ne!(a.remote(), fresh.remote());
        assert_eq!(memory.gather(&[s]), Err(Status::LocalAccessErr));
        assert_eq!(memory.resolve(a.remote().rkey), Err(Status::RemAccessErr));
        assert_eq!(memory.allocated(), (2, 17));
    }

    #[test]
    fn deferred_send_keeps_a_validated_snapshot_after_scatter_and_deregister() {
        let mut mem = Registry::default();
        let mr = mem.register(64, Access::ALL).unwrap();
        let src = mr.sge(17, 5);
        mem.scatter(&[src], b"first").unwrap();
        let a = mem.snapshot(src).unwrap();
        let b = mem.snapshot(src).unwrap();
        assert_eq!(a.as_ref().as_ptr(), b.as_ref().as_ptr());
        mem.scatter(&[src], b"later").unwrap();
        assert_eq!(a.as_ref(), b"first");
        assert_eq!(mem.snapshot(src).unwrap().as_ref(), b"later");
        mem.deregister(mr).unwrap();
        assert_eq!(b.as_ref(), b"first");
        assert!(matches!(mem.snapshot(src), Err(Status::LocalAccessErr)));
    }

    #[test]
    fn posted_receives_are_pinned_and_isolated() {
        let mut v = Verbs::default();
        let a = v.register(3, Access::ALL).unwrap().rkey;
        let b = v.register(3, Access::ALL).unwrap().rkey;
        let x = v.open().unwrap();
        let y = v.open().unwrap();
        let sg = vec![
            v.receive_sge(a, 1, 2).unwrap(),
            v.receive_sge(b, 0, 3).unwrap(),
        ];
        v.post_receive(x, 5, sg).unwrap();
        let mut wr = v.memory.resolve(a).unwrap().request(0, Opcode::Send, 6);
        assert_eq!(v.deregister(a), Err(Status::InvalidState));
        assert_eq!(v.execute(y, wr, b"onetwo"), Err(Status::ReceiverNotReady));
        assert_eq!(v.execute(x, wr, b"onetwo"), Err(Status::LocalLengthErr));
        wr.len = 4;
        v.execute(x, wr, b"test").unwrap();
        assert_eq!(v.poll(y), Err(Status::ReceiverNotReady));
        assert_eq!(v.poll(x).unwrap().id, 5);
        wr.opcode = Opcode::RdmaRead;
        wr.len = 3;
        wr.rkey = a;
        assert_eq!(v.execute(y, wr, &[]).unwrap(), b"\0te");
        wr.rkey = b;
        assert_eq!(v.execute(y, wr, &[]).unwrap(), b"st\0");
        v.deregister(a).unwrap();
        v.deregister(b).unwrap();
        v.close(x).unwrap();
        v.close(y).unwrap();
        assert_eq!(v.allocated(), (0, 0, 0, 0, 0));
    }
}

#[cfg(test)]
mod boundary_tests {
    use super::*;
    #[test]
    fn thirty_two_sge_limit() {
        let mut registry = Registry::default();
        let mr = registry.register(1, Access::ALL).unwrap();
        assert_eq!(registry.validate(&[mr.sge(0, 1); 32], Opcode::Send), Ok(32));
        assert_eq!(
            registry.validate(&[mr.sge(0, 1); 33], Opcode::Send),
            Err(Status::LocalLengthErr)
        );
    }
    #[test]
    fn four_mib_inclusive() {
        let mut registry = Registry::default();
        let mr = registry.register(4_194_305, Access::ALL).unwrap();
        assert_eq!(
            registry.validate(
                &[mr.sge(0, 2_097_152), mr.sge(2_097_152, 2_097_152)],
                Opcode::Send
            ),
            Ok(4_194_304)
        );
        assert_eq!(
            registry.validate(
                &[mr.sge(0, 2_097_152), mr.sge(2_097_152, 2_097_153)],
                Opcode::Send
            ),
            Err(Status::LocalLengthErr)
        );
    }
    #[test]
    fn cq_pressure_preserves_payload_and_receive() {
        let mut v = Verbs::default();
        let mr = v.register(1, Access::ALL).unwrap();
        let q = v.open().unwrap();
        let sg = v.receive_sge(mr.rkey, 0, 1).unwrap();
        let mut wr = v
            .memory
            .resolve(mr.rkey)
            .unwrap()
            .request(0, Opcode::Send, 1);
        wr.rkey = mr.rkey;
        for i in 0..64 {
            v.post_receive(q, i, vec![sg]).unwrap();
        }
        assert_eq!(v.post_receive(q, 64, vec![sg]), Err(Status::QueueFull));
        for i in 0..64 {
            v.execute(q, wr, &[i]).unwrap();
        }
        v.post_receive(q, 64, vec![sg]).unwrap();
        assert_eq!(v.execute(q, wr, &[99]), Err(Status::QueueFull));
        assert_eq!(v.memory.gather(&[sg]).unwrap(), [63]);
        assert_eq!(v.allocated(), (1, 1, 1, 1, 64));
        assert_eq!(v.poll(q).unwrap().id, 0);
        v.execute(q, wr, &[99]).unwrap();
        for i in 1..=64 {
            assert_eq!(v.poll(q).unwrap().id, i);
        }
        assert_eq!(v.memory.gather(&[sg]).unwrap(), [99]);
        v.close(q).unwrap();
        v.deregister(mr.rkey).unwrap();
    }
}

#[cfg(test)]
mod srq_tests {
    use super::*;

    #[test]
    fn across_qps_preserves_pins_receive_identity_and_completion_ownership() {
        let mut v = Verbs::default();
        let a = v.register(8, Access::ALL).unwrap().rkey;
        let b = v.register(8, Access::ALL).unwrap().rkey;
        let srq = v.create_srq(2, 2).unwrap();
        let x = v.open_srq(srq).unwrap();
        let y = v.open_srq(srq).unwrap();
        let first = v.receive_sge(a, 0, 2).unwrap();
        let second = v.receive_sge(b, 0, 4).unwrap();
        assert_eq!(v.post_receive(x, 9, vec![first]), Err(Status::InvalidState));
        assert_eq!(
            v.post_recv_batch(y, &[(7, first)]),
            Err(Status::InvalidState)
        );
        v.post_srq_receive(srq, 100, vec![first, second]).unwrap();
        v.post_srq_receive(srq, 101, vec![second]).unwrap();
        assert_eq!(
            v.post_srq_receive(srq, 102, vec![first]),
            Err(Status::QueueFull)
        );
        assert_eq!(v.destroy_srq(srq), Err(Status::InvalidState));
        assert_eq!(v.deregister(b), Err(Status::InvalidState));
        assert_eq!(v.flush_receives(x), Ok(0));
        assert_eq!(v.allocated().3, 2);
        let mut wr = v.memory.resolve(a).unwrap().request(0, Opcode::Send, 7);
        assert_eq!(v.execute(x, wr, b"toolong"), Err(Status::LocalLengthErr));
        assert_eq!(v.poll_srq_limit(srq), Ok(false));
        wr.len = 5;
        v.execute(y, wr, b"hello").unwrap();
        assert_eq!(v.memory.gather(&[first, second]).unwrap(), b"hello\0");
        assert_eq!(v.poll_srq_limit(srq), Ok(true));
        assert_eq!(v.poll_srq_limit(srq), Ok(false));
        assert_eq!(v.poll(x), Err(Status::ReceiverNotReady));
        assert_eq!(v.poll(y).unwrap().id, 100);
        v.modify_srq(srq, 1).unwrap();
        wr.opcode = Opcode::RdmaWriteWithImm;
        wr.immediate = 42;
        assert_eq!(v.execute(x, wr, b"write"), Err(Status::RemAccessErr));
        assert_eq!(v.allocated().3, 1);
        wr.rkey = a;
        v.execute(x, wr, b"write").unwrap();
        let wc = v.poll(x).unwrap();
        assert_eq!((wc.id, wc.immediate), (101, Some(42)));
        assert_eq!(v.memory.gather(&[second]).unwrap(), b"llo\0");
        assert_eq!(v.poll_srq_limit(srq), Ok(true));
        assert_eq!(v.execute(y, wr, b"write"), Err(Status::ReceiverNotReady));
        v.post_srq_receive(srq, 104, vec![first]).unwrap();
        v.close(y).unwrap();
        assert_eq!(v.destroy_srq(srq), Err(Status::InvalidState));
        v.close(x).unwrap();
        assert_eq!(v.deregister(a), Err(Status::InvalidState));
        v.destroy_srq(srq).unwrap();
        assert_eq!(v.open_srq(srq), Err(Status::InvalidState));
        v.deregister(a).unwrap();
        v.deregister(b).unwrap();
        assert_eq!(v.allocated(), (0, 0, 0, 0, 0));
    }

    #[test]
    fn flush_unpins_only_private_receives() {
        let mut v = Verbs::default();
        let key = v.register(2, Access::ALL).unwrap().rkey;
        let sg = v.receive_sge(key, 0, 2).unwrap();
        let qp = v.open().unwrap();
        v.post_recv_batch(qp, &[(11, sg), (12, sg)]).unwrap();
        assert_eq!(v.deregister(key), Err(Status::InvalidState));
        assert_eq!(v.flush_receives(qp), Ok(2));
        assert_eq!(v.flush_receives(qp), Ok(0));
        v.deregister(key).unwrap();
        v.close(qp).unwrap();
    }
}
