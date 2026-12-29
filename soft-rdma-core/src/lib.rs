//! Transport-independent software verbs and registered scatter/gather memory.
#![forbid(unsafe_code)]
pub mod congestion;
pub mod srq;
pub mod verbs;
use std::collections::VecDeque;
use std::ops::{BitOr, Range};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

static NEXT: AtomicU32 = AtomicU32::new(1);
fn id() -> u32 {
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
        .expect("software identifier space exhausted")
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Device;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProtectionDomain(u32);

impl Device {
    pub fn alloc_pd(self) -> ProtectionDomain {
        ProtectionDomain(id())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(transparent)]
pub struct Access(u32);

impl Access {
    pub const LOCAL_WRITE: Self = Self(1);
    pub const REMOTE_READ: Self = Self(2);
    pub const REMOTE_WRITE: Self = Self(4);
    pub const REMOTE_ATOMIC: Self = Self(8);
    pub const ALL: Self = Self(15);
    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

impl BitOr for Access {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryRegion {
    pd: ProtectionDomain,
    lkey: u32,
    remote: RemoteRegion,
}

/// Public metadata only. The actual memory is owned by the transport.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct RemoteRegion {
    pub rkey: u32,
    pub len: u32,
    pub access: Access,
}

impl ProtectionDomain {
    pub fn register(self, len: u32, access: Access) -> MemoryRegion {
        MemoryRegion {
            pd: self,
            lkey: id(),
            remote: RemoteRegion {
                rkey: id(),
                len,
                access,
            },
        }
    }
    pub fn queue_pair(self, depth: usize) -> QueuePair {
        QueuePair {
            pd: self,
            state: QpState::Reset,
            cq: CompletionQueue::new(depth),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Opcode {
    Send = 1,
    Recv = 2,
    RdmaWrite = 3,
    RdmaWriteWithImm = 4,
    RdmaRead = 5,
    // 6..=13 are reserved for SRD2 control messages.
    AtomicCmpAndSwp = 14,
    AtomicFetchAndAdd = 15,
}

impl Opcode {
    pub fn is_atomic(self) -> bool {
        matches!(self, Self::AtomicCmpAndSwp | Self::AtomicFetchAndAdd)
    }
    pub fn returns_data(self) -> bool {
        self == Self::RdmaRead || self.is_atomic()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Status {
    Success = 0,
    LocalAccessErr = 1,
    RemAccessErr = 2,
    InvalidState = 3,
    ReceiverNotReady = 4,
    LocalLengthErr = 5,
    QueueFull = 6,
    BadOpcode = 7,
}
pub const WC_REM_ACCESS_ERR: Status = Status::RemAccessErr;

impl Status {
    pub fn name(self) -> &'static str {
        match self {
            Self::Success => "WC_SUCCESS",
            Self::LocalAccessErr => "WC_LOC_ACCESS_ERR",
            Self::RemAccessErr => "WC_REM_ACCESS_ERR",
            Self::InvalidState => "WC_INVALID_STATE",
            Self::ReceiverNotReady => "WC_RNR_RETRY_EXC_ERR",
            Self::LocalLengthErr => "WC_LOC_LEN_ERR",
            Self::QueueFull => "WC_QUEUE_FULL",
            Self::BadOpcode => "WC_BAD_OPCODE",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WorkRequest {
    pub id: u64,
    pub opcode: Opcode,
    pub lkey: u32,
    pub local_offset: u64,
    pub len: u32,
    pub rkey: u32,
    pub remote_offset: u64,
    pub immediate: u32,
    /// Expected CAS value, or the unsigned wrapping increment for FAA.
    pub compare_add: u64,
    pub swap: u64,
}

impl WorkRequest {
    /// Apply a validated operation to a naturally aligned, native little-endian
    /// word. The value returned on a failed comparison is also the old value.
    /// The transport validates keys and length before supplying the cell.
    pub fn atomic_rmw(self, target: &AtomicU64) -> Result<[u8; 8], Status> {
        let prior = match self.opcode {
            Opcode::AtomicCmpAndSwp => target
                .compare_exchange(
                    self.compare_add,
                    self.swap,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .unwrap_or_else(|observed| observed),
            Opcode::AtomicFetchAndAdd => target.fetch_add(self.compare_add, Ordering::AcqRel),
            _ => return Err(Status::BadOpcode),
        };
        Ok(prior.to_le_bytes())
    }

    /// The caller holds exclusive access to the validated remote word.
    /// MR data is little endian on both supported targets.
    pub fn apply_atomic(self, word: &mut [u8; 8]) -> Result<[u8; 8], Status> {
        let old = *word;
        let n = u64::from_le_bytes(old);
        match self.opcode {
            Opcode::AtomicCmpAndSwp if n == self.compare_add => *word = self.swap.to_le_bytes(),
            Opcode::AtomicCmpAndSwp => {}
            Opcode::AtomicFetchAndAdd => *word = n.wrapping_add(self.compare_add).to_le_bytes(),
            _ => return Err(Status::BadOpcode),
        }
        Ok(old)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkCompletion {
    pub id: u64,
    pub opcode: Opcode,
    pub status: Status,
    pub bytes: u32,
    pub immediate: Option<u32>,
}

fn range(offset: u64, len: u32, limit: u32) -> Option<Range<usize>> {
    let end = offset.checked_add(len.into())?;
    (end <= limit.into()).then_some(offset as usize..end as usize)
}

impl MemoryRegion {
    pub fn lkey(self) -> u32 {
        self.lkey
    }
    pub fn remote(self) -> RemoteRegion {
        self.remote
    }
    pub fn request(self, id: u64, opcode: Opcode, len: u32) -> WorkRequest {
        WorkRequest {
            id,
            opcode,
            lkey: self.lkey,
            local_offset: 0,
            len,
            rkey: 0,
            remote_offset: 0,
            immediate: 0,
            compare_add: 0,
            swap: 0,
        }
    }
    pub fn local_range(self, wr: &WorkRequest) -> Result<Range<usize>, Status> {
        if wr.lkey != self.lkey
            || ((wr.opcode == Opcode::Recv || wr.opcode.returns_data())
                && !self.remote.access.contains(Access::LOCAL_WRITE))
        {
            return Err(Status::LocalAccessErr);
        }
        if wr.opcode.is_atomic() && (wr.len != 8 || !wr.local_offset.is_multiple_of(8)) {
            return Err(Status::LocalLengthErr);
        }
        range(wr.local_offset, wr.len, self.remote.len).ok_or(Status::LocalLengthErr)
    }
}

impl RemoteRegion {
    pub fn check(
        self,
        opcode: Opcode,
        rkey: u32,
        addr: u64,
        len: u32,
    ) -> Result<Range<usize>, Status> {
        let need = match opcode {
            Opcode::RdmaRead => Access::REMOTE_READ,
            Opcode::AtomicCmpAndSwp | Opcode::AtomicFetchAndAdd => {
                if len != 8 || !addr.is_multiple_of(8) {
                    return Err(WC_REM_ACCESS_ERR);
                }
                Access::REMOTE_ATOMIC
            }
            Opcode::RdmaWrite | Opcode::RdmaWriteWithImm => Access::REMOTE_WRITE,
            _ => return Err(Status::BadOpcode),
        };
        if rkey == 0 || self.rkey != rkey || !self.access.contains(need) {
            return Err(WC_REM_ACCESS_ERR);
        }
        range(addr, len, self.len).ok_or(WC_REM_ACCESS_ERR)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QpState {
    #[default]
    Reset,
    Init,
    Rtr,
    Rts,
    Err,
}

#[derive(Debug)]
pub struct CompletionQueue {
    queue: Mutex<VecDeque<WorkCompletion>>,
    ready: Condvar,
    depth: usize,
}
impl CompletionQueue {
    pub fn new(depth: usize) -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            ready: Condvar::new(),
            depth,
        }
    }
    pub fn full(&self) -> bool {
        self.queue.lock().unwrap().len() >= self.depth
    }
    pub fn push(&self, wc: WorkCompletion) -> Result<(), Status> {
        let mut queue = self.queue.lock().unwrap();
        if queue.len() >= self.depth {
            return Err(Status::QueueFull);
        }
        queue.push_back(wc);
        drop(queue);
        self.ready.notify_one();
        Ok(())
    }
    #[inline]
    pub fn poll(&self) -> Option<WorkCompletion> {
        self.queue.lock().unwrap().pop_front()
    }
    pub fn poll_cq_batch(&self, max: usize) -> Vec<WorkCompletion> {
        let mut queue = self.queue.lock().unwrap();
        let n = queue.len().min(max);
        queue.drain(..n).collect()
    }
    /// Consume one CQE. Check the fast path before reading the clock.
    /// Rechecking the predicate under the producer lock prevents lost wakes.
    #[inline]
    pub fn wait_cq(&self, timeout: Duration) -> Option<WorkCompletion> {
        self.poll().or_else(|| self.wait_slow(timeout))
    }
    #[cold]
    fn wait_slow(&self, timeout: Duration) -> Option<WorkCompletion> {
        if timeout.is_zero() {
            return None;
        }
        let start = Instant::now();
        for _ in 0..32 {
            std::hint::spin_loop();
            if let Some(wc) = self.poll() {
                return Some(wc);
            }
        }
        let mut queue = self.queue.lock().unwrap();
        while queue.is_empty() {
            let left = timeout.checked_sub(start.elapsed())?;
            queue = self.ready.wait_timeout(queue, left).unwrap().0;
        }
        queue.pop_front()
    }
}

#[derive(Debug)]
pub struct QueuePair {
    pd: ProtectionDomain,
    state: QpState,
    cq: CompletionQueue,
}

impl QueuePair {
    pub fn state(&self) -> QpState {
        self.state
    }
    pub fn transition(&mut self, next: QpState) -> Result<(), Status> {
        use QpState::*;
        if !matches!(
            (self.state, next),
            (Reset, Init) | (Init, Rtr) | (Rtr, Rts) | (Init | Rtr | Rts, Err) | (Err, Reset)
        ) {
            return Result::Err(Status::InvalidState);
        }
        self.state = next;
        Ok(())
    }
    pub fn activate(&mut self) -> Result<(), Status> {
        for s in [QpState::Init, QpState::Rtr, QpState::Rts] {
            self.transition(s)?
        }
        Ok(())
    }
    pub fn validate(&self, mr: MemoryRegion, wr: &WorkRequest) -> Result<Range<usize>, Status> {
        let ready = if wr.opcode == Opcode::Recv {
            matches!(self.state, QpState::Init | QpState::Rtr | QpState::Rts)
        } else {
            self.state == QpState::Rts
        };
        if !ready {
            return Err(Status::InvalidState);
        }
        if mr.pd != self.pd {
            return Err(Status::LocalAccessErr);
        }
        mr.local_range(wr)
    }
    /// A full completion queue refuses the posting before executing its effect.
    pub fn post<F>(&mut self, mr: MemoryRegion, wr: WorkRequest, transfer: F) -> Result<(), Status>
    where
        F: FnOnce(Range<usize>) -> Result<(), Status>,
    {
        if self.cq.queue.get_mut().unwrap().len() >= self.cq.depth {
            return Err(Status::QueueFull);
        }
        if wr.opcode == Opcode::Recv {
            return Err(Status::BadOpcode);
        }
        let status = self
            .validate(mr, &wr)
            .and_then(transfer)
            .err()
            .unwrap_or(Status::Success);
        // Exclusive posting cannot race a waiter. Avoid locking or signalling.
        self.cq.queue.get_mut().unwrap().push_back(WorkCompletion {
            id: wr.id,
            opcode: wr.opcode,
            status,
            bytes: if status == Status::Success { wr.len } else { 0 },
            immediate: None,
        });
        Ok(())
    }
    /// Reserve CQ capacity for the whole list before executing any WR.
    /// A rejected WR is reported in order and does not stop later WRs.
    pub fn post_send_batch(
        &mut self,
        mr: MemoryRegion,
        wrs: &[WorkRequest],
        mut transfer: impl FnMut(WorkRequest, Range<usize>) -> Result<(), Status>,
    ) -> Result<(), Status> {
        if wrs.len() > self.cq.depth - self.cq.queue.get_mut().unwrap().len() {
            return Err(Status::QueueFull);
        }
        if wrs.iter().any(|wr| wr.opcode == Opcode::Recv) {
            return Err(Status::BadOpcode);
        }
        for &wr in wrs {
            self.post(mr, wr, |r| transfer(wr, r))?;
        }
        Ok(())
    }
    /// Validate the entire receive list before publishing to the transport.
    pub fn post_recv_batch(
        &mut self,
        mr: MemoryRegion,
        wrs: &[WorkRequest],
        publish: impl FnOnce(&[WorkRequest]) -> Result<(), Status>,
    ) -> Result<(), Status> {
        if wrs.len() > self.cq.depth {
            return Err(Status::QueueFull);
        }
        for wr in wrs {
            if wr.opcode != Opcode::Recv {
                return Err(Status::BadOpcode);
            }
            self.validate(mr, wr)?;
        }
        publish(wrs)
    }
    pub fn poll(&mut self) -> Option<WorkCompletion> {
        self.cq.queue.get_mut().unwrap().pop_front()
    }
    pub fn poll_cq_batch(&mut self, max: usize) -> Vec<WorkCompletion> {
        self.cq.poll_cq_batch(max)
    }
    pub fn wait_cq(&self, timeout: Duration) -> Option<WorkCompletion> {
        self.cq.wait_cq(timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_matrix() {
        use QpState::*;
        let pd = Device.alloc_pd();
        let mut q = pd.queue_pair(2);
        let mr = pd.register(1, Access::ALL);
        let rx = mr.request(1, Opcode::Recv, 1);
        let tx = mr.request(2, Opcode::Send, 1);
        assert!(q.validate(mr, &rx).is_err());
        assert!(q.transition(Rts).is_err());
        q.transition(Init).unwrap();
        assert!(q.validate(mr, &rx).is_ok());
        assert!(q.validate(mr, &tx).is_err());
        q.transition(Rtr).unwrap();
        assert!(q.validate(mr, &tx).is_err());
        q.transition(Rts).unwrap();
        assert!(q.validate(mr, &tx).is_ok());
        assert!(q.transition(Reset).is_err());
        q.transition(Err).unwrap();
        assert!(q.validate(mr, &rx).is_err());
        q.transition(Reset).unwrap();
        q.activate().unwrap();
        assert_eq!(q.state(), Rts)
    }
    #[test]
    fn domain_and_lkey() {
        let pd = Device.alloc_pd();
        let mut q = pd.queue_pair(1);
        q.activate().unwrap();
        let mr = Device.alloc_pd().register(4, Access::ALL);
        let wr = mr.request(1, Opcode::Send, 1);
        assert_eq!(q.validate(mr, &wr), Err(Status::LocalAccessErr));
        let own = pd.register(4, Access::REMOTE_READ);
        assert_ne!(own.lkey(), own.remote().rkey);
        assert_eq!(q.validate(own, &wr), Err(Status::LocalAccessErr));
        for op in [Opcode::Recv, Opcode::RdmaRead] {
            assert_eq!(
                q.validate(own, &own.request(1, op, 1)),
                Err(Status::LocalAccessErr)
            )
        }
    }
    #[test]
    fn remote_bounds_and_flags() {
        let r = Device
            .alloc_pd()
            .register(8, Access::REMOTE_READ | Access::LOCAL_WRITE)
            .remote();
        for (k, o, n) in [
            (r.rkey, 8, 1),
            (r.rkey, u64::MAX, 2),
            (0, 0, 1),
            (r.rkey + 1, 0, 1),
        ] {
            assert_eq!(r.check(Opcode::RdmaRead, k, o, n), Err(WC_REM_ACCESS_ERR))
        }
        assert_eq!(r.check(Opcode::RdmaRead, r.rkey, 4, 4), Ok(4..8));
        assert_eq!(
            r.check(Opcode::RdmaWrite, r.rkey, 0, 1),
            Err(WC_REM_ACCESS_ERR)
        );
        assert_eq!(
            r.check(Opcode::RdmaWriteWithImm, r.rkey, 0, 1),
            Err(WC_REM_ACCESS_ERR)
        );
    }
    #[test]
    fn bounded_completions() {
        let pd = Device.alloc_pd();
        let mr = pd.register(1, Access::ALL);
        let mut q = pd.queue_pair(1);
        q.activate().unwrap();
        let wr = mr.request(1, Opcode::Send, 2);
        q.post(mr, wr, |_| panic!()).unwrap();
        assert_eq!(q.post(mr, wr, |_| panic!()), Err(Status::QueueFull));
        let wc = q.poll().unwrap();
        assert_eq!(wc.status, Status::LocalLengthErr);
        assert_eq!(wc.bytes, 0);
        assert!(q.poll().is_none())
    }
}

#[cfg(test)]
mod completion_tests {
    use super::*;
    use std::thread;

    #[test]
    fn blocking_wait_wakes_and_preserves_order_under_backpressure() {
        let cq = CompletionQueue::new(8);
        assert_eq!(cq.wait_cq(Duration::ZERO), None);
        let start = Instant::now();
        assert_eq!(cq.wait_cq(Duration::from_millis(3)), None);
        assert!(start.elapsed() >= Duration::from_millis(3));
        thread::scope(|scope| {
            scope.spawn(|| {
                thread::sleep(Duration::from_millis(5));
                for id in 0..1024 {
                    let wc = WorkCompletion {
                        id,
                        opcode: Opcode::Recv,
                        status: Status::Success,
                        bytes: 8,
                        immediate: Some(id as u32),
                    };
                    while cq.push(wc) == Err(Status::QueueFull) {
                        thread::yield_now();
                    }
                }
            });
            for id in 0..1024 {
                assert_eq!(cq.wait_cq(Duration::from_secs(2)).unwrap().id, id);
            }
        });
        assert!(cq.poll_cq_batch(100).is_empty());
    }

    #[test]
    fn concurrent_native_rmw_linearizes_hits_misses_and_wrapping_adds() {
        use std::sync::Barrier;
        let target = AtomicU64::new(u64::MAX);
        let mem = Device.alloc_pd().register(8, Access::LOCAL_WRITE);
        let mut wr = mem.request(0, Opcode::AtomicFetchAndAdd, 8);
        wr.compare_add = 1;
        let gate = Barrier::new(8);
        let mut old = thread::scope(|s| {
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        gate.wait();
                        (0..1024)
                            .map(|_| u64::from_le_bytes(wr.atomic_rmw(&target).unwrap()))
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            threads
                .into_iter()
                .flat_map(|job| job.join().unwrap())
                .collect::<Vec<_>>()
        });
        old.sort_unstable();
        assert_eq!(old.pop(), Some(u64::MAX));
        assert!(old.into_iter().eq(0..8191));
        wr.opcode = Opcode::AtomicCmpAndSwp;
        wr.compare_add = 8191;
        wr.swap = 77;
        let mut attempts = thread::scope(|s| {
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        gate.wait();
                        u64::from_le_bytes(wr.atomic_rmw(&target).unwrap())
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|job| job.join().unwrap())
                .collect::<Vec<_>>()
        });
        attempts.sort_unstable();
        assert_eq!(attempts, [77, 77, 77, 77, 77, 77, 77, 8191]);
        assert_eq!(target.load(Ordering::Acquire), 77);
        wr.opcode = Opcode::Send;
        assert_eq!(wr.atomic_rmw(&target), Err(Status::BadOpcode));
        assert_eq!(target.load(Ordering::Acquire), 77);
    }

    #[test]
    fn atomic_permissions_are_independent() {
        let pd = Device.alloc_pd();
        let m = pd.register(16, Access::REMOTE_ATOMIC);
        let r = m.remote();
        for op in [Opcode::AtomicCmpAndSwp, Opcode::AtomicFetchAndAdd] {
            assert_eq!(
                m.local_range(&m.request(1, op, 8)),
                Err(Status::LocalAccessErr)
            );
            assert_eq!(r.check(op, r.rkey, 8, 8), Ok(8..16));
            let other = pd
                .register(
                    16,
                    Access::REMOTE_READ | Access::REMOTE_WRITE | Access::LOCAL_WRITE,
                )
                .remote();
            assert_eq!(other.check(op, other.rkey, 0, 8), Err(Status::RemAccessErr));
        }
        for op in [
            Opcode::RdmaWrite,
            Opcode::RdmaWriteWithImm,
            Opcode::RdmaRead,
        ] {
            assert_eq!(r.check(op, r.rkey, 0, 8), Err(Status::RemAccessErr));
        }
    }
}
