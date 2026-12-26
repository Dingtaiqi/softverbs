//! Transport-independent software verbs and registered scatter/gather memory.
#![forbid(unsafe_code)]
pub mod verbs;
use std::collections::VecDeque;
use std::ops::{BitOr, Range};
use std::sync::atomic::{AtomicU32, Ordering};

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
    pub const ALL: Self = Self(7);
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
        }
    }
    pub fn local_range(self, wr: &WorkRequest) -> Result<Range<usize>, Status> {
        if wr.lkey != self.lkey
            || (matches!(wr.opcode, Opcode::Recv | Opcode::RdmaRead)
                && !self.remote.access.contains(Access::LOCAL_WRITE))
        {
            return Err(Status::LocalAccessErr);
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
    queue: VecDeque<WorkCompletion>,
    depth: usize,
}
impl CompletionQueue {
    pub fn new(depth: usize) -> Self {
        Self {
            queue: VecDeque::new(),
            depth,
        }
    }
    pub fn full(&self) -> bool {
        self.queue.len() >= self.depth
    }
    pub fn push(&mut self, wc: WorkCompletion) -> Result<(), Status> {
        if self.full() {
            return Err(Status::QueueFull);
        }
        self.queue.push_back(wc);
        Ok(())
    }
    pub fn poll(&mut self) -> Option<WorkCompletion> {
        self.queue.pop_front()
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
        if self.cq.full() {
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
        self.cq.push(WorkCompletion {
            id: wr.id,
            opcode: wr.opcode,
            status,
            bytes: if status == Status::Success { wr.len } else { 0 },
            immediate: None,
        })
    }
    pub fn poll(&mut self) -> Option<WorkCompletion> {
        self.cq.poll()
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
