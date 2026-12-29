// SPDX-License-Identifier: MIT OR Apache-2.0
//! Named shared-memory software verbs for cooperating processes.
//! Shared pages are a trusted protocol boundary. Never attach to arbitrary names.
mod channel;
#[cfg(target_os = "linux")]
#[path = "linux.rs"]
mod os;
#[cfg(windows)]
#[path = "windows.rs"]
mod os;
mod ring;
pub use channel::Channel;

/// # Safety
/// All-zero memory must represent a valid value. Cross-process mutations
/// require interior mutability and an explicit synchronization protocol.
unsafe trait ZeroLayout {}
// SAFETY: Layout contains only integers, atomics and synchronized cells.
unsafe impl ZeroLayout for Layout {}

use ring::{DEPTH, Ring};
use soft_rdma_core::{
    Access, Device, MemoryRegion, Opcode, QueuePair, RemoteRegion, Status, WorkCompletion,
    WorkRequest,
};
use std::{
    cell::UnsafeCell,
    io,
    ops::Range,
    sync::atomic::{
        AtomicU32, AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
    time::{Duration, Instant},
};
pub const CAPACITY: usize = 16384;
const VERSION: u32 = 0x53520001;

#[derive(Clone, Copy)]
#[repr(C)]
struct Entry {
    id: u64,
    offset: u32,
    len: u32,
    imm: u32,
    has_imm: u32,
}

#[repr(C)]
struct Lane {
    ready: AtomicU32,
    remote: UnsafeCell<RemoteRegion>,
    posted: Ring<Entry>,
    done: Ring<Entry>,
}

impl Lane {
    fn register(&self, mr: RemoteRegion) {
        // SAFETY: only the side that won the exclusive claim can publish.
        unsafe {
            *self.remote.get() = mr;
        }
        self.ready.store(1, Release);
    }
    fn descriptor(&self) -> Option<RemoteRegion> {
        if self.ready.load(Acquire) == 0 {
            return None;
        }
        // SAFETY: written once before publication and immutable thereafter.
        Some(unsafe { *self.remote.get() })
    }
}

#[repr(C, align(64))]
struct Payload {
    slot: [u32; 2],
    bytes: [[u8; CAPACITY]; 2],
}
// Neither padding nor an alias detach may move a word off its natural
// boundary. The payload lives in a page-aligned shared mapping.
const _: () = {
    assert!(align_of::<Payload>() >= align_of::<AtomicU64>());
    assert!(std::mem::offset_of!(Payload, bytes).is_multiple_of(align_of::<AtomicU64>()));
    assert!(CAPACITY.is_multiple_of(align_of::<AtomicU64>()));
    assert!(align_of::<AtomicU64>() <= 8);
};

impl Payload {
    fn index(&self, side: usize) -> usize {
        self.slot[side] as usize & 1
    }
    fn distinct(&mut self, side: usize) {
        let i = self.index(side);
        if i == self.index(1 - side) {
            self.bytes[1 - i] = self.bytes[i];
            self.slot[side] = (1 - i) as u32;
        }
    }
    fn transfer(&mut self, src: usize, from: Range<usize>, to: Range<usize>, whole: bool) {
        let dst = 1 - src;
        if whole {
            // Both MRs now refer to exactly the same bytes. Mutations detach.
            self.slot[dst] = self.slot[src];
        } else {
            self.distinct(dst);
            let [a, b] = &mut self.bytes;
            if self.slot[src] & 1 == 0 {
                b[to].copy_from_slice(&a[from])
            } else {
                a[to].copy_from_slice(&b[from])
            }
        }
    }
}

#[repr(C)]
struct Layout {
    version: AtomicU32,
    claim: AtomicU32,
    busy: AtomicU32,
    lanes: [Lane; 2],
    payload: UnsafeCell<Payload>,
}

struct Unlock<'a>(&'a AtomicU32);
impl Drop for Unlock<'_> {
    fn drop(&mut self) {
        self.0.store(0, Release)
    }
}

impl Layout {
    fn data<T>(&self, action: impl FnOnce(&mut Payload) -> T) -> Result<T, Status> {
        let mut spins = 0;
        while self
            .busy
            .compare_exchange_weak(0, 1, Acquire, Relaxed)
            .is_err()
        {
            spins += 1;
            if spins > 100_000 {
                return Err(Status::ReceiverNotReady);
            }
            if spins % 64 == 0 {
                std::thread::yield_now()
            } else {
                std::hint::spin_loop()
            }
        }
        let _guard = Unlock(&self.busy);
        // SAFETY: busy grants exclusive access across all views and processes.
        // The callback cannot return a borrowed reference to this storage.
        Ok(action(unsafe { &mut *self.payload.get() }))
    }
}

pub struct Endpoint {
    map: os::Mapping<Layout>,
    side: usize,
    mr: MemoryRegion,
    qp: QueuePair,
}

impl Endpoint {
    pub fn create(name: &str, len: u32, access: Access) -> io::Result<Self> {
        Self::new(name, 0, len, access)
    }
    pub fn open(name: &str, len: u32, access: Access) -> io::Result<Self> {
        Self::new(name, 1, len, access)
    }
    fn new(name: &str, side: usize, len: u32, access: Access) -> io::Result<Self> {
        if name.is_empty()
            || name.len() > 96
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || len == 0
            || len as usize > CAPACITY
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let map = os::Mapping::<Layout>::map(name, side == 0)?;
        let layout = map.layout();
        if side == 1 {
            if layout.version.load(Acquire) != VERSION {
                return Err(io::Error::other("shm protocol mismatch"));
            }
            layout
                .claim
                .compare_exchange(0, 1, Acquire, Relaxed)
                .map_err(|_| io::ErrorKind::AlreadyExists)?;
        } else {
            layout
                .data(|p| p.slot = [0, 1])
                .map_err(|s| io::Error::other(s.name()))?;
        }
        let pd = Device.alloc_pd();
        let mr = pd.register(len, access);
        let mut qp = pd.queue_pair(DEPTH);
        qp.activate().map_err(|s| io::Error::other(s.name()))?;
        layout.lanes[side].register(mr.remote());
        if side == 0 {
            layout.version.store(VERSION, Release)
        }
        Ok(Self { map, side, mr, qp })
    }

    pub fn mr(&self) -> MemoryRegion {
        self.mr
    }
    pub fn peer(&self) -> Option<RemoteRegion> {
        self.map.layout().lanes[1 - self.side].descriptor()
    }
    pub fn aliased(&self) -> Result<bool, Status> {
        self.map.layout().data(|p| p.slot[0] == p.slot[1])
    }
    pub fn load(&self, offset: u32, buf: &mut [u8]) -> Result<(), Status> {
        let mut wr = self.mr.request(
            0,
            Opcode::Send,
            u32::try_from(buf.len()).map_err(|_| Status::LocalLengthErr)?,
        );
        wr.local_offset = offset.into();
        let range = self.qp.validate(self.mr, &wr)?;
        self.map
            .layout()
            .data(|p| buf.copy_from_slice(&p.bytes[p.index(self.side)][range]))
    }
    pub fn store(&mut self, offset: u32, buf: &[u8]) -> Result<(), Status> {
        let mut wr = self.mr.request(
            0,
            Opcode::Recv,
            u32::try_from(buf.len()).map_err(|_| Status::LocalLengthErr)?,
        );
        wr.local_offset = offset.into();
        let range = self.qp.validate(self.mr, &wr)?;
        self.map.layout().data(|p| {
            p.distinct(self.side);
            let slot = p.index(self.side);
            p.bytes[slot][range].copy_from_slice(buf);
        })
    }

    pub fn post_receive(&mut self, wr: WorkRequest) -> Result<(), Status> {
        self.post_recv_batch(std::slice::from_ref(&wr))
    }
    pub fn post_recv_batch(&mut self, wrs: &[WorkRequest]) -> Result<(), Status> {
        let ring = &self.map.layout().lanes[self.side].posted;
        self.qp.post_recv_batch(self.mr, wrs, |list| {
            if list.len() > ring.available() {
                return Err(Status::QueueFull);
            }
            for wr in list {
                let entry = Entry {
                    id: wr.id,
                    offset: wr.local_offset as u32,
                    len: wr.len,
                    imm: 0,
                    has_imm: 0,
                };
                // Only this endpoint can publish. The peer can only free slots.
                if !ring.push(entry) {
                    return Err(Status::QueueFull);
                }
            }
            Ok(())
        })
    }

    pub fn post(&mut self, wr: WorkRequest) -> Result<(), Status> {
        self.post_send_batch(std::slice::from_ref(&wr))
    }
    pub fn post_send_batch(&mut self, wrs: &[WorkRequest]) -> Result<(), Status> {
        let side = self.side;
        let peer = 1 - side;
        let map = &self.map;
        let layout = map.layout();
        let dst = &layout.lanes[peer];
        let mr = self.mr;
        self.qp.post_send_batch(mr, wrs, |wr, local| {
            let region = dst.descriptor().ok_or(Status::ReceiverNotReady)?;
            let mut recv = None;
            let remote = if wr.opcode == Opcode::Send {
                None
            } else {
                Some(region.check(wr.opcode, wr.rkey, wr.remote_offset, wr.len)?)
            };
            if matches!(wr.opcode, Opcode::Send | Opcode::RdmaWriteWithImm) {
                if dst.done.full() {
                    return Err(Status::QueueFull);
                }
                let entry = dst.posted.peek().ok_or(Status::ReceiverNotReady)?;
                if wr.opcode == Opcode::Send && entry.len < wr.len {
                    return Err(Status::LocalLengthErr);
                }
                recv = Some(entry);
            }
            let remote = match remote {
                Some(r) => r,
                None => {
                    let start = recv.ok_or(Status::ReceiverNotReady)?.offset as usize;
                    let end = start
                        .checked_add(wr.len as usize)
                        .ok_or(Status::RemAccessErr)?;
                    if end > region.len as usize {
                        return Err(Status::RemAccessErr);
                    }
                    start..end
                }
            };
            let whole = wr.len == region.len && wr.len == mr.remote().len;
            layout.data(|p| {
                if wr.opcode.is_atomic() {
                    // The old value is written to a distinct local MR while
                    // holding the same cross-process lock as RDMA reads/writes.
                    p.distinct(side);
                    let dst = p.index(peer);
                    let src = p.index(side);
                    let word: &mut [u8; 8] = (&mut p.bytes[dst][remote])
                        .try_into()
                        .map_err(|_| Status::RemAccessErr)?;
                    let old = if cfg!(target_endian = "little") {
                        // SAFETY: both mapped slots are aligned, remote was
                        // validated as an aligned 8-byte range and Layout::data
                        // excludes byte copies and alias changes across processes.
                        let ptr = word.as_mut_ptr().cast::<u64>();
                        wr.atomic_rmw(unsafe { AtomicU64::from_ptr(ptr) })?
                    } else {
                        wr.apply_atomic(word)?
                    };
                    p.bytes[src][local].copy_from_slice(&old);
                } else if wr.opcode == Opcode::RdmaRead {
                    p.transfer(peer, remote, local, whole)
                } else {
                    p.transfer(side, local, remote, whole)
                }
                Ok::<(), Status>(())
            })??;
            if let Some(mut entry) = recv {
                dst.posted.pop();
                entry.len = wr.len;
                entry.has_imm = u32::from(wr.opcode == Opcode::RdmaWriteWithImm);
                entry.imm = wr.immediate;
                // This endpoint is the sole completion producer. Capacity was
                // reserved before transfer and the peer can only free slots.
                if !dst.done.push(entry) {
                    return Err(Status::QueueFull);
                }
                map.signal(peer, &dst.done.tail);
            }
            Ok(())
        })
    }

    pub fn poll(&mut self) -> Option<WorkCompletion> {
        self.qp.poll()
    }
    pub fn poll_cq_batch(&mut self, max: usize) -> Vec<WorkCompletion> {
        self.qp.poll_cq_batch(max)
    }
    pub fn poll_recv_batch(&mut self, max: usize) -> Vec<WorkCompletion> {
        std::iter::from_fn(|| self.poll_receive())
            .take(max)
            .collect()
    }
    pub fn poll_receive(&mut self) -> Option<WorkCompletion> {
        let e = self.map.layout().lanes[self.side].done.pop()?;
        Some(WorkCompletion {
            id: e.id,
            opcode: Opcode::Recv,
            status: Status::Success,
            bytes: e.len,
            immediate: (e.has_imm != 0).then_some(e.imm),
        })
    }
    pub fn wait_receive(&mut self, timeout: Duration) -> io::Result<WorkCompletion> {
        if let Some(wc) = self.poll_receive() {
            return Ok(wc);
        }
        let start = Instant::now();
        for _ in 0..32 {
            std::hint::spin_loop();
            if let Some(wc) = self.poll_receive() {
                return Ok(wc);
            }
        }
        loop {
            let expected = self.map.layout().lanes[self.side].done.tail.load(Acquire);
            if let Some(wc) = self.poll_receive() {
                return Ok(wc);
            }
            let remaining = timeout
                .checked_sub(start.elapsed())
                .ok_or(io::ErrorKind::TimedOut)?;
            let seq = &self.map.layout().lanes[self.side].done.tail;
            self.map.wait(self.side, seq, expected, remaining)?;
        }
    }
}

#[cfg(test)]
#[path = "../../proto-proptest/src/contract_data.rs"]
mod contract_data;
