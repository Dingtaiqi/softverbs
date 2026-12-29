// SPDX-License-Identifier: MIT OR Apache-2.0
//! libibverbs-style RC source subset. C objects are stable projections of
//! private, per-context state. The directory identifies owners by address
//! without dereferencing foreign handles. No process-global lock is held
//! across a network operation or wait.
mod completions;
mod shared;
mod submit;
mod types;
use crate::{
    ARG, HANDLE, IO, PANIC, Result, TIMEOUT, catch, check,
    cq::Cq,
    events::Channel,
    input, next_id,
    transport::{Params, Peer},
};
use soft_rdma_core::{
    Access, MemoryRegion, Status,
    verbs::{DEPTH, MAX_MR, MAX_QPS, MAX_SGE, Registry},
};
use soft_rdma_net::v2::{Client, Fault, Queue};
use std::{
    collections::{HashMap, VecDeque},
    ffi::c_char,
    ptr,
    sync::{Arc, LazyLock, Mutex},
};
use types::*;

const BUSY: i32 = Status::InvalidState as i32;
const FULL: i32 = Status::QueueFull as i32;

fn error(e: i32) -> i32 {
    match e {
        IO | PANIC => 5, // EIO
        TIMEOUT => 11,   // EAGAIN
        FULL => 12,      // ENOMEM
        BUSY => 16,      // EBUSY
        1 | 2 => 13,     // EACCES
        _ => 22,         // EINVAL
    }
}
fn fault(f: Fault) -> i32 {
    match f {
        Fault::Work(s) => s as i32,
        Fault::Transport(_) => IO,
    }
}
fn set_error(code: i32) {
    unsafe extern "C" {
        #[cfg(windows)]
        fn _errno() -> *mut i32;
        #[cfg(not(windows))]
        fn __errno_location() -> *mut i32;
    }
    // SAFETY: the CRT returns the calling thread's writable errno slot.
    unsafe {
        #[cfg(windows)]
        _errno().write(code);
        #[cfg(not(windows))]
        __errno_location().write(code);
    }
}
fn call<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    catch(f).map_err(|e| {
        let code = error(e);
        set_error(code);
        code
    })
}
fn create(f: impl FnOnce() -> Result<Ptr>) -> Ptr {
    call(f).unwrap_or(ptr::null_mut())
}
fn op(f: impl FnOnce() -> Result<()>) -> i32 {
    call(f).err().unwrap_or(0)
}

fn num() -> Result<u32> {
    u32::try_from(next_id()?).map_err(|_| FULL)
}
fn data<T>(x: &T) -> Ptr {
    ptr::from_ref(x).cast_mut().cast()
}

struct Region {
    header: Box<Mr>,
    access: u32,
    local: MemoryRegion,
    peer: u32,
}
struct Notifications {
    _header: Box<ChannelHeader>,
    channel: Arc<Channel>,
}
struct CompletionQueue {
    header: Box<CqHeader>,
    cq: Arc<Cq>,
}
struct Pair {
    header: Box<QpHeader>,
    cap: Cap,
    signal: bool,
    dest: u32,
    queue: Queue,
    srq: Option<usize>,
    posted: VecDeque<submit::Receive>,
    // A CQ can be smaller than the private RQ. Keep flushed IDs until
    // enough WC slots have been polled, without pinning the buffers.
    flushed: VecDeque<u64>,
}
struct State {
    public: Box<Context>,
    client: Option<Client>,
    peer: Option<Peer>,
    failed: bool,
    legacy_notify: bool,
    memory: Registry,
    pds: HashMap<usize, Box<Pd>>,
    channels: HashMap<usize, Notifications>,
    cqs: HashMap<usize, CompletionQueue>,
    qps: HashMap<usize, Pair>,
    srqs: HashMap<usize, shared::Pool>,
    mrs: HashMap<usize, Region>,
}
// SAFETY: raw pointers in the public projections are immutable object
// identities or user data. Only validated spans of borrowed registered
// buffers are ever dereferenced. The C contract requires those buffers to
// remain live and exclusively accessible during use, and a single mutex
// serializes all operations on one context. The worker never holds a user
// address and the direct public fields are not modified concurrently.
unsafe impl Send for State {}
type Owner = Arc<Mutex<State>>;
static OWNERS: LazyLock<Mutex<HashMap<usize, Owner>>> = LazyLock::new(Mutex::default);

impl State {
    fn context(&self, object: Ptr) -> Result<()> {
        if data(&*self.public) != object {
            return Err(HANDLE);
        }
        Ok(())
    }
    fn live(&self) -> Result<&Client> {
        let c = self.client.as_ref().ok_or(HANDLE)?;
        if self.failed || c.is_closed() {
            return Err(IO);
        }
        Ok(c)
    }
    fn abort(&mut self) {
        self.failed = true;
        for c in self.channels.values() {
            c.channel.stop(IO);
        }
        for c in self.cqs.values() {
            c.cq.stop(IO);
        }
        for q in self.qps.values_mut() {
            q.posted.clear();
            q.flushed.clear();
            q.header.state = 6;
        }
        for pool in self.srqs.values_mut() {
            pool.limit.stop(IO);
            pool.posted.clear();
        }
    }
}

fn track(owner: &Owner, p: Ptr) {
    OWNERS.lock().unwrap().insert(p as usize, owner.clone());
}
fn untrack(p: Ptr) {
    OWNERS.lock().unwrap().remove(&(p as usize));
}
fn with<T>(p: Ptr, f: impl FnOnce(&Owner, &mut State) -> Result<T>) -> Result<T> {
    let owner = OWNERS
        .lock()
        .unwrap()
        .get(&(p as usize))
        .cloned()
        .ok_or(HANDLE)?;
    let mut s = owner.lock().unwrap_or_else(|e| e.into_inner());
    if s.client.is_none() {
        return Err(HANDLE);
    }
    // A heartbeat may have lost its peer between calls. A caller that
    // polls without waiting for an event must also see the dead session,
    // including when it first attempts to release a QP with posted receives.
    if !s.failed && s.client.as_ref().is_some_and(Client::is_closed) {
        s.abort();
    }
    let result = catch(|| f(&owner, &mut s));
    if matches!(result, Err(IO | PANIC)) && !s.failed {
        s.abort();
    }
    result
}

static DEVICES: [Device; 4] = [
    Device { backend: 1 },
    Device { backend: 2 },
    Device { backend: 4 },
    Device { backend: 3 },
];
fn devices() -> &'static [Device] {
    &DEVICES[..if cfg!(windows) { 4 } else { 3 }]
}
fn device(p: Ptr) -> Result<&'static Device> {
    devices().iter().find(|d| data(*d) == p).ok_or(ARG)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibv_get_device_list(count: *mut i32) -> *mut Ptr {
    call(|| {
        if !count.is_null() {
            check(count, 1)?;
        }
        let list = devices()
            .iter()
            .map(data)
            .chain([ptr::null_mut()])
            .collect::<Box<[_]>>();
        if !count.is_null() {
            // SAFETY: optional output points at one caller-owned int.
            unsafe {
                count.write(devices().len() as i32);
            }
        }
        Ok(Box::into_raw(list).cast::<Ptr>())
    })
    .unwrap_or(ptr::null_mut())
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibv_free_device_list(list: *mut Ptr) {
    if !list.is_null() {
        // SAFETY: callers return the exact NULL-terminated allocation once.
        let full = ptr::slice_from_raw_parts_mut(list, devices().len() + 1);
        unsafe {
            drop(Box::from_raw(full));
        }
    }
}

#[unsafe(no_mangle)]
extern "C" fn ibv_get_device_name(p: Ptr) -> *const c_char {
    call(|| {
        Ok(match device(p)?.backend {
            1 => c"softverbs_shm",
            2 => c"softverbs_udp",
            3 => c"softverbs_rio",
            _ => c"softverbs_tcp",
        }
        .as_ptr())
    })
    .unwrap_or(ptr::null())
}

fn open(params: &Params) -> Result<Ptr> {
    let dev = devices()
        .iter()
        .find(|d| d.backend == params.backend)
        .ok_or(ARG)?;
    let (client, peer) = params.connect()?;
    let public = Box::new(Context {
        device: data(dev),
        vectors: 1,
    });
    let address = data(&*public);
    let owner = Arc::new(Mutex::new(State {
        public,
        client: Some(client),
        peer,
        failed: false,
        legacy_notify: std::env::var_os("SOFTVERBS_IBV_LEGACY_NOTIFY").is_some_and(|x| x == "1"),
        memory: Registry::default(),
        pds: HashMap::new(),
        channels: HashMap::new(),
        cqs: HashMap::new(),
        qps: HashMap::new(),
        srqs: HashMap::new(),
        mrs: HashMap::new(),
    }));
    track(&owner, address);
    Ok(address)
}

#[unsafe(no_mangle)]
extern "C" fn ibv_open_device(p: Ptr) -> Ptr {
    create(|| {
        let mut params = Params::shm(None)?;
        params.backend = device(p)?.backend;
        open(&params)
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_ibv_open_transport(params: *const Params) -> Ptr {
    // SAFETY: caller supplies one initialized transport description.
    create(|| open(&unsafe { input(params, 1, 1)? }[0]))
}

#[unsafe(no_mangle)]
extern "C" fn ibv_close_device(ctx: Ptr) -> i32 {
    op(|| {
        let (client, peer) = with(ctx, |_, s| {
            s.context(ctx)?;
            if !s.pds.is_empty()
                || !s.channels.is_empty()
                || !s.cqs.is_empty()
                || !s.qps.is_empty()
                || !s.srqs.is_empty()
                || !s.mrs.is_empty()
            {
                return Err(BUSY);
            }
            untrack(ctx);
            Ok((s.client.take().ok_or(HANDLE)?, s.peer.take()))
        })?;
        let result = client.finish().map_err(|_| IO);
        if let Some(peer) = peer {
            peer.join().map_err(|_| PANIC)?.map_err(|_| IO)?;
        }
        result.map(|_| ())
    })
}

#[unsafe(no_mangle)]
extern "C" fn ibv_alloc_pd(ctx: Ptr) -> Ptr {
    create(|| {
        with(ctx, |owner, s| {
            s.context(ctx)?;
            s.live()?;
            if s.pds.len() >= 256 {
                return Err(FULL);
            }
            let header = Box::new(Pd {
                context: ctx,
                handle: num()?,
            });
            let addr = data(&*header);
            s.pds.insert(addr as usize, header);
            track(owner, addr);
            Ok(addr)
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn ibv_dealloc_pd(pd: Ptr) -> i32 {
    op(|| {
        with(pd, |_, s| {
            if s.mrs.values().any(|r| r.header.pd == pd)
                || s.qps.values().any(|q| q.header.pd == pd)
                || s.srqs.values().any(|q| q.header.pd == pd)
            {
                return Err(BUSY);
            }
            let _keep = s.pds.remove(&(pd as usize)).ok_or(HANDLE)?;
            untrack(pd);
            Ok(())
        })
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibv_reg_mr(pd: Ptr, addr: Ptr, length: usize, access: i32) -> Ptr {
    create(|| {
        with(pd, |owner, s| {
            let context = s.pds.get(&(pd as usize)).ok_or(HANDLE)?.context;
            s.live()?;
            if !(1..=MAX_MR).contains(&length)
                || access & !15 != 0
                || (access & (2 | 8) != 0 && access & 1 == 0)
            {
                return Err(ARG);
            }
            check(addr.cast::<u8>(), length)?;
            let header = Box::new(Mr {
                context,
                pd,
                addr,
                length,
                handle: num()?,
                lkey: num()?,
                rkey: num()?,
            });
            let handle = data(&*header);
            // The internal copies need both directions for synchronization.
            // The user-visible local and remote keys are separately checked.
            let local = s
                .memory
                .register(length as u32, Access::LOCAL_WRITE)
                .map_err(|e| e as i32)?;
            let peer = match s
                .client
                .as_ref()
                .ok_or(HANDLE)?
                .register(length as u32, Access::ALL)
            {
                Ok(peer) => peer.rkey,
                Err(e) => {
                    let _ = s.memory.deregister(local);
                    return Err(fault(e));
                }
            };
            s.mrs.insert(
                handle as usize,
                Region {
                    header,
                    access: access as u32,
                    local,
                    peer,
                },
            );
            track(owner, handle);
            Ok(handle)
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn ibv_dereg_mr(mr: Ptr) -> i32 {
    op(|| {
        with(mr, |_, s| {
            let r = s.mrs.get(&(mr as usize)).ok_or(HANDLE)?;
            if !s.failed {
                s.live()?.deregister(r.peer).map_err(fault)?;
            }
            s.memory.deregister(r.local).map_err(|v| v as i32)?;
            let _keep = s.mrs.remove(&(mr as usize)).unwrap();
            untrack(mr);
            Ok(())
        })
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibv_create_qp(pd: Ptr, init: *const Init) -> Ptr {
    create(|| {
        with(pd, |owner, s| {
            // SAFETY: descriptor and all non-reserved fields are initialized.
            let a = &unsafe { input(init, 1, 1)? }[0];
            let context = s.pds.get(&(pd as usize)).ok_or(HANDLE)?.context;
            let srq = (!a.srq.is_null()).then_some(a.srq as usize);
            let remote = srq
                .map(|k| {
                    let pool = s.srqs.get(&k).ok_or(HANDLE)?;
                    if pool.header.pd != pd {
                        return Err(ARG);
                    }
                    Ok(pool.remote)
                })
                .transpose()?;
            if a.kind != 2
                || a.cap.inline != 0
                || a.cap.send > DEPTH as u32
                || a.cap.recv > DEPTH as u32
                || a.cap.send_sge > MAX_SGE as u32
                || a.cap.recv_sge > MAX_SGE as u32
                || (srq.is_none() && a.cap.send == 0 && a.cap.recv == 0)
                || (a.cap.send > 0 && a.cap.send_sge == 0)
                || (srq.is_none() && a.cap.recv > 0 && a.cap.recv_sge == 0)
                || !s.cqs.contains_key(&(a.tx as usize))
                || !s.cqs.contains_key(&(a.rx as usize))
            {
                return Err(ARG);
            }
            let number = num()?;
            let header = Box::new(QpHeader {
                context,
                user: a.user,
                pd,
                tx: a.tx,
                rx: a.rx,
                handle: number,
                num: number,
                state: 3,
                kind: 2,
            });
            let addr = data(&*header);
            let client = s.live()?;
            let queue = match remote {
                Some(id) => client.open_srq(id),
                None => client.open(),
            }
            .map_err(fault)?;
            s.qps.insert(
                addr as usize,
                Pair {
                    header,
                    cap: a.cap,
                    signal: a.sq_sig_all != 0,
                    dest: number,
                    queue,
                    srq,
                    flushed: VecDeque::new(),
                    posted: VecDeque::new(),
                },
            );
            track(owner, addr);
            Ok(addr)
        })
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibv_modify_qp(qp: Ptr, attr: *const Attr, mask: i32) -> i32 {
    const DEST: i32 = 1 << 20;
    op(|| {
        with(qp, |_, s| {
            s.live()?;
            // SAFETY: one initialized attribute record.
            let a = &unsafe { input(attr, 1, 1)? }[0];
            if mask == 0
                || mask & !(1 | DEST) != 0
                || (mask & 1 != 0 && !matches!(a.state, 0..=3 | 6))
                || (mask & DEST != 0 && !s.qps.values().any(|q| q.header.num == a.dest))
            {
                return Err(ARG);
            }
            let q = s.qps.get_mut(&(qp as usize)).ok_or(HANDLE)?;
            if mask & 1 != 0 {
                let old = q.header.state;
                if old != a.state {
                    // Older clients open in RTS and request INIT to set a destination.
                    match (old, a.state) {
                        (0..=3, 6) => {
                            if q.srq.is_none() {
                                let count = q.queue.flush_receives().map_err(fault)?;
                                if count != q.posted.len() {
                                    return Err(IO);
                                }
                                q.flushed.extend(q.posted.drain(..).map(|r| r.id));
                                q.publish_flushes(&s.cqs[&(q.header.rx as usize)].cq)?;
                            }
                        }
                        (6, 0) => {
                            if !q.flushed.is_empty()
                                || s.cqs
                                    .values()
                                    .any(|c| c.cq.contains(u64::from(q.header.num)))
                            {
                                return Err(BUSY);
                            }
                            q.dest = q.header.num;
                        }
                        (2 | 3, 1) if !q.posted.is_empty() => return Err(BUSY),
                        (0 | 2 | 3, 1) | (1, 2) | (2, 3) => {}
                        _ => return Err(ARG),
                    }
                    q.header.state = a.state;
                }
            }
            if mask & DEST != 0 {
                q.dest = a.dest;
            }
            Ok(())
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn ibv_destroy_qp(qp: Ptr) -> i32 {
    op(|| {
        with(qp, |_, s| {
            let q = s.qps.get_mut(&(qp as usize)).ok_or(HANDLE)?;
            if !s.failed {
                if !q.posted.is_empty()
                    || !q.flushed.is_empty()
                    || s.cqs
                        .values()
                        .any(|cq| cq.cq.contains(u64::from(q.header.num)))
                {
                    return Err(BUSY);
                }
                q.queue.close().map_err(fault)?;
            }
            let _keep = s.qps.remove(&(qp as usize)).unwrap();
            untrack(qp);
            Ok(())
        })
    })
}
