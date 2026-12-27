//! C99 bindings for SRD2. All exported pointer contracts are documented
//! in include/softverbs.h. The ABI uses fixed-width integers, never Rust
//! enums, references, fat pointers or addresses of heap objects as handles.
#![deny(unsafe_op_in_unsafe_fn)]
mod cq;
mod events;
mod ibv;
mod metrics;
mod session;
mod srq;
#[cfg(test)]
mod tests;
mod transport;

use soft_rdma_core::{
    Access, Status,
    verbs::{DEPTH, MAX_SGE, MAX_TRANSFER},
};
use std::{
    ffi::{c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr, slice, str,
    sync::atomic::{AtomicU64, Ordering},
};

type Id = u64;
type Result<T> = std::result::Result<T, i32>;
const ARG: i32 = -1;
const HANDLE: i32 = -2;
const TIMEOUT: i32 = -3;
const IO: i32 = -4;
const PANIC: i32 = -5;
const UNSUPPORTED: i32 = -6;

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct Wr {
    wr_id: u64,
    local_mr: Id,
    local_offset: u64,
    remote_mr: Id,
    remote_offset: u64,
    compare_add: u64,
    swap: u64,
    len: u32,
    opcode: u32,
    immediate: u32,
    reserved: u32,
}

#[derive(Clone, Copy)]
#[repr(C)]
struct Sge {
    mr: Id,
    offset: u64,
    len: u32,
    reserved: u32,
}

#[derive(Clone, Copy, Debug, Default)]
#[repr(C)]
struct Wc {
    wr_id: u64,
    qp: Id,
    opcode: u32,
    status: i32,
    bytes: u32,
    flags: u32,
    immediate: u32,
    reserved: u32,
}

// Cross-compile these checks too. The standalone C program verifies every
// corresponding offsetof with the host C compiler and uses the actual DLL.
const _: () = {
    use std::mem::offset_of;
    assert!(size_of::<Id>() == 8);
    assert!(size_of::<Wr>() == 72 && size_of::<Sge>() == 24 && size_of::<Wc>() == 40);
    assert!(offset_of!(Wr, wr_id) == 0 && offset_of!(Wr, local_mr) == 8);
    assert!(offset_of!(Wr, local_offset) == 16 && offset_of!(Wr, remote_mr) == 24);
    assert!(offset_of!(Wr, remote_offset) == 32 && offset_of!(Wr, compare_add) == 40);
    assert!(offset_of!(Wr, swap) == 48 && offset_of!(Wr, len) == 56);
    assert!(offset_of!(Wr, opcode) == 60 && offset_of!(Wr, immediate) == 64);
    assert!(offset_of!(Wr, reserved) == 68);
    assert!(offset_of!(Sge, mr) == 0 && offset_of!(Sge, offset) == 8);
    assert!(offset_of!(Sge, len) == 16 && offset_of!(Sge, reserved) == 20);
    assert!(offset_of!(Wc, wr_id) == 0 && offset_of!(Wc, qp) == 8);
    assert!(offset_of!(Wc, opcode) == 16 && offset_of!(Wc, status) == 20);
    assert!(offset_of!(Wc, bytes) == 24 && offset_of!(Wc, flags) == 28);
    assert!(offset_of!(Wc, immediate) == 32 && offset_of!(Wc, reserved) == 36);
};

fn next_id() -> Result<Id> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .map_err(|_| Status::QueueFull as i32)
}

fn catch<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(payload) => {
            // A user-defined panic payload could panic again on drop.
            if let Err(second) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                std::mem::forget(second);
            }
            Err(PANIC)
        }
    }
}

fn api(f: impl FnOnce() -> Result<()>) -> i32 {
    catch(f).err().unwrap_or(0)
}

#[unsafe(no_mangle)]
extern "C" fn sv_abi_version() -> u32 {
    1
}

#[unsafe(no_mangle)]
extern "C" fn sv_strerror(code: i32) -> *const c_char {
    match code {
        0 => c"success",
        1 => c"local access error",
        2 => c"remote access error",
        3 => c"invalid state or resource in use",
        4 => c"receiver not ready",
        5 => c"invalid local length or alignment",
        6 => c"queue or resource limit reached",
        7 => c"bad opcode",
        ARG => c"invalid argument",
        HANDLE => c"invalid, closed or foreign handle",
        TIMEOUT => c"operation timed out",
        IO => c"transport failure",
        PANIC => c"internal panic",
        UNSUPPORTED => c"unsupported transport",
        _ => c"unknown status",
    }
    .as_ptr()
}

fn access(bits: u32) -> Result<Access> {
    Access::from_bits(bits).ok_or(ARG)
}

// Check shape and address arithmetic before dereferencing any caller memory.
// C must supply live, correctly sized allocations with the stated access.
fn check<T>(p: *const T, n: usize) -> Result<()> {
    let bytes = size_of::<T>().checked_mul(n).ok_or(ARG)?;
    if p.is_null()
        || !p.is_aligned()
        || bytes > isize::MAX as usize
        || p.addr().checked_add(bytes).is_none()
    {
        return Err(ARG);
    }
    Ok(())
}

unsafe fn input<'a, T>(p: *const T, n: u32, max: usize) -> Result<&'a [T]> {
    let n = n as usize;
    if !(1..=max).contains(&n) {
        return Err(ARG);
    }
    check(p, n)?;
    // SAFETY: caller provides initialized elements for the entire call.
    Ok(unsafe { slice::from_raw_parts(p, n) })
}

unsafe fn output<T>(out: *mut T, f: impl FnOnce() -> Result<T>) -> Result<()> {
    check(out, 1)?;
    let value = f()?;
    // SAFETY: one caller-owned output, possibly uninitialized.
    unsafe { out.write(value) };
    Ok(())
}

unsafe fn name<'a>(p: *const c_char, len: u32) -> Result<&'a str> {
    // SAFETY: explicit byte count, never scan for a terminator.
    let bytes = unsafe { input(p.cast::<u8>(), len, 96) }?;
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(ARG);
    }
    str::from_utf8(bytes).map_err(|_| ARG)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_open(out: *mut Id) -> i32 {
    // SAFETY: sv_open requires one writable handle.
    api(|| unsafe { output(out, || session::open(None)) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_open_shm(p: *const c_char, len: u32, out: *mut Id) -> i32 {
    // SAFETY: caller provides len name bytes and one writable handle.
    api(|| unsafe { output(out, || session::open(Some(name(p, len)?))) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_serve_shm(p: *const c_char, len: u32, bits: u32) -> i32 {
    // SAFETY: caller provides len readable name bytes.
    api(|| session::serve(unsafe { name(p, len) }?, access(bits)?))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_open_transport(params: *const transport::Params, out: *mut Id) -> i32 {
    // SAFETY: caller provides a fully initialized description and output slot.
    api(|| unsafe { output(out, || session::connect(&input(params, 1, 1)?[0])) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_serve_transport(params: *const transport::Params, bits: u32) -> i32 {
    api(|| {
        // SAFETY: copy the caller's description before the blocking call.
        let endpoint = unsafe { input(params, 1, 1)?[0] };
        endpoint.serve(access(bits)?)
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_get_metrics(ctx: Id, qp: Id, out: *mut metrics::Snapshot) -> i32 {
    // SAFETY: out holds one writable snapshot until return.
    api(|| unsafe { output(out, || session::with(ctx, |s, _| s.metrics(qp))) })
}

#[unsafe(no_mangle)]
extern "C" fn sv_close(ctx: Id) -> i32 {
    api(|| session::close(ctx))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_reg_mr(ctx: Id, len: u32, bits: u32, out: *mut Id) -> i32 {
    // SAFETY: caller provides one writable handle.
    api(|| unsafe {
        output(out, || {
            session::with(ctx, |s, _| s.register(len, access(bits)?, false))
        })
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_reg_remote_mr(ctx: Id, len: u32, bits: u32, out: *mut Id) -> i32 {
    // SAFETY: caller provides one writable handle.
    api(|| unsafe {
        output(out, || {
            session::with(ctx, |s, _| s.register(len, access(bits)?, true))
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn sv_dereg_mr(ctx: Id, mr: Id) -> i32 {
    api(|| session::with(ctx, |s, _| s.deregister(mr)))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_mr_write(
    ctx: Id,
    mr: Id,
    offset: u64,
    data: *const c_void,
    len: u32,
) -> i32 {
    api(|| {
        if len as usize > MAX_TRANSFER {
            return Err(Status::LocalLengthErr as i32);
        }
        // SAFETY: caller provides len readable bytes, or NULL for zero bytes.
        let bytes = if len == 0 {
            &[]
        } else {
            unsafe { input(data.cast(), len, MAX_TRANSFER)? }
        };
        session::with(ctx, |s, _| s.write(mr, offset, bytes))
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_mr_read(ctx: Id, mr: Id, offset: u64, data: *mut c_void, len: u32) -> i32 {
    api(|| {
        if len as usize > MAX_TRANSFER {
            return Err(Status::LocalLengthErr as i32);
        }
        let out = data.cast::<u8>();
        if len != 0 {
            check(out, len as usize)?;
        }
        let bytes = session::with(ctx, |s, _| s.read(mr, offset, len))?;
        if !bytes.is_empty() {
            // SAFETY: caller has space for len bytes, disjoint from our Vec.
            unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), out, bytes.len()) };
        }
        Ok(())
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_create_cq(ctx: Id, depth: u32, out: *mut Id) -> i32 {
    // SAFETY: caller provides one writable handle.
    api(|| unsafe { output(out, || session::with(ctx, |s, cqs| s.create_cq(cqs, depth))) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_create_comp_channel(ctx: Id, out: *mut Id) -> i32 {
    // SAFETY: one writable handle slot.
    api(|| unsafe {
        output(out, || {
            session::with(ctx, |s, resources| resources.create_channel(s))
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn sv_destroy_comp_channel(ctx: Id, channel: Id) -> i32 {
    api(|| session::with(ctx, |_, resources| resources.destroy_channel(channel)))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_create_cq_ex(
    ctx: Id,
    depth: u32,
    channel: Id,
    cookie: u64,
    out: *mut Id,
) -> i32 {
    // SAFETY: one writable handle slot. The cookie is never dereferenced.
    api(|| unsafe {
        output(out, || {
            session::with(ctx, |s, r| {
                s.create_cq_ex(r, depth, Some((channel, cookie)))
            })
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn sv_req_notify_cq(ctx: Id, cq: Id) -> i32 {
    api(|| session::cq(ctx, cq)?.binding()?.arm())
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_get_cq_event(
    ctx: Id,
    channel: Id,
    timeout_ms: u32,
    cq: *mut Id,
    cookie: *mut u64,
) -> i32 {
    api(|| {
        check(cq, 1)?;
        check(cookie, 1)?;
        if cq == cookie {
            return Err(ARG);
        }
        let (id, user) = session::channel(ctx, channel)?.get(timeout_ms)?;
        // SAFETY: two separate caller-owned output slots, written on success.
        unsafe {
            cq.write(id);
            cookie.write(user);
        }
        Ok(())
    })
}

#[unsafe(no_mangle)]
extern "C" fn sv_ack_cq_events(ctx: Id, cq: Id, count: u32) -> i32 {
    api(|| session::cq(ctx, cq)?.binding()?.ack(count))
}

#[unsafe(no_mangle)]
extern "C" fn sv_destroy_cq(ctx: Id, cq: Id) -> i32 {
    api(|| session::with(ctx, |s, cqs| s.destroy_cq(cqs, cq)))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_create_qp(ctx: Id, tx: Id, rx: Id, out: *mut Id) -> i32 {
    // SAFETY: caller provides one writable handle.
    api(|| unsafe {
        output(out, || {
            session::with(ctx, |s, cqs| s.create_qp(cqs, tx, rx))
        })
    })
}

#[unsafe(no_mangle)]
extern "C" fn sv_destroy_qp(ctx: Id, qp: Id) -> i32 {
    api(|| session::with(ctx, |s, _| s.destroy_qp(qp)))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_send(ctx: Id, qp: Id, wr: *const Wr) -> i32 {
    // SAFETY: equivalent to a one-element input batch.
    unsafe { sv_post_send_batch(ctx, qp, wr, 1) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_recv(ctx: Id, qp: Id, wr: *const Wr) -> i32 {
    // SAFETY: equivalent to a one-element input batch.
    unsafe { sv_post_recv_batch(ctx, qp, wr, 1) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_send_batch(ctx: Id, qp: Id, wrs: *const Wr, count: u32) -> i32 {
    api(|| {
        // SAFETY: caller provides count initialized WRs.
        let batch = unsafe { input(wrs, count, DEPTH)? };
        session::with(ctx, |s, _| s.send(qp, batch, None))
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_send_sliding(
    ctx: Id,
    qp: Id,
    wrs: *const Wr,
    count: u32,
    depth: u32,
) -> i32 {
    api(|| {
        if !(1..=soft_rdma_net::v2::MAX_INFLIGHT as u32).contains(&depth) {
            return Err(ARG);
        }
        // SAFETY: caller supplies count complete work requests.
        let batch = unsafe { input(wrs, count, DEPTH)? };
        session::with(ctx, |s, _| s.send_sliding(qp, batch, depth as usize))
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_recv_batch(ctx: Id, qp: Id, wrs: *const Wr, count: u32) -> i32 {
    api(|| {
        // SAFETY: caller provides count initialized WRs.
        let batch = unsafe { input(wrs, count, DEPTH)? };
        session::with(ctx, |s, _| s.recv(qp, batch))
    })
}

unsafe fn sges<'a>(list: *const Sge, count: u32) -> Result<&'a [Sge]> {
    // SAFETY: caller provides count initialized SGEs.
    let list = unsafe { input(list, count, MAX_SGE)? };
    if list.iter().any(|s| s.reserved != 0) {
        return Err(ARG);
    }
    Ok(list)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_sendv(
    ctx: Id,
    qp: Id,
    wr: *const Wr,
    list: *const Sge,
    count: u32,
) -> i32 {
    api(|| {
        // SAFETY: caller provides one WR and count initialized SGEs.
        let (wr, sg) = unsafe { (input(wr, 1, 1)?, sges(list, count)?) };
        session::with(ctx, |s, _| s.send(qp, wr, Some(sg)))
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_recvv(
    ctx: Id,
    qp: Id,
    wr_id: u64,
    list: *const Sge,
    count: u32,
) -> i32 {
    api(|| {
        // SAFETY: caller provides count initialized SGEs.
        let sg = unsafe { sges(list, count)? };
        session::with(ctx, |s, _| s.recvv(qp, wr_id, sg))
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_poll_cq(
    ctx: Id,
    cq: Id,
    out: *mut Wc,
    capacity: u32,
    count: *mut u32,
) -> i32 {
    api(|| {
        if capacity == 0 {
            return Err(ARG);
        }
        check(out, capacity as usize)?;
        check(count, 1)?;
        let batch = session::cq(ctx, cq)?.poll(capacity as usize)?;
        // SAFETY: caller provides capacity WC slots and a separate count.
        unsafe {
            ptr::copy_nonoverlapping(batch.as_ptr(), out, batch.len());
            count.write(batch.len() as u32);
        }
        Ok(())
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_wait_cq(ctx: Id, cq: Id, timeout_ms: u32, out: *mut Wc) -> i32 {
    // SAFETY: caller provides a writable WC until return.
    api(|| unsafe { output(out, || session::cq(ctx, cq)?.wait(timeout_ms)) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_create_srq(ctx: Id, depth: u32, limit: u32, out: *mut Id) -> i32 {
    // SAFETY: the output slot is live until return.
    api(|| unsafe {
        output(out, || {
            session::with(ctx, |s, r| s.create_srq(r, depth, limit))
        })
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_create_qp_srq(ctx: Id, tx: Id, rx: Id, srq: Id, out: *mut Id) -> i32 {
    // SAFETY: the output slot is live until return.
    api(|| unsafe {
        output(out, || {
            session::with(ctx, |s, r| s.create_qp_with(r, tx, rx, Some(srq)))
        })
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_srq_recv(ctx: Id, srq: Id, wr: *const Wr) -> i32 {
    api(|| {
        // SAFETY: copy the single descriptor before submission.
        let wr = unsafe { input(wr, 1, 1)?[0] };
        session::with(ctx, |s, _| s.post_srq(srq, &wr))
    })
}

#[unsafe(no_mangle)]
extern "C" fn sv_modify_srq(ctx: Id, srq: Id, limit: u32) -> i32 {
    api(|| session::with(ctx, |s, _| s.modify_srq(srq, limit)))
}

#[unsafe(no_mangle)]
extern "C" fn sv_wait_srq_event(ctx: Id, srq: Id, timeout_ms: u32) -> i32 {
    api(|| session::limit(ctx, srq)?.wait(timeout_ms))
}

#[unsafe(no_mangle)]
extern "C" fn sv_destroy_srq(ctx: Id, srq: Id) -> i32 {
    api(|| session::with(ctx, |s, r| s.destroy_srq(r, srq)))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_post_send_async(
    ctx: Id,
    qp: Id,
    wrs: *const Wr,
    count: u32,
    depth: u32,
) -> i32 {
    api(|| {
        if !(1..=soft_rdma_net::v2::MAX_INFLIGHT as u32).contains(&depth) {
            return Err(ARG);
        }
        // SAFETY: submission copies these descriptors, never their addresses.
        let batch = unsafe { input(wrs, count, DEPTH)? };
        session::submit_async(ctx, qp, batch, depth as usize)
    })
}

fn outputs<T>(out: *mut T, capacity: u32, count: *mut u32) -> Result<usize> {
    let n = capacity as usize;
    if !(1..=4096).contains(&n) {
        return Err(ARG);
    }
    check(out, n)?;
    check(count, 1)?;
    if count.addr() < out.addr() + n * size_of::<T>()
        && out.addr() < count.addr() + size_of::<u32>()
    {
        return Err(ARG);
    }
    Ok(n)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_poll_cq_batch(
    ctx: Id,
    cq: Id,
    out: *mut Wc,
    capacity: u32,
    count: *mut u32,
) -> i32 {
    api(|| {
        let n = outputs(out, capacity, count)?;
        // SAFETY: capacity writable slots are disjoint from count. MaybeUninit
        // permits output storage that has never held an initialized WC.
        let slots = unsafe { slice::from_raw_parts_mut(out.cast(), n) };
        let written = session::cq(ctx, cq)?.poll_into(slots)?;
        // SAFETY: count is a live output validated before polling.
        unsafe { count.write(written as u32) };
        Ok(())
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_wait_cq_events(
    ctx: Id,
    channel: Id,
    timeout_ms: u32,
    out: *mut events::Event,
    capacity: u32,
    count: *mut u32,
) -> i32 {
    api(|| {
        let n = outputs(out, capacity, count)?;
        let written = session::channel(ctx, channel)?.get_many(timeout_ms, n, |i, event| {
            // SAFETY: i is less than the validated caller capacity.
            unsafe { out.add(i).write(event) };
        })?;
        // SAFETY: count is a distinct live slot throughout the wait.
        unsafe { count.write(written as u32) };
        Ok(())
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn sv_get_trace_json(
    ctx: Id,
    out: *mut c_char,
    capacity: u32,
    bytes: *mut u32,
) -> i32 {
    api(|| {
        check(bytes, 1)?;
        if !out.is_null() || capacity != 0 {
            outputs(out, capacity, bytes)?;
        }
        let trace = session::trace(ctx)?;
        let n = trace.len() + 1;
        if !out.is_null() {
            if n > capacity as usize {
                return Err(Status::LocalLengthErr as i32);
            }
            // SAFETY: the caller provides capacity disjoint bytes. The JSON
            // contains only ASCII keys and numbers generated by this library.
            unsafe {
                ptr::copy_nonoverlapping(trace.as_ptr().cast::<c_char>(), out, trace.len());
                out.add(trace.len()).write(0);
            }
        }
        // SAFETY: success writes the required length including the terminator.
        unsafe { bytes.write(n as u32) };
        Ok(())
    })
}
