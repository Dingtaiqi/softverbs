// SPDX-License-Identifier: MIT OR Apache-2.0
//! Only the immutable C projections of each object are exposed to callers.
//! Rust registries, reference counts and OS handles stay private.
use std::ffi::c_void;
pub(super) type Ptr = *mut c_void;

#[repr(C)]
pub(super) struct Device {
    pub backend: u32,
}
#[repr(C)]
pub(super) struct Context {
    pub device: Ptr,
    pub vectors: i32,
}
#[repr(C)]
pub(super) struct Pd {
    pub context: Ptr,
    pub handle: u32,
}
#[repr(C)]
pub(super) struct Mr {
    pub context: Ptr,
    pub pd: Ptr,
    pub addr: Ptr,
    pub length: usize,
    pub handle: u32,
    pub lkey: u32,
    pub rkey: u32,
}
#[repr(C)]
pub(super) struct SrqHeader {
    pub context: Ptr,
    pub user: Ptr,
    pub pd: Ptr,
    pub handle: u32,
}
#[repr(C)]
pub(super) struct SrqAttr {
    pub depth: u32,
    pub sge: u32,
    pub limit: u32,
}
#[repr(C)]
pub(super) struct SrqInit {
    pub user: Ptr,
    pub attr: SrqAttr,
}
#[repr(C)]
pub(super) struct ChannelHeader {
    pub context: Ptr,
    pub fd: i32,
}
#[repr(C)]
pub(super) struct CqHeader {
    pub context: Ptr,
    pub channel: Ptr,
    pub user: Ptr,
    pub handle: u32,
    pub depth: i32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub(super) struct Cap {
    pub send: u32,
    pub recv: u32,
    pub send_sge: u32,
    pub recv_sge: u32,
    pub inline: u32,
}
#[repr(C)]
pub(super) struct Init {
    pub user: Ptr,
    pub tx: Ptr,
    pub rx: Ptr,
    pub srq: Ptr,
    pub cap: Cap,
    pub kind: i32,
    pub sq_sig_all: i32,
}
#[repr(C)]
pub(super) struct Attr {
    pub state: i32,
    pub dest: u32,
}
#[repr(C)]
pub(super) struct QpHeader {
    pub context: Ptr,
    pub user: Ptr,
    pub pd: Ptr,
    pub tx: Ptr,
    pub rx: Ptr,
    pub handle: u32,
    pub num: u32,
    pub state: i32,
    pub kind: i32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub(super) struct Segment {
    pub address: u64,
    pub length: u32,
    pub lkey: u32,
}
#[repr(C)]
pub(super) struct RecvWr {
    pub id: u64,
    pub next: *mut Self,
    pub list: *const Segment,
    pub count: i32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub(super) struct Rdma {
    pub address: u64,
    pub key: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub(super) struct Atomic {
    pub address: u64,
    pub compare_add: u64,
    pub swap: u64,
    pub key: u32,
}
#[repr(C)]
pub(super) union Target {
    pub rdma: Rdma,
    pub atomic: Atomic,
}
#[repr(C)]
pub(super) struct SendWr {
    pub id: u64,
    pub next: *mut Self,
    pub list: *const Segment,
    pub count: i32,
    pub opcode: i32,
    pub flags: u32,
    pub immediate: u32,
    pub target: Target,
}
#[repr(C)]
#[derive(Default)]
pub(super) struct Completion {
    pub id: u64,
    pub status: i32,
    pub opcode: u32,
    pub vendor: u32,
    pub bytes: u32,
    pub immediate: u32,
    pub qp: u32,
    pub source: u32,
    pub flags: u32,
    pub pkey: u16,
    pub slid: u16,
    pub sl: u8,
    pub path: u8,
}
const _: () = {
    use std::mem::offset_of;
    assert!(size_of::<Ptr>() == 8);
    assert!(size_of::<SrqHeader>() == 32 && offset_of!(SrqHeader, pd) == 16);
    assert!(size_of::<SrqInit>() == 24 && size_of::<SrqAttr>() == 12);
    assert!(size_of::<Context>() == 16 && size_of::<Pd>() == 16);
    assert!(size_of::<Mr>() == 48 && offset_of!(Mr, lkey) == 36);
    assert!(size_of::<ChannelHeader>() == 16 && size_of::<CqHeader>() == 32);
    assert!(size_of::<Cap>() == 20 && size_of::<Init>() == 64 && offset_of!(Init, kind) == 52);
    assert!(size_of::<Attr>() == 8 && size_of::<QpHeader>() == 56);
    assert!(size_of::<Segment>() == 16 && size_of::<RecvWr>() == 32);
    assert!(size_of::<SendWr>() == 72 && offset_of!(SendWr, target) == 40);
    assert!(size_of::<Completion>() == 48 && offset_of!(Completion, flags) == 36);
};
