use super::ZeroLayout;
use std::{io, ptr::null, sync::atomic::AtomicU32, time::Duration};
use windows_sys::Win32::{
    Foundation::*,
    System::{Memory::*, Threading::*},
};

struct Handle(HANDLE);
impl Handle {
    fn new(raw: HANDLE) -> io::Result<Self> {
        if raw.is_null() {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self(raw))
        }
    }
}
impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: handles are valid and uniquely owned.
        unsafe {
            CloseHandle(self.0);
        }
    }
}
pub struct Mapping<T: ZeroLayout> {
    view: MEMORY_MAPPED_VIEW_ADDRESS,
    _layout: std::marker::PhantomData<T>,
    _section: Handle,
    events: [Handle; 2],
}

impl<T: ZeroLayout> Mapping<T> {
    pub fn map(name: &str, create: bool) -> io::Result<Self> {
        let wide = |suffix: &str| {
            format!("Local\\soft_rdma_{name}{suffix}\0")
                .encode_utf16()
                .collect::<Vec<_>>()
        };
        let map_name = wide("");
        let n = size_of::<T>();
        // SAFETY: the section and event names are NUL terminated. Handles and
        // view are owned until drop, including cleanup on partial failure.
        unsafe {
            let section = if create {
                let h = Handle::new(CreateFileMappingW(
                    INVALID_HANDLE_VALUE,
                    null(),
                    PAGE_READWRITE,
                    0,
                    n as u32,
                    map_name.as_ptr(),
                ))?;
                if GetLastError() == ERROR_ALREADY_EXISTS {
                    return Err(io::ErrorKind::AlreadyExists.into());
                }
                h
            } else {
                Handle::new(OpenFileMappingW(FILE_MAP_ALL_ACCESS, 0, map_name.as_ptr()))?
            };
            let event =
                |suffix: &str| Handle::new(CreateEventW(null(), 0, 0, wide(suffix).as_ptr()));
            let events = [event("_a")?, event("_b")?];
            let view = MapViewOfFile(section.0, FILE_MAP_ALL_ACCESS, 0, 0, n);
            if view.Value.is_null() {
                return Err(io::Error::last_os_error());
            }
            Ok(Self {
                view,
                _layout: std::marker::PhantomData,
                _section: section,
                events,
            })
        }
    }
    pub fn layout(&self) -> &T {
        // SAFETY: T is all-zero valid with no pointers or invalid enum values.
        unsafe { &*self.view.Value.cast::<T>() }
    }
    pub fn signal(&self, side: usize, _seq: &AtomicU32) {
        // SAFETY: the event handle is owned by the live mapping.
        unsafe {
            SetEvent(self.events[side].0);
        }
    }
    pub fn wait(
        &self,
        side: usize,
        _seq: &AtomicU32,
        _expected: u32,
        timeout: Duration,
    ) -> io::Result<()> {
        let millis = timeout.as_millis().clamp(1, u32::MAX as u128 - 1) as u32;
        // SAFETY: the handle remains valid until the call returns.
        match unsafe { WaitForSingleObject(self.events[side].0, millis) } {
            WAIT_OBJECT_0 | WAIT_TIMEOUT => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }
}
impl<T: ZeroLayout> Drop for Mapping<T> {
    fn drop(&mut self) {
        // SAFETY: there is exactly one unmap for the view on successful creation.
        unsafe {
            UnmapViewOfFile(self.view);
        }
    }
}
