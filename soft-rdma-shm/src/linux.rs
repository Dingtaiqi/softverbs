use super::ZeroLayout;
use std::{
    ffi::CString,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    ptr::NonNull,
    sync::atomic::AtomicU32,
    time::Duration,
};

struct Name(CString);
impl Drop for Name {
    fn drop(&mut self) {
        // SAFETY: only a successfully created name is owned.
        unsafe {
            libc::shm_unlink(self.0.as_ptr());
        }
    }
}

pub struct Mapping<T: ZeroLayout> {
    ptr: NonNull<T>,
    _name: Option<Name>,
}

impl<T: ZeroLayout> Mapping<T> {
    pub fn map(name: &str, create: bool) -> io::Result<Self> {
        let path = CString::new(format!("/soft_rdma_{name}"))?;
        let flags = libc::O_RDWR
            | if create {
                libc::O_CREAT | libc::O_EXCL
            } else {
                0
            };
        let n = size_of::<T>();
        // SAFETY: path is NUL terminated. Adopt the fd once and map exactly n
        // bytes. Ownership of successful mappings transfers to Mapping::drop.
        unsafe {
            let fd = libc::shm_open(path.as_ptr(), flags, 0o600);
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            let fd = OwnedFd::from_raw_fd(fd);
            let owner = create.then(|| Name(path));
            if create && libc::ftruncate(fd.as_raw_fd(), n as _) < 0 {
                return Err(io::Error::last_os_error());
            }
            let mut info = std::mem::zeroed();
            if libc::fstat(fd.as_raw_fd(), &mut info) < 0 {
                return Err(io::Error::last_os_error());
            }
            if info.st_size != n as i64 {
                return Err(io::Error::other("unexpected shm size"));
            }
            let addr = libc::mmap(
                std::ptr::null_mut(),
                n,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            );
            if addr == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            Ok(Self {
                ptr: NonNull::new(addr.cast()).expect("non-null mapping"),
                _name: owner,
            })
        }
    }
    pub fn layout(&self) -> &T {
        // SAFETY: the zero-filled layout contains only integer types, atomics,
        // and UnsafeCell. All bit patterns in the mmap are valid.
        unsafe { self.ptr.as_ref() }
    }
    pub fn signal(&self, _side: usize, seq: &AtomicU32) {
        // SAFETY: the aligned shared atomic stays mapped throughout the syscall.
        unsafe {
            libc::syscall(libc::SYS_futex, seq.as_ptr(), libc::FUTEX_WAKE, 1i32);
        }
    }
    pub fn wait(
        &self,
        _side: usize,
        seq: &AtomicU32,
        expected: u32,
        timeout: Duration,
    ) -> io::Result<()> {
        let ts = libc::timespec {
            tv_sec: timeout.as_secs() as _,
            tv_nsec: timeout.subsec_nanos() as _,
        };
        // SAFETY: the timeout and atomic remain valid for the duration of the call.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_futex,
                seq.as_ptr(),
                libc::FUTEX_WAIT,
                expected,
                &ts,
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if !matches!(
                err.raw_os_error(),
                Some(libc::EAGAIN | libc::EINTR | libc::ETIMEDOUT)
            ) {
                return Err(err);
            }
        }
        Ok(())
    }
}
impl<T: ZeroLayout> Drop for Mapping<T> {
    fn drop(&mut self) {
        // SAFETY: matching call for Mapping::map, after the final borrow.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), size_of::<T>());
        }
    }
}
