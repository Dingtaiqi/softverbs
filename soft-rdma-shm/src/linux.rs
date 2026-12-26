use super::ZeroLayout;
use std::{
    ffi::CString,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    ptr::NonNull,
    sync::atomic::AtomicU32,
    time::Duration,
};

struct Name {
    path: CString,
    unlink_on_drop: bool,
}
impl Drop for Name {
    fn drop(&mut self) {
        if self.unlink_on_drop {
            // SAFETY: path is NUL terminated and this guard owns cleanup.
            unsafe {
                libc::shm_unlink(self.path.as_ptr());
            }
        }
    }
}

pub struct Mapping<T: ZeroLayout> {
    ptr: NonNull<T>,
    name: Name,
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
            let name = Name {
                path,
                unlink_on_drop: create,
            };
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
                name,
            })
        }
    }
    /// SRD2 only. The first endpoint to close takes responsibility for
    /// the name, even if the other process exited without running Drop.
    pub(super) fn set_unlink_on_drop(&mut self, owner: bool) {
        self.name.unlink_on_drop = owner;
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

#[cfg(test)]
mod tests {
    use crate::Channel;
    use soft_rdma_core::verbs::Transport;
    use std::{
        io,
        os::unix::process::ExitStatusExt,
        process::{self, Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn either_endpoint_can_close_first_without_unlinking_a_new_session() -> io::Result<()> {
        let name = format!("reuse_{}", process::id());
        for creator_first in [true, false] {
            let creator = Channel::create(&name)?;
            let peer = Channel::open(&name)?;
            assert!(Channel::open(&name).is_err());
            assert!(Channel::create(&name).is_err());
            let (first, last) = if creator_first {
                (creator, peer)
            } else {
                (peer, creator)
            };
            drop(first);
            let mut next = Channel::create(&name)?;
            drop(last);
            let mut fresh = Channel::open(&name)?;
            next.transmit(b"new")?;
            let mut buf = [0; 3];
            assert_eq!(fresh.receive(&mut buf, Duration::from_secs(1))?, buf.len());
            assert_eq!(&buf, b"new");
        }
        Ok(())
    }

    #[test]
    fn survivor_reclaims_name_after_creator_sigkill() -> io::Result<()> {
        const CHILD: &str = "SOFT_RDMA_TEST_SHM_CREATOR";
        if let Ok(name) = std::env::var(CHILD) {
            let mut owner = Channel::create(&name)?;
            owner.transmit(b"ready")?;
            // Bound the helper's lifetime even if the test runner exits.
            thread::sleep(Duration::from_secs(10));
            return Err(io::Error::other("creator was never killed"));
        }
        let name = format!("kill_{}", process::id());
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "os::tests::survivor_reclaims_name_after_creator_sigkill",
            ])
            .env(CHILD, &name)
            .stdout(Stdio::null())
            .spawn()?;
        let start = Instant::now();
        let attached = loop {
            match Channel::open(&name) {
                Ok(mut ch) => {
                    let mut buf = [0; 5];
                    break ch
                        .receive(&mut buf, Duration::from_secs(2))
                        .map(|n| (ch, n, buf));
                }
                Err(e) if start.elapsed() >= Duration::from_secs(4) => break Err(e),
                Err(_) => thread::sleep(Duration::from_millis(2)),
            }
        };
        let result = child.kill();
        let status = child.wait()?;
        result?;
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        let (survivor, n, buf) = attached?;
        assert_eq!(n, buf.len());
        assert_eq!(&buf, b"ready");
        drop(survivor);
        let _new = Channel::create(&name)?;
        Ok(())
    }
}
