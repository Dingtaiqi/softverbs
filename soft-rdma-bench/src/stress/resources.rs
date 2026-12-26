//! Quiescent checks after the same process has warmed up the runtime,
//! networking, stdio and thread-local state.
use super::*;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

struct Counting;
static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static BLOCKS: AtomicUsize = AtomicUsize::new(0);

// SAFETY: identical pointer and layout contracts to System. The default
// realloc uses allocate/copy/free, so counter updates also cover resizing.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            LIVE_BYTES.fetch_add(layout.size(), Relaxed);
            BLOCKS.fetch_add(1, Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size(), Relaxed);
        BLOCKS.fetch_sub(1, Relaxed);
        unsafe { System.dealloc(p, layout) }
    }
}
#[global_allocator]
static HEAP: Counting = Counting;

#[cfg(windows)]
fn handles() -> io::Result<usize> {
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessHandleCount};
    let mut n = 0;
    // SAFETY: the current process pseudo-handle is valid for this call.
    if unsafe { GetProcessHandleCount(GetCurrentProcess(), &mut n) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(n as usize)
}
#[cfg(target_os = "linux")]
fn handles() -> io::Result<usize> {
    Ok(std::fs::read_dir("/proc/self/fd")?.count())
}

#[derive(Debug, Clone, Copy)]
struct Snapshot {
    handles: usize,
    blocks: usize,
    bytes: usize,
}
fn snapshot() -> io::Result<Snapshot> {
    released()?;
    Ok(Snapshot {
        handles: handles()?,
        blocks: BLOCKS.load(Relaxed),
        bytes: LIVE_BYTES.load(Relaxed),
    })
}

pub fn released() -> io::Result<()> {
    check(
        soft_rdma_shm::Channel::live_mappings() == 0,
        "live SHM mappings",
    )?;
    #[cfg(windows)]
    check(
        soft_rdma_net::rio::resources() == (0, 0, 0),
        "live RIO registration, CQ or quarantine",
    )?;
    Ok(())
}

pub fn measure(action: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    let _ = std::io::stdout();
    let before = snapshot()?;
    action()?;
    let start = Instant::now();
    loop {
        let after = snapshot()?;
        let ok = after.handles <= before.handles
            && after.blocks <= before.blocks
            && after.bytes <= before.bytes;
        if ok || start.elapsed() > Duration::from_secs(1) {
            eprintln!(
                "resources_before={before:?} resources_after={after:?} shm_live=0 rio_registrations=0 rio_cq=0 rio_quarantine=0"
            );
            return check(ok, "resource growth after teardown");
        }
        thread::sleep(Duration::from_millis(20));
    }
}
