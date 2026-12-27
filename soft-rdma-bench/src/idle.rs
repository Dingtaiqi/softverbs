//! Paired comparison on the same CQ, with the same hot data and empty interval.
use super::*;
use soft_rdma_core::{CompletionQueue, WorkCompletion};

#[cfg(target_os = "linux")]
fn thread_nanos() -> io::Result<u64> {
    std::fs::read_to_string("/proc/thread-self/schedstat")?
        .split_whitespace()
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| io::Error::other("no Linux thread runtime"))
}
#[cfg(windows)]
fn thread_nanos() -> io::Result<u64> {
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::Threading::{GetCurrentThread, GetThreadTimes},
    };
    let [mut create, mut exit, mut kernel, mut user] = [FILETIME::default(); 4];
    // SAFETY: the pseudo-handle identifies this live thread and every output
    // is a valid distinct FILETIME for the duration of the synchronous call.
    if unsafe {
        GetThreadTimes(
            GetCurrentThread(),
            &mut create,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let ticks = |t: FILETIME| (u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime);
    Ok((ticks(kernel) + ticks(user)) * 100)
}

fn spin(cq: &CompletionQueue, timeout: Duration) -> Option<WorkCompletion> {
    cq.poll().or_else(|| {
        let start = Instant::now();
        while start.elapsed() < timeout {
            std::hint::spin_loop();
            if let Some(wc) = cq.poll() {
                return Some(wc);
            }
        }
        None
    })
}

pub(super) fn measure(ms: u64) -> io::Result<()> {
    check(
        (10..=60_000).contains(&ms),
        "idle milliseconds must be 10..60000",
    )?;
    let timeout = Duration::from_millis(ms);
    const GROUP: u64 = 64;
    const GROUPS: usize = 20_000;
    let cq = CompletionQueue::new(GROUP as usize);
    let methods: [fn(&CompletionQueue, Duration) -> Option<WorkCompletion>; 2] =
        [spin, CompletionQueue::wait_cq];
    let mut samples = [Vec::with_capacity(GROUPS), Vec::with_capacity(GROUPS)];
    for round in 0..(GROUPS + 1000) {
        // Reverse order every round. Both tests exclude enqueue latency.
        for i in [round % 2, 1 - round % 2] {
            for id in 0..GROUP {
                cq.push(WorkCompletion {
                    id,
                    bytes: 8,
                    status: Status::Success,
                    opcode: Opcode::Recv,
                    immediate: None,
                })
                .map_err(status)?;
            }
            let method = std::hint::black_box(methods[i]);
            let start = Instant::now();
            for id in 0..GROUP {
                check(
                    method(&cq, timeout).map(|wc| wc.id) == Some(id),
                    "wrong CQE during hot wait",
                )?;
            }
            let elapsed = start.elapsed();
            if round >= 1000 {
                samples[i].push(elapsed.as_nanos() as u64);
            }
        }
    }
    println!(
        "method,hot_samples,group,p50_ns,p95_ns,p99_ns,max_ns,idle_wall_ms,idle_thread_ms,idle_cpu_pct"
    );
    for (i, method) in methods.into_iter().enumerate() {
        let row = &mut samples[i];
        row.sort_unstable();
        let q = |k: usize| row[(k * GROUPS).div_ceil(100) - 1] as f64 / GROUP as f64;
        let before = thread_nanos()?;
        let start = Instant::now();
        check(method(&cq, timeout).is_none(), "spurious completion")?;
        let wall = start.elapsed();
        let cpu = thread_nanos()?.saturating_sub(before) as f64 / 1e6;
        check(wall >= timeout, "early timeout")?;
        let wall_ms = wall.as_secs_f64() * 1000.;
        println!(
            "{},{GROUPS},{GROUP},{:.3},{:.3},{:.3},{:.3},{wall_ms:.3},{cpu:.3},{:.3}",
            ["busy_poll", "wait_cq"][i],
            q(50),
            q(95),
            q(99),
            q(100),
            cpu * 100. / wall_ms
        );
    }
    Ok(())
}
