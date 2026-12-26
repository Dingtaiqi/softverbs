use std::process::Command;
fn run(args: &[&str]) -> String {
    let cargo = std::path::PathBuf::from(env!("CARGO_BIN_EXE_soft-rdma-bench"));
    let local = std::env::current_exe()
        .unwrap()
        .with_file_name(format!("soft-rdma-bench{}", std::env::consts::EXE_SUFFIX));
    let output = Command::new(if cargo.is_file() { cargo } else { local })
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "args={args:?} err={}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}
#[test]
fn verify_two_process_and_network() {
    let log = run(&["verify"]);
    for item in ["single-process", "two-process", "backend=udp"] {
        assert!(log.contains(item))
    }
    #[cfg(windows)]
    assert!(log.contains("backend=rio"));
}
#[test]
fn all_benchmark_modes() {
    for backend in ["shm", "shm-copy", "tcp", "udp"] {
        for mode in ["write_lat", "read_lat", "send_lat", "write_bw"] {
            let text = run(&["run", backend, mode, "64", "8"]);
            assert!(text.contains("verified=true"));
            let fields: std::collections::HashMap<_, _> = text
                .split_whitespace()
                .map(|item| item.split_once('=').unwrap())
                .collect();
            let value = |key: &str| fields[key].parse::<f64>().unwrap();
            let [p50, p95, p99, mb, rate, bytes] =
                ["p50_us", "p95_us", "p99_us", "MB_s", "Mpps", "bytes"].map(value);
            assert!([p50, p95, p99, mb, rate].into_iter().all(f64::is_finite));
            assert!(p50 >= 0.0 && p50 <= p95 && p95 <= p99, "{text}");
            assert!(mb > 0.0 && rate > 0.0 && bytes == 64.0, "{text}");
            // MB/s and Mpps are rounded to three and six decimals respectively.
            let rounding = 0.0005 + bytes * 0.0000005 + 1e-9;
            assert!((mb - rate * bytes).abs() <= rounding, "{text}");
        }
    }
}
