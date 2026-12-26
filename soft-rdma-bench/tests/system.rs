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
            assert!(text.contains("p99_us="));
        }
    }
}
