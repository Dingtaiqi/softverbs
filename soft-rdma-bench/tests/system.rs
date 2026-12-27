use std::process::Command;
fn run(args: &[&str]) -> String {
    run_with_log(args).0
}

fn run_with_log(args: &[&str]) -> (String, String) {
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
    (
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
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

#[test]
fn srd2_mixed_csv_is_per_operation_and_reports_tail_latency() {
    let backends = &[
        "shm",
        "udp",
        "tcp",
        #[cfg(windows)]
        "rio",
    ];
    for backend in backends {
        let csv = run(&["soak", backend, "128", "4097", "4"]);
        let mut rows = csv.lines();
        assert!(rows.next().unwrap().contains("p99_9_us"));
        for (op, count) in [
            ("mixed", "128"),
            ("write", "32"),
            ("read", "64"),
            ("send", "32"),
        ] {
            let cols: Vec<_> = rows.next().unwrap().split(',').collect();
            assert_eq!(cols[..6], [*backend, "soak", "4", "4097", op, count]);
            let q: Vec<f64> = cols[7..=11].iter().map(|v| v.parse().unwrap()).collect();
            assert!(q.is_sorted() && q[0] > 0.0);
        }
        assert!(rows.next().is_none());
    }
}

#[test]
fn srd2_faults_and_process_exit() {
    let (csv, log) = run_with_log(&["regress", "udp"]);
    let faults: Vec<_> = log
        .lines()
        .filter(|line| line.starts_with("faults "))
        .collect();
    assert_eq!(faults.len(), 2, "{log}");
    for (line, role) in faults.iter().zip(["peer_pid=", "parent_pid="]) {
        let pid = log
            .lines()
            .find_map(|l| l.strip_prefix(role))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap();
        assert!(
            line.starts_with(&format!("faults pid={pid} data_dropped=3 ")),
            "{log}"
        );
        assert!(
            line.contains("cumulative_ack_dropped=1 sack_dropped=1 "),
            "{log}"
        );
        let mask = line
            .split("sack_mask=0x")
            .nth(1)
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap();
        assert_ne!(u16::from_str_radix(mask, 16).unwrap(), 0);
        assert!(line.ends_with("crc_corrupted=1 control_loss=1"), "{log}");
    }
    assert!(csv.contains("udp,fault,1,1048589,mixed,8,"));
}

#[test]
fn pipeline_has_one_queue_and_true_batches_even_with_a_short_last_burst() {
    for (backend, qd) in [
        ("shm", "1"),
        ("shm", "8"),
        ("udp", "16"),
        ("tcp", "32"),
        #[cfg(windows)]
        ("rio", "32"),
    ] {
        let (csv, log) = run_with_log(&["pipeline", backend, "520", qd, "257"]);
        let mut lines = csv.lines();
        assert!(lines.next().unwrap().contains("peak_inflight"));
        for (op, n) in [
            ("mixed", 520),
            ("write", 65),
            ("read", 195),
            ("send", 65),
            ("write_imm", 65),
            ("faa", 65),
            ("cas", 65),
        ] {
            let cols: Vec<_> = lines.next().unwrap().split(',').collect();
            assert_eq!(cols[..6], [backend, "pipeline", "1", qd, qd, op]);
            assert_eq!(cols[6].parse::<usize>().unwrap(), n);
            assert_eq!(
                cols[7].parse::<usize>().unwrap(),
                65usize.div_ceil(qd.parse().unwrap()) * (n / 65)
            );
            let quantiles: Vec<f64> = cols[10..15].iter().map(|s| s.parse().unwrap()).collect();
            assert!(quantiles.is_sorted() && quantiles[0] > 0.);
            assert!(cols[15].parse::<f64>().unwrap() > 0.);
            assert_eq!(cols[17], "0");
        }
        assert!(lines.next().is_none());
        assert!(log.contains("readbacks=195 send=65 imm=65 faa=65 cas=65"));
        assert!(log.contains("resources_after="));
    }
}

#[test]
fn adaptive_wait_and_busy_poll_measure_the_same_hot_and_empty_cq() {
    let csv = run(&["idle", "20"]);
    let mut rows = csv.lines();
    assert!(rows.next().unwrap().contains("idle_cpu_pct"));
    for name in ["busy_poll", "wait_cq"] {
        let cols: Vec<_> = rows.next().unwrap().split(',').collect();
        assert_eq!(&cols[..3], &[name, "20000", "64"]);
        assert!(cols[7].parse::<f64>().unwrap() >= 20.);
        assert!(cols[9].parse::<f64>().unwrap().is_finite());
    }
}

#[test]
fn atomic_wire_loss_reorder_and_duplicate_cache_identical_results() {
    for backend in [
        "udp",
        "shm",
        "tcp",
        #[cfg(windows)]
        "rio",
    ] {
        let (out, log) = run_with_log(&["chaos", backend]);
        assert!(out.contains("request_loss=4 response_loss=4 ack_loss=4 reordered=4 duplicated=8"));
        assert!(out.contains(
            "atomic_old_values=65 cas_miss=1 immediate_cqe=1 final_word=379 operations=69"
        ));
        assert_eq!(log.matches("identical_retries=true").count(), 2);
        assert!(log.contains("remaining: (0, 0, 0, 0, 0)"));
    }
}

#[test]
fn idle_session_is_alive_before_and_after_cpu_measurement() {
    let backend = if cfg!(windows) { "rio" } else { "udp" };
    let csv = run(&["session-idle", backend, "1000"]);
    let fields: Vec<_> = csv.lines().nth(1).unwrap().split(',').collect();
    assert_eq!(fields[0], backend);
    assert!(fields[4].parse::<f64>().unwrap().is_finite());
    assert!(fields[5].parse::<u64>().unwrap() >= 2);
}

#[test]
fn sliding_submissions_check_every_credit_and_preserve_short_tails() {
    for (backend, depth) in [
        ("shm", "1"),
        ("shm", "8"),
        ("udp", "16"),
        ("tcp", "32"),
        #[cfg(windows)]
        ("rio", "32"),
    ] {
        let (csv, log) = run_with_log(&["inflight", backend, "520", depth, "2049"]);
        let qd: usize = depth.parse().unwrap();
        // Two full 256-WR submissions and one short 8-WR tail, at every QD.
        let windows = 3;
        let refills = 520 - 2 * qd - 8usize.min(qd);
        assert!(
            log.contains(&format!("credit_refills: {refills},")),
            "{log}"
        );
        assert!(
            log.contains("peak_pending: 1, peak_batch: 1, batches: 0"),
            "{log}"
        );
        assert!(
            log.contains(&format!(
                "inflight_requests: 520, inflight_windows: {windows}, peak_inflight: {qd},"
            )),
            "{log}"
        );
        let mut lines = csv.lines();
        assert!(lines.next().unwrap().contains("iterations,windows"));
        for (opcode, n) in [
            ("mixed", 520),
            ("write", 65),
            ("read", 195),
            ("send", 65),
            ("write_imm", 65),
            ("faa", 65),
            ("cas", 65),
        ] {
            let fields: Vec<_> = lines.next().unwrap().split(',').collect();
            assert_eq!(
                fields[..6],
                [backend, "inflight", "1", depth, depth, opcode]
            );
            assert_eq!(fields[6].parse::<usize>().unwrap(), n);
            assert_eq!(fields[7].parse::<usize>().unwrap(), windows);
            let len = if matches!(opcode, "cas" | "faa") {
                8
            } else {
                2049
            };
            let bytes = if opcode == "mixed" {
                65 * (2049 * 6 + 16)
            } else {
                n * len
            };
            assert_eq!(fields[8].parse::<usize>().unwrap(), bytes);
            let times: Vec<f64> = fields[10..15].iter().map(|s| s.parse().unwrap()).collect();
            assert!(times.is_sorted() && times[0] > 0.);
            assert_eq!(fields[17], "0");
        }
        assert!(lines.next().is_none());
    }
}
