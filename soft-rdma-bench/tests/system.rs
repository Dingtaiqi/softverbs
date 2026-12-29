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

fn numeric_field(text: &str, key: &str) -> u64 {
    text.split_once(&format!("\"{key}\":"))
        .unwrap()
        .1
        .split([',', '}'])
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn metrics_cover_session_peer_and_every_queue() {
    let report = run(&["--metrics-json"]);
    assert_eq!(report.lines().count(), 1);
    assert!(report.starts_with(r#"{"backend":"shm","mode":"inflight","congestion_control":true,"#));
    assert_eq!(numeric_field(&report, "iterations"), 4096);
    assert_eq!(numeric_field(&report, "credit_refills"), 4096 - 16 * 8);
    let session = report.split_once(r#""session":{"#).unwrap().1;
    let peer = report.split_once(r#""peer":{"#).unwrap().1;
    let queue = report
        .split_once(r#""qps":[{"id":1,"metrics":{"#)
        .unwrap()
        .1;
    for record in [session, peer, queue] {
        assert!(numeric_field(record, "tx_bytes") > 0);
        assert!(numeric_field(record, "rx_bytes") > 0);
        assert!(numeric_field(record, "rate_bps") > 0);
        assert!((2..=32).contains(&numeric_field(record, "cwnd")));
        assert!(numeric_field(record, "rtt_samples") > 0);
        let percentiles = ["rtt_p50_us", "rtt_p95_us", "rtt_p99_us", "rtt_p999_us"]
            .map(|field| numeric_field(record, field));
        assert!(percentiles.is_sorted() && percentiles[0] > 0);
    }
    assert_eq!(
        numeric_field(session, "tx_bytes"),
        numeric_field(peer, "rx_bytes")
    );
    assert_eq!(
        numeric_field(session, "rx_bytes"),
        numeric_field(peer, "tx_bytes")
    );
    assert!(numeric_field(queue, "tx_bytes") < numeric_field(session, "tx_bytes"));
    let soak = run(&["soak", "tcp", "64", "32", "4", "--metrics-json", "--no-cc"]);
    assert!(soak.contains(r#""congestion_control":false"#));
    assert_eq!(soak.matches(r#""metrics":{"#).count(), 4);
    assert_eq!(soak.matches(r#""cwnd":32,"#).count(), 6);
    assert_eq!(soak.matches(r#""cc_decreases":0,"#).count(), 6);
    let chaos = run(&["--metrics-json", "chaos", "udp"]);
    let peer = chaos.split_once(r#""peer":{"#).unwrap().1;
    assert!(numeric_field(peer, "atomic_replays") > 0);
    assert!(numeric_field(peer, "sack_hits") > 0);
    assert!(numeric_field(peer, "retransmits") >= 4);
    assert_eq!(numeric_field(&chaos, "final_word"), 379);
}

#[test]
fn four_mib_alternating_and_sparse_transfers_check_all_bytes() {
    // The first case spans more than 4 MiB of local source storage. It issues
    // 4 full-size data WRs, 2 short data WRs and 2 independent atomics.
    let (report, log) = run_with_log(&[
        "inflight",
        "shm",
        "8",
        "1",
        "4194304",
        "--small-bytes",
        "64",
        "--metrics-json",
    ]);
    assert_eq!(numeric_field(&report, "large_pairs"), 2);
    assert_eq!(numeric_field(&report, "small_pairs"), 1);
    assert_eq!(numeric_field(&report, "bytes"), 4 * 4194304 + 2 * 64 + 16);
    assert_eq!(numeric_field(&report, "credit_refills"), 7);
    assert!(log.contains("verified_bytes=8388688"), "{log}");

    // Periods cross submission boundaries. A reset at each list would count
    // 9 large pairs instead of 2 and alter the byte totals.
    let report = run(&[
        "inflight",
        "shm",
        "2056",
        "32",
        "65536",
        "--large-every",
        "512",
        "--small-bytes",
        "1",
        "--metrics-json",
    ]);
    assert_eq!(numeric_field(&report, "large_every"), 512);
    assert_eq!(numeric_field(&report, "large_pairs"), 2);
    assert_eq!(numeric_field(&report, "small_pairs"), 769);
    assert_eq!(
        numeric_field(&report, "bytes"),
        2 * (2 * 65536 + 769) + 257 * 16
    );
    assert_eq!(numeric_field(&report, "credit_refills"), 8 * (256 - 32));
    assert!(report.contains(r#""large_p99_9_us":"#));
    assert!(report.contains(r#""small_p99_9_us":"#));
}

#[test]
fn congestion_simulation_repeats_identically_and_reports_both_arms() {
    let args = ["cc-sim", "10000"];
    let report = run(&args);
    assert_eq!(report, run(&args));
    let mut rows = report.lines();
    assert!(
        rows.next()
            .unwrap()
            .ends_with("p99_us,p99_9_us,min_cwnd,final_cwnd")
    );
    for kind in ["loss", "reorder", "jitter", "burst", "mixed"] {
        for side in ["off", "on"] {
            let fields: Vec<_> = rows.next().unwrap().split(',').collect();
            assert_eq!(&fields[..3], &[kind, side, "10000"]);
            assert_eq!(fields.len(), 15);
            let v: Vec<f64> = fields[2..].iter().map(|s| s.parse().unwrap()).collect();
            assert!(v.iter().all(|n| n.is_finite() && *n >= 0.0));
            assert_eq!(v[1], v[3]);
            assert!((v[2] - 100.0 * v[1] / (v[0] + v[1])).abs() < 1e-7);
            assert!(v[7..=10].is_sorted());
            if side == "off" {
                assert_eq!(fields[13..], ["32", "32"]);
            }
        }
    }
    assert!(rows.next().is_none());
    let json = run(&["cc-sim", "10000", "--metrics-json"]);
    assert_eq!(json.matches(r#""congestion_control":true"#).count(), 5);
    assert_eq!(json.matches(r#""congestion_control":false"#).count(), 5);
}

#[test]
fn paired_v5_comparisons_match_seed_faults_and_quantiles() {
    let args = ["cc-sim", "20000", "--compare-v5", "--seed", "20261227"];
    let csv = run(&args);
    assert_eq!(csv, run(&args));
    for report in [csv, run(&["cc-net", "shm", "1024", "--seed", "20261227"])] {
        let mut rows = report.lines();
        assert_eq!(rows.next().unwrap().split(',').count(), 23);
        for scenario in ["loss", "reorder", "jitter", "burst", "mixed"] {
            let a: Vec<_> = rows.next().unwrap().split(',').collect();
            let b: Vec<_> = rows.next().unwrap().split(',').collect();
            assert_eq!(&a[1..4], &[scenario, "V4", "20261227"]);
            assert_eq!(&b[1..4], &[scenario, "V5", "20261227"]);
            assert_eq!(a[3..10], b[3..10]);
            assert_eq!(a[13], "0");
            for row in [&a, &b] {
                assert_eq!(row.len(), 23);
                let v: Vec<_> = row[3..].iter().map(|x| x.parse::<f64>().unwrap()).collect();
                assert!(v.iter().all(|x| x.is_finite() && *x >= 0.));
                assert!(v[14..=17].is_sorted());
                assert!((v[11] - 100. * v[9] / (v[2] + v[9])).abs() < 1e-7);
            }
        }
        assert!(rows.next().is_none());
    }
    let json = run(&[
        "cc-sim",
        "1024",
        "--compare-v5",
        "--seed",
        "8",
        "--metrics-json",
    ]);
    assert_eq!(json.matches(r#""cc":"V4""#).count(), 5);
    assert_eq!(json.matches(r#""cc":"V5""#).count(), 5);
    assert_eq!(json.matches(r#""seed":8"#).count(), 10);
}

#[test]
fn multi_qp_actual_retries_are_linearized_and_counted_once() {
    for b in [
        "shm",
        "udp",
        "tcp",
        #[cfg(windows)]
        "rio",
    ] {
        let (out, log) = run_with_log(&["atomic", b, "4", "16", "--replay", "--metrics-json"]);
        for field in [
            r#""verified":true"#,
            r#""linearized":128"#,
            r#""operations":129"#,
            r#""cas_hits":16"#,
            r#""cas_misses":48"#,
            r#""final_word":80"#,
            r#""replay_targets":8"#,
            r#""lost_updates":0"#,
            r#""duplicate_updates":0"#,
        ] {
            assert!(out.contains(field), "{out}");
        }
        assert!(!out.contains(r#""overlapping_waves":0"#));
        assert!(log.contains("atomic_faults targets=8") && log.contains("identical_replies=true"));
        assert!(log.contains("resources_after="));
    }
}

#[test]
fn histogram_series_have_sorted_exact_tails_and_match_counts() {
    for (args, samples, groups) in [
        (
            &["inflight", "shm", "256", "32", "64", "--histogram-csv", "-"][..],
            256,
            7,
        ),
        (
            &["pipeline", "tcp", "128", "8", "64", "--histogram-csv"],
            128,
            7,
        ),
        (
            &["soak", "shm", "128", "32", "2", "--histogram-csv"],
            128,
            4,
        ),
        (&["atomic", "udp", "2", "32", "--histogram-csv"], 128, 3),
        (
            &["run", "shm", "read_lat", "64", "128", "--histogram-csv"],
            4,
            1,
        ),
    ] {
        let out = run(args);
        let mut lines = out.lines();
        let header = lines.next().unwrap();
        assert!(header.ends_with("p50_us,p90_us,p95_us,p99_us,p99_9_us,p99_99_us,max_us"));
        let mut totals = std::collections::HashMap::new();
        for row in lines {
            let cols: Vec<_> = row.split(',').collect();
            assert_eq!(cols.len(), 15);
            let u = |idx: usize| cols[idx].parse::<u64>().unwrap();
            let tails: Vec<_> = cols[8..]
                .iter()
                .map(|s| s.parse::<f64>().unwrap())
                .collect();
            assert!(tails.is_sorted() && tails.iter().all(|v| v.is_finite()));
            let e = totals
                .entry(cols[2])
                .or_insert((0, None, u(7), tails.clone()));
            assert!(e.1.is_none_or(|high| high < u(3)) && u(3) <= u(4));
            assert!(u(5) > 0);
            e.0 += u(5);
            e.1 = Some(u(4));
            assert_eq!(e.0, u(6));
            assert_eq!(e.2, u(7));
            assert_eq!(e.3, tails);
        }
        assert_eq!(totals.len(), groups);
        assert_eq!(
            totals
                .get("mixed")
                .or_else(|| totals.get("read"))
                .unwrap()
                .0,
            samples
        );
        for (c, hi, n, _) in totals.values() {
            assert_eq!(n, c);
            assert!(hi.is_some());
        }
    }
}
