// SPDX-License-Identifier: MIT OR Apache-2.0
//! The CLI publishes structured snapshots only on stdout. Child diagnostics,
//! resource accounting and verification notices continue to use stderr.
use super::*;
use v2::{Config, Metrics, simulation};

#[derive(Clone, Copy, Default)]
pub(crate) struct Options<'a> {
    pub histogram: Option<&'a str>,
    pub replay: bool,
    pub json: bool,
    pub config: Config,
    pub small: Option<usize>,
    pub large_every: Option<usize>,
}

impl<'a> Options<'a> {
    pub(crate) fn parse(args: &[&'a str]) -> io::Result<(Self, Vec<&'a str>)> {
        let mut options = Self::default();
        let mut positional = Vec::new();
        let mut words = args.iter().copied().peekable();
        while let Some(word) = words.next() {
            match word {
                "--replay" => {
                    check(!options.replay, "duplicate --replay")?;
                    options.replay = true;
                }
                "--histogram-csv" => {
                    check(options.histogram.is_none(), "duplicate --histogram-csv")?;
                    let path = words
                        .next_if(|s| {
                            !s.starts_with("--")
                                && !(positional.is_empty()
                                    && matches!(
                                        *s,
                                        "inflight"
                                            | "pipeline"
                                            | "soak"
                                            | "run"
                                            | "client"
                                            | "atomic"
                                    ))
                        })
                        .unwrap_or("-");
                    check(!path.is_empty(), "empty --histogram-csv path")?;
                    options.histogram = Some(path);
                }
                "--metrics-json" => options.json = true,
                "--no-cc" => options.config.congestion_control = false,
                "--small-bytes" => {
                    check(options.small.is_none(), "duplicate --small-bytes")?;
                    options.small = Some(parse(words.next().ok_or(io::ErrorKind::InvalidInput)?)?);
                }
                "--large-every" => {
                    check(options.large_every.is_none(), "duplicate --large-every")?;
                    let k = parse(words.next().ok_or(io::ErrorKind::InvalidInput)?)?;
                    check(
                        (2..=10_000_000).contains(&k),
                        "expected --large-every 2..10000000",
                    )?;
                    options.large_every = Some(k);
                }
                _ => positional.push(word),
            }
        }
        check(
            options.large_every.is_none() || options.small.is_some(),
            "--large-every requires --small-bytes",
        )?;
        if positional.is_empty() && (options.json || options.histogram.is_some()) {
            positional.extend(["inflight", "shm", "4096", "8", "64"]);
        }
        let cmd = positional.first().copied().unwrap_or_default();
        check(
            !options.replay || cmd == "atomic",
            "--replay requires atomic",
        )?;
        if let Some(path) = options.histogram {
            check(
                matches!(
                    cmd,
                    "inflight" | "pipeline" | "soak" | "run" | "client" | "atomic"
                ),
                "--histogram-csv requires a timed request workload",
            )?;
            check(
                path != "-" || !options.json,
                "CSV and JSON cannot both use stdout",
            )?;
            if path != "-" && std::fs::exists(path)? {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "histogram file exists",
                ));
            }
        }
        check(
            options.small.is_none() || cmd == "inflight",
            "--small-bytes requires inflight",
        )?;
        if !matches!(cmd, "inflight" | "pipeline" | "soak" | "chaos" | "atomic") {
            check(
                options.config.congestion_control,
                "--no-cc requires inflight, pipeline, soak, atomic or chaos",
            )?;
            check(
                !options.json || matches!(cmd, "cc-sim" | "cc-net"),
                "--metrics-json requires inflight, pipeline, soak, chaos, atomic, cc-net or cc-sim",
            )?;
        }
        Ok((options, positional))
    }
}

/// Called after both endpoints completed FIN and verified operation totals.
/// Queue handles are sampled at the end of the workload and before teardown.
pub(super) fn metrics(
    backend: &str,
    mode: &str,
    opts: Options<'_>,
    stats: &v2::Stats,
    peer: &str,
    queues: &[(u32, Metrics)],
    workload: &str,
) {
    let qps = queues
        .iter()
        .map(|(id, m)| format!(r#"{{"id":{id},"metrics":{}}}"#, m.to_json()))
        .collect::<Vec<_>>()
        .join(",");
    // Mode and backend names come from fixed CLI match arms. All variable
    // fields are numeric or booleans emitted by this binary or its child.
    println!(
        r#"{{"backend":"{backend}","mode":"{mode}","congestion_control":{},"operations":{},"receives":{},"credit_refills":{},"inflight_windows":{},"session":{},"peer":{peer},"qps":[{qps}],"workload":{{{workload}}}}}"#,
        opts.config.congestion_control,
        stats.operations,
        stats.receives,
        stats.credit_refills,
        stats.inflight_windows,
        stats.metrics.to_json()
    );
}

pub(crate) fn simulate(args: &[&str], json: bool) -> io::Result<()> {
    let count: usize = match args {
        [] => 100_000,
        [n] => parse(n)?,
        _ => return Err(io::ErrorKind::InvalidInput.into()),
    };
    check(
        (1..=10_000_000).contains(&count),
        "cc-sim takes 1..10000000 messages",
    )?;
    let mut rows = Vec::with_capacity(simulation::SCENARIOS.len() * 2);
    if !json {
        println!(
            "scenario,cc,completed,retransmits,retransmit_pct,drops,reordered,throughput_mbps,throughput_cv,p50_us,p95_us,p99_us,p99_9_us,min_cwnd,final_cwnd"
        );
    }
    for scenario in simulation::SCENARIOS {
        for enabled in [false, true] {
            let r = simulation::run(scenario, enabled, count)?;
            let cc = if enabled { "on" } else { "off" };
            // Share of attempts, including retries in the denominator.
            let retry_pct =
                100.0 * r.retransmits as f64 / (r.completed as u64 + r.retransmits) as f64;
            check(
                r.completed == count
                    && r.throughput_mbps.is_finite()
                    && r.throughput_cv.is_finite(),
                "invalid simulation report",
            )?;
            if json {
                rows.push(format!(r#"{{"scenario":"{scenario}","congestion_control":{enabled},"completed":{},"retransmits":{},"retransmit_pct":{retry_pct:.8},"drops":{},"reordered":{},"throughput_mbps":{:.6},"throughput_cv":{:.8},"p50_us":{},"p95_us":{},"p99_us":{},"p99_9_us":{},"min_cwnd":{},"final_cwnd":{}}}"#,
                    r.completed,r.retransmits,r.drops,r.reordered,r.throughput_mbps,r.throughput_cv,r.p50_us,r.p95_us,r.p99_us,r.p999_us,r.min_cwnd,r.final_cwnd));
            } else {
                println!(
                    "{scenario},{cc},{},{},{retry_pct:.8},{},{},{:.6},{:.8},{},{},{},{},{},{}",
                    r.completed,
                    r.retransmits,
                    r.drops,
                    r.reordered,
                    r.throughput_mbps,
                    r.throughput_cv,
                    r.p50_us,
                    r.p95_us,
                    r.p99_us,
                    r.p999_us,
                    r.min_cwnd,
                    r.final_cwnd
                );
            }
        }
    }
    if json {
        println!(
            r#"{{"mode":"cc-sim","sample_period_ms":10,"fragment_bytes":1200,"scenarios":[{}]}}"#,
            rows.join(",")
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_mismatched_or_ambiguous_flags() {
        for bad in [
            &["idle", "--no-cc"][..],
            &["cc-sim", "--no-cc"],
            &["pipeline", "--small-bytes", "1"],
            &["inflight", "--large-every", "1024"],
            &["inflight", "--small-bytes", "64", "--large-every", "1"],
            &["inflight", "--small-bytes", "2", "--large-every", "0"],
            &["inflight", "--small-bytes", "64", "--small-bytes", "64"],
            &["chaos", "--histogram-csv"],
            &["inflight", "--histogram-csv", "-", "--metrics-json"],
            &["inflight", "--histogram-csv", "", "--metrics-json"],
            &["inflight", "--histogram-csv", "-", "--histogram-csv"],
            &["pipeline", "--replay"],
            &["atomic", "--replay", "--replay"],
            &["chaos", "--small-bytes"],
        ] {
            assert!(Options::parse(bad).is_err(), "{bad:?}");
        }
    }
}
