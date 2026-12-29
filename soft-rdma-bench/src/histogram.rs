// SPDX-License-Identifier: MIT OR Apache-2.0
//! Exact nearest-rank tails and a compact latency distribution. Collection
//! finishes before the optional export sorts any series or opens a file.
use std::{
    fs::OpenOptions,
    io::{self, Write},
};

const HEADER: &str = "backend,mode,opcode,lower_ns,upper_ns,count,cumulative,samples,p50_us,p90_us,p95_us,p99_us,p99_9_us,p99_99_us,max_us";

/// Rank is in basis points. Call only on nonempty, sorted samples.
fn micros(sorted: &[u64], rank: usize) -> f64 {
    let index = (rank * sorted.len()).div_ceil(10_000) - 1;
    sorted[index] as f64 / 1000.0
}

pub(crate) fn tails_json(sorted: &[u64]) -> String {
    format!(
        r#""p50_us":{:.3},"p90_us":{:.3},"p95_us":{:.3},"p99_us":{:.3},"p99_9_us":{:.3},"p99_99_us":{:.3},"max_us":{:.3}"#,
        micros(sorted, 5000),
        micros(sorted, 9000),
        micros(sorted, 9500),
        micros(sorted, 9900),
        micros(sorted, 9990),
        micros(sorted, 9999),
        micros(sorted, 10000)
    )
}

// Inclusive intervals, one nanosecond through 15 ns, then eight buckets
// per power of two. Empty buckets are omitted, including zero when unused.
fn bucket(n: u64) -> (u64, u64) {
    let width = 1u64 << n.max(1).ilog2().saturating_sub(3);
    let low = n & !(width - 1);
    (low, low + (width - 1))
}

fn append(
    out: &mut impl Write,
    backend: &str,
    mode: &str,
    op: &str,
    values: &[u64],
) -> io::Result<()> {
    if values.is_empty() {
        return Ok(());
    }
    let mut samples = values.to_vec();
    samples.sort_unstable();
    let mut begin = 0;
    let n = samples.len();
    let tails = [5000, 9000, 9500, 9900, 9990, 9999, 10000]
        .map(|rank| format!("{:.3}", micros(&samples, rank)))
        .join(",");
    while begin < n {
        let (lo, hi) = bucket(samples[begin]);
        let end = begin + samples[begin..].partition_point(|value| *value <= hi);
        let count = end - begin;
        writeln!(
            out,
            "{backend},{mode},{op},{lo},{hi},{count},{end},{n},{tails}"
        )?;
        begin = end;
    }
    Ok(())
}

/// The destination "-" selects a standalone CSV stream on stdout. Refuse to
/// replace a previous measurement. No path is sent to a responder process.
pub(crate) fn write<'a>(
    path: &str,
    backend: &str,
    mode: &str,
    series: impl IntoIterator<Item = (&'a str, &'a [u64])>,
) -> io::Result<()> {
    let mut csv = Vec::new();
    writeln!(&mut csv, "{HEADER}")?;
    for (name, samples) in series {
        append(&mut csv, backend, mode, name, samples)?;
    }
    if path == "-" {
        let mut out = io::stdout().lock();
        out.write_all(&csv)?;
        out.flush()
    } else {
        let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
        file.write_all(&csv)?;
        file.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tails_are_exact_nearest_rank_including_last_two_samples() {
        let sorted = (1..=10_000).map(|i| i * 1000).collect::<Vec<_>>();
        for k in [5000, 9000, 9500, 9900, 9990, 9999, 10000] {
            assert_eq!(micros(&sorted, k), k as f64);
            assert_eq!(micros(&[987], k), 0.987);
        }
        assert_eq!(micros(&[1, 2, 9], 5000), 0.002);
        assert_eq!(micros(&[1, 2, 9], 9999), 0.009);
        assert!(tails_json(&sorted).contains(r#""p99_99_us":9999.000,"max_us":10000.000"#));
    }

    #[test]
    fn intervals_cover_zero_every_power_of_two_and_u64_max() {
        for n in (0..64)
            .flat_map(|k| [1u64 << k, (1u64 << k) - 1])
            .chain([u64::MAX])
        {
            let (lo, hi) = bucket(n);
            assert!(lo <= n && n <= hi);
            assert_eq!(bucket(lo), (lo, hi));
            assert_eq!(bucket(hi), (lo, hi));
            if hi != u64::MAX {
                assert_eq!(bucket(hi + 1).0, hi + 1);
            }
        }
        let mut out = Vec::new();
        append(
            &mut out,
            "tcp",
            "inflight",
            "faa",
            &[18, 0, 16, 17, 0, 16, 50],
        )
        .unwrap();
        let rows = String::from_utf8(out).unwrap();
        let r: Vec<_> = rows.lines().collect();
        assert_eq!(r.len(), 4);
        assert_eq!(
            r[0],
            "tcp,inflight,faa,0,0,2,2,7,0.016,0.050,0.050,0.050,0.050,0.050,0.050"
        );
        assert!(r[1].contains(",16,17,3,5,7,"));
        assert!(r[3].contains(",48,51,1,7,7,"));
    }
}
