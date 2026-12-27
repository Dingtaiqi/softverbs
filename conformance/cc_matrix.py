# SPDX-License-Identifier: MIT OR Apache-2.0
"""Collect each arm once and write identical measurements to JSON and CSV."""

import argparse
import csv
import json
from pathlib import Path
import subprocess


def collect(executable, backend, count, seed):
    arguments = (
        ["cc-sim", "100000", "--compare-v5"]
        if backend == "sim"
        else ["cc-net", backend, str(count)]
    )
    output = subprocess.check_output(
        [str(executable.resolve()), *arguments, "--seed", str(seed), "--metrics-json"],
        text=True,
    )
    rows = json.loads(output)["rows"]
    if len(rows) != 10:
        raise ValueError("incomplete scenario matrix")
    for a, b in zip(rows[::2], rows[1::2]):
        if (a["cc"], b["cc"]) != ("V4", "V5"):
            raise ValueError("mismatched modes")
        for key in ("seed", "completed", "scenario", *(k for k in a if k.startswith("scheduled_"))):
            if a[key] != b[key]:
                raise ValueError(f"mismatched {key}")
        for row in (a, b):
            times = [row[k] for k in ("p50_us", "p95_us", "p99_us", "p99_9_us")]
            if times != sorted(times) or row["backend"] != backend or row["seed"] != seed:
                raise ValueError("invalid report")
    return rows


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("bench", type=Path)
    cli.add_argument("output", type=Path)
    cli.add_argument("backends", nargs="+", choices=("sim", "shm", "udp", "tcp", "rio"))
    cli.add_argument("--count", type=int, default=4096)
    cli.add_argument("--seed", type=int, default=20261227)
    args = cli.parse_args()
    rows = []
    for backend in args.backends:
        rows.extend(collect(args.bench, backend, args.count, args.seed))
    args.output.mkdir(exist_ok=True, parents=True)
    with (args.output / "cc-matrix.json").open("w", encoding="utf-8") as f:
        json.dump({"sample_period_ms": 10, "rows": rows}, f, indent=2, allow_nan=False)
        f.write("\n")
    with (args.output / "cc-matrix.csv").open("w", newline="", encoding="utf-8") as f:
        table = csv.DictWriter(f, fieldnames=list(rows[0]))
        table.writeheader()
        table.writerows(rows)


if __name__ == "__main__":
    main()
