#!/usr/bin/env python3
"""Replay a historical Q8 trace; these are not Azure trial measurements."""
import concurrent.futures
import csv
import os
from pathlib import Path
import subprocess


ROOT = Path("outputs/azure-estimator-sensitivity-20261203").resolve()
HIST = Path("/home/jzhang/workspace/shards-issue19-followup/trace")
RATES = ("0.001", "0.005", "0.01", "0.03", "0.10")
WIDTHS = (1, 2, 4, 8)
MIB = 1024 * 1024


def replay(config):
    rate, width, seed = config
    out = ROOT / "historical-counts" / f"{rate}-{width}-{seed}.txt"
    env = dict(os.environ, LD_LIBRARY_PATH=str(ROOT))
    run = subprocess.run([str(ROOT / "historical-replay"), "--estimator",
        str(HIST / "block-trace-0"), str(out), rate, str(width * MIB),
        str(4 * 1024 * MIB), str(seed)], env=env, capture_output=True, text=True)
    if run.returncode:
        raise RuntimeError(f"{config}: {run.stderr}")
    values = [int(line) for line in out.read_text().splitlines()]
    if len(values) != 11 + (values[3] + values[2] - 1) // values[2]:
        raise RuntimeError(f"{config}: bad snapshot length")
    if sum(values[10:]) != values[5] or not values[5]:
        raise RuntimeError(f"{config}: invalid sampled counts")
    return config, values


def main():
    (ROOT / "historical-counts").mkdir(exist_ok=True)
    exact = {}
    for name in ("exact.csv", "knee.csv"):
        with (HIST / name).open() as f:
            for row in csv.DictReader(f):
                size = int(row["capacity_bytes"])
                if size >= 4 * MIB:
                    exact[size] = int(row["misses"]) / int(row["accesses"])
    configs = [(rate, width, seed) for rate in RATES for width in WIDTHS for seed in range(8)]
    with (ROOT / "historical-sweep.csv").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=["rate", "bin_mib", "seed",
            "capacity_bytes", "reference_miss_fraction", "estimated_miss_fraction",
            "absolute_error", "eligible_refs", "sampled_refs", "cap_evictions"])
        writer.writeheader()
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            for (rate, width, seed), values in pool.map(replay, configs):
                for capacity, reference in sorted(exact.items()):
                    estimate = 1 - sum(values[10:10 + capacity // values[2]]) / values[5]
                    writer.writerow({"rate": rate, "bin_mib": width, "seed": seed,
                        "capacity_bytes": capacity, "reference_miss_fraction": reference,
                        "estimated_miss_fraction": estimate, "absolute_error": abs(estimate-reference),
                        "eligible_refs": values[4], "sampled_refs": values[5],
                        "cap_evictions": values[6]})
                output.flush()


if __name__ == "__main__":
    main()
