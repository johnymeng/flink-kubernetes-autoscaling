#!/usr/bin/env python3
"""Summarize the historical QuickMRC replay without extrapolating its axis."""
import collections
import csv
import json
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path("outputs/azure-estimator-sensitivity-20261203/quickmrc-mae-v2")
RATES = ("0.001", "0.005", "0.01", "0.03", "0.10")
MIB = 1024 * 1024


def main():
    datasets = {}
    references = {}
    for bits in (0, 6):
        for rate in RATES:
            path = ROOT / f"historical-rate-{rate}-bits-{bits}.csv"
            with path.open() as f:
                rows = list(csv.DictReader(f))
            if len(rows) != 8 * 14:
                raise ValueError(f"unexpected rows in {path}")
            actual = {(int(r["window"]), int(r["capacity_bytes"])):
                      (int(r["references"]), int(r["reference_misses"]),
                       int(r["start_us"]), int(r["end_us"])) for r in rows}
            if any(int(r["cross_boundary_timestamps"]) for r in rows):
                raise ValueError(f"timestamp crossed a scoring boundary in {path}")
            if bits not in references:
                references[bits] = actual
            if actual != references[bits]:
                raise ValueError(f"reference populations differ across sampling rates: {path}")
            datasets[(bits, rate)] = rows

    summaries = []
    windows_by_config = {}
    for bits in (0, 6):
        capacities = {MIB, 2*MIB, 4*MIB} if bits == 0 else {MIB}
        for rate in RATES:
            windows = collections.defaultdict(list)
            for row in datasets[(bits, rate)]:
                if int(row["capacity_bytes"]) not in capacities:
                    continue
                if row["supported"] != "1" or not int(row["references"]):
                    raise ValueError(f"missing common-grid point: {bits}, {rate}, {row}")
                reference = int(row["reference_misses"]) / int(row["references"])
                windows[int(row["window"])].append(
                    100 * abs(float(row["quickmrc_miss_fraction"]) - reference))
            if len(windows) != 8 or any(len(v) != len(capacities) for v in windows.values()):
                raise ValueError(f"incomplete windows: {bits}, {rate}")
            means = [statistics.mean(windows[i]) for i in sorted(windows)]
            windows_by_config[(bits, rate)] = means
            summaries.append({"shards": 1 << bits, "sampling_rate": float(rate),
                "capacity_points_mib": sorted(c/MIB for c in capacities),
                "windows": len(means), "mean_error_percentage_points": statistics.mean(means),
                "window_min_percentage_points": min(means),
                "window_max_percentage_points": max(means)})
    (ROOT / "summary.json").write_text(json.dumps(summaries, indent=2))

    plt.style.use("seaborn-v0_8-whitegrid")
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.2))
    labels = ["0.1%", "0.5%", "1%", "3%", "10%"]
    for ax, bits, title in zip(axes, (0, 6), (
        "One shard: MAE at 1, 2 and 4 MiB",
        "64 shards: absolute error at published 1 MiB")):
        means = [statistics.mean(windows_by_config[(bits, rate)]) for rate in RATES]
        lows = [min(windows_by_config[(bits, rate)]) for rate in RATES]
        highs = [max(windows_by_config[(bits, rate)]) for rate in RATES]
        ax.errorbar(range(5), means, yerr=[[m-l for m,l in zip(means,lows)],
                    [h-m for h,m in zip(highs,means)]], capsize=4, marker="o",
                    color="#2878b5" if bits == 0 else "#d36b26")
        ax.set(xticks=range(5), xticklabels=labels, xlabel="QuickMRC nominal sampling rate",
               ylabel="Absolute miss-rate error (percentage points)", title=title)
        ax.set_ylim(bottom=0)
    fig.suptitle("QuickMRC versus independent capacity caches — historical Q8 trace")
    fig.text(.5, .01, "8 consecutive 10-second windows; bars = window range, not independent-trial uncertainty. "
             "64-shard axis shown as published, without correction.",
             ha="center", fontsize=8.5)
    fig.tight_layout(rect=(0,.05,1,.92))
    fig.savefig(ROOT / "quickmrc-historical-mae.png", dpi=170)
    plt.close(fig)


if __name__ == "__main__":
    main()
