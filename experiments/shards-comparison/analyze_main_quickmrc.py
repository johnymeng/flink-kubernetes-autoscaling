#!/usr/bin/env python3
"""Compare pre- and post-rebase QuickMRC on identical historical windows."""
import collections
import csv
import json
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

OLD = Path("outputs/azure-estimator-sensitivity-20261203/quickmrc-mae-v2")
NEW = Path("outputs/quickmrc-main-57f48ab1/replay")
RATES = ("0.001", "0.005", "0.01", "0.03", "0.10")
MIB = 1024 * 1024


def read(path):
    with path.open() as source:
        return list(csv.DictReader(source))


def window_errors(rows, capacities):
    windows = collections.defaultdict(list)
    for row in rows:
        if int(row["capacity_bytes"]) not in capacities or row["supported"] != "1":
            continue
        count = int(row["references"])
        if count:
            actual = int(row["reference_misses"]) / count
            windows[int(row["window"])].append(
                100 * abs(float(row["quickmrc_miss_fraction"]) - actual))
    return {k: statistics.mean(v) for k, v in windows.items()
            if len(v) == len(capacities)}


def main():
    results = []
    series = collections.defaultdict(list)
    for bits, capacities in ((0, {MIB, 2*MIB, 4*MIB}), (6, {64*MIB})):
        for rate in RATES:
            name = f"historical-rate-{rate}-bits-{bits}.csv"
            old, new = read(OLD / name), read(NEW / name)
            key = lambda row: (row["window"], row["capacity_bytes"], row["references"],
                               row["reference_misses"], row["start_us"], row["end_us"])
            if len(old) != len(new) or any(key(a) != key(b) for a, b in zip(old, new)):
                raise ValueError("Before/after reference populations differ: " + name)
            for label, rows in (("before", old), ("after", new)):
                values = window_errors(rows, capacities)
                result = {"shard_bits": bits, "sampling_rate": float(rate),
                    "version": label, "capacity_points_bytes": sorted(capacities),
                    "windows_supported": len(values),
                    "mean_absolute_error_pp": statistics.mean(values.values()) if values else None,
                    "window_min_pp": min(values.values()) if values else None,
                    "window_max_pp": max(values.values()) if values else None}
                results.append(result)
                series[(bits, label)].append(result)
    (NEW / "comparison-summary.json").write_text(json.dumps(results, indent=2))
    plt.style.use("seaborn-v0_8-whitegrid")
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    for ax, bits, title in zip(axes, (0, 6),
        ("One shard: MAE at 1, 2, 4 MiB",
         "64 shards: absolute error at 64 MiB")):
        for label, color in (("after", "#2878b5"), ("before", "#d36b26")):
            rows = series[(bits, label)]
            points = [(i, x["mean_absolute_error_pp"]) for i, x in enumerate(rows)
                      if x["mean_absolute_error_pp"] is not None]
            if points:
                ax.plot([x for x, y in points], [y for x, y in points],
                        marker="x" if label == "before" else "o",
                        linestyle="--" if label == "before" else "-",
                        linewidth=2.0 if label == "before" else 2.5,
                        markersize=9 if label == "before" else 6,
                        label=label, color=color, zorder=4 if label == "before" else 3)
            elif label == "before":
                ax.text(.03, .92, "Before: 64 MiB unsupported in all windows",
                        transform=ax.transAxes, fontsize=9, color=color)
        ax.set(xticks=range(5), xticklabels=("0.1%", "0.5%", "1%", "3%", "10%"),
               xlabel="QuickMRC nominal sampling rate",
               ylabel="Absolute miss-rate error (percentage points)", title=title)
        ax.set_ylim(bottom=0)
        ax.legend()
    fig.suptitle("Historical Q8 trace: QuickMRC before and after origin/main")
    fig.text(.5, .01, "One-shard lines overlap; old 64-shard output did not reach 64 MiB. "
             "Eight shared windows; historical replay, not new Azure data.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, .05, 1, .94))
    fig.savefig(NEW / "quickmrc-before-after.png", dpi=170)
    plt.close(fig)


if __name__ == "__main__":
    main()
