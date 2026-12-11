#!/usr/bin/env python3
"""Show per-capacity replay errors and the 64-shard 1 MiB comparison."""
import json
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from analyze_main_quickmrc import MIB, NEW, OLD, RATES, read, window_errors


def main():
    data = {}
    for rate in RATES:
        for bits in (0, 6):
            name = f"historical-rate-{rate}-bits-{bits}.csv"
            before, after = read(OLD / name), read(NEW / name)
            key = lambda row: (
                row["window"], row["capacity_bytes"], row["references"],
                row["reference_misses"], row["start_us"], row["end_us"])
            if len(before) != len(after) or any(key(a) != key(b) for a, b in zip(before, after)):
                raise ValueError("Before/after references differ: " + name)
            data[(rate, bits, "before")] = before
            data[(rate, bits, "after")] = after

    results = []
    series = {}
    for bits, label, capacities in (
        (0, "after", (1, 2, 4)),
        (6, "before", (1,)),
        (6, "after", (1,)),
    ):
        for cap in capacities:
            values = []
            for rate in RATES:
                windows = window_errors(data[(rate, bits, label)], {cap * MIB})
                if len(windows) != 8:
                    raise ValueError(f"Missing supported window: {rate}, {bits}, {label}, {cap}")
                mean = statistics.mean(windows.values())
                values.append(mean)
                results.append({"sampling_rate": float(rate), "shards": 1 << bits,
                                "version": label, "capacity_mib": cap,
                                "mean_absolute_error_pp": mean, "windows": len(windows)})
            series[(bits, label, cap)] = values
    (NEW / "capacity-detail-summary.json").write_text(json.dumps(results, indent=2))

    plt.style.use("seaborn-v0_8-whitegrid")
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    for cap, color in ((1, "#2878b5"), (2, "#e67e22"), (4, "#228b68")):
        axes[0].plot(range(5), series[(0, "after", cap)], marker="o",
                     color=color, label=f"{cap} MiB")
    for label, color, marker in (("before", "#e67e22", "x"),
                                  ("after", "#2878b5", "o")):
        axes[1].plot(range(5), series[(6, label, 1)], marker=marker, color=color,
                     label=label, linestyle="--" if label == "before" else "-")
    labels = ("0.1%", "0.5%", "1%", "3%", "10%")
    for ax in axes:
        ax.set(xticks=range(5), xticklabels=labels, xlabel="QuickMRC nominal sampling rate",
               ylabel="Mean absolute miss-rate error (percentage points)")
        ax.set_ylim(bottom=0)
        ax.legend()
    axes[0].set_title("One shard: after fix, each capacity")
    axes[1].set_title("64 shards: 1 MiB, before vs. after")
    fig.suptitle("QuickMRC errors on the same historical Q8 trace")
    fig.text(.5, .01, "Each point averages eight dependent 10-second windows. "
             "64-shard after: first finite-hit boundary is 64 MiB; 1 MiB is unresolved.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, .05, 1, .94))
    fig.savefig(NEW / "quickmrc-capacity-details.png", dpi=170)
    plt.close(fig)


if __name__ == "__main__":
    main()
