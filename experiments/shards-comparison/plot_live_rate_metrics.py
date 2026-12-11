#!/usr/bin/env python3
"""Plot only observed Azure sensitivity results; QuickMRC lacks a rate sweep."""
import json
import math
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

ROOT = Path("outputs/azure-estimator-sensitivity-20261203")
RATES = ("0.1%", "0.5%", "1%", "3%", "10%")
SHARDS = (("sens-s001-01",), ("sens-s005-01",),
          ("sens-s010-01", "sens-s010-02"), ("sens-s030-01",), ("sens-s100-01",))
QUICK = ("sens-q010-01", "sens-q010-02")
METRICS = (
    ("join_records_per_second", "Join inputs / second", "sampling-join-inputs.png", 10000),
    ("taskmanager_cpu_ms_per_1000_inputs", "TM CPU ms / 1,000 join inputs",
     "sampling-cpu-per-1000.png", 60),
    ("mean_taskmanager_memory_mib", "Mean TM cgroup memory (MiB)",
     "sampling-cgroup-memory.png", 3200),
)


def render(ax, summary, metric, ylabel, ceiling):
    groups = [[summary[name][metric] for name in names] for names in SHARDS]
    means = [statistics.mean(group) for group in groups]
    quick = [summary[name][metric] for name in QUICK]
    if any(not math.isfinite(value) for group in groups for value in group + quick):
        raise ValueError("Missing or nonfinite result")
    ax.plot(range(5), means, color="#2878b5", marker="o", markersize=6, linewidth=2)
    for i, group in enumerate(groups):
        if len(group) > 1:
            for offset, value in zip((-.06, .06), group):
                ax.scatter(i + offset, value, color="#2878b5", marker="o",
                           s=33, alpha=.45, zorder=4)
    for offset, value in zip((-.06, .06), quick):
        ax.scatter(2 + offset, value, color="#e67e22", marker="D", s=45, zorder=5)
    ax.set(xticks=range(5), xticklabels=RATES, xlabel="Nominal sampling rate",
           ylabel=ylabel, ylim=(0, ceiling))
    ax.grid(axis="y", alpha=.3)
    ax.grid(axis="x", visible=False)


def main():
    summary = json.loads((ROOT / "plot-summary.json").read_text())
    plt.style.use("seaborn-v0_8-whitegrid")
    handles = [
        Line2D([0], [0], color="#2878b5", marker="o", label="SHARDS: five rates"),
        Line2D([0], [0], color="#e67e22", marker="D", linestyle="none",
               label="QuickMRC: 1% only, pre-fix"),
    ]
    fig, axes = plt.subplots(3, 1, figsize=(9.5, 10), sharex=True)
    for ax, (metric, ylabel, filename, ceiling) in zip(axes, METRICS):
        render(ax, summary, metric, ylabel, ceiling)
        single, single_ax = plt.subplots(figsize=(9, 4.8))
        render(single_ax, summary, metric, ylabel, ceiling)
        single_ax.legend(handles=handles, loc="upper left", frameon=False)
        single.suptitle("Azure Q8 fixed allocation · 60–330 s after input release", fontsize=13)
        single.text(.5, .01,
                    "QuickMRC measured only at 1%; pre-fix native build. "
                    "One run per SHARDS rate, except two at 1%.",
                    ha="center", fontsize=9, color="#555555")
        single.tight_layout(rect=(0, .04, 1, .93))
        single.savefig(ROOT / filename, dpi=170)
        plt.close(single)
    for ax in axes[:-1]:
        ax.set_xlabel("")
    fig.legend(handles=handles, loc="upper center", bbox_to_anchor=(.5, .955),
               ncol=2, frameon=False)
    fig.suptitle("Azure Q8 fixed allocation · sampling-rate observations", fontsize=15, y=.99)
    fig.text(.5, .01,
             "60–330 s · QuickMRC only at 1% and pre-fix · "
             "cgroup memory includes all container charges",
             ha="center", fontsize=9, color="#555555")
    fig.tight_layout(rect=(0, .04, 1, .91))
    fig.savefig(ROOT / "sampling-live-metrics.png", dpi=170)
    plt.close(fig)


if __name__ == "__main__":
    main()
