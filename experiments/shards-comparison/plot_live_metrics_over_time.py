#!/usr/bin/env python3
"""Plot existing Azure 1% trials, preserving individual repetitions."""
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

from plot_sensitivity import MIB, ROOT, at, delta_rate, parse_run

RUNS = (
    ("sens-s010-01", "SHARDS #1", "#2878b5", "-"),
    ("sens-s010-02", "SHARDS #2", "#2878b5", "--"),
    ("sens-q010-01", "QuickMRC #1", "#e67e22", "-"),
    ("sens-q010-02", "QuickMRC #2", "#e67e22", "--"),
)


def cpu_per_input(rows, cgroups, window=26):
    points = []
    for row in rows:
        if "join" not in row or not 0 <= row["t"] <= 360:
            continue
        prior = at([r for r in rows if 0 <= r["t"] < row["t"]],
                   row["t"] - window, "join", 7)
        if not prior or row.get("attempt") != prior.get("attempt"):
            continue
        records = row["join"] - prior["join"]
        if records <= 0:
            continue
        a = at(cgroups, prior["t"], "usage_usec", 10)
        b = at(cgroups, row["t"], "usage_usec", 10)
        if not a or not b or a["uid"] != b["uid"] or b["usage_usec"] < a["usage_usec"]:
            continue
        # microseconds / record is numerically milliseconds / 1,000 records.
        points.append((row["t"], (b["usage_usec"] - a["usage_usec"]) / records))
    return points


def segmented(points, max_gap=20):
    x, y = [], []
    for t, value in sorted(points):
        if not math.isfinite(value):
            continue
        if x and t - x[-1] > max_gap:
            x.append(float("nan"))
            y.append(float("nan"))
        x.append(t)
        y.append(value)
    return x, y


def plot_panel(ax, metric, datasets):
    for name, label, color, style in RUNS:
        rows, cgroups = datasets[name]
        if metric == "join":
            points = delta_rate([r for r in rows if r["t"] >= 0], "join")
        elif metric == "cpu":
            points = cpu_per_input(rows, cgroups)
        else:
            points = [(row["t"], row["memory.current"] / MIB)
                      for row in cgroups if 0 <= row["t"] <= 360 and "memory.current" in row]
        x, y = segmented(points)
        ax.plot(x, y, color=color, linestyle=style, linewidth=1.5,
                alpha=.9 if style == "-" else .65, label=label)
    ax.set_xlim(0, 360)
    ax.grid(axis="x", alpha=.15)
    ax.grid(axis="y", alpha=.3)
    ax.set_ylim(bottom=0)
    ax.set_ylabel({"join": "Join inputs / s",
                   "cpu": "TM CPU ms /\n1,000 join inputs",
                   "memory": "TM cgroup\nmemory (MiB)"}[metric])


def main():
    plt.style.use("seaborn-v0_8-whitegrid")
    datasets = {name: parse_run(name) for name, _, _, _ in RUNS}
    handles = [Line2D([0], [0], color=color, linestyle=style, label=label)
               for _, label, color, style in RUNS]
    fig, axes = plt.subplots(3, 1, figsize=(11, 9.5), sharex=True)
    for ax, metric in zip(axes, ("join", "cpu", "memory")):
        plot_panel(ax, metric, datasets)
    axes[-1].set_xlabel("Seconds since input release")
    fig.legend(handles=handles, loc="upper center", bbox_to_anchor=(.5, .94),
               ncol=4, frameon=False, fontsize=9)
    fig.suptitle("Azure Q8 at 1% sampling · individual fixed-allocation runs",
                 fontsize=15, y=.99)
    fig.text(.5, .01,
             "QuickMRC pre-fix · rates/CPU: ~26 s counter deltas, first window omitted · "
             "cgroup memory includes all container charges",
             ha="center", fontsize=9, color="#555555")
    fig.tight_layout(rect=(0, .04, 1, .90))
    fig.savefig(ROOT / "sampling-1pct-metrics-over-time.png", dpi=170)
    plt.close(fig)

    for metric, filename in (
        ("join", "sampling-1pct-join-over-time.png"),
        ("cpu", "sampling-1pct-cpu-over-time.png"),
        ("memory", "sampling-1pct-memory-over-time.png"),
    ):
        fig, ax = plt.subplots(figsize=(10, 4.8))
        plot_panel(ax, metric, datasets)
        ax.set_xlabel("Seconds since input release")
        ax.legend(handles=handles, loc="upper center", ncol=4, frameon=False, fontsize=9)
        fig.suptitle("Azure Q8 at 1% sampling · fixed allocation · QuickMRC pre-fix",
                     fontsize=13)
        fig.tight_layout(rect=(0, 0, 1, .93))
        fig.savefig(ROOT / filename, dpi=170)
        plt.close(fig)


if __name__ == "__main__":
    main()
