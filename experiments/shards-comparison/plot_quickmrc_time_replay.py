#!/usr/bin/env python3
"""Plot post-fix QuickMRC and reference points over matched replay windows."""
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

ROOT = Path("outputs/quickmrc-main-57f48ab1/replay")
MIB = 1024 * 1024
PHYSICAL_MIB = 111848106 / MIB


def main():
    plt.style.use("seaborn-v0_8-whitegrid")
    for bits in (0, 6):
        with (ROOT / f"historical-rate-0.01-bits-{bits}.csv").open() as f:
            rows = list(csv.DictReader(f))
        fig, axes = plt.subplots(2, 2, figsize=(12, 7.8), sharex=True, sharey=True)
        for ax, window in zip(axes.flat, (0, 3, 5, 7)):
            points = sorted(
                [r for r in rows if int(r["window"]) == window
                 and 0 < int(r["capacity_bytes"]) <= 150 * MIB
                 and int(r["references"]) > 0],
                key=lambda r: int(r["capacity_bytes"]))
            if not points:
                raise ValueError(f"No reference points for {bits}/{window}")
            quick = [r for r in points if r["supported"] == "1"]
            x = [int(r["capacity_bytes"]) / MIB for r in points]
            y = [100 * int(r["reference_misses"]) / int(r["references"]) for r in points]
            max_published_mib = int(points[0]["finite_bins"])
            if max_published_mib < 150:
                ax.axvspan(max_published_mib, 150, color="#f0f1f3", zorder=0)
            ax.plot(x, y, "--o", color="#777777", markersize=4, linewidth=1.5)
            if quick:
                qx = [int(r["capacity_bytes"]) / MIB for r in quick]
                qy = [100 * float(r["quickmrc_miss_fraction"]) for r in quick]
                ax.plot(qx, qy, "o", color="#e67e22", markersize=5)
            else:
                ax.text(.05, .2, "QuickMRC curve unavailable",
                        transform=ax.transAxes, color="#e67e22")
            ax.axvline(PHYSICAL_MIB, color="#507ca0", linestyle=":", linewidth=1.5)
            ax.set(title=f'{5 + 10*window}–{15 + 10*window} s  ·  '
                         f'{int(points[0]["references"]):,} references',
                   xlim=(0, 150), ylim=(0, 105))
        fig.supxlabel("Whole-cache capacity (MiB)", y=.075)
        fig.supylabel("Miss rate (%)", x=.025)
        shards = 1 << bits
        fig.suptitle(
            f"Post-fix QuickMRC and reference over time — {shards} shard"
            f'{"s" if shards != 1 else ""}  ·  1% sampling', fontsize=16, y=.99)
        handles = [
            Line2D([0], [0], color="#777777", linestyle="--", marker="o",
                   markersize=4, label="Reference LRU"),
            Line2D([0], [0], color="#e67e22", linestyle="none", marker="o",
                   markersize=5, label="QuickMRC sampled points"),
            Line2D([0], [0], color="#507ca0", linestyle=":",
                   label="Observation cache: 106.7 MiB"),
            Patch(facecolor="#f0f1f3", label="No published QuickMRC points"),
        ]
        fig.legend(handles=handles, loc="upper center", bbox_to_anchor=(.5, .95),
                   ncol=2, frameon=False, fontsize=9)
        fig.text(.5, .016,
                 f"Historical Q8 trace  ·  seconds after first eligible reference  ·  "
                 f"finite-hit bin granularity: {shards} MiB",
                 ha="center", fontsize=9, color="#555555")
        fig.tight_layout(rect=(.04, .09, 1, .875))
        fig.savefig(ROOT / f"quickmrc-time-{shards}-shards.png", dpi=170)
        plt.close(fig)


if __name__ == "__main__":
    main()
