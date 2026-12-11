#!/usr/bin/env python3
"""Plot QuickMRC bin/rate sensitivity on one fixed set of trace cells."""
import csv
import json
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path("outputs/quickmrc-main-57f48ab1/bin-width-analysis")
RATES = ("0.001", "0.005", "0.01", "0.03", "0.10")
WIDTHS = (1, 2, 4, 8)
MIB = 1024 * 1024


def main():
    results = {}
    references = {}
    common = None
    candidate_cells = None
    for bits in (0, 6):
        for width in WIDTHS:
            for rate in RATES:
                path = ROOT / f"bits-{bits}-wholebin-{width}-rate-{rate}.csv"
                with path.open() as f:
                    rows = list(csv.DictReader(f))
                if len(rows) != 8 * 14:
                    raise ValueError(f"Unexpected record count in {path}")
                mapping = {(int(r["window"]), int(r["capacity_bytes"])): r for r in rows}
                ref = {key: (r["references"], r["reference_misses"],
                             r["start_us"], r["end_us"]) for key, r in mapping.items()}
                if bits not in references:
                    references[bits] = ref
                if ref != references[bits]:
                    raise ValueError(f"Reference or window differs in {path}")
                candidates = {key for key, row in mapping.items()
                              if key[1] >= 8 * MIB and int(row["references"]) > 0
                              and int(row["cross_boundary_timestamps"]) == 0}
                supported = {key for key in candidates if mapping[key]["supported"] == "1"}
                if candidate_cells is None:
                    candidate_cells = candidates
                elif candidates != candidate_cells:
                    raise ValueError(f"Candidate grid differs in {path}")
                common = supported if common is None else common & supported
                results[(bits, width, rate)] = mapping
    if not common:
        raise ValueError("No shared supported cells")

    scores = []
    values = {}
    for (bits, width, rate), mapping in results.items():
        errors = []
        for key in sorted(common):
            row = mapping[key]
            ref = int(row["reference_misses"]) / int(row["references"])
            errors.append(100 * abs(float(row["quickmrc_miss_fraction"]) - ref))
        mean = statistics.mean(errors)
        values[(bits, width, rate)] = mean
        scores.append({"shards": 1 << bits, "whole_cache_bin_mib": width,
                       "sampling_rate": rate, "mean_absolute_error_pp": mean,
                       "scored_cells": len(errors)})
    (ROOT / "scores.json").write_text(json.dumps(scores, indent=2))
    with (ROOT / "common-cells.csv").open("w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(["window", "capacity_bytes"])
        writer.writerows(sorted(common))
    n_windows = len({window for window, _ in common})

    plt.style.use("seaborn-v0_8-whitegrid")
    for bits in (0, 6):
        fig, axes = plt.subplots(1, 2, figsize=(13, 5))
        styles = [(1, "#2878b5", "o", "-"), (2, "#e67e22", "x", "--"),
                  (4, "#248b69", "+", ":"), (8, "#c53c3c", "s", "-.")]
        for width, color, marker, line in styles:
            axes[0].plot(range(5), [values[(bits, width, rate)] for rate in RATES],
                         label=f"{width} MiB", color=color, marker=marker,
                         linestyle=line, markersize=7, linewidth=1.7)
        axes[0].set(xticks=range(5), xticklabels=("0.1%", "0.5%", "1%", "3%", "10%"),
                    xlabel="QuickMRC sampling rate", ylabel="Subset MAE (percentage points)")
        axes[0].legend(title="Whole-cache bin")
        for rate, color, marker in (("0.001", "#2878b5", "o"),
                                    ("0.01", "#e67e22", "x"),
                                    ("0.10", "#248b69", "s")):
            axes[1].plot(range(4), [values[(bits, width, rate)] for width in WIDTHS],
                         label=f"{100*float(rate):g}%", color=color, marker=marker)
        axes[1].set(xticks=range(4), xticklabels=("1", "2", "4", "8"),
                    xlabel="Whole-cache histogram bin width (MiB)",
                    ylabel="Subset MAE (percentage points)")
        axes[1].legend(title="Sampling")
        for ax in axes:
            ax.set_ylim(bottom=0)
        fig.suptitle(f"QuickMRC — {1 << bits} shard{'s' if bits else ''} — historical Q8 trace")
        fig.text(.5, .01, f"Same {len(common)} supported window/capacity cells of "
                 f"{len(candidate_cells)} candidates; {n_windows}/8 windows. "
                 "Selection-limited subset, not full-curve MAE.",
                 ha="center", fontsize=9)
        fig.tight_layout(rect=(0, .05, 1, .94))
        fig.savefig(ROOT / f"quickmrc-sensitivity-{1 << bits}-shards.png", dpi=170)
        plt.close(fig)
    print(f"common cells: {len(common)}/{len(candidate_cells)}; windows: {n_windows}/8")


if __name__ == "__main__":
    main()
