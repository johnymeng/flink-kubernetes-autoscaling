#!/usr/bin/env python3
"""Summarize a matched fixed-profile Q8 run and plot the recorded telemetry."""
import argparse
import csv
import json
import math
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

MIB = 2**20
COLORS = {"quickmrc": "#255c9a", "shards": "#bf5432"}


def get_metric(metrics, suffix):
    values = [v for k, v in metrics.items() if k.endswith(suffix)]
    if values and len(set(values)) == 1:
        try:
            return float(values[0])
        except ValueError:
            pass
    return math.nan


def get_offset(row, name):
    sources = [v for k, v in row.get("subtasks", {}).items() if "Custom Source:" in k]
    values = [get_metric(gauges, name) for gauges in sources]
    return sum(values) if len(values) == 2 and all(math.isfinite(v) for v in values) else math.nan


def join_vertex(row):
    for vertex in row.get("vertices", []):
        if "TumblingEventTimeWindows" in vertex["name"]:
            return vertex
    return {}


def delta(new, old):
    return new - old if new >= old else math.nan


def estimate_intervals(samples):
    series = []
    old = None
    for row in samples:
        cg = row.get("cgroup", {})
        mrc = row.get("mrc", {})
        join = join_vertex(row)
        joins_in = join.get("metrics", {}).get("read-records", -1)
        sources = [v for v in row.get("vertices", []) if "Custom Source:" in v["name"]]
        outputs = [v.get("metrics", {}).get("write-records", -1) for v in sources]
        source_out = sum(outputs) if len(outputs) == 2 and min(outputs) >= 0 else math.nan
        join_metrics = row.get("subtasks", {}).get(join.get("name"), {})
        point = {
            "elapsed_s": row["elapsed_s"],
            "job_state": row.get("job_state"),
            "offset": get_offset(row, "q8NextOffset"),
            "source_records_out": source_out,
            "offered": get_offset(row, "q8Offered"),
            "backlog": get_offset(row, "q8Backlog"),
            "join_records_in": joins_in if joins_in >= 0 else math.nan,
            "rocksdb_cache_capacity_mib": get_metric(join_metrics, "block-cache-capacity") / MIB,
            "rocksdb_cache_hits": get_metric(join_metrics, ("block_cache_hit", "block-cache-hit")),
            "rocksdb_cache_misses": get_metric(join_metrics, ("block_cache_miss", "block-cache-miss")),
            "cpu_usec": cg.get("cpu.stat", {}).get("usage_usec", math.nan),
            "memory_mib": cg.get("memory.current", math.nan) / MIB,
            "peak_mib": cg.get("memory.peak", math.nan) / MIB,
            "input_per_s": math.nan,
            "join_input_per_s": math.nan,
            "cpu_ms_per_1000_join_input": math.nan,
            "mrc_status": mrc.get("mrcStatus"),
        }
        if old and point["job_state"] == old["job_state"] == "RUNNING":
            secs = point["elapsed_s"] - old["elapsed_s"]
            source_records = delta(point["source_records_out"], old["source_records_out"])
            join_records = delta(point["join_records_in"], old["join_records_in"])
            cpu = delta(point["cpu_usec"], old["cpu_usec"])
            if secs > 0:
                point["input_per_s"] = source_records / secs
                point["join_input_per_s"] = join_records / secs
            if join_records > 0:
                point["cpu_ms_per_1000_join_input"] = cpu / join_records
        series.append(point)
        old = point
    return series


def clean(values, fallback=None):
    values = [x for x in values if math.isfinite(x)]
    return values or fallback


def median(rows, key):
    values = clean([r[key] for r in rows])
    return statistics.median(values) if values else None


def observed_miss_ratio(rows):
    observed = [row for row in rows if all(
        math.isfinite(row[key]) for key in ("rocksdb_cache_hits", "rocksdb_cache_misses")
    )]
    if len(observed) < 2:
        return None
    hits = delta(observed[-1]["rocksdb_cache_hits"], observed[0]["rocksdb_cache_hits"])
    misses = delta(observed[-1]["rocksdb_cache_misses"], observed[0]["rocksdb_cache_misses"])
    return misses / (hits + misses) if hits + misses > 0 else None


def read_curve(rows, measure_end):
    for row in reversed(rows):
        if row["elapsed_s"] > measure_end:
            continue
        response = row.get("mrc", {})
        raw_curve = response.get("scaledMrc") or []
        points = raw_curve if isinstance(raw_curve, list) else raw_curve.get("points", [])
        if response.get("mrcStatus") == "AVAILABLE" and points:
            return row["elapsed_s"], points
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--warmup", type=float, default=45)
    parser.add_argument("--end-before-finish", type=float, default=10)
    args = parser.parse_args()
    report = {}
    fig, axs = plt.subplots(3, 1, figsize=(10, 8), sharex=True, layout="constrained")
    fig.suptitle("Nexmark Q8 with the same fixed resources")
    curve_fig, (curve_ax, coverage_ax) = plt.subplots(
        2, 1, figsize=(9, 7), gridspec_kw={"height_ratios": [2.5, 1]}, layout="constrained"
    )
    coverage = []
    curves = 0
    available = []
    for p in sorted(args.folder.glob("*/samples.jsonl")):
        spec = json.loads((p.parent / "run.json").read_text())
        rows = [json.loads(line) for line in p.read_text().splitlines()]
        if not rows:
            continue
        arm = spec["arm"]
        mode, trial = arm.rsplit("-", 1)
        color = "#bf5432" if mode == "shards" and int(trial) in (2, 5) else ("#329172" if mode == "shards" else COLORS[mode])
        legend = f"{'QuickMRC 1 MiB' if mode == 'quickmrc' else ('SHARDS 1 MiB' if int(trial) in (2, 5) else 'SHARDS 4 MiB')} · run {trial}"
        line_style = "-" if int(trial) <= 2 else "-."
        end = spec["seconds"] - args.end_before_finish
        series = estimate_intervals(rows)
        with (p.parent / "series.csv").open("w", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=series[0].keys())
            writer.writeheader()
            writer.writerows(series)
        valid_window = [r for r in series if args.warmup <= r["elapsed_s"] <= end and r["job_state"] == "RUNNING"]
        progress_window = [r for r in valid_window if 1_000_000 <= r["join_records_in"] <= 2_000_000]
        info = {
            "run": spec,
            "matched_progress_sensitivity": {
                "join_counter_bounds": [1_000_000, 2_000_000],
                "samples": len(progress_window),
                "tm_cpu_ms_per_1000_join_input_median": median(
                    progress_window, "cpu_ms_per_1000_join_input"
                ),
                "tm_memory_mib_median": median(progress_window, "memory_mib"),
            },
            "measurement_window_s": [args.warmup, end],
            "window_samples": len(valid_window),
            "measurements": {
                "source_records_per_sec_median": median(valid_window, "input_per_s"),
                "join_records_per_sec_median": median(valid_window, "join_input_per_s"),
                "tm_cpu_ms_per_1000_join_input_median": median(valid_window, "cpu_ms_per_1000_join_input"),
                "tm_memory_mib_median": median(valid_window, "memory_mib"),
                "tm_cgroup_peak_mib": max(clean([r["peak_mib"] for r in series], [0])) or None,
                "rocksdb_cache_capacity_mib": median(valid_window, "rocksdb_cache_capacity_mib"),
                "rocksdb_observed_miss_fraction_all_blocks": observed_miss_ratio(valid_window),
                "available_mrc_polls": sum(r["mrc_status"] == "AVAILABLE" for r in valid_window),
                "invalid_mrc_polls": sum(r["mrc_status"] == "INVALID_HISTOGRAM" for r in valid_window),
            },
            "sample_errors": sum("error" in r for r in rows),
            "last_job_state": series[-1]["job_state"],
        }
        report[arm] = info
        coverage.append((legend, len(valid_window), info["measurements"]["available_mrc_polls"],
                         info["measurements"]["invalid_mrc_polls"]))
        for axis, key in zip(axs, ["join_input_per_s", "cpu_ms_per_1000_join_input", "memory_mib"]):
            relevant = valid_window if key == "cpu_ms_per_1000_join_input" else [
                r for r in series if 0 <= r["elapsed_s"] <= spec["seconds"]
            ]
            axis.plot([r["elapsed_s"] for r in relevant], [r[key] for r in relevant],
                      label=legend, color=color, marker=".", linestyle=line_style, alpha=.8)
        result = read_curve(rows, end)
        if result:
            elapsed, points = result
            in_window = elapsed >= args.warmup
            info["representative_curve"] = {
                "elapsed_s": elapsed, "points": len(points), "in_measurement_window": in_window,
            }
            curve_ax.plot(
                [p["cacheSizeBytes"] / MIB for p in points],
                [p["missRate"] * 100 for p in points],
                label=f"{legend} at {elapsed:.0f} s" + ("" if in_window else " (warm-up)"),
                color=color, alpha=.86,
                linestyle=line_style if in_window else "--",
            )
            curves += 1
        available.append((spec["persons_per_sec"] + spec["auctions_per_sec"], end))
    if not report:
        raise SystemExit("No complete sample files")
    for ax in axs:
        ax.axvspan(args.warmup, min(end for _, end in available), facecolor="#888888", alpha=.10)
        ax.grid(alpha=.22)
    axs[0].axhline(available[0][0], color="#444", ls="--", lw=1.0, label="offered")
    axs[0].set_ylabel("Join input records/s")
    axs[0].legend(loc="lower right")
    axs[1].set_ylabel("TM CPU ms / 1,000 join inputs")
    axs[1].set_ylim(bottom=0)
    axs[1].text(.02, .08, "CPU per record shown during the measurement window.",
                transform=axs[1].transAxes, size=9)
    axs[2].set_ylabel("TM cgroup memory (MiB)")
    axs[2].set_xlabel("Time from input release (s)")
    fig.savefig(args.folder / "q8-throughput-overhead.png", dpi=165)
    if curves:
        curve_ax.set(xscale="log", ylim=(-2, 102), title="Representative Q8 miss-rate curves",
                     xlabel="Cache size for the join (MiB)", ylabel="Estimated miss rate (%)")
        curve_ax.text(.01, .01, "QuickMRC poll intervals and SHARDS cache lifetime.",
                      transform=curve_ax.transAxes, size=9)
        capacities = {round(value, 1) for arm in report.values()
                      if (value := arm["measurements"]["rocksdb_cache_capacity_mib"]) is not None}
        if len(capacities) == 1:
            capacity = next(iter(capacities))
            curve_ax.axvline(capacity, color="#444", ls=":", lw=1.0,
                             label=f"Physical cache {capacity:.1f} MiB")
        curve_ax.grid(alpha=.22)
        curve_ax.legend(fontsize=8)
    else:
        curve_ax.axis("off")
        curve_ax.text(.5, .5, "No usable curves recorded", transform=curve_ax.transAxes, ha="center")
    names = [entry[0] for entry in coverage]
    counts = [entry[1] for entry in coverage]
    good = [entry[2] for entry in coverage]
    invalid = [entry[3] for entry in coverage]
    coverage_ax.barh(names, good, label="Available", color="#34876b")
    coverage_ax.barh(names, invalid, left=good, label="Invalid histogram", color="#c16641")
    combined = [a + b for a, b in zip(good, invalid)]
    coverage_ax.barh(names, [n - k for n, k in zip(counts, combined)],
                     left=combined, label="Other / missing", color="#a2a9af")
    coverage_ax.invert_yaxis()
    coverage_ax.set_xlabel(f"REST polls from {args.warmup:g} to {min(end for _, end in available):g} s")
    coverage_ax.legend(loc="lower center", bbox_to_anchor=(.5, 1.0), ncol=3, fontsize=8,
                       frameon=False)
    curve_fig.savefig(args.folder / "q8-miss-rate-curves.png", dpi=165)
    (args.folder / "summary.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
