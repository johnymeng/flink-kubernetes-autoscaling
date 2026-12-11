#!/usr/bin/env python3
"""Plots for the fixed-Q8 study; live and historical replay are kept separate."""
import collections
import csv
import json
import math
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


ROOT = Path("outputs/azure-estimator-sensitivity-20261203")
MIB = 1024 ** 2
RUNS = {
    "sens-s001-01": ("SHARDS 0.1%", 0.001, 4),
    "sens-s005-01": ("SHARDS 0.5%", 0.005, 4),
    "sens-s010-01": ("SHARDS 1% #1", 0.01, 4),
    "sens-s010-02": ("SHARDS 1% #2", 0.01, 4),
    "sens-s030-01": ("SHARDS 3%", 0.03, 4),
    "sens-s100-01": ("SHARDS 10%", 0.10, 4),
    "sens-s010-b1-01": ("SHARDS 1 MiB", 0.01, 1),
    "sens-s010-b2-01": ("SHARDS 2 MiB", 0.01, 2),
    "sens-s010-b8-01": ("SHARDS 8 MiB", 0.01, 8),
    "sens-q010-01": ("QuickMRC 1% #1", 0.01, 1),
    "sens-q010-02": ("QuickMRC 1% #2", 0.01, 1),
}


def metrics(sub):
    return {m["id"]: m.get("value") for m in sub.get("metrics", [])}


def value(d, key, default=math.nan):
    try:
        return float(d[key])
    except (KeyError, TypeError, ValueError):
        return default


def parse_run(name):
    path = ROOT / name
    protocol = json.loads((path / "protocol.json").read_text())
    release = protocol["release_epoch_ms"] / 1000
    data = []
    for line in (path / "samples.jsonl").open():
        row = json.loads(line)
        result = {"epoch": row["timestamp_epoch"], "t": row["timestamp_epoch"] - release}
        source_offered = 0
        source_backlog = 0
        source_count = 0
        for vertex in row.get("vertices", {}).values():
            if "Custom Source:" in vertex.get("name", ""):
                for sub in vertex.get("subtasks", []):
                    m = metrics(sub)
                    offered = [value(m, k) for k in m if k.endswith(".q8Offered")]
                    backlog = [value(m, k) for k in m if k.endswith(".q8Backlog")]
                    if len(offered) == len(backlog) == 1 and all(math.isfinite(x) for x in offered + backlog):
                        source_offered += offered[0]
                        source_backlog += backlog[0]
                        source_count += 1
            if "TumblingEventTimeWindows" not in vertex.get("name", ""):
                continue
            subs = vertex.get("subtasks", [])
            if len(subs) != 1:
                continue
            m = metrics(subs[0])
            result["attempt"] = subs[0].get("attempt")
            result["join"] = value(m, "TumblingEventTimeWindows.numRecordsIn")
            result["hits"] = value(m, "TumblingEventTimeWindows.rocksdb_block_cache_hit")
            result["misses"] = value(m, "TumblingEventTimeWindows.rocksdb_block_cache_miss")
            result["cache"] = value(m, "TumblingEventTimeWindows.window-contents.rocksdb_block-cache-usage")
            result["capacity"] = value(m, "TumblingEventTimeWindows.window-contents.rocksdb_block-cache-capacity")
            result["sst"] = value(m, "TumblingEventTimeWindows.window-contents.rocksdb_live-sst-files-size")
            result["status"] = vertex.get("a4s", {}).get("mrcStatus")
            result["curve"] = vertex.get("a4s", {}).get("scaledMrc", [])
            try:
                result["hist"] = json.loads(m["TumblingEventTimeWindows.rocksdb_stack-distance-histogram"])
            except (KeyError, TypeError, ValueError):
                pass
        if source_count == 4:
            result["offered"] = source_offered
            result["backlog"] = source_backlog
        data.append(result)
    cgroup = []
    for line in (ROOT / (name + "-cgroup.jsonl")).open():
        entry = json.loads(line)
        for pod in entry.get("pods", []):
            if pod.get("exit_code") == 0:
                vals = {}
                for text in pod["raw"].splitlines():
                    fields = text.split()
                    if len(fields) == 2:
                        try:
                            vals[fields[0]] = int(fields[1])
                        except ValueError:
                            pass
                if "usage_usec" in vals:
                    cgroup.append({"t": entry["timestamp_epoch"] - release,
                                   "uid": pod["uid"], **vals})
    return data, cgroup


def at(rows, t, key, tolerance=15):
    candidates = [r for r in rows if key in r and
                  (not isinstance(r[key], (int, float)) or math.isfinite(r[key]))]
    if not candidates:
        return None
    nearest = min(candidates, key=lambda r: abs(r["t"] - t))
    return nearest if abs(nearest["t"] - t) <= tolerance else None


def delta_rate(rows, key, window=26):
    points = []
    for row in rows:
        if key not in row or not 0 <= row["t"] <= 360:
            continue
        prior = at([r for r in rows if r["t"] < row["t"]], row["t"] - window, key, 7)
        if not prior or row.get("attempt") != prior.get("attempt"):
            continue
        d, dt = row[key] - prior[key], row["t"] - prior["t"]
        if d >= 0 and dt > 0:
            points.append((row["t"], d / dt))
    return points


def summary(name, data, cg):
    a, b = at(data, 60, "join"), at(data, 330, "join")
    ca, cb = at(cg, a["t"], "usage_usec", 12), at(cg, b["t"], "usage_usec", 12)
    if not a or not b or not ca or not cb or ca["uid"] != cb["uid"] or a.get("attempt") != b.get("attempt"):
        raise RuntimeError("Incomplete aligned counters " + name)
    records = b["join"] - a["join"]
    dt = b["t"] - a["t"]
    cpu_usec = cb["usage_usec"] - ca["usage_usec"]
    sampled = [r for r in cg if 60 <= r["t"] <= 330 and "memory.current" in r]
    states = collections.Counter(r.get("status") for r in data if 0 <= r["t"] <= 360 and "status" in r)
    output = {"run_id": name, "join_records": records, "window_seconds": dt,
            "join_records_per_second": records/dt,
            "actual_source_arrivals_per_second": (b["offered"] - a["offered"])/dt
                if "offered" in a and "offered" in b else None,
            "taskmanager_cpu_ms_per_1000_inputs": cpu_usec/records,
            "mean_taskmanager_memory_mib": statistics.mean(r["memory.current"] for r in sampled)/MIB,
            "backlog_start": a.get("backlog"), "backlog_end": b.get("backlog"),
            "curve_status_counts": dict(states)}
    ha = at([r for r in data if "shards" in r.get("hist", {})], 60, "hist")
    hb = at([r for r in data if "shards" in r.get("hist", {})], 330, "hist")
    if ha and hb:
        first, last = ha["hist"]["shards"], hb["hist"]["shards"]
        refs = last["totalRefs"] - first["totalRefs"]
        sampled_refs = last["sampledRefs"] - first["sampledRefs"]
        nanos = last["estimatorNanos"] - first["estimatorNanos"]
        output["shards"] = {"eligible_refs_delta": refs, "sampled_refs_delta": sampled_refs,
            "sampled_update_elapsed_ns_delta": nanos,
            "sampled_update_elapsed_ns_per_eligible_reference": nanos/refs if refs else None,
            "tracked_entries_at_end": last["trackedEntries"],
            "tracked_block_charge_bytes_at_end": last["trackedBytes"],
            "cap_evictions_delta": last["evictedByCap"]-first["evictedByCap"]}
    return output


def main():
    plt.style.use("seaborn-v0_8-whitegrid")
    parsed = {name: parse_run(name) for name in RUNS}
    summaries = {name: summary(name, *parsed[name]) for name in RUNS}
    (ROOT / "plot-summary.json").write_text(json.dumps(summaries, indent=2))

    # Historical trace replay: eight hash seeds on one truncated cold-start trace.
    by = collections.defaultdict(list)
    with (ROOT / "historical-sweep.csv").open() as f:
        for r in csv.DictReader(f):
            if int(r["capacity_bytes"]) >= 8*MIB:
                by[(float(r["rate"]), int(r["bin_mib"]), int(r["seed"]))].append(float(r["absolute_error"])*100)
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    rates = [0.001, 0.005, 0.01, 0.03, 0.1]
    for width in (1, 2, 4, 8):
        means = [statistics.mean(statistics.mean(by[(r, width, s)]) for s in range(8)) for r in rates]
        axes[0].plot(range(5), means, marker="o", label=f"{width} MiB bins")
        if width == 4:
            deviations = [statistics.stdev(statistics.mean(by[(r, width, s)]) for s in range(8)) for r in rates]
            axes[0].fill_between(range(5), [max(0, m-d) for m,d in zip(means,deviations)],
                                 [m+d for m,d in zip(means,deviations)], alpha=.12, color="green")
    axes[0].set(xticks=range(5), xticklabels=["0.1%", "0.5%", "1%", "3%", "10%"],
                xlabel="SHARDS sampling rate", ylabel="MRC MAE (percentage points)")
    axes[0].legend()
    for rate, label in ((0.001, "0.1%"), (0.01, "1%"), (0.10, "10%")):
        axes[1].plot((1,2,4,8), [statistics.mean(statistics.mean(by[(rate, w, s)]) for s in range(8))
                                    for w in (1,2,4,8)], marker="o", label=label)
    axes[1].set(xticks=(1,2,4,8), xlabel="Histogram bin width (MiB)", ylabel="MRC MAE (percentage points)")
    axes[1].legend(title="Sampling")
    fig.suptitle("Historical local Q8 trace replay — not the new Azure workload")
    fig.text(.5, .01, "525,915 eligible accesses; 8 hash seeds; 13 capacities ≥8 MiB; nearest lower point; shaded: 4 MiB ±1 seed SD",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, .04, 1, .95))
    fig.savefig(ROOT / "historical-mae-sweep.png", dpi=160)
    plt.close(fig)

    # Curves cannot be directly compared by history: cumulative SHARDS vs reset QuickMRC.
    fig, axes = plt.subplots(2, 2, figsize=(11, 7.5), sharex=True, sharey=True)
    for ax, target, title in zip(axes.flat, (10, 40, 180, 330),
                                 ("Early", "After first SST", "Mid-run", "Late")):
        for name, color in (("sens-s010-01", "#2878b5"), ("sens-q010-01", "#e67e22")):
            data, _ = parsed[name]
            r = at([x for x in data if x.get("status") == "AVAILABLE" and x.get("curve")],
                   target, "curve", 15)
            if not r:
                ax.text(.05, .85 if "s010" in name else .73, f"{RUNS[name][0]} unavailable",
                        transform=ax.transAxes, color=color)
                continue
            points = [(p["cacheSizeBytes"]/MIB, 100*p["missRate"]) for p in r["curve"]
                      if 0 < p["cacheSizeBytes"]/MIB <= 150]
            ax.plot([x for x,y in points], [y for x,y in points], color=color,
                    label=f'{RUNS[name][0]} (t={r["t"]:.0f}s)')
        ax.axvline(127826407/MIB, color="gray", ls="--", lw=1, label="Physical cache")
        ax.set(title=title, xlim=(0,150), ylim=(0,105), xlabel="Cache size (MiB)", ylabel="Miss rate (%)")
        ax.legend(fontsize=8)
    fig.suptitle("Azure Q8 MRC snapshots: SHARDS cumulative; QuickMRC interval/reset\n"
                 "QuickMRC curves cover only the short orange segment near the origin")
    fig.tight_layout(rect=(0,0,1,.94))
    fig.savefig(ROOT / "azure-mrc-snapshots.png", dpi=160)
    plt.close(fig)

    fig, axes = plt.subplots(3, 1, figsize=(11, 8.5), sharex=True)
    for name, color in (("sens-s010-01", "#2878b5"), ("sens-q010-01", "#e67e22")):
        data, _ = parsed[name]
        actual = []
        predictions = []
        for r in data:
            if not 0 <= r["t"] <= 360:
                continue
            if "hits" in r and "misses" in r:
                prior = at([x for x in data if x["t"] < r["t"]], r["t"] - 26, "hits", 7)
                if prior and "misses" in prior and prior.get("attempt") == r.get("attempt"):
                    hit_delta = r["hits"] - prior["hits"]
                    miss_delta = r["misses"] - prior["misses"]
                    if hit_delta >= 0 and miss_delta >= 0 and hit_delta + miss_delta:
                        actual.append((r["t"], 100*miss_delta/(hit_delta+miss_delta)))
            curve = r.get("curve", [])
            capacity = r.get("capacity", math.nan)
            if r.get("status") == "AVAILABLE" and curve and math.isfinite(capacity):
                # No extrapolation when an estimator does not publish this capacity.
                if curve[-1]["cacheSizeBytes"] >= capacity:
                    valid = [p for p in curve if p["cacheSizeBytes"] <= capacity]
                    if valid:
                        predictions.append((r["t"], 100*valid[-1]["missRate"]))
        axes[0].plot([x for x,y in actual], [y for x,y in actual],
                     color=color, label=RUNS[name][0] + " RocksDB")
        if predictions:
            axes[1].plot([x for x,y in predictions], [y for x,y in predictions],
                         color=color, label=RUNS[name][0] + " predicted")
        else:
            axes[1].text(.02, .88, RUNS[name][0] + ": no published point at cache capacity",
                         transform=axes[1].transAxes, color=color, fontsize=9)
        if "s010" in name:
            shards = [(r["t"], r["hist"]["shards"]) for r in data
                      if 0 <= r["t"] <= 360 and isinstance(r.get("hist", {}).get("shards"), dict)]
            axes[2].plot([x for x,y in shards], [y["totalRefs"] for x,y in shards],
                         label="SHARDS eligible references", color="#2878b5")
            axes[2].plot([x for x,y in shards], [y["sampledRefs"] for x,y in shards],
                         label="SHARDS sampled references", color="#6da658")
    axes[0].set_ylabel("RocksDB interval\nmiss rate (%)")
    axes[1].set_ylabel("Estimated miss rate at\nphysical capacity (%)")
    axes[2].set_ylabel("SHARDS cumulative\nreferences")
    axes[2].set_xlabel("Seconds since input release")
    for ax in axes:
        ax.legend(fontsize=8)
    fig.suptitle("Azure operating point • counter population and estimator histories differ")
    fig.text(.5, .01, "RocksDB includes data/index/filter blocks. SHARDS is cumulative; QuickMRC resets.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0,.04,1,.96))
    fig.savefig(ROOT / "azure-miss-rate-and-samples.png", dpi=160)
    plt.close(fig)

    fig, axes = plt.subplots(5, 1, figsize=(11, 13), sharex=True)
    for name, color in (("sens-s010-01", "#2878b5"), ("sens-q010-01", "#e67e22")):
        data, cg = parsed[name]
        for axis, key in ((axes[0], "offered"), (axes[1], "join")):
            points = delta_rate(data, key)
            axis.plot([x for x,y in points], [y for x,y in points], color=color, label=RUNS[name][0])
        for axis, key, divisor in ((axes[2], "sst", MIB), (axes[3], "cache", MIB)):
            pts = [(r["t"], r[key]/divisor) for r in data if 0 <= r["t"] <= 360 and key in r and math.isfinite(r[key])]
            axis.plot([x for x,y in pts], [y for x,y in pts], color=color, label=RUNS[name][0])
        pts = [(r["t"], r["backlog"]) for r in data if 0 <= r["t"] <= 360 and "backlog" in r]
        axes[4].plot([x for x,y in pts], [y for x,y in pts], color=color, label=RUNS[name][0])
    for ax, label in zip(axes, ("Actual source arrivals\n(records/s)", "Join input\n(records/s)",
                                "Live state SSTs\n(MiB)", "Physical cache usage\n(MiB)",
                                "Logical source\nbacklog (records)")):
        ax.set_ylabel(label)
        ax.legend(fontsize=8, loc="upper left")
    axes[-1].set_xlabel("Seconds since input release")
    fig.suptitle("Azure fixed-Q8 workload context • 26-second counter-delta rates")
    fig.tight_layout(rect=(0,0,1,.97))
    fig.savefig(ROOT / "azure-workload-context.png", dpi=160)
    plt.close(fig)

    fig, axes = plt.subplots(1, 3, figsize=(13, 4.4))
    ids = ["sens-s001-01", "sens-s005-01", "sens-s010-01", "sens-s030-01", "sens-s100-01"]
    labels = ["0.1%", "0.5%", "1%", "3%", "10%"]
    for ax, key, ylabel in zip(axes, ("join_records_per_second", "taskmanager_cpu_ms_per_1000_inputs",
                                      "mean_taskmanager_memory_mib"),
                                ("Join inputs/s", "TM CPU ms / 1,000 join inputs", "Mean TM cgroup memory (MiB)")):
        ax.plot(range(5), [summaries[name][key] for name in ids], marker="o", color="#2878b5")
        ax.set(xticks=range(5), xticklabels=labels, xlabel="SHARDS sampling rate", ylabel=ylabel)
    fig.suptitle("Azure Q8: one trial per rate • 60–330 s • fixed 4 MiB bins")
    fig.tight_layout(rect=(0,0,1,.94))
    fig.savefig(ROOT / "azure-sampling-cost.png", dpi=160)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(10, 4.4))
    ids = ["sens-s010-b1-01", "sens-s010-b2-01", "sens-s010-01", "sens-s010-b8-01"]
    for ax, key, ylabel in zip(axes, ("join_records_per_second", "taskmanager_cpu_ms_per_1000_inputs"),
                                ("Join inputs/s", "TM CPU ms / 1,000 join inputs")):
        ax.plot((1,2,4,8), [summaries[name][key] for name in ids], marker="o")
        ax.set(xticks=(1,2,4,8), xlabel="SHARDS histogram bin width (MiB)", ylabel=ylabel)
    fig.suptitle("Azure Q8: one trial per bin width • 1% sampling • 60–330 s")
    fig.tight_layout(rect=(0,0,1,.94))
    fig.savefig(ROOT / "azure-bin-cost.png", dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    main()
