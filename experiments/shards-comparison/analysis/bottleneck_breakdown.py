#!/usr/bin/env python3
"""Per-stage bottleneck breakdown from an existing Q8 run's samples.jsonl.

For each declared stage window (taken from the run's analysis.json) report, per
vertex, the fraction of subtask wall time spent busy / idle / backpressured,
and for the join: RocksDB cache hit ratio, bytes read/written per input record,
SST size and records/s. Local analysis only; no cluster access.
"""
import argparse
import json
import sys


def load_samples(path):
    out = []
    with open(path) as f:
        for line in f:
            d = json.loads(line)
            if "vertices" in d:
                out.append(d)
    return out


def sub_metrics(v):
    """Sum per-subtask metrics (list form) across subtasks -> dict."""
    agg = {}
    for st in v.get("subtasks", []):
        for m in st.get("metrics", []):
            try:
                val = float(m.get("value"))
            except (TypeError, ValueError):
                continue
            agg[m["id"]] = agg.get(m["id"], 0.0) + val
    return agg


def detail_acc(v):
    acc = {"busy": 0.0, "idle": 0.0, "bp": 0.0}
    for st in v["details"]["subtasks"]:
        m = st["metrics"]
        for k, key in (("busy", "accumulated-busy-time"),
                       ("idle", "accumulated-idle-time"),
                       ("bp", "accumulated-backpressured-time")):
            try:
                acc[k] += float(m.get(key))
            except (TypeError, ValueError):
                acc[k] = float("nan")
    return acc


def nearest(samples, t):
    return min(samples, key=lambda s: abs(s["timestamp_epoch"] - t))


def stage_windows(analysis):
    for st in analysis["stages"]:
        iv = st.get("observed_interval_epoch") or st["declared_interval_epoch"]
        yield st["stage"], st["total_offered_rate"], iv, st


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("samples")
    ap.add_argument("analysis")
    ap.add_argument("--label", default="")
    a = ap.parse_args()
    samples = load_samples(a.samples)
    analysis = json.load(open(a.analysis))
    rows = []
    for stage, rate, (t0, t1), st in stage_windows(analysis):
        s0, s1 = nearest(samples, t0), nearest(samples, t1)
        wall = s1["timestamp_epoch"] - s0["timestamp_epoch"]
        if wall <= 0:
            continue
        row = {"label": a.label, "stage": stage, "offered": rate,
               "wall_s": round(wall, 1),
               "status": st.get("status"),
               "join_rate_arrival": round(st.get("join_processed_rate_arrival_clock") or 0),
               "backlog_change": st.get("source_backlog_change")}
        for vid, v1 in s1["vertices"].items():
            v0 = s0["vertices"].get(vid)
            if v0 is None:
                continue
            p = v1["details"]["parallelism"]
            name = v1["name"]
            short = ("join" if "Tumbling" in name else
                     "persons" if "Persons" in name else
                     "auctions" if "Auctions" in name else name[:12])
            a0, a1 = detail_acc(v0), detail_acc(v1)
            denom = wall * 1000.0 * p
            for k in ("busy", "idle", "bp"):
                row[f"{short}_{k}"] = round((a1[k] - a0[k]) / denom, 3)
            row[f"{short}_p"] = p
            if short == "join":
                m0, m1 = sub_metrics(v0), sub_metrics(v1)
                d = lambda k: m1.get(k, float("nan")) - m0.get(k, float("nan"))
                rin = d("TumblingEventTimeWindows.numRecordsIn")
                rout = d("Sink__Checkpoint_committed_Q8_output.numRecordsIn")
                hit = d("TumblingEventTimeWindows.rocksdb_block_cache_hit")
                miss = d("TumblingEventTimeWindows.rocksdb_block_cache_miss")
                br = d("TumblingEventTimeWindows.rocksdb_bytes_read")
                bw = d("TumblingEventTimeWindows.rocksdb_bytes_written")
                row["join_in_per_s"] = round(rin / wall)
                row["sink_rows_per_s"] = round(rout / wall)
                row["hit_ratio"] = round(hit / (hit + miss), 3) if hit + miss > 0 else None
                row["miss_per_rec"] = round(miss / rin, 3) if rin else None
                row["db_read_MBps"] = round(br / wall / 1e6, 1)
                row["db_write_MBps"] = round(bw / wall / 1e6, 1)
                row["db_read_B_per_rec"] = round(br / rin) if rin else None
                row["sst_MB_end"] = round(m1.get(
                    "TumblingEventTimeWindows.window-contents.rocksdb_live-sst-files-size", 0) / 1e6)
                row["cache_cap_MB"] = round(m1.get(
                    "TumblingEventTimeWindows.window-contents.rocksdb_block-cache-capacity", 0) / 1e6 / max(p, 1))
                row["cache_use_MB"] = round(m1.get(
                    "TumblingEventTimeWindows.window-contents.rocksdb_block-cache-usage", 0) / 1e6)
                # per-subtask busy
                per = []
                for st0, st1 in zip(v0["details"]["subtasks"], v1["details"]["subtasks"]):
                    try:
                        per.append(round((float(st1["metrics"]["accumulated-busy-time"]) -
                                          float(st0["metrics"]["accumulated-busy-time"])) / (wall * 1000), 2))
                    except (TypeError, ValueError):
                        per.append(None)
                row["join_busy_per_subtask"] = per
        rows.append(row)
    for r in rows:
        print(json.dumps(r))


if __name__ == "__main__":
    sys.exit(main())
