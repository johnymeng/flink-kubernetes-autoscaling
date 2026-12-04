#!/usr/bin/env python3
"""Put issued A4S capacity estimates on the Q8 sample grid and score matching future windows."""

import argparse
import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re

PREDICTION = "a4s_predicted_capacity_records_s"
FORECAST = re.compile(
    r"A4S_MODEL vertex=([0-9a-f]+) parallelism=(\d+) capacity=(\S+) legacyCapacity=(\S+) "
    r"accessesPerRecord=(\S+) missFraction=(\S+) cacheBytesPerTask=(\d+) attempts=(\S+)"
)
COLOR = re.compile(r"\x1b\[[0-9;]*m")


def grid_rows(path):
    with path.open(newline="") as data:
        return list(csv.DictReader(data))


def write_rows(path, rows, fields):
    with path.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def roster(sample, vertex):
    detail = sample.get("vertices", {}).get(vertex, {}).get("detail", {})
    tasks = detail.get("subtasks", [])
    if (sample.get("state") != "RUNNING" or not tasks or len(tasks) != detail.get("parallelism")
            or any(task.get("status") != "RUNNING" for task in tasks)):
        return None
    identities = tuple(sorted(tuple(task.get(name) for name in
                        ("subtask", "attempt", "start-time", "taskmanager-id")) for task in tasks))
    return (sample["job"], identities, (sample.get("managedPerVertexBytes") or {}).get(vertex))


def forecasts(path, start, cutoff):
    with path.open() as stream:
        for line in stream:
            line = COLOR.sub("", line)
            match = FORECAST.search(line)
            if not match:
                continue
            vertex, parallelism, corrected, legacy, frequency, fraction, cache_bytes, attempts = match.groups()
            try:
                issue = datetime.fromisoformat(line.split()[0].replace("Z", "+00:00")).timestamp()
                corrected, legacy, frequency, fraction = map(float, (corrected, legacy, frequency, fraction))
            except ValueError:
                continue
            if start <= issue <= cutoff and all(map(math.isfinite, (corrected, legacy, frequency, fraction))):
                yield dict(issue_epoch=issue, issue_utc=datetime.fromtimestamp(issue, timezone.utc).isoformat(),
                           vertex=vertex, parallelism=int(parallelism), predicted_capacity_records_s=corrected,
                           legacy_capacity_records_s=legacy, accesses_per_record=frequency,
                           block_miss_fraction=fraction, cache_bytes_per_task=int(cache_bytes),
                           runtime_attempts=attempts)


def pair(run, operator_log, horizon):
    spec = json.loads((run / "run.json").read_text())
    start = spec["input_release_epoch"]
    cutoff = start + spec["duration_sec"]
    step = spec["sample_interval_sec"]
    samples = grid_rows(run / "samples.csv")
    rates = grid_rows(run / "telemetry-aligned.csv")
    with (run / "observer" / "attempt-samples.jsonl").open() as raw:
        observations = [json.loads(line) for line in raw]
    predictions = {}
    paired = []
    for issue in forecasts(operator_log, start, cutoff):
        vertex = issue["vertex"]
        timestamp = issue["issue_epoch"]
        initial = min(observations, key=lambda row: abs(row["epoch"] - timestamp), default=None)
        identities = roster(initial, vertex) if initial is not None and abs(initial["epoch"] - timestamp) <= step / 2 else None
        expected = {tuple(attempt.rsplit("_", 3)[-3:]) for attempt in issue["runtime_attempts"].split(",")}
        if identities:
            observed = {(vertex, str(task[0]), str(task[1])) for task in identities[1]}
            if len(observed) != issue["parallelism"] or observed != expected or not identities[2]:
                identities = None
        if identities:
            bucket = min(samples, key=lambda row: abs(float(row["timestamp_epoch"]) - timestamp))
            predictions[bucket["timestamp_epoch"]] = issue["predicted_capacity_records_s"]
        end = timestamp + horizon
        counted = covered = 0.0
        if identities:
            for row in rates:
                edge = float(row["timestamp_epoch"])
                overlap = min(edge, end) - max(edge - step, timestamp)
                if overlap <= 0 or not row.get("join_counter_records_s"):
                    continue
                last = min(observations, key=lambda sample: abs(sample["epoch"] - edge))
                previous = min(observations, key=lambda sample: abs(sample["epoch"] - (edge - step)))
                if (abs(last["epoch"] - edge) <= step / 2 and abs(previous["epoch"] - (edge - step)) <= step / 2
                        and roster(last, vertex) == roster(previous, vertex) == identities):
                    covered += overlap
                    counted += overlap * float(row["join_counter_records_s"])
        paired.append(dict(issue, horizon_s=horizon, allocated_managed_bytes_per_slot=identities[2] if identities else None,
                           covered_seconds=covered, realized_join_records_s=counted / horizon if abs(covered-horizon) < 1e-6 else None,
                           coverage="matched" if abs(covered-horizon) < 1e-6 else "partial-or-changed-attempt"))
    if predictions:
        for row in samples:
            row[PREDICTION] = predictions.get(row["timestamp_epoch"], "")
        write_rows(run / "samples-with-prediction.csv", samples, list(samples[0]))
    if paired:
        write_rows(run / "model-forecast-pairs.csv", paired, list(paired[0]))
    count = sum(row["coverage"] == "matched" for row in paired)
    print(f"A4S forecasts issued {len(paired)}, plottable {len(predictions)}, with a matching future window {count}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--operator-log", required=True, type=Path)
    parser.add_argument("--horizon-sec", type=int, default=60)
    args = parser.parse_args()
    if args.horizon_sec <= 0:
        parser.error("--horizon-sec must be positive")
    pair(args.run, args.operator_log, args.horizon_sec)


if __name__ == "__main__":
    main()
