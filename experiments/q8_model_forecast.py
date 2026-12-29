#!/usr/bin/env python3
"""Align issued Q8 A4S capacity estimates and score matching future join-input windows."""

import argparse
import csv
import json
import math
import re
from bisect import bisect_right
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

PREDICTION = "a4s_predicted_capacity_records_s"
PREDICTION_ISSUE = "a4s_forecast_issue_epoch"
JOIN_RATE = "join_counter_records_s"
JOIN_COVERAGE = "join_counter_coverage"
UNVERIFIED = "unverified-counter-freshness"
STALE = "stale-counter"
PARTIAL = "partial-or-changed-attempt"
ATTEMPT_SAMPLES = "observer/attempt-samples.jsonl"
FORECAST_SAMPLES = "samples-with-prediction.csv"
FORECAST = re.compile(
    r"A4S_MODEL vertex=([0-9a-f]+) parallelism=(\d+) capacity=(\S+) legacyCapacity=(\S+) "
    r"accessesPerRecord=(\S+) missFraction=(\S+) cacheBytesPerTask=(\d+) attempts=(\S+)"
)
COLOR = re.compile(r"\x1b\[[0-9;]*m")
ISSUE_FIELDS = (
    "issue_epoch",
    "issue_utc",
    "vertex",
    "parallelism",
    "predicted_capacity_records_s",
    "legacy_capacity_records_s",
    "accesses_per_record",
    "block_miss_fraction",
    "cache_bytes_per_task",
    "runtime_attempts",
)
PAIR_FIELDS = (
    "run_id",
    *ISSUE_FIELDS,
    "issue_elapsed_s",
    "job",
    "horizon_s",
    "window_end_epoch",
    "window_end_utc",
    "allocated_managed_bytes_per_slot",
    "covered_seconds",
    "realized_join_records_s",
    "coverage",
)


def write_rows(path, rows, fields):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def utc(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


@dataclass(frozen=True)
class Observation:
    epoch: float
    grid_epoch: float
    job: str | None = None
    vertex: str | None = None
    tasks: tuple = ()
    counters: tuple = ()
    managed_bytes: int | None = None
    cache_bytes: int | None = None
    native_attempts: tuple = ()
    counter_epoch: float | None = None
    unverified_counter_time: bool = True

    @property
    def execution(self):
        return self.job, self.vertex, self.tasks

    @property
    def allocation(self):
        return self.managed_bytes, self.cache_bytes, self.native_attempts

    def matches(self, issue):
        return (
            self.vertex == issue["vertex"]
            and len(self.tasks) == issue["parallelism"]
            and self.managed_bytes is not None
            and self.cache_bytes == issue["cache_bytes_per_task"]
            and self.native_attempts == attempt_tokens(issue["runtime_attempts"])
        )


def nonnegative_int(value):
    return type(value) is int and value >= 0


def attempt_tokens(attempts):
    return tuple(sorted(attempts.split(","))) if attempts else ()


def observation(sample):
    vertex = sample.get("joinVertex")
    vertices = sample.get("vertices", {})
    if not vertex:
        joins = [key for key, value in vertices.items() if value.get("role") == "join"]
        vertex = joins[0] if len(joins) == 1 else None
    vertex_sample = vertices.get(vertex, {})
    epoch = vertex_sample.get("responseEndEpoch", sample["epoch"])
    grid_epoch = sample.get("requested_epoch", sample["epoch"])
    job = sample.get("job")
    detail = vertex_sample.get("detail", {})
    tasks = detail.get("subtasks", [])
    if (
        not job
        or not vertex
        or sample.get("state") != "RUNNING"
        or not tasks
        or len(tasks) != detail.get("parallelism")
    ):
        return Observation(epoch, grid_epoch, job, vertex)

    counters = {}
    batch_times = set()
    for task in tasks:
        subtask, attempt = task.get("subtask"), task.get("attempt")
        started, worker = task.get("start-time"), task.get("taskmanager-id")
        if (
            task.get("status") != "RUNNING"
            or task.get("other-concurrent-attempts")
            or not nonnegative_int(subtask)
            or not nonnegative_int(attempt)
            or not nonnegative_int(started)
            or not worker
        ):
            return Observation(epoch, grid_epoch, job, vertex)
        measures = task.get("metrics", {})
        count = measures.get("read-records")
        stamp = measures.get("read-records-sample-time")
        batch_times.add(
            stamp
            if nonnegative_int(stamp) and stamp > 0 and started <= stamp <= epoch * 1000
            else None
        )
        counters[subtask, attempt, started, worker] = (
            count
            if measures.get("read-records-complete") is True and nonnegative_int(count)
            else None
        )
    identities = tuple(sorted(counters))
    if [task[0] for task in identities] != list(range(len(tasks))):
        return Observation(epoch, grid_epoch, job, vertex)

    managed = (sample.get("managedPerVertexBytes") or {}).get(vertex)
    native = sample.get("cacheAccessSample") or {}
    attempts = attempt_tokens(native.get("attempts"))
    # REST vertex details identify subtask attempts. The native sample additionally binds
    # them to the execution graph and the RocksDB cache instance through its opaque tokens.
    roster = sorted(tuple(token.rsplit("_", 3)[-3:]) for token in attempts)
    expected = sorted((vertex, str(task[0]), str(task[1])) for task in identities)
    cache = native.get("uniformCacheBytesPerTask")
    counter_epoch = None
    if len(batch_times) == 1 and None not in batch_times:
        counter_epoch = next(iter(batch_times)) / 1000
    return Observation(
        epoch,
        grid_epoch,
        job,
        vertex,
        identities,
        tuple(counters[task] for task in identities),
        managed if nonnegative_int(managed) and managed > 0 else None,
        cache if nonnegative_int(cache) and cache > 0 and roster == expected else None,
        attempts,
        counter_epoch,
        None in batch_times,
    )


def forecasts(path, start, cutoff):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            line = COLOR.sub("", line)
            match = FORECAST.search(line)
            if not match:
                continue
            (
                vertex,
                parallelism,
                corrected,
                legacy,
                frequency,
                fraction,
                cache_bytes,
                attempts,
            ) = match.groups()
            try:
                # Kubernetes can emit nanoseconds. Python 3.10 accepts only
                # three or six fractional digits, and datetime stores microseconds.
                stamp = re.sub(
                    r"\.(\d{1,9})(?=Z$|[+-]\d\d:\d\d$)",
                    lambda m: "." + m[1][:6].ljust(6, "0"),
                    line.split()[0],
                )
                timestamp = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
                corrected, legacy, frequency, fraction = map(
                    float, (corrected, legacy, frequency, fraction)
                )
            except ValueError:
                continue
            if timestamp.tzinfo is None:
                continue
            issue = timestamp.timestamp()
            if (
                start <= issue < cutoff
                and all(
                    math.isfinite(value) and value >= 0
                    for value in (corrected, legacy, frequency, fraction)
                )
                and fraction <= 1
                and int(parallelism) > 0
                and int(cache_bytes) > 0
            ):
                yield dict(
                    issue_epoch=issue,
                    issue_utc=utc(issue),
                    vertex=vertex,
                    parallelism=int(parallelism),
                    predicted_capacity_records_s=corrected,
                    legacy_capacity_records_s=legacy,
                    accesses_per_record=frequency,
                    block_miss_fraction=fraction,
                    cache_bytes_per_task=int(cache_bytes),
                    runtime_attempts=attempts,
                )


def interval_rate(before, after, max_interval):
    if (
        not before.tasks
        or before.execution != after.execution
        or not 0 < after.epoch - before.epoch <= max_interval
        or None in before.counters
        or None in after.counters
    ):
        return None, "unavailable"
    if before.unverified_counter_time or after.unverified_counter_time:
        return None, UNVERIFIED
    # The fetcher assigns every worker in a poll the same batch timestamp. A
    # mixed roster has no single time at which its counter total was measured.
    for sample in (before, after):
        if (
            sample.counter_epoch is None
            or sample.epoch - sample.counter_epoch > max_interval
        ):
            return None, STALE
    seconds = after.counter_epoch - before.counter_epoch
    if not 0 < seconds <= max_interval:
        return None, STALE
    deltas = [last - first for first, last in zip(before.counters, after.counters)]
    if min(deltas) < 0:
        return None, "unavailable"
    return sum(deltas) / seconds, "measured"


def coverage_window(observations, rates, first, start, end, max_interval):
    initial = observations[first]
    counted = covered = 0.0
    remaining_start = start
    incomplete = PARTIAL
    for index in range(first, len(rates)):
        before, after = observations[index : index + 2]
        if before.epoch - max_interval >= end:
            break
        if (
            before.execution != initial.execution
            or after.execution != initial.execution
            or before.allocation != initial.allocation
            or after.allocation != initial.allocation
        ):
            # Samples delivered after a transition cannot cover its earlier allocation.
            remaining_start = max(remaining_start, after.epoch)
            continue
        rate, status = rates[index]
        if rate is None:
            if (
                before.epoch < end
                and after.epoch > start
                and status in (UNVERIFIED, STALE)
            ):
                incomplete = status
            continue
        # For a boundary between raw samples, apportion the compatible same-attempt
        # delta by elapsed time inside the requested window.
        right = min(after.counter_epoch, end)
        overlap = right - max(before.counter_epoch, remaining_start)
        if overlap > 0:
            covered += overlap
            counted += rate * overlap
            remaining_start = right
        if remaining_start >= end:
            break
    return counted, covered, incomplete


def pair(run, operator_log, horizon):
    spec = json.loads((run / "run.json").read_text(encoding="utf-8"))
    start = spec.get("measurement_start_epoch", spec.get("input_release_epoch"))
    if start is None:
        raise ValueError("run.json requires the Q8 measurement start epoch")
    cutoff = spec.get("measurement_cutoff_epoch", start + spec["duration_sec"])
    max_interval = 1.5 * spec["sample_interval_sec"]
    with (run / "samples.csv").open(newline="", encoding="utf-8") as data:
        reader = csv.DictReader(data)
        samples = list(reader)
        fields = list(
            dict.fromkeys(
                [
                    *(reader.fieldnames or []),
                    JOIN_RATE,
                    JOIN_COVERAGE,
                    PREDICTION,
                    PREDICTION_ISSUE,
                ]
            )
        )
    if not samples:
        raise ValueError("samples.csv requires at least one sample")
    grid = [float(row["timestamp_epoch"]) for row in samples]
    with (run / ATTEMPT_SAMPLES).open(encoding="utf-8") as raw:
        observations = sorted(
            (observation(json.loads(line)) for line in raw), key=lambda item: item.epoch
        )
    times = [item.epoch for item in observations]
    rates = [
        interval_rate(before, after, max_interval)
        for before, after in zip(observations, observations[1:])
    ]
    join_rates = {
        after.grid_epoch: rate for after, rate in zip(observations[1:], rates)
    }
    joins = {item.vertex for item in observations}

    predictions = {}
    paired = []
    issued = forecasts(operator_log, start, cutoff) if operator_log is not None else ()
    for issue in sorted(issued, key=lambda item: item["issue_epoch"]):
        if issue["vertex"] not in joins:
            continue
        timestamp = issue["issue_epoch"]
        end = timestamp + horizon
        first = bisect_right(times, timestamp) - 1
        initial = observations[first] if first >= 0 else None
        matched_issue = (
            initial is not None
            and timestamp - initial.epoch <= max_interval
            and initial.matches(issue)
        )
        counted = covered = 0.0
        incomplete = PARTIAL
        if matched_issue:
            bucket = min(grid, key=lambda tick: abs(tick - timestamp))
            predictions[bucket] = timestamp, issue["predicted_capacity_records_s"]
            if end <= cutoff:
                counted, covered, incomplete = coverage_window(
                    observations, rates, first, timestamp, end, max_interval
                )
        matched = (
            matched_issue
            and end <= cutoff
            and math.isclose(covered, horizon, abs_tol=1e-6)
        )
        coverage = (
            "unmatched-issue"
            if not matched_issue
            else "outside-run"
            if end > cutoff
            else "matched"
            if matched
            else incomplete
        )
        paired.append(
            dict(
                issue,
                run_id=spec.get("run_id", run.name),
                issue_elapsed_s=timestamp - start,
                job=initial.job if matched_issue else None,
                horizon_s=horizon,
                window_end_epoch=end,
                window_end_utc=utc(end),
                allocated_managed_bytes_per_slot=initial.managed_bytes
                if matched_issue
                else None,
                covered_seconds=covered,
                realized_join_records_s=counted / horizon if matched else None,
                coverage=coverage,
            )
        )

    for tick, row in zip(grid, samples):
        row[JOIN_RATE], row[JOIN_COVERAGE] = join_rates.get(tick, (None, "unavailable"))
        row[PREDICTION_ISSUE], row[PREDICTION] = predictions.get(tick, (None, None))
    write_rows(run / FORECAST_SAMPLES, samples, fields)
    write_rows(run / "model-forecast-pairs.csv", paired, PAIR_FIELDS)
    count = sum(row["coverage"] == "matched" for row in paired)
    print(
        f"A4S join forecasts issued {len(paired)}, plotted grid points {len(predictions)}, matched future windows {count}"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument(
        "--operator-log",
        required=True,
        type=Path,
        help="Timestamped log from the operator watching this run",
    )
    parser.add_argument("--horizon-sec", type=int, default=60)
    args = parser.parse_args()
    if args.horizon_sec <= 0:
        parser.error("--horizon-sec must be positive")
    try:
        pair(args.run, args.operator_log, args.horizon_sec)
    except (OSError, ValueError, KeyError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
