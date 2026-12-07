"""Replay the checkpoint-conditioned join candidate on the source forecast cohort."""

import argparse
import csv
import gzip
import json
from pathlib import Path

from checkpoint_forecast import (
    Checkpoint, CheckpointSnapshot, CounterFrame, Pressure, refine_checkpoint_forecast,
)
from checkpoint_progress import load_progress, load_work
from replay import allocation


def seconds(value):
    return value / 1000 if value is not None else None


def replay(inputs, checkpoints, source_scores, output, task_captures=None, fixed_rate_clock=False):
    output.mkdir(parents=True, exist_ok=True)
    runs = json.loads((inputs / "runs.json").read_text())
    for arm, run in runs.items():
        jobs = set()
        roles = tuple(run["offered_rates"])
        frame_roles = ("join", *roles) if fixed_rate_clock else ("join",)
        by_role = {role: {} for role in frame_roles}
        with gzip.open(inputs / f"{arm}.jsonl.gz", "rt") as stream:
            for row in map(json.loads, stream):
                jobs.add(row["job"])
                pressure = row["pressure"]
                identity = allocation(row)
                write_pressure = (Pressure(pressure["pending"], pressure["l0"], pressure["stall"])
                                  if pressure else None)
                for role in frame_roles:
                    vertex = row["vertices"].get(role)
                    if vertex is not None:
                        by_role[role][row["t"]] = CounterFrame(
                            vertex["at"], row["ready"], vertex["records"], identity, write_pressure,
                        )
        frames = by_role["join"]
        with gzip.open(checkpoints / f"{arm}-checkpoints.jsonl.gz", "rt") as stream:
            snapshots = {
                tick: CheckpointSnapshot(ready, [
                    Checkpoint(event["trigger_timestamp"] / 1000,
                               seconds(event["latest_ack_timestamp"]),
                               event["status"] == "COMPLETED",
                               seconds(event["end_to_end_duration"]))
                    for event in events
                ])
                for tick, ready, events in map(json.loads, stream)
            }
        tasks = task_captures / f"{arm}-checkpoint-task-details.jsonl" if task_captures else None
        progress = {} if task_captures else None
        work = ()
        if tasks is not None and tasks.is_file() and len(jobs) == 1:
            job = next(iter(jobs))
            progress = load_progress(tasks, job)
            work = load_work(tasks, job)
        with (source_scores / f"{arm}-forecasts.csv").open(newline="") as stream, (
                output / f"{arm}-forecasts.csv").open("w", newline="") as target:
            reader = csv.DictReader(stream)
            fields = [*reader.fieldnames, "checkpoint_adjusted"]
            if progress is not None:
                fields.extend(("checkpoint_progress_adjusted", "checkpoint_work_adjusted"))
            if fixed_rate_clock:
                fields.extend(("checkpoint_clock_adjusted", *(f"clock_{role}" for role in roles)))
            writer = csv.DictWriter(target, fieldnames=fields)
            writer.writeheader()
            for row in reader:
                settings = dict(tick=int(row["tick"]),
                    issued_at=float(row["issued_at"]),
                    checkpoint_interval_seconds=run["checkpoint_period_seconds"])
                observed_source_rate = float(row["source_sum"])
                row["checkpoint_adjusted"] = refine_checkpoint_forecast(
                    observed_source_rate, frames, snapshots, **settings,
                )
                if progress is not None:
                    row["checkpoint_progress_adjusted"] = refine_checkpoint_forecast(
                        observed_source_rate, frames, snapshots, task_progress=progress, **settings,
                    )
                    row["checkpoint_work_adjusted"] = refine_checkpoint_forecast(
                        observed_source_rate, frames, snapshots, task_progress=progress,
                        task_work=work, **settings,
                    )
                if fixed_rate_clock:
                    clock_settings = dict(settings, fixed_rate_clock=True,
                                          task_progress=progress, task_work=work)
                    row["checkpoint_clock_adjusted"] = refine_checkpoint_forecast(
                        observed_source_rate, frames, snapshots, **clock_settings,
                    )
                    for role in roles:
                        observed = row[f"estimated_{role}"]
                        row[f"clock_{role}"] = refine_checkpoint_forecast(
                            float(observed), by_role[role], snapshots, **clock_settings,
                        ) if observed else None
                writer.writerow(row)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path)
    parser.add_argument("checkpoints", type=Path)
    parser.add_argument("source_scores", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--task-captures", type=Path)
    parser.add_argument("--fixed-rate-clock", action="store_true")
    args = parser.parse_args()
    replay(args.inputs, args.checkpoints, args.source_scores, args.output,
           args.task_captures, args.fixed_rate_clock)


if __name__ == "__main__":
    main()
