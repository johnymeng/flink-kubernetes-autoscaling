"""Capture Flink per-task checkpoint statistics with causal availability timestamps."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from math import isfinite
from pathlib import Path
import re
import time
from urllib.error import URLError
from urllib.request import urlopen


def fetch(rest, path):
    started = time.time()
    try:
        with urlopen(rest + path, timeout=0.8) as response:
            value = json.load(response)
        return {"started_at": started, "available_at": time.time(), "value": value}
    except (OSError, URLError, ValueError) as error:
        return {"started_at": started, "available_at": time.time(), "error": str(error)}


def vertex_attempts(response):
    tasks = response.get("value", {}).get("subtasks", [])
    if len(tasks) != response.get("value", {}).get("parallelism") or not tasks:
        return None
    if any(task.get("status") != "RUNNING" or task.get("attempt", -1) < 0
           or task.get("start-time", -1) <= 0 or not task.get("taskmanager-id")
           or task["taskmanager-id"] == "(unassigned)"
           or task.get("other-concurrent-attempts") for task in tasks):
        return None
    attempts = sorted(
        (task["subtask"], task["attempt"], task["start-time"], task["taskmanager-id"])
        for task in tasks
    )
    return attempts if len({task[0] for task in attempts}) == len(tasks) else None


def sample_checkpoint(get, job, vertices, pool):
    """Read checkpoint statistics between two complete attempt observations."""
    checkpoint_path = f"/jobs/{job}/checkpoints"
    checkpoints = get(checkpoint_path)
    history = checkpoints.get("value", {}).get("history", [])
    if not history:
        return {"job": job, "available_at": checkpoints["available_at"],
                "status": "checkpoint_unavailable"}
    selected = max(history, key=lambda row: row["id"])
    identifier = selected["id"]
    trigger = selected["trigger_timestamp"]
    history_status = selected["status"]

    def capture(vertex):
        path = f"/jobs/{job}/vertices/{vertex}"
        before = get(path)
        details = get(f"{checkpoint_path}/details/{identifier}/subtasks/{vertex}")
        after = get(path)
        first, last = vertex_attempts(before), vertex_attempts(after)
        status = "observed"
        if first is None or first != last:
            status = "attempts_unconfirmed"
        elif any(task[2] > trigger for task in first):
            status = "checkpoint_predates_attempt"
        elif details.get("value") is None:
            status = "checkpoint_detail_unavailable"
        return {
            "vertex": vertex,
            "status": status,
            "attempts_before": first,
            "attempts_after": last,
            "request_started_at": details["started_at"],
            "response_available_at": details["available_at"],
            "available_at": after["available_at"],
            "detail": details.get("value"),
            "error": details.get("error"),
        }

    rows = list(pool.map(capture, vertices))
    return {
        "job": job,
        "available_at": max(row["available_at"] for row in rows),
        "checkpoint_id": identifier,
        "checkpoint_triggered_ms": trigger,
        "checkpoint_status": history_status,
        "checkpoint_status_available_at": checkpoints["available_at"],
        "vertices": rows,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rest", default="http://127.0.0.1:18080")
    parser.add_argument("--job", required=True)
    parser.add_argument("--vertex", required=True, action="append")
    parser.add_argument("--ticks", required=True, type=int)
    parser.add_argument("--interval", type=float, default=1)
    parser.add_argument("--start-epoch", type=float)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    vertices = list(dict.fromkeys(args.vertex))
    if any(re.fullmatch(r"[0-9a-fA-F]{32}", item) is None for item in [args.job, *vertices]):
        parser.error("Flink job and vertex IDs must contain 32 hexadecimal digits")
    if args.ticks <= 0 or args.interval <= 0 or not isfinite(args.interval):
        parser.error("Specify a positive interval and tick count")
    if args.start_epoch is not None and not isfinite(args.start_epoch):
        parser.error("The start epoch must be finite")

    with args.out.open("x") as output, ThreadPoolExecutor(max_workers=min(3, len(vertices))) as pool:
        start = time.monotonic()
        if args.start_epoch is not None:
            start += args.start_epoch - time.time()
        for tick in range(args.ticks):
            target = start + tick * args.interval
            time.sleep(max(0, target - time.monotonic()))
            if time.monotonic() > target + args.interval:
                row = {"job": args.job, "status": "missed_tick", "available_at": time.time()}
            else:
                row = sample_checkpoint(lambda path: fetch(args.rest, path), args.job, vertices, pool)
            row["tick"] = tick
            output.write(json.dumps(row, separators=(",", ":")) + "\n")
            output.flush()


if __name__ == "__main__":
    main()
