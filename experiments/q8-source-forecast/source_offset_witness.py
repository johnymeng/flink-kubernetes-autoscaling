"""Cross-check a source throughput window against attempt-bound Q8 offset gauges."""

import argparse
import csv
import json
from math import isfinite
from pathlib import Path
from typing import Iterable, Mapping


def offset_progress(
    rows: Iterable[Mapping[str, str]],
    *,
    start_tick: int,
    end_tick: int,
    job: str,
    expected_subtasks: Mapping[str, int],
) -> dict | None:
    """Return complete matched source progress, or None if the witness is incomplete."""
    if start_tick >= end_tick or not expected_subtasks or any(
        size <= 0 for size in expected_subtasks.values()
    ):
        raise ValueError("Require increasing ticks and a known roster for each source")
    endpoints = {start_tick: {}, end_tick: {}}
    for row in rows:
        if row.get("coverage") != "observed" or row.get("job") != job:
            continue
        tick = int(row["elapsed_s"])
        vertex = row["vertex"]
        if tick not in endpoints or vertex not in expected_subtasks:
            continue
        key = (vertex, int(row["subtask"]))
        if key in endpoints[tick]:
            return None
        endpoints[tick][key] = row

    expected = {
        (vertex, index) for vertex, count in expected_subtasks.items() for index in range(count)
    }
    if any(values.keys() != expected for values in endpoints.values()):
        return None

    sources = {
        vertex: {"emitted_records": 0, "offered_records": 0, "emitted_records_s": 0.0}
        for vertex in expected_subtasks
    }
    attempt_fields = ("attempt", "start_epoch_ms", "worker")
    for key in sorted(expected):
        a, b = endpoints[start_tick][key], endpoints[end_tick][key]
        if any(not a.get(field) or a[field] != b.get(field) for field in attempt_fields):
            return None
        try:
            elapsed = float(b["observed_epoch"]) - float(a["observed_epoch"])
            start, end = int(a["q8NextOffset"]), int(b["q8NextOffset"])
            offered_start, offered_end = int(a["q8Offered"]), int(b["q8Offered"])
        except (KeyError, ValueError, TypeError):
            return None
        if (not isfinite(elapsed) or elapsed <= 0
                or not 0 <= start <= end <= offered_end
                or not start <= offered_start <= offered_end):
            return None
        observed = sources[key[0]]
        observed["emitted_records"] += end - start
        observed["offered_records"] += offered_end - offered_start
        observed["emitted_records_s"] += (end - start) / elapsed
    return {
        "start_tick": start_tick,
        "end_tick": end_tick,
        "sources": sources,
        "total_emitted_records": sum(row["emitted_records"] for row in sources.values()),
        "total_offered_records": sum(row["offered_records"] for row in sources.values()),
        "total_emitted_records_s": sum(row["emitted_records_s"] for row in sources.values()),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("offsets", type=Path)
    parser.add_argument("--start-tick", type=int, required=True)
    parser.add_argument("--end-tick", type=int, required=True)
    parser.add_argument("--job", required=True)
    parser.add_argument("--source", action="append", required=True, metavar="VERTEX=SUBTASKS")
    args = parser.parse_args()
    sources = {}
    for spec in args.source:
        vertex, separator, count = spec.partition("=")
        if not separator or not count.isdecimal() or not vertex or vertex in sources:
            parser.error("Specify one VERTEX=SUBTASKS per source")
        sources[vertex] = int(count)
    with args.offsets.open(newline="") as stream:
        observed = offset_progress(
            csv.DictReader(stream), start_tick=args.start_tick, end_tick=args.end_tick,
            job=args.job, expected_subtasks=sources,
        )
    print(json.dumps(observed, indent=2))
    return int(observed is None)


if __name__ == "__main__":
    raise SystemExit(main())
