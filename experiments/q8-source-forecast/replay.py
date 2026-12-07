"""Score source forecasts on the preserved A4S replay cohort."""

import argparse
import csv
import gzip
import json
from collections import Counter
from pathlib import Path

from forecast import SourceCounter, SourceFrame, forecast_sources


def allocation(row):
    return (row["job"], {
        name: (vertex["roster"], vertex["memory"], vertex["cpu"])
        for name, vertex in row["vertices"].items()
    })


def source_outcome(raw, tick, role, issued_at):
    first = raw.get(tick + 1)
    last = raw.get(tick + 16)
    if first is None or last is None or allocation(first) != allocation(last):
        return None
    start, end = first["vertices"][role], last["vertices"][role]
    elapsed = end["at"] - start["at"]
    if start["at"] <= issued_at or not 13 <= elapsed <= 17 or end["records"] < start["records"]:
        return None
    return (end["records"] - start["records"]) / elapsed


def score(rows, actual, estimate):
    pairs = [(row[actual], row[estimate]) for row in rows
             if row[actual] is not None and row[estimate] is not None]
    denominator = sum(observed for observed, _ in pairs)
    return {
        "windows": len(pairs),
        "wape_percent": (
            100 * sum(abs(projected - observed) for observed, projected in pairs) / denominator
            if denominator > 0 else None
        ),
    }


def replay(inputs, output):
    output.mkdir(parents=True, exist_ok=True)
    metadata = json.loads((inputs / "runs.json").read_text())
    results = {}
    for arm, run in metadata.items():
        offered = run["offered_rates"]
        with gzip.open(inputs / f"{arm}.jsonl.gz", "rt") as stream:
            raw = {row["t"]: row for row in map(json.loads, stream)}
        frames = {
            tick: SourceFrame(row["ready"], allocation(row), {
                role: SourceCounter(vertex["at"], vertex["records"], vertex["backlog"],
                                    vertex.get("backlog_at"))
                for role, vertex in row["vertices"].items() if role in offered
            })
            for tick, row in raw.items()
        }
        records = []
        with (inputs / f"{arm}-baseline.csv").open(newline="") as stream:
            baseline = list(csv.DictReader(stream))
        for entry in baseline:
            tick = int(float(entry["tick"]))
            issued_at = float(entry["issue_epoch_s"])
            anchor = float(entry["adaptive"])
            settings = dict(tick=tick, issued_at=issued_at, offered_rates=offered,
                            checkpoint_period_seconds=run["checkpoint_period_seconds"])
            source = forecast_sources(frames, **settings)
            hybrid = forecast_sources(frames, **settings, baseline_join_records_s=anchor)
            observed = float(entry["actual"])
            row = dict(tick=tick, issued_at=issued_at,
                       outcome_start_epoch_s=float(entry["outcome_start_epoch_s"]),
                       outcome_end_epoch_s=float(entry["outcome_end_epoch_s"]),
                       actual_join=observed, current=float(entry["portable"]),
                       reference_adaptive=anchor,
                       source_sum=source.join_records_s if source else anchor,
                       source_hybrid=hybrid.join_records_s if hybrid else anchor,
                       estimate_kind="source" if source else "baseline_fallback")
            assert issued_at < row["outcome_start_epoch_s"] < row["outcome_end_epoch_s"]
            for role in offered:
                row[f"actual_{role}"] = source_outcome(raw, tick, role, issued_at)
                row[f"estimated_{role}"] = source.per_source_records_s[role] if source else None
                row[f"hybrid_{role}"] = hybrid.per_source_records_s[role] if hybrid else None
            actual_sources = [row[f"actual_{role}"] for role in offered]
            row["actual_emitted_sum"] = sum(actual_sources) if None not in actual_sources else None
            records.append(row)
        with (output / f"{arm}-forecasts.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(records[0]))
            writer.writeheader()
            writer.writerows(records)
        nonoverlapping = []
        for row in records:
            if (not nonoverlapping
                    or nonoverlapping[-1]["outcome_end_epoch_s"] <= row["outcome_start_epoch_s"]):
                nonoverlapping.append(row)
        candidates = ("current", "reference_adaptive", "source_sum", "source_hybrid")
        results[arm] = dict(
            run_id=run["id"],
            coverage=dict(Counter(row["estimate_kind"] for row in records)),
            join={name: score(records, "actual_join", name) for name in candidates},
            nonoverlapping_join={name: score(nonoverlapping, "actual_join", name)
                                 for name in candidates},
            source_errors={role: {
                "source": score(records, f"actual_{role}", f"estimated_{role}"),
                "hybrid": score(records, f"actual_{role}", f"hybrid_{role}"),
            } for role in offered},
            future_emissions_alignment=score(records, "actual_join", "actual_emitted_sum"),
        )
        print(arm, len(records), {
            name: round(value["wape_percent"], 2)
            for name, value in results[arm]["join"].items()
        })
    (output / "results.json").write_text(json.dumps(results, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    replay(args.inputs, args.output)


if __name__ == "__main__":
    main()
