"""Check every archived Q8 forecast against a strict realized-throughput tolerance."""

import argparse
import csv
import gzip
import json
from decimal import Decimal, InvalidOperation
from pathlib import Path

from replay import source_outcome


LIMIT = Decimal("0.05")


def nonnegative(value):
    try:
        number = Decimal(value)
    except (InvalidOperation, TypeError, ValueError):
        return None
    return number if number.is_finite() and number >= 0 else None


def strict_check(observed, forecast):
    actual = nonnegative(observed)
    estimate = nonnegative(forecast)
    if actual is None or estimate is None:
        return False, None, "missing_or_invalid"
    error = abs(actual - estimate)
    if actual == 0:
        return error == 0, Decimal(0) if error == 0 else None, "zero_actual"
    return error < LIMIT * actual, error / actual, "positive_actual"


def by_tick(path):
    with path.open(newline="") as source:
        rows = {}
        for row in csv.DictReader(source):
            tick = Decimal(row["tick"])
            if not tick.is_finite() or tick != tick.to_integral_value() or tick in rows:
                raise ValueError(f"Invalid or duplicate tick {tick} in {path}")
            rows[tick] = row
    return rows


def summarize(expected, actual, actual_key, estimate_key):
    total = len(expected)
    passed = 0
    missing = 0
    zero_misses = 0
    worst = None
    for tick, baseline in expected.items():
        measured = actual.get(tick, {})
        observed = baseline["actual"] if actual_key == "actual_join" else baseline.get(actual_key)
        estimate = measured.get(estimate_key)
        ok, relative_error, reason = strict_check(observed, estimate)
        passed += int(ok)
        missing += int(reason == "missing_or_invalid")
        zero_misses += int(reason == "zero_actual" and not ok)
        if relative_error is not None and (worst is None or relative_error > worst[0]):
            worst = (relative_error, tick, observed, estimate)
    return {
        "predictions_required": total,
        "passed": passed,
        "failed": total - passed,
        "missing_or_invalid": missing,
        "zero_actual_misses": zero_misses,
        "worst_relative_percent": float(100 * worst[0]) if worst else None,
        "worst_tick": int(worst[1]) if worst else None,
        "worst_actual_records_s": float(worst[2]) if worst else None,
        "worst_forecast_records_s": float(worst[3]) if worst else None,
    }


def audit(inputs, scores, model):
    metadata = json.loads((inputs / "runs.json").read_text())
    if not metadata:
        raise ValueError("No expected runs")
    results = {}
    for arm, run in metadata.items():
        expected = by_tick(inputs / f"{arm}-baseline.csv")
        if not expected:
            raise ValueError(f"Empty forecast cohort for {arm}")
        scored = scores / f"{arm}-forecasts.csv"
        actual = by_tick(scored) if scored.exists() else {}
        if actual.keys() - expected.keys():
            raise ValueError(f"Unexpected issued ticks in {scored}")
        with gzip.open(inputs / f"{arm}.jsonl.gz", "rt") as stream:
            counter_frames = {row["t"]: row for row in map(json.loads, stream)}
        for tick, baseline in expected.items():
            issued_at = float(baseline["issue_epoch_s"])
            for role in run["offered_rates"]:
                observed = source_outcome(counter_frames, int(tick), role, issued_at)
                baseline[f"actual_{role}"] = str(observed) if observed is not None else None
        for tick, row in actual.items():
            baseline = expected[tick]
            if float(row["issued_at"]) != float(baseline["issue_epoch_s"]):
                raise ValueError(f"Issuance timestamp changed for {arm} at tick {tick}")
            for key in ("outcome_start_epoch_s", "outcome_end_epoch_s"):
                # The replay represents capture timestamps as IEEE 754 doubles.
                if float(row[key]) != float(baseline[key]):
                    raise ValueError(f"Outcome timestamp changed for {arm} at tick {tick}")
            if nonnegative(row["actual_join"]) != nonnegative(baseline["actual"]):
                raise ValueError(f"Realized join throughput changed for {arm} at tick {tick}")
            for role in run["offered_rates"]:
                key = f"actual_{role}"
                if nonnegative(row[key]) != nonnegative(baseline[key]):
                    raise ValueError(f"Realized {role} throughput changed for {arm} at tick {tick}")
        prefix = {"source_hybrid": "hybrid", "checkpoint_clock_adjusted": "clock"}.get(
            model, "estimated"
        )
        results[arm] = {
            "join": summarize(expected, actual, "actual_join", model),
            **{role: summarize(expected, actual, f"actual_{role}", f"{prefix}_{role}")
               for role in run["offered_rates"]},
        }
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path)
    parser.add_argument("scores", type=Path)
    parser.add_argument("--model", choices=("source_sum", "source_hybrid", "checkpoint_adjusted",
                                            "checkpoint_progress_adjusted",
                                            "checkpoint_work_adjusted", "checkpoint_clock_adjusted"),
                        default="source_sum")
    args = parser.parse_args()
    results = audit(args.inputs, args.scores, args.model)
    print(json.dumps(results, indent=2))
    return int(any(stat["failed"] > 0 for run in results.values() for stat in run.values()))


if __name__ == "__main__":
    raise SystemExit(main())
