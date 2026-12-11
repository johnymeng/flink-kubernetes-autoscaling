#!/usr/bin/env python3
"""Compare a sealed independent oracle with downloaded committed Flink part files.

Only final part-* files count. Download a run-owned output directory after the
job has drained/finished (or after a declared committed checkpoint boundary).
This verifies output multiplicities; checkpoint/restore and recovery remain
separate gates. No source counters are used as output evidence.
"""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path


def rows(paths):
    result = Counter()
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                row = line.rstrip("\n")
                if len(row.split("\t")) != 5:
                    raise ValueError(f"Invalid oracle row in {path}")
                result[row] += 1
    return result


def verify(expected, actual):
    parts = sorted(path for path in actual.rglob("part-*")
                   if path.is_file() and not any(component.startswith(".") for component in path.relative_to(actual).parts))
    pending = sorted(path for path in actual.rglob("*") if path.is_file() and any(token in path.name for token in ("inprogress", ".pending")))
    wanted, got = rows([expected]), rows(parts)
    missing, extra = wanted - got, got - wanted
    passed = bool(wanted) and bool(parts) and not pending and not missing and not extra
    return {"passed": passed, "pending_files": [str(path.relative_to(actual)) for path in pending], "expected_rows": sum(wanted.values()),
            "committed_rows": sum(got.values()), "committed_parts": len(parts),
            "missing_rows": sum(missing.values()), "extra_rows": sum(extra.values()),
            "missing_examples": list(missing.items())[:10], "extra_examples": list(extra.items())[:10],
            "oracle_sha256": hashlib.sha256(expected.read_bytes()).hexdigest(),
            "part_sha256": {str(p.relative_to(actual)): hashlib.sha256(p.read_bytes()).hexdigest() for p in parts}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("expected", type=Path)
    parser.add_argument("committed_output", type=Path)
    args = parser.parse_args()
    report = verify(args.expected, args.committed_output)
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["passed"] else 1)
