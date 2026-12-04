#!/usr/bin/env python3
"""Check that the reserved lab recorded at least two comparable trial pairs."""

import json
import sys
from pathlib import Path

trials_path, baseline_path, candidate_path = map(Path, sys.argv[1:])
trials = json.loads(trials_path.read_text())
baseline = json.loads(baseline_path.read_text())
candidate = json.loads(candidate_path.read_text())

if len(trials) < 2 or baseline["revision"] == candidate["revision"]:
    raise SystemExit("Compare two different revisions using at least two matched pairs")
settings = trials[0]["settings"]
if not settings:
    raise SystemExit("Trial settings must record the workload, resources and input")
seen = set()
for pair in trials:
    if pair["settings"] != settings:
        raise SystemExit("Trial settings differ")
    for name, release in (("baseline", baseline), ("candidate", candidate)):
        trial = pair[name]
        if trial["images"] != release["images"] or trial["status"] != "success":
            raise SystemExit(f"{name} trial failed or used different images")
        run_id = trial["run_id"]
        if not run_id or run_id in seen:
            raise SystemExit("Run IDs must be unique")
        seen.add(run_id)
        evidence = (trials_path.parent / trial["evidence"]).resolve()
        if (
            not evidence.is_relative_to(trials_path.parent.resolve())
            or not evidence.is_file()
        ):
            raise SystemExit(f"Missing evidence for {run_id}")
print(f"Verified {len(trials)} matched pairs")
