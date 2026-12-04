#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
base="$(git merge-base "${1:?Usage: lint.sh BASE_REF}" HEAD)"
git diff --check "$base" HEAD
actionlint -shellcheck=shellcheck
python3 scripts/ci/lint-changes.py "$base"
