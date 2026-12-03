#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
export MPLBACKEND=Agg

coverage_args=()
if [[ "${1:-}" == --coverage ]]; then
  export COVERAGE_FILE="${RUNNER_TEMP:-/tmp}/a4s-python.coverage"
  python3 -m coverage erase
  coverage_args=(-m coverage run --append '--source=scripts,experiments')
fi

mapfile -t suites < <(python3 -c 'import yaml; print(*yaml.safe_load(open("scripts/ci/test-suites.yaml"))["tooling"], sep="\n")')
[[ "${#suites[@]}" -gt 0 ]]
for suite in "${suites[@]}"; do
  log="$(mktemp)"
  if ! python3 "${coverage_args[@]}" -m unittest discover -s "$suite" -p 'test_*.py' 2>&1 | tee "$log" ||
     ! grep -Eq '^Ran [1-9][0-9]* tests? in ' "$log"; then
    rm -f "$log"
    exit 1
  fi
  rm -f "$log"
done
bash experiments/1729-checkpoint-aware-rescaling/test-cloud-render.sh
bash scripts/ci/test-benchmark-build.sh

if [[ "${#coverage_args[@]}" -gt 0 ]]; then
  python3 -m coverage xml -o "${RUNNER_TEMP:-/tmp}/a4s-python-coverage.xml"
fi
