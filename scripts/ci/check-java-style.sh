#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
base="$(git merge-base "${1:?Usage: check-java-style.sh BASE_REF}" HEAD)"

for tree in sources/flink/flink-runtime-1-18-a4s sources/operators/flink-kubernetes-operator-a4s; do
  mapfile -t java_files < <(
    git diff --name-only --diff-filter=ACMRT "$base" HEAD -- "$tree" | awk '/\.java$/'
  )
  if [[ "${#java_files[@]}" -eq 0 ]]; then
    continue
  fi
  spotless_files=()
  checkstyle_files=()
  for path in "${java_files[@]}"; do
    spotless_files+=(".*\\Q/${path#"$tree/"}\\E")
    checkstyle_files+=("**/${path##*/}")
  done
  (
    cd "$tree"
    IFS=,
    mvn -B -ntp spotless:check "-DspotlessFiles=${spotless_files[*]}"
    mvn -B -ntp checkstyle:check "-Dcheckstyle.includes=${checkstyle_files[*]}"
  )
done
