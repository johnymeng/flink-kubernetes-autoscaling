#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../../../scripts/env.sh"

cd "${DATASTREAM_BENCHMARK_SOURCE}"
# AGENT NOTE: MUST FIX: Defaults (1.18.1 + compile) shade upstream Flink and RocksDB
# classes into benchmark JARs, shadowing custom A4S runtime/FRocksDB classes and violating
# scripts/ci/package-stack.sh's runtime-class invariant.
mvn -B -ntp clean package \
  -Dflink.version="${DATASTREAM_FLINK_VERSION:-1.18.1}" \
  -Dflink.scope="${DATASTREAM_FLINK_SCOPE:-compile}"
