#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../../../scripts/env.sh"

cd "${DATASTREAM_BENCHMARK_SOURCE}"
mvn -B -ntp clean package \
  -Dflink.version="${DATASTREAM_FLINK_VERSION:-1.18.1}" \
  -Dflink.scope="${DATASTREAM_FLINK_SCOPE:-compile}"
