#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
RENDERER="${SCRIPT_DIR}/render-job.sh"
TEST_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/a4s-cloud-render.XXXXXX")"
trap 'rm -rf "${TEST_ROOT}"' EXIT

render_and_check() {
  local provider="$1"
  local state_uri="$2"
  local registry="$3"
  local run_id="cloud-render-${provider}"
  local output="${TEST_ROOT}/${provider}.yaml"

  CLOUD_PROVIDER="${provider}" \
  CLOUD_STATE_URI="${state_uri}" \
  REGISTRY="${registry}" \
  KAFKA_BOOTSTRAP=kafka.internal:9092 \
  RUN_ID="${run_id}" QUERY=q20 POLICY=a4s EXPERIMENT_PROFILE=normalized \
  KUBECONFIG=/dev/null \
    bash "${RENDERER}" "${output}" >/dev/null

  grep -Fq "${state_uri}/flink-state/runs/${run_id}/checkpoints" "${output}"
  grep -Fq 'kafka.internal:9092' "${output}"
  grep -Fq "q20_unique-normalized-checkpoint-aware-a4s-${run_id}" "${output}"
  ! grep -Eq '__[A-Z0-9_]+__' "${output}"
}

cd "${REPO_ROOT}"
render_and_check aws s3://cloud-test 123456789012.dkr.ecr.ca-central-1.amazonaws.com
render_and_check azure abfss://flink@storage.dfs.core.windows.net flink.azurecr.io
render_and_check gcp gs://cloud-test northamerica-northeast1-docker.pkg.dev/project/repo

echo "Cloud render checks passed for AWS, Azure, and GCP."
