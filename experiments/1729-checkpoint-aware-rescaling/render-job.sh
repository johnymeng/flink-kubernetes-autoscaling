#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

cd "${REPO_ROOT}"
# shellcheck source=experiments/1729-checkpoint-aware-rescaling/run-env.sh
source "${SCRIPT_DIR}/run-env.sh"

if [[ "${EXPERIMENT_PROFILE}" == "normalized" ]]; then
  SOURCE_MANIFEST="${SCRIPT_DIR}/jobs-normalized/${QUERY}/${POLICY}/experiment.yaml"
  if [[ ! "${CLOUD_STATE_URI:-}" =~ ^[a-z][a-z0-9+.-]*://[^[:space:]]+$ ]]; then
    echo "CLOUD_STATE_URI must be a provider object-store URI for the normalized profile" >&2
    exit 1
  fi
  if [[ ! "${KAFKA_BOOTSTRAP:-}" =~ ^[A-Za-z0-9.-]+:[0-9]{1,5}$ ]]; then
    echo "KAFKA_BOOTSTRAP must be a host:port value" >&2
    exit 1
  fi
  case "${CLOUD_PROVIDER}" in
    aws)
      [[ "${CLOUD_STATE_URI}" == s3://* && "${FLINK_BENCHMARK_IMAGE}" == *.amazonaws.com/* ]] || {
        echo "AWS requires an S3 state URI and an ECR image" >&2
        exit 1
      }
      ;;
    azure)
      [[ "${CLOUD_STATE_URI}" == abfs://* || "${CLOUD_STATE_URI}" == abfss://* \
        || "${CLOUD_STATE_URI}" == wasb://* || "${CLOUD_STATE_URI}" == wasbs://* ]] || {
        echo "Azure requires an ABFS/ABFSS/WASB/WASBS state URI" >&2
        exit 1
      }
      ;;
    gcp)
      [[ "${CLOUD_STATE_URI}" == gs://* && "${FLINK_BENCHMARK_IMAGE}" == *.pkg.dev/* ]] || {
        echo "GCP requires a GCS state URI and an Artifact Registry image" >&2
        exit 1
      }
      ;;
  esac
  if [[ "${POLICY}" == "a4s" && ! -f "${SOURCE_MANIFEST}" ]]; then
    # A4S is integrated in the paper manifests on main. Transform that source
    # into the normalized cloud form until dedicated copies are introduced.
    SOURCE_MANIFEST="${SCRIPT_DIR}/jobs/${QUERY}/a4s/experiment.yaml"
  fi
else
  SOURCE_MANIFEST="${SCRIPT_DIR}/jobs/${QUERY}/${POLICY}/experiment.yaml"
fi
OUTPUT="${1:-${RENDERED_MANIFEST}}"

if [[ ! -f "${SOURCE_MANIFEST}" ]]; then
  echo "Missing independent manifest: ${SOURCE_MANIFEST}" >&2
  exit 1
fi

mkdir -p "$(dirname "${OUTPUT}")"
TEMP_OUTPUT="$(mktemp "${OUTPUT}.tmp.XXXXXX")"
trap 'rm -f "${TEMP_OUTPUT}"' EXIT

sed_args=(
  -e "s|__RUN_ID__|${RUN_ID}|g" \
  -e "s|__FLINK_BENCHMARK_IMAGE__|${FLINK_BENCHMARK_IMAGE}|g" \
  -e "s|s3://__S3_BUCKET__|${CLOUD_STATE_URI%/}|g" \
  -e "s|__S3_BUCKET__|${S3_BUCKET:-}|g" \
  -e "s|__STATE_URI__|${CLOUD_STATE_URI:-}|g" \
  -e "s|__KAFKA_BOOTSTRAP__|${KAFKA_BOOTSTRAP:-}|g" \
  -e "s|__CHECKPOINT_RESCALE__|${CHECKPOINT_RESCALE}|g" \
  -e "s|__CHECKPOINT_INTERVAL__|${CHECKPOINT_INTERVAL}|g"
)
if [[ "${EXPERIMENT_PROFILE}" == "normalized" && "${POLICY}" == "a4s" ]]; then
  sed_args+=(
    -e "s|file:///mnt/experiments/autoscaling-experiments/flink-state/runs/${RUN_ID}|${CLOUD_STATE_URI%/}/flink-state/runs/${RUN_ID}|g"
    -e "s|kafka-external:9092|${KAFKA_BOOTSTRAP}|g"
    -e "s|${QUERY}_unique-checkpoint-aware-a4s-${RUN_ID}|${QUERY}_unique-normalized-checkpoint-aware-a4s-${RUN_ID}|g"
  )
fi
sed "${sed_args[@]}" "${SOURCE_MANIFEST}" > "${TEMP_OUTPUT}"

if grep -Eq '__[A-Z0-9_]+__' "${TEMP_OUTPUT}"; then
  echo "Rendered manifest still contains an unresolved placeholder" >&2
  exit 1
fi

for required_value in \
  "${EXPECTED_JOB_NAME}" \
  "${RUN_STORAGE_ROOT}/checkpoints" \
  "${RUN_STORAGE_ROOT}/savepoints" \
  "${RUN_STORAGE_ROOT}/ha"; do
  if ! grep -Fq "${required_value}" "${TEMP_OUTPUT}"; then
    echo "Rendered manifest is missing ${required_value}" >&2
    exit 1
  fi
done

mv "${TEMP_OUTPUT}" "${OUTPUT}"
trap - EXIT

echo "Rendered ${EXPERIMENT_PROFILE}/${QUERY}/${POLICY} manifest for ${RUN_ID}: ${OUTPUT}"
echo "Checkpoint storage: ${RUN_STORAGE_ROOT}"
