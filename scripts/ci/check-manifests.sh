#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
chart=sources/operators/flink-kubernetes-operator-a4s/helm/flink-kubernetes-operator
helm lint "$chart" --set webhook.create=false
helm template a4s-ci "$chart" --set webhook.create=false > "$out/operator.yaml"
kubeconform -strict -summary -kubernetes-version 1.32.2 "$out/operator.yaml"

for provider in aws azure gcp; do
  case "$provider" in
    aws) state=s3://ci-check; registry=123456789012.dkr.ecr.ca-central-1.amazonaws.com ;;
    azure) state=abfss://ci@storage.dfs.core.windows.net; registry=ci.azurecr.io ;;
    gcp) state=gs://ci-check; registry=us-docker.pkg.dev/project/ci ;;
  esac
  CLOUD_PROVIDER="$provider" CLOUD_STATE_URI="$state" REGISTRY="$registry" \
    KAFKA_BOOTSTRAP=kafka.internal:9092 RUN_ID="ci-$provider" QUERY=q20 POLICY=a4s \
    EXPERIMENT_PROFILE=normalized KUBECONFIG=/dev/null \
    bash experiments/1729-checkpoint-aware-rescaling/render-job.sh "$out/$provider.yaml"
done
python3 scripts/ci/check-flink-schema.py "$chart/crds" "$out"/{aws,azure,gcp}.yaml
