#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

benchmark="${1:?Usage: stateful-smoke.sh BENCHMARK_IMAGE OPERATOR_IMAGE REPORT_DIR}"
operator="${2:?Operator image required}"
report="${3:?Report directory required}"
mkdir -p "$report"
report="$(realpath "$report")"
work="$(mktemp -d)"
chmod 755 "$work"
mkdir "$work/shared" "$work/classes" "$work/lib"
chmod 777 "$work/shared"
cluster="a4s-ci-${GITHUB_RUN_ID:-$$}-${GITHUB_RUN_ATTEMPT:-1}"
export KUBECONFIG="$work/kubeconfig"
portforward=
cleanup() {
  if [[ -n "$portforward" ]]; then
    kill "$portforward" 2>/dev/null || true
  fi
  if [[ -s "$KUBECONFIG" ]]; then
    kubectl get pods -A -o wide > "$report/pods.txt" || true
    kubectl get events -A > "$report/events.txt" || true
    kind export logs --name "$cluster" "$report/kind" >/dev/null || true
  fi
  local cleanup_status=0
  kind delete cluster --name "$cluster" || cleanup_status=1
  # Flink's container UID owns checkpoint and output files under this mount.
  docker run --rm --user 0:0 --entrypoint chown -v "$work/shared:/smoke" \
    "$benchmark" -R "$(id -u):$(id -g)" /smoke || cleanup_status=1
  rm -rf "$work" || cleanup_status=1
  return "$cleanup_status"
}
trap cleanup EXIT

container="$(docker create "$benchmark")"
docker cp "$container:/opt/flink/lib/." "$work/lib" || {
  docker rm "$container"
  exit 1
}
docker rm "$container"
javac --release 11 -cp "$work/lib/*" -d "$work/classes" scripts/ci/StatefulSmoke.java
jar cf "$work/shared/stateful-smoke.jar" -C "$work/classes" .

cat > "$work/kind.yaml" <<CONFIG
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    extraMounts:
      - hostPath: $work/shared
        containerPath: /ci/shared
CONFIG
node_image=kindest/node:v1.32.2@sha256:f226345927d7e348497136874b6d207e0b32cc52154ad8323129352923a3142f
kind create cluster --name "$cluster" --image "$node_image" --config "$work/kind.yaml" --wait 120s
# The registry digest used for a published image remains recorded in its release
# manifest. Load the same local image IDs into kind using run-specific names.
benchmark_local="a4s-ci-benchmark:$cluster"
operator_local="a4s-ci-operator:$cluster"
docker tag "$benchmark" "$benchmark_local"
docker tag "$operator" "$operator_local"
kind load docker-image --name "$cluster" "$benchmark_local" "$operator_local"

chart=sources/operators/flink-kubernetes-operator-a4s/helm/flink-kubernetes-operator
helm upgrade --install a4s-ci "$chart" --namespace default --wait --timeout 3m \
  --set webhook.create=false --set image.repository=a4s-ci-operator \
  --set-string "image.tag=$cluster" --set image.pullPolicy=Never

rest() {
  curl --silent --show-error --fail --max-time 5 "$@"
}

# Bound retries so a failed deployment or stalled checkpoint fails the job.
await() {
  local label="$1"
  shift
  for ((attempt = 0; attempt < 90; attempt++)); do
    if "$@"; then return 0; fi
    sleep 2
  done
  printf 'Timed out waiting for %s\n' "$label" >&2
  return 1
}

ready() {
  job="$(rest "$url/jobs/overview" | jq -er '.jobs[] | select(.name == "A4S stateful smoke" and .state == "RUNNING") | .jid')" &&
    vertices="$(rest "$url/jobs/$job")" &&
    vertex="$(jq -er '.vertices[] | select(.name == "Keyed count") | .id' <<< "$vertices")" &&
    jq -e --arg vertex "$vertex" --argjson p "$1" '
      any(.vertices[]; .id == $vertex and .parallelism == $p and .tasks.RUNNING == $p)
      and all(.vertices[]; .tasks.RUNNING == .parallelism)
    ' <<< "$vertices" >/dev/null
}

checkpoint_after() {
  checkpoint="$(rest "$url/jobs/$job/checkpoints" |
    jq -er --argjson previous "$1" '.latest.completed.id | select(. != null and . > $previous)')"
}

restored_after() {
  ready "$1" &&
    [[ "$job" == "$original_job" ]] &&
    rest "$url/jobs/$job/checkpoints" |
      jq -e --argjson previous "$2" '.latest.restored.id >= $previous' >/dev/null
}

output_matches() {
  python3 scripts/ci/verify-smoke-output.py "$trial/output" "$1"
}

release_input() {
  printf '%s\n' "$1" > "$trial/limit.new"
  mv "$trial/limit.new" "$trial/limit"
}

estimator_active() {
  kubectl logs -l "app=$name,component=taskmanager" --tail=-1 --max-log-requests=10 |
    grep -F "Registering RocksDB stack distance histogram for $1."
}

for estimator in quickmrc shards; do
  name="a4s-$estimator"
  port_log="$report/$estimator-port-forward.txt"
  trial="$work/shared/$estimator"
  install -d -m 777 "$trial"
  release_input 32
  cat > "$work/deployment.yaml" <<MANIFEST
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: $name
spec:
  image: $benchmark_local
  imagePullPolicy: Never
  flinkVersion: v1_18
  serviceAccount: flink
  flinkConfiguration:
    jobmanager.scheduler: adaptive
    jobmanager.adaptive-scheduler.resource-stabilization-timeout: "2s"
    taskmanager.numberOfTaskSlots: "4"
    taskmanager.cpu.cores: "1"
    kubernetes.taskmanager.cpu.amount: "1"
    taskmanager.memory.managed.size: "640m"
    taskmanager.memory.network.min: "192m"
    taskmanager.memory.network.max: "192m"
    state.backend: rocksdb
    state.backend.incremental: "true"
    state.checkpoints.dir: file:///ci/shared/$estimator/checkpoints
    state.backend.rocksdb.metrics.stack-distance-histogram: "true"
    state.backend.rocksdb.a4s.quick-mrc.enabled: "true"
    state.backend.rocksdb.a4s.mrc-estimator: "$estimator"
    job.autoscaler.enabled: "false"
    kubernetes.operator.job.autoscaler.enabled: "false"
  podTemplate:
    spec:
      containers:
        - name: flink-main-container
          volumeMounts:
            - name: smoke-shared
              mountPath: /ci/shared
      volumes:
        - name: smoke-shared
          hostPath:
            path: /ci/shared
            type: Directory
  jobManager:
    resource:
      memory: "1024m"
      cpu: 0.5
  taskManager:
    resource:
      memory: "2304m"
      cpu: 1
  job:
    jarURI: local:///ci/shared/stateful-smoke.jar
    entryClass: StatefulSmoke
    args: [$estimator]
    parallelism: 1
    upgradeMode: stateless
MANIFEST
  kubectl apply -f "$work/deployment.yaml"
  await "operator-created JobManager" kubectl get "deployment/$name"
  kubectl wait --for=condition=Available "deployment/$name" --timeout=180s
  kubectl port-forward "svc/$name-rest" :8081 > "$port_log" 2>&1 &
  portforward=$!
  await 'local Flink REST port' grep -q 'Forwarding from 127.0.0.1:' "$port_log"
  port="$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\).*/\1/p' "$port_log")"
  url="http://127.0.0.1:$port"
  await 'initial parallelism' ready 1
  original_job="$job"
  if [[ "$estimator" == shards ]]; then
    expected_estimator=SHARDS
  else
    expected_estimator=QuickMRC
  fi
  await "$expected_estimator registration" estimator_active "$expected_estimator"
  await '32 committed output records' output_matches 32
  await 'checkpoint of prefix' checkpoint_after 0
  first_checkpoint="$checkpoint"
  rest "$url/jobs/$job/justin?include-applied-profile=true" > "$report/$estimator-baseline.json"

  jq --arg vertex "$vertex" '
    del(.[].appliedResourceProfile)
    | .[].resourceProfile.cpuCores.value = 0.25
    | .[$vertex].parallelism = {lowerBound: 4, upperBound: 4}
  ' "$report/$estimator-baseline.json" > "$report/$estimator-scale-out-request.json"
  rest -X PUT -H 'Content-Type: application/json' \
    --data-binary "@$report/$estimator-scale-out-request.json" "$url/jobs/$job/justin"
  await 'native P1 to P4 restore' restored_after 4 "$first_checkpoint"
  rest "$url/jobs/$job/justin?include-applied-profile=true" > "$report/$estimator-scale-out-applied.json"
  jq -en --arg vertex "$vertex" \
    --slurpfile request "$report/$estimator-scale-out-request.json" \
    --slurpfile observed "$report/$estimator-scale-out-applied.json" '
      $observed[0][$vertex].appliedResourceProfile.managedMemory.bytes ==
      $request[0][$vertex].resourceProfile.managedMemory.bytes
      and $observed[0][$vertex].parallelism.upperBound == 4
    '
  release_input 64
  await '64 committed output records' output_matches 64
  await 'checkpoint after scale-out' checkpoint_after "$first_checkpoint"
  second_checkpoint="$checkpoint"

  jq -e --arg vertex "$vertex" '
    .[$vertex].appliedResourceProfile.managedMemory.bytes as $before
    | select($before > 33554432)
    | del(.[].appliedResourceProfile)
    | .[$vertex].resourceProfile.managedMemory.bytes = ($before - 16777216)
  ' "$report/$estimator-scale-out-applied.json" > "$report/$estimator-memory-request.json"
  rest -X PUT -H 'Content-Type: application/json' \
    --data-binary "@$report/$estimator-memory-request.json" "$url/jobs/$job/justin"
  await 'same-parallelism memory restore' restored_after 4 "$second_checkpoint"
  rest "$url/jobs/$job/justin?include-applied-profile=true" > "$report/$estimator-memory-applied.json"
  jq -en --arg vertex "$vertex" \
    --slurpfile request "$report/$estimator-memory-request.json" \
    --slurpfile observed "$report/$estimator-memory-applied.json" '
      $observed[0][$vertex].appliedResourceProfile.managedMemory.bytes ==
      $request[0][$vertex].resourceProfile.managedMemory.bytes
    '
  release_input 96
  await '96 committed output records' output_matches 96
  rest "$url/jobs/$job/checkpoints" > "$report/$estimator-checkpoints.json"
  rest "$url/jobs/$job" > "$report/$estimator-job.json"
  kubectl logs -l "app=$name,component=taskmanager" --tail=-1 > "$report/$estimator-workers.txt"
  # Release only this test's FlinkDeployment, then wait for operator cleanup.
  kill "$portforward"
  portforward=
  kubectl delete flinkdeployment "$name" --timeout=120s
  kubectl wait --for=delete "deployment/$name" --timeout=120s
done
