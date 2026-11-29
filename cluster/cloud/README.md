# Cloud benchmark profiles

Use [the standard timed Nexmark runner](../../experiments/README.md) for
Q4, Q8, Q9, Q18, Q19, and Q20 on AWS, Azure, and GCP. Select the provider with
the corresponding environment file. The runner uses the standard workload,
policy, sample cadence, and plot for the selected experiment.

The benchmark stack is Kubernetes-native, so the same FlinkDeployment can run
on EKS, AKS, or GKE. The provider profile supplies the services that are not
portable between clouds:

| Variable | AWS | Azure | GCP |
| --- | --- | --- | --- |
| `CLOUD_STATE_URI` | `s3://bucket` | `abfs[s]://container@account.dfs.core.windows.net` | `gs://bucket` |
| `REGISTRY` | ECR registry | ACR login server | Artifact Registry host/project/repository |
| `CLOUD_FILESYSTEM_PLUGIN` | `s3` | `azure` | `gcs` |
| `KAFKA_BOOTSTRAP` | private Kafka service/EC2 | private Kafka service/VM | private Kafka service/VM |

Copy one of the example profiles outside the repository, fill in resource
names, and source it before `run-env.sh`. Do not put credentials in a profile.
Use the cloud provider's workload identity mechanism for Flink's `flink`
service account and grant it only the run prefix in the state bucket/container.

## Run a standard experiment

1. Prepare a Kubernetes context and a dedicated namespace watched by the
   matching Flink operator. Label the selected workers `workload=flink`.
   Publish the compatible runtime and workload images to `REGISTRY` with the
   provider's filesystem plugin. Configure the `flink` service account or set
   `CLOUD_SERVICE_ACCOUNT` to the account to use. With Azure Workload Identity,
   set `CLOUD_AZURE_WORKLOAD_IDENTITY=true` to label the Flink pods for injection.
2. For the Kafka queries, set `KAFKA_BOOTSTRAP` to the consumer's broker,
   and set `TARGET_HOST` and `TARGET_IP` for the existing standalone producer
   launcher. The producer host needs SSH access, Docker, and access to the same
   dedicated, empty broker. Set `BOOTSTRAP_SERVERS` if the producer connects
   through a different listener. The producer starts after consumer readiness.
3. For DataStream Q8, set `CLOUD_Q8_IMAGE` to the provider-registry image with
   the timed Query8 workload described in the
   [Q8 reference](../../docs/experiment-flow.md#reference-benchmark-nexmark-q8-datastream).
   The runner applies its two-worker startup profile and scheduled input release.
   Set `CLOUD_ROCKSDB_HOST_PATH` to an existing run-owned directory on an SSD
   mount to use that disk for RocksDB. With no override, RocksDB uses pod-local
   storage. Set `CLOUD_WORKER_NODE` if placement requires a specific worker.

Preview an Azure Q8 plan with a configured profile, from the repository root.

```bash
source "$HOME/benchmark-azure.env"
export CLOUD_Q8_IMAGE="$REGISTRY/q8:timed"
python3 experiments/run_nexmark.py --query q8 --policy a4s \
  --namespace benchmark --run-id q8-azure-preview --dry-run
```

Use a fresh run ID and an explicit `--context` for launch. Kafka runs also
require `--prepared-kafka`. The standard runner writes the effective
manifest, run plan, source and resource samples, and the shared benchmark plot.
Checkpoints, savepoints, and HA metadata use the provider's object store under
`flink-state/runs/<namespace>/<run-id>/`. The runner deletes its deployment
after collection and retains that run's object-store evidence.

## Additional experiment protocols

For the exact low-cost Azure AKS setup for the 80k Kafka-backed Nexmark Q8
benchmark, see [`azure-q8/`](azure-q8/). It includes the AKS/ACR/ADLS Gen2
resource script, Spot node-pool shape, and a dated compute-cost estimate.

The profile is an integration contract, not an infrastructure provisioner. The
cluster still needs:

- a managed Kubernetes cluster and node pools labelled `workload=flink`; the
  temporary A4S fallback manifest also expects `tier=jobmanager` and
  `tier=taskmanager`, unless a provider-specific manifest replaces it;
- the provider CSI driver for monitoring and any durable volumes;
- a provider-specific Flink filesystem plugin in the runtime image;
- a private Kafka/producer endpoint reachable from the cluster; and
- a registry pull path for the runtime, benchmark, and operator images.

The existing `scripts/autoscaling/cluster-management/01-reset-cluster.sh` is a
lab-only kubeadm reset and must not be used against EKS, AKS, or GKE.

## Spot policy

Set `CLOUD_SPOT_MODE=taskmanagers` only for exploratory runs. Keep the
JobManager, operator, monitoring, Kafka/producer, and at least one recovery
capacity pool on On-Demand nodes. A Spot TaskManager can lose its local RocksDB
directory; the run is valid only if checkpoint restore from the provider object
store succeeds and the recovery interval is reported.

For final throughput comparisons use `CLOUD_SPOT_MODE=off`. If Spot is enabled,
use multiple equivalent x86 instance types and a capacity-aware allocation
strategy. Record the provider, region, instance types, purchase mode, and node
replacement events in the run evidence.

