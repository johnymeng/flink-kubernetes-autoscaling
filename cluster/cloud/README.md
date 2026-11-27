# Cloud benchmark profiles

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

