# Low-cost Azure AKS profile for the 80k Nexmark Q8 benchmark

This profile is the Azure equivalent of the Q8 cloud run. It deliberately
optimizes for a cheap, interruptible experiment rather than availability:

- AKS Free tier control plane.
- Two small on-demand system nodes. AKS system pools cannot be Spot pools and
  the current AKS guidance requires a system pool with at least two nodes.
- One `Standard_D4as_v5` Spot user node, autoscaling from 1 to 4 nodes. Flink
  TaskManagers and the disposable Kafka workload may run here.
- ACR Basic and one locally redundant ADLS Gen2 storage account/container.
- No NAT Gateway, private endpoint, public LoadBalancer, Bastion, or managed
  monitoring add-on. Use `kubectl port-forward` for the Flink and Prometheus
  endpoints.

The exact Q8 workload is the Kafka-backed `q8_unique` job in the full
`flink-kubernetes-autoscaling` checkout. It offers 80,000 mixed Nexmark
events/s, uses the recorded 1:3:46 Person/Auction/Bid mix, 24 Kafka
partitions, and starts with two occupied Flink slots. The relevant
Person/Auction input is approximately 6,400 events/s. Run one arm at a time
for the cost floor; run the paired comparison only after the single-arm test
works.

## Create the Azure resources

Copy [`q8.env.example`](q8.env.example), fill in globally unique names, and
source it. The script is intentionally explicit and does not delete anything.

```bash
source cluster/cloud/azure-q8/q8.env
az login
az account set --subscription "$AZURE_SUBSCRIPTION_ID"
cluster/cloud/azure-q8/create-aks.sh
az aks get-credentials --resource-group "$AZURE_RESOURCE_GROUP" \
  --name "$AKS_NAME" --overwrite-existing
```

The script creates the resource group, ACR, HNS-enabled Blob Storage
account/container, AKS cluster, Spot user pool, and the benchmark
namespace/Storage Secret. The
storage account key is passed to Kubernetes as a Secret and never written to
Git. This is the simplest supported path for the pinned Flink 1.18 Azure
filesystem; use workload identity later if this becomes a long-lived or
shared cluster.

The Flink image must contain `flink-azure-fs-hadoop` in the Azure filesystem
plugin directory. For the pinned Flink 1.18 image, use the WASBS form because
its `EnvironmentVariableKeyProvider` is implemented for the Hadoop WASB
filesystem. The rendered FlinkDeployment must also contain this config, with
the account name from `CLOUD_STATE_URI`:

```yaml
fs.azure.account.keyprovider.<account>.blob.core.windows.net: org.apache.flink.fs.azurefs.EnvironmentVariableKeyProvider
```

and the Flink main container needs the Secret-backed environment variable:

```yaml
env:
- name: AZURE_STORAGE_KEY
  valueFrom:
    secretKeyRef:
      name: azure-storage-key
      key: AZURE_STORAGE_KEY
```

Use `wasbs://<container>@<account>.blob.core.windows.net` for
`CLOUD_STATE_URI`. Do not put the storage key in a manifest or environment
profile committed to Git.

## Install and run

Build/push the pinned runtime, benchmark, and operator images to the ACR
created above. Then install the operator from this checkout:

```bash
export REGISTRY="$(az acr show -g "$AZURE_RESOURCE_GROUP" -n "$ACR_NAME" \
  --query loginServer -o tsv)"
az acr login --name "$ACR_NAME"

helm upgrade --install flink-kubernetes-operator \
  sources/operators/flink-kubernetes-operator-a4s/helm/flink-kubernetes-operator \
  --namespace flink-operator-system --create-namespace \
  --set image.repository="$REGISTRY/flink-kubernetes-operator" \
  --set image.tag="$OPERATOR_IMAGE_TAG"
```

The Spot node pool is labelled `workload=flink` and tainted with
`kubernetes.azure.com/scalesetpriority=spot:NoSchedule`. Add that toleration
and the `workload=flink` selector to Flink JobManager/TaskManager templates.
Keep the operator on the on-demand system pool. For the absolute cost floor,
the Q8 JobManager, TaskManagers, and Kafka may all run on the Spot pool; an
eviction can then lose the live job, which is acceptable for this exploratory
run. If Kafka becomes the bottleneck, move only Kafka to an on-demand user
node and record that change.

From the full Q8 checkout, set the runner's broker address to the in-cluster
Kafka service and use the Azure state URI. Keep the Q8 runner's 80k target,
24 partitions, and artifact hashes unchanged. Use one arm first, then run the
fixed/online pair sequentially on the same cluster. Capture the rendered
manifest, node-pool SKU/priority, eviction events, Kafka offsets, Flink
throughput, and checkpoint-restore evidence.

```bash
export CLOUD_PROVIDER=azure
export CLOUD_STATE_URI="wasbs://${AZURE_STORAGE_CONTAINER}@${AZURE_STORAGE_ACCOUNT}.blob.core.windows.net"
export CLOUD_FILESYSTEM_PLUGIN=azure
export REGISTRY="$REGISTRY"
export CLOUD_SPOT_MODE=taskmanagers

kubectl create namespace "$Q8_NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
kubectl get nodes -L workload -L kubernetes.azure.com/scalesetpriority
kubectl get pods -A -o wide
```

Do not use the lab-only `01-reset-cluster.sh` against AKS. Use `kubectl
delete` for the benchmark objects, then remove the resource group when the
run is finished:

```bash
kubectl delete flinkdeployment --all -n "$Q8_NAMESPACE" --ignore-not-found
az group delete --name "$AZURE_RESOURCE_GROUP" --yes --no-wait
```

## Cost estimate (USD, Canada Central)

The following are Microsoft Retail Prices API rates queried on 2026-11-27 for
Linux consumption VMs. They are estimates, not a billing guarantee; Spot
prices and availability can change.

| Configuration | VM compute/hour | 30 min | 60 min | 90 min |
| --- | ---: | ---: | ---: | ---: |
| 2 on-demand system + 1 on-demand Q8 worker | $0.5760 | $0.2880 | $0.5760 | $0.8640 |
| 2 on-demand system + 1 Spot Q8 worker | $0.421248 | $0.210624 | $0.421248 | $0.631872 |
| Same Spot setup after one extra worker is added | $0.458496 | $0.229248 | $0.458496 | $0.687744 |

Breakdown:

- `Standard_D4as_v5` on-demand: `$0.192/hour` per node.
- `Standard_D4as_v5` Spot: `$0.037248/hour` per node, currently about 80.6%
  below on-demand in Canada Central.
- The two on-demand system nodes are the AKS floor: `$0.384/hour`.
- ACR Basic, a small LRS storage account, and a few GB of checkpoint data add
  a small amount for a short run, but storage is billed monthly and can remain
  after compute is deleted if the resource group is not removed.

The student subscription's displayed credit is the budget to trust in the
portal. Microsoft's standard Azure for Students documentation currently
describes a $100 credit for 12 months; a portal-specific $140 balance may
reflect a separate grant or promotion. Set a Cost Management budget below the
remaining credit before creating the cluster.

Spot can be evicted with little notice and Azure does not guarantee capacity.
That is acceptable for this exploratory run, but a Spot result is not a
matched reliability or throughput result until it is repeated on on-demand
nodes. Keep externalized checkpoints in ADLS so an eviction can restore the
job instead of losing the run entirely.
