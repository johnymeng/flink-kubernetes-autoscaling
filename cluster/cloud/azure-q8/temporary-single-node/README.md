# Temporary single-node Q8 smoke configuration

This exploratory profile targets one on-demand `Standard_D4as_v4` (4 vCPU,
16 GiB), with no Spot pool. It is not the standard Q8 performance protocol.
Do not run `../create-aks.sh`: it creates the original two-node system pool
and Spot pool. Current AKS documentation requires at least two system nodes;
the single-node AKS topology is therefore unverified and may be rejected. A
different single-node Kubernetes installation would require its own setup.

The manifest reduces the JobManager CPU request to 0.5 and each TaskManager
request to 1 CPU, retaining the timed Q8 runner's two TaskManagers, four slots
per TaskManager, and 768 MiB managed memory per TaskManager. The 2 CPU
autoscaler quota limits scaling; Kubernetes system pods and the operator also
consume node resources. These settings are unvalidated on a running node and
may need adjustment. The short, low-rate run is a smoke test, not evidence of
80k throughput, scaling benefit, correctness, or recovery.

Once a compatible cluster, operator, images, storage, secret and namespace
exist, label the intended run-owned node `workload=flink`. Use the matching
timed Q8 image and the WASBS plugin as described in the parent README. Set
`CLOUD_AZURE_STORAGE_SECRET=azure-storage-key` to reference the existing
Kubernetes secret in both Flink pod templates; never place its value in the
environment file or Git. The storage account key provider is derived from
`CLOUD_STATE_URI`.

Preview locally before attempting a live run:

```bash
export CLOUD_PROVIDER=azure
export CLOUD_STATE_URI=wasbs://flinkstate@YOURACCOUNT.blob.core.windows.net
export REGISTRY=YOURREGISTRY.azurecr.io
export CLOUD_Q8_IMAGE="$REGISTRY/q8:timed"
export CLOUD_AZURE_STORAGE_SECRET=azure-storage-key
python3 experiments/run_nexmark.py --query q8 --policy a4s \
  --manifest cluster/cloud/azure-q8/temporary-single-node/q8-smoke.json \
  --namespace benchmark --run-id temporary-q8-smoke --tps 1000 \
  --duration-sec 60 --dry-run
```

The runner requires a fresh run ID and explicit context for a live run. Confirm
the correct image, quota, allocatable CPU, Azure storage access, and full
startup/cleanup cost before launching. Avoid changing or deleting existing
infrastructure; cleanup must target only resources created for this run.
