# Azure Q8 handoff — SHARDS versus QuickMRC

**Assignment:** Run the bounded DataStream Nexmark Q8 join on Azure. Determine whether SHARDS with a 512 MiB distance cap improves throughput, CPU per input, or completion time relative to the previous 4 GiB cap and healthy QuickMRC. Hold Flink resources fixed and disable autoscaling. Qualify storage first: the lab hit disk bandwidth limits, and moving to Azure alone does not demonstrate headroom.

## Why these settings

On the lab worker, moving SHARDS from 1 MiB to 4 MiB bins at 1% sampling improved median throughput by 6.6% and 7.5% in opposite-order pairs and reduced CPU per input by 6.7% and 6.6%. Against healthy QuickMRC, the remaining gaps averaged 2.5% lower throughput and 6.9% higher CPU per input. The 4 MiB SHARDS runs finished in 243–247 seconds, compared with 248–252 seconds for QuickMRC.

With 4 MiB bins, reducing the distance cap from 4 GiB to 512 MiB reduces the curve from 1,024 points to 128. On the saved Q8 trace, all eight seeds reproduced the original estimates at every retained capacity at 1% sampling, despite cap evictions. This is replay evidence; the live Azure benefit is the question to test. [Lab report](README.md) · [Run measurements](cluster-runs.csv) · [Issue 19](https://github.com/johnymeng/flink-kubernetes-autoscaling/issues/19)

## Select and verify the workload

Use the timed DataStream Query8 JAR with internal bounded Person and Auction sources. The Azure directory also documents an 80k mixed-event Kafka SQL workload and a temporary 1k/s smoke configuration. Use the smoke profile only to check deployment plumbing. The performance series uses the following contract.

| Setting | Value |
|---|---|
| Entry class | be.uclouvain.gepiciad.nexmark.Query8 |
| Input arguments | `--q8-input-plan 180:5000:15000 --q8-release-epoch-ms <future-epoch-ms> --p-window 1 --window-size 10` |
| Parallelism | One Person source, one Auction source, one join subtask |
| Resources | One JobManager and one TaskManager. TM limit 2 CPUs and 3,328 MiB, process memory 3,072 MiB, managed memory 384 MiB, three slots |
| RocksDB | Managed memory enabled, LRU shard bits 0, write buffer 4 MiB. Record actual block-cache capacity; the lab observed 106.7 MiB |
| Lifecycle | Fresh job and cache per arm, zero retries, 600-second pod deadline. Generate for 180 seconds and allow the job to drain |
| Completion oracle | FINISHED, 900,000 Person and 2,700,000 Auction source outputs, 3,600,000 join inputs. The discard sink cannot establish output equivalence |

Inspect the submitted arguments and execution graph. The inspected cloud runner forces two subtasks per source and a 2:7 split, and cleans up after timed sampling. A TPS override alone cannot reproduce this experiment. Adapt the timed runner to preserve the source counts and wait for terminal counters. Replace lab SSH, kubecontext, registry and node bindings with the authorized Azure equivalents. Record the checkout SHA, image digests, JNI and benchmark JAR identities, rendered manifest, job ID, worker and namespace. Use identical artifacts in all arms. [Cloud runner](../../experiments/run_nexmark.py) · [Azure infrastructure guide](../../cluster/cloud/azure-q8/README.md) · [Original lab runner in the experiment workspace](../../../shards-q8-20261125/run_q8_pair.py)

## Qualify Azure storage

Run one full-load pilot on a dedicated on-demand TM worker. Place the RocksDB local directory on a dedicated SSD data disk. Record VM SKU, disk SKU, provisioned IOPS and throughput, caching mode and LUN. For the cloud renderer, set CLOUD_ROCKSDB_HOST_PATH to the run-owned mounted directory and verify the resulting mount inside the TM. Map it to the host block device. WASBS checkpoint storage is a separate path.

Collect one-second guest disk IOPS, throughput, queue depth and await during processing and drain. Export Azure Monitor data-disk bandwidth and IOPS consumed percentages by LUN and VM uncached bandwidth and IOPS consumed percentages. Include cached-path metrics when applicable. Aim for under 80% of both sustained limits as a pilot headroom target. Investigate sustained saturation, growing queues with rising latency, and reliance on burst credits. Correct the binding disk or VM limit and repeat the pilot before freezing the setup. Verify eligible RocksDB references and misses increase under load. [Azure disk metric definitions](https://learn.microsoft.com/en-us/azure/virtual-machines/disks-metrics)

## Run the comparison

Run one arm at a time on the same worker in order **A, B, C, C, B, A**. Set the following under spec.flinkConfiguration using the prefix `state.backend.rocksdb.a4s.`. Enable the RocksDB stack-distance-histogram metric for every arm.

| Arm | mrc-estimator | Estimator-specific settings |
|---|---|---|
| A | quickmrc | quick-mrc.sampling-rate=0.01, quick-mrc.histogram-bin-size=256 (1 MiB units on the exported axis) |
| B | shards | shards.sampling-rate=0.01, shards.hash-seed=0, shards.bin-size=4mb, shards.max-distance=4gb |
| C | shards | Same as B with shards.max-distance=512mb |

A uses the healthy comparison configuration from the lab. Its coarse QuickMRC bins also keep the grid consistent across Azure trials using different transport revisions. Record the deployed revision: PR #26 changed gauge transport after the original pilot.

Poll every five seconds. Over 45–170 seconds from input release, report median join inputs/s, TM cgroup CPU ms per 1,000 join inputs, median TM cgroup MiB, usable curves out of 25, actual cache capacity and cap evictions. Also report whole-window counter ratios, release-to-FINISHED time, terminal counts, restarts and disk headroom through drain. Keep manifests, raw counters, disk metrics and receipts in a fresh run directory. Remove only run-owned resources.

Compare C with B to isolate the cap change, and C with A to compare estimators. Report both orders and flag interrupted, storage-limited or telemetry-incomplete trials. Claim a throughput win only if it repeats in both orders. Report CPU and finish time separately.

**Follow-up for accuracy:** After the primary series, try 4% sampling with the 512 MiB cap and 4 MiB bins. At the original cap, 4% sampling reduced median absolute miss-rate error near the deployed cache from 0.99 to 0.51 percentage points across eight seeds. Changing one setting at a time keeps that accuracy tradeoff interpretable. Stateful autoscaling and recovery need a separate protocol.
