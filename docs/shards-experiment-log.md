# SHARDS experiment log

## 2026-11-25 — Nexmark Q8 fixed-resource pilot

**Outcome.** SHARDS returned usable miss-rate curves on all 50 measurement polls. QuickMRC returned `INVALID_HISTOGRAM` on all 50. All four jobs consumed their full input and ran to completion without pod restarts. This pilot measured estimator telemetry and workload cost under fixed resources. Rescale behavior and curve accuracy remain open.

### Setup

- Used the bounded DataStream Nexmark Q8 join as a short, repeatable RocksDB workload. Flink sources generated 5,000 persons and 15,000 auctions per second for 180 seconds, for 3.6 million input records. The jobs then drained to completion. The replay avoided the shared Kafka cluster and the Q20 experiment's reset and replay coordinator.
- Ran QuickMRC → SHARDS → SHARDS → QuickMRC sequentially on `c167`, with a fresh cache for each trial. The reverse-order pair helps check whether the result repeats with the run order flipped. Both arms used 1% sampling. SHARDS used hash seed `0`. The join ran at parallelism 1. The TaskManager had a 2-core, 3,328 MiB container limit and the observed RocksDB cache capacity was 106.7 MiB.
- Fetched the work repo and pinned runtime `8981c332c737a4ef63b6aa75753081d07cd07027`. The bounded Q8 workload came from `e7cc095a743dba32f40578d57b11be124d288012`. Both arms used the same rebuilt DataStream-only image with the pinned FRocksDB JNI library. The manifest check confirmed that the estimator was the only configuration difference after normalizing resource names. [Estimator switch PR](https://github.com/johnymeng/flink-kubernetes-autoscaling/pull/10)
- Preflighted the worker, ran one JobManager and one TaskManager at a time in the dedicated `jason-shards-q8-abba` namespace, and used pod-local state storage. The runner removed the namespace afterward. All 24 pods running before the experiment were still running on the same nodes at the post-run check.

### Measurements

Poll every five seconds and summarize 45–170 seconds after input release. Measure join input throughput using Flink's vertex record counters. Normalize TaskManager cgroup CPU time by join inputs. TaskManager cgroup memory includes the JVM, native memory, and page cache. Measure completion from planned input release to Flink's final job timestamp. Check terminal source and join record counts, the running image digest, pod restarts, and SHARDS header and bin consistency.

| Trial | Usable curves | Median join inputs/s | Median TM CPU ms per 1,000 join inputs | Median TM memory (MiB) | Finish time (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| QuickMRC 1 | 0/25 | 16,345 | 111.4 | 2,426 | 250.2 |
| SHARDS 2 | 25/25 | 14,447 | 131.3 | 2,220 | 249.2 |
| SHARDS 3 | 25/25 | 14,322 | 131.3 | 2,202 | 252.9 |
| QuickMRC 4 | 0/25 | 15,989 | 115.6 | 2,277 | 255.8 |

- Across the two pairs, SHARDS used 14–18% more TaskManager CPU per join input, processed 10–12% fewer join inputs per second in the measurement window, and used 3–9% less median TaskManager cgroup memory. Completion times were within seven seconds. These are whole-job resource measurements from two pairs, with QuickMRC in a persistent telemetry failure after warm-up.
- The largest valid histogram gauges observed were 63,107 bytes for QuickMRC and 8,666 bytes for SHARDS. Both SHARDS runs passed the histogram consistency checks and reported zero cap evictions in the window. Cap behavior under pressure remains unmeasured in Q8.
- Plot throughput, CPU per record, and memory on aligned time axes. Plot miss rate against cache capacity on a log axis and mark the deployed cache size. Show per-run availability alongside the curves. Label the surviving QuickMRC curves as warm-up snapshots. QuickMRC poll intervals and SHARDS cache-lifetime observations cover different references, so their plotted heights cannot establish relative accuracy.

### QuickMRC triage

The REST endpoint rejected the join histogram for the entire measurement window in both QuickMRC trials. Workload completion and autoscaler behavior answer different questions. With no usable curve, A4S skips curve-based sizing for that vertex. The executor can still apply a throughput-driven parallelism change while preserving the deployed resource profile. If it cannot verify the applied profile, it defers the rescale. This is the fallback in the tested source revision. The pilot did not run the operator or exercise that fallback live.

Fix this as a separate autoscaling issue if QuickMRC remains a supported option. Require a healthy curve before using QuickMRC as the control for a cache-aware comparison. A run with persistent invalid curves can still serve as an explicitly labeled missing-curve fallback trial.

### Follow-up experiments

1. **Short autoscaling pilot.** Keep Q8 as the first candidate. Add a repeatable low-rate plateau, load step, and sustained high-rate plateau long enough to cover metrics collection, stabilization, checkpointing, and catch-up. Pin matching runtime and operator revisions, checkpoint settings, starting parallelism, and resource profiles. Confirm both estimators are delivering curves before the load step. Use distinct run IDs and checkpoint paths. The existing [checkpoint-aware runbook](../experiments/1729-checkpoint-aware-rescaling/README.md) has useful transaction and timing conventions. It describes separate workloads whose Kafka and producer mechanics need separate validation before reuse with Q8.
2. **Time each stage.** Capture the load step, first usable post-step curve, decision and target, completed checkpoint if applicable, apply request, replacement graph `RUNNING`, first resumed join output, and lag recovery. Compare decision delay, apply-to-running time, interruption, and total catch-up separately. Count actual applied changes and record old/new parallelism and managed memory, plus deferred or failed requests. A new execution graph alone does not establish that resources changed. A matched, forced target can isolate execution timing from the estimator's choice of target.
3. **Accuracy and cap pressure.** Capture one Q8 RocksDB block-access trace and replay the same admitted references over independent cache capacities using `shards_trace_replay --capacities` and an exact LRU reference. Align the reference interval and warm-up, and use the same block charges and admission semantics. Compare absolute miss-rate error near the physical cache capacity and across the sizing range. Report sample counts and evictions. Sweep the sample cap and seed separately from the first end-to-end rescale pair.

### Evidence

The local bundle is `../shards-q8-20261125/` relative to the repo root. The archive contains the runner, verifier, plots, raw samples, rendered manifests, and build provenance. [Evidence archive](../../shards-q8-20261125/q8-paired-evidence.tar.gz) · [SHA-256](../../shards-q8-20261125/q8-paired-evidence.sha256) · [Run verification](../../shards-q8-20261125/c167-q8-abba/verification.json)

[Miss-rate curves and availability](../../shards-q8-20261125/c167-q8-abba/q8-miss-rate-curves.png) · [Throughput, CPU, and memory](../../shards-q8-20261125/c167-q8-abba/q8-throughput-overhead.png)

```sh
python3 verify_q8_pair.py c167-q8-abba
python3 plot_q8_pair.py c167-q8-abba
```

Run these from the extracted archive root with Python 3 and Matplotlib installed. The tested image digest is `sha256:5e370e6b3c661097da5718ec906b6f1ccd67c8c81a401de5e7315fb4e318f53f`.
