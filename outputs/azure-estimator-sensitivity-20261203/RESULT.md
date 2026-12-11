# Fixed-allocation Q8 estimator study

## Outcome and scope

On 2026-12-03/04, 11 serial bounded Q8 trials ran on the existing Azure
`Standard_B4as_v2` single-node VM. Each used the checkpointed internal Q8
sources, source parallelism 2+2, join parallelism 1, a nominal 9,000
records/s for 360 seconds, a 10-second event-time window, managed RocksDB,
and no adaptive scaling. These are fixed-allocation observations, not
stateful autoscaling results. The physical block cache was approximately
127,826,407 bytes (121.9 MiB); this does not validate a safe memory floor.

Five SHARDS sampling rates (0.1%, 0.5%, 1%, 3%, 10%) were run with 4 MiB
bins; at 1%, 1, 2, 4, and 8 MiB bins were run. SHARDS 1%/4 MiB and
QuickMRC 1%/1 MiB each have two trials. All other configurations have
one. The sequence was SHARDS 1%, QuickMRC, SHARDS 0.1%, 0.5%, 3%, 10%,
SHARDS 1/2/8 MiB, QuickMRC, SHARDS 1%. This is not a randomized factorial
or enough repetitions to attribute small performance differences.

Each job finished and each final committed output multiset matched the same
independent bounded oracle: 5,436,050 rows, no missing/extra rows or pending
files. Two runner results passed directly. Nine runners failed the Kubernetes
`cp` step after the job finished; those original failure receipts and partial
copies remain. Their complete outputs were separately copied from their
run-owned hostPaths and passed `independent-verification.json`; do not read
the original `passed: false` as if it had been overwritten.

The existing interrupted P2 job was found FINISHED. Its deployment, pod
evidence and previous JobManager log were archived, and its committed output
was independently verified: 13,292,650 rows exactly, no pending files.
The user authorized stopping old deployments; the P2 deployment and failed
helper were removed, while its hostPath was preserved. Its earlier local
samples remain incomplete, so this does not establish the P2 capacity gate.

All new Flink deployments and helpers were removed by their own runners.
The VM was deallocated and its [receipt](vm-deallocation-receipt.json)
states `VM deallocated`. Persistent VM disks and public IP were not deleted
and can continue to incur charges. No actual billing receipt is claimed.
An independent systemd deallocation timer was established before startup
and stopped only after deallocation was confirmed.

### Follow-up trace attempt

A separate trace-enabled native library was built from the same FRocksDB
source, using the previous diagnostic hook with a 4 GiB cap and sampling
frequency 1. The substituted Flink distribution was verified to differ from
the original only in `librocksdbjni-linux64.so`; a local JNI, SHARDS
histogram and trace-open smoke passed. This was a separate diagnostic
artifact, not the native library in the 11 untraced performance trials.

The follow-up Azure run `sens-trace-01` was interrupted by signal 15.
Its collector recorded `passed: false`; no terminal correctness outcome
was established. The deployment was cleaned up and its 217 MiB trace and
partial output were copied and preserved. The trace SHA-256 on the VM and
locally matched:
`a56df96ecf6ea125f424210aefc4d08bc5439d70994ef7872673730ef597012e`.
An independent-capacity replay parsed 1,275,849 eligible trace accesses, but
the last live SHARDS gauge at about 346 seconds reported 540,972 references.
The intervals and/or populations are therefore not yet reconciled. Do not
use this trace as a qualified reference for the live SHARDS curve until the
difference and interruption boundary are explained. The VM was deallocated
again; see [trace-session receipt](vm-trace-deallocation-receipt.json).

## Plots

* [Live: workload, join input, SSTs, cache and source backlog](azure-workload-context.png)
* [Live: MRC snapshots](azure-mrc-snapshots.png)
* [Live: native miss-rate and SHARDS reference counters](azure-miss-rate-and-samples.png)
* [Live: sampling-rate throughput, CPU and container memory](azure-sampling-cost.png)
* [Live: bin-width throughput and CPU](azure-bin-cost.png)
* [Historical trace: sampling and bin-width MRC MAE](historical-mae-sweep.png)

The historical MAE plot **is not an Azure accuracy result**. It replays the
previous local Q8 MiniCluster's 128 MiB size-capped cold-start trace prefix:
1,541,441 complete trace records, 525,915 eligible data-block references,
against its independently simulated per-capacity byte-LRU references. It uses
eight SHARDS hash seeds, 13 declared capacity points from 8 to 512 MiB, and
the latest grid point at or below each capacity. The shaded band is one
standard deviation across seed-level MAEs, not a confidence interval from
independent workload trials. All five requested rates and 1/2/4/8 MiB bins
were replayed; data is in [historical-sweep.csv](historical-sweep.csv).
At 4 MiB bins its mean MAE was 4.689, 1.501, 1.396, 1.014 and 0.520
percentage points, respectively. This trace does not represent the new
longer Azure workload or establish QuickMRC MAE.

Replay used the previous study's source and shared native library, not an
assumed binary match with the deployed Azure image. At 1%/4 MiB/seed 0 its
snapshot matched the archived snapshot in every field except elapsed
estimator time. Historical trace SHA-256:
`8cfc986518aefc97628fc909b5723cb55352b369382d5a488a3935ee0f25b209`;
historical library SHA-256:
`ae0d8c0d0e6081c3244a6ee68404cf9615e6f0d61099e0850447a4394b2b86a2`.
See the previous study's
[reproduction guide](/home/jzhang/workspace/shards-issue19-followup/REPRODUCE.md).

## Reading the live results

The [summary](plot-summary.json) uses nominal seconds 60–330, nearest
available same-attempt Flink counter samples and nearest TaskManager cgroup
samples. Flink metrics are cached and the cgroup and Flink queries are
asynchronous; exact boundary alignment and small differences are uncertain.
Mean measured arrival and join-input rates in these windows ranged around
8,779–9,023 records/s; observed lower-rate points also had lower actual
arrival, so they do not establish a throughput limit. The baseline pairs
were near 9k/s. SST size increased substantially and cache usage rose
toward the measured physical cache capacity.

TaskManager cgroup CPU was approximately 39.6–43.3 ms per 1,000 join inputs
across the five single-rate points. This is whole-container CPU, not
estimator-only CPU. Container memory was roughly 2.7–2.8 GiB and includes
other process/container memory and charged file cache; it is not estimator
metadata memory. The single-point variation is descriptive, not proof of
an estimator or sampling overhead trend.

Raw SHARDS MRCs are cumulative over the cache lifetime; QuickMRC resets
on the metric update cycle. They do not cover the same observation
interval. During the 60–330-second QuickMRC baseline window, its available
curves covered only about 3–4 MiB, well below the roughly 122 MiB physical
cache. The plots do not extrapolate them to the operating point. The broad
native RocksDB cache-hit/miss counters include data, index and filter
populations, unlike SHARDS eligible user data-block references. The
discrepancy between native ratio and the SHARDS estimate is a diagnostic,
not an accuracy score. Missing or empty curves remain recorded in samples.

The native SHARDS histogram contains cumulative eligible/sampled references,
cap evictions, tracked entries and sampled-update elapsed nanoseconds.
Summary deltas are in `plot-summary.json`. The native timer uses a steady
clock and excludes hashing and lock acquisition: it is neither full overhead
nor CPU time. `trackedBytes` is represented block charge, **not metadata
allocation**.

## Remaining work

* Capture a complete, uncapped, position/timestamp-qualified block-access
  trace from the Azure Q8 workload with a purpose-built matching native
  artifact; validate trace completeness and admission semantics. Replay it
  through the independent byte-LRUs for Azure MAE and temporal reference
  curves. Existing deployed runtime does not expose a trace switch.
* Qualify a faithful QuickMRC replay or an equivalent same-population
  reference before plotting its MAE or a direct SHARDS-versus-QuickMRC
  accuracy comparison.
* Instrument native snapshot/encoding/end-to-end export duration and
  estimator-specific allocated metadata memory. These were not measured
  in this live series. Whole-container memory is not a replacement.
* Add repetitions and control for metric freshness, CPU credits and I/O
  before making performance claims. The workload uses internal Q8 sources,
  not Kafka; its backlog is logical source backlog.
* P2 capacity qualification, calibrated memory safety, adaptive comparisons,
  and generality cases remain separate unfinished checklist items.

Plots can be reproduced with
`/home/jzhang/workspace/shards-q8-20261125/plot-env/bin/python experiments/shards-comparison/plot_sensitivity.py`.
The archived run directories contain manifests, settings, artifact hashes,
raw REST samples, cgroup samples, output verification and logs. The workload
JAR SHA-256 is
`6036253a4d3feada8e2814c6f0560a4f76abfc776caa0e6a37ea7ed7c5104ad0`.
