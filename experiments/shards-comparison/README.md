# Stateful Q8 correctness workload

This harness includes the Q8 correctness workload and the comparison tools.
The original artifact passed bounded fixed and forced-transition Azure controls;
the adaptive comparison remains unfinished. See
[`docs/handoffs/shards-stateful-scaling-plan.md`](../../docs/handoffs/shards-stateful-scaling-plan.md)
for current status and the next decision. It derives `Q8ReplaySource`,
`Q8InputPlan` and Query8 from
`/home/jzhang/workspace/a4s-azure-build-20261203/q8-isolated/`, the source used
for the earlier `7390d646cb8c667f3e4ecbb51fc63fc1ea644f95069b65e55fd01ebd1c6bff7c`
workload JAR. The rebuilt workload is a new artifact; do not reuse that hash.

Changes: sealed replay input is required, sources/join/sink have explicit stable
UIDs, and the discard sink becomes a checkpoint-rolled `StreamingFileSink`.
Output rows identify window start, person ID, auction ID, Base64 person name
and reserve. Both comparison arms must use this same artifact and output
storage configuration. Recalibrate capacity because output I/O changes cost.

## Build and oracle

```bash
mvn -B -ntp -f experiments/shards-comparison/workload/pom.xml package
java -cp experiments/shards-comparison/workload/target/Query8.jar \
  be.uclouvain.gepiciad.sources.Q8Oracle \
  '10:1000:3500' 2 2 10 /tmp/expected.tsv
python3 experiments/shards-comparison/verify_output.py /tmp/expected.tsv \
  /path/to/downloaded-run-owned-output
python3 -m unittest discover -s experiments/shards-comparison -p test_verify_output.py -v
```

Oracle arguments are input plan, person parallelism, auction parallelism,
window seconds, and output file. Rates are **per source partition**. It
independently builds the bounded relational join over generated inputs and
compares output multiplicities, so missing outputs and replay duplicates fail.
It shares deterministic Nexmark generation and row encoding with the workload,
but no Flink window, keyed-state, checkpoint or sink implementation. This is
not an independent check of Nexmark's generator itself. Empty expected output
fails qualification. The example yields 166,750 expected rows locally.

For workload submission use main class `be.uclouvain.gepiciad.nexmark.Query8`,
`--q8-input-plan`, `--q8-release-epoch-ms`, `--p-person-source 2`,
`--p-auction-source 2`, `--p-window 1`, `--window-size 10`, and a fresh
`--output-path`. Configure periodic checkpoints and durable run-owned output
storage accessible from every worker; local task directories are insufficient.
Keep both source parallelisms fixed across restore: replay state deliberately
rejects changed partition assignment or changed plan/release timestamp.

## Qualification contract for each configuration

Before input release: complete expected RUNNING roster, zero emitted source
records, a completed checkpoint, independently preservable applied profiles,
and actual physical cache/write-buffer/slot allocations. Use a fresh run-owned
output directory and preserve artifact hashes, source files, effective settings
and pod image IDs.

For a controlled join 1→2 action: capture decision/request/cancellation/restore
and task attempt timelines. Verify `Q8_INPUT_OFFSET action=restore` against the
snapshot of the checkpoint actually restored for **every source partition**.
Verify the join restores that checkpoint and reaches a complete two-subtask
running roster, then measure sustained processing and backlog clearance. A
completed checkpoint triggered after the new roster is RUNNING is mandatory.

After the sealed input drains, wait for terminal watermarks/windows, final
output commit and job completion. Download only that run's output, retaining
bucket directories. The verifier counts final `part-*` files and excludes
hidden pending/in-progress files. Verify no pending files remain and archive
sink/checkpoint evidence; the script cannot establish commit semantics for an
arbitrary copied file or prove source restoration by itself. Preserve exact
expected and actual rows and the JSON report.

The inherited max-observed event-time watermark strategy is unchanged. A
mismatch may reveal late-record/window behavior as well as restore problems;
retain that failure and investigate it rather than redefining expected output
from what Flink happened to emit. A fixed-parallelism control with the same
sealed input is required before the rescale gate. Watermark progress and
finish/commit behavior was later exercised in the original bounded Azure
controls, but changes to the artifact, checkpoint interval or workload still
require the relevant fixed and restore checks.

Initial local validation: Maven package passed with JDK 25 targeting Java 11;
Python verifier tests passed (2); the bounded oracle generated 166,750 rows for
the example. Subsequent Azure results and their limitations are recorded in the
handoffs; this initial build is not evidence for a different artifact.

This directory is exempted from the local `experiments/*` exclude. Do not
include `target/`, `__pycache__/`, generated JARs, or large raw output in source
commits. The raw run data remains separate from the source and compact result
summaries.

## Control runner (parent owns Azure VM lifecycle)

```bash
python3 experiments/shards-comparison/run_control.py \
  --kubeconfig /path/to/azure-kubeconfig --context default \
  --namespace a4s-smoke --run-id q8-fixed-shards-02 \
  --image localhost/a4s-q8-isolated:20261203 \
  --helper-image localhost/a4s-q8-isolated:20261203 \
  --node ACTUAL_SINGLE_NODE_HOSTNAME --mode fixed \
  --output-dir outputs/q8-fixed-shards-02
```

Add `--dry-run` with a fresh output directory to render without cluster calls.
For forced rescale use a fresh run ID/output directory and
`--mode transition --force-after 45`. For QuickMRC use `--estimator quickmrc`.
This runner disables adaptive autoscaling; these are correctness/mechanism
controls, not the policy comparison.

The runner stages the local rebuilt workload JAR through a root helper pod into
a fresh per-run shared hostPath, then mounts that path into every Flink pod.
`--workload-jar` and `--oracle-jar` default to the built workload artifact and
must hash-identical. This allows use of the existing matching runtime image
without exporting another full image. The helper alone runs as root to create
permissions on that fresh path; it is deleted during cleanup. State/output
files are retained on the VM for diagnosis, so VM-level cleanup belongs to the
parent. This hostPath is task-durable on one node, not VM-durable storage.

Startup uses an explicit release-file gate in the source: no input is emitted
until the runner has seen the complete expected roster, zero source output,
a completed checkpoint and applied profiles for every vertex. It then creates
the release file and waits for the sealed wall-clock plan. Failure or runner
loss before qualification leaves that file absent. The new gate requires the
rebuilt JAR, not the old archived timed JAR.

The runner saves attempt-aware REST metrics, checkpoint snapshots, profiles,
TaskManager roster, command receipts, final logs and output before scoped
cleanup. In transition mode, it preserves applied profiles, pins the sources
to their current parallelism and requests join parallelism 2 through Justin.
It requires a complete new roster and a checkpoint triggered afterward, drains
the sealed input, verifies committed outputs against the oracle, and checks
all source restore offsets against snapshots of the checkpoint actually
restored. Missing restoration receipts fail qualification. Source attempts
that survive without restore need additional continuity qualification; this
runner currently fails closed for that unsupported case.

`result.json` distinguishes failure reasons. Partial output is copied on
failure where available; failures remain evidence. No VM start/deallocation,
operator replacement, broad cleanup, or namespace deletion is performed.
Per-experiment monetary cutoff must be enforced independently by the parent.
Local tests now include four verifier/control-gate cases. Artifact hashes and
source snapshots are captured in each fresh output directory.

## Calibration and adaptive trials

`run_adaptive.py` accepts the control runner's cluster/image/run flags, plus
`--mode calibration --parallelism 1` (or `2`) and a required sealed `--plan`.
For adaptive trials use `--mode adaptive --parallelism 1`. Its source vertex
IDs are derived from explicit UIDs using Flink's Guava Murmur3-128 convention
and verified against runtime names/IDs before release. Sources are excluded
from scaling and MRC requirements; max join parallelism is 2 and CPU quota 3.
Metrics window 3m, stabilization 2m, utilization 0.7 and boundary 0.1 are common
between arms. These timings must fit the chosen plan.

`--memory-base-mb 128` selects the existing A4S base reservation, common to both
arms. The executor adds it to curve-selected managed memory and the policy
subtracts it from its memory-search budget. This constrains recommendations
and affects the search; it is not a calibrated cache-to-managed-memory
conversion. 128 MiB is unvalidated until calibration; the earlier healthy
initial allocation was about 147 MiB. Requested/applied profiles and operator
logs preserve which decisions received the reserve. Fixed allocation
calibration still uses its actual deployed profile, rather than this policy
base, because no adaptive decisions are issued.

For two alternating paired trials, `run_abba.py --run-prefix PREFIX
--output-root outputs/PREFIX` forwards other arguments to adaptive runs and
executes SHARDS, QuickMRC, QuickMRC, SHARDS. Add `--dry-run` to render all four.
It retains failed runs and stops if scoped cleanup fails. Run this only after
qualified P1/P2 calibration demonstrates a useful gap. Timing, CPU credits,
storage and VM cutoff remain parent responsibilities.

`analyze_calibration.py RUN_DIR --protocol calibration-protocol.json
--output RUN_DIR/calibration-analysis.json` uses declared stage boundaries,
source logical positions/backlog and same-attempt join counter deltas. It
rejects attempt/profile changes or inadequate measurement coverage, requires
completed checkpoints and exact final output. `--compare OTHER_ANALYSIS.json`
checks whether a matched P1/P2 pair supplies sustainable low demand and a high
rate exceeding demonstrated P1 service while leaving >=20% of demonstrated P2
capacity. Offered-limited rates establish lower bounds, not capacity ceilings.
Source generation, output I/O and CPU sharing can limit the whole system;
backlog alone does not identify the join as the bottleneck.

## Larger oracle runs

Both current runners use external-sort output verification (128 MiB sort
workspace plus scratch disk) rather than a full in-memory output Counter.
For bounded oracle generation:

```bash
bash experiments/shards-comparison/tools/build.sh
java -Xmx128m \
  -cp experiments/shards-comparison/tools/target/q8-oracle-tools.jar:experiments/shards-comparison/workload/target/Query8.jar \
  be.uclouvain.gepiciad.sources.Q8BoundedOracle \
  '10:1000:3500' 2 2 10 /tmp/expected.tsv
```

The separate tools JAR retains persons from one event-time window. It checks
that generated timestamps are monotonic and fails if that assumption changes.
It matches the full-relation oracle byte-for-byte on five tested cases,
including unequal source partition counts, stage changes, window changes and
empty input categories. `run_adaptive.py --oracle-tools-jar
experiments/shards-comparison/tools/target/q8-oracle-tools.jar` selects it,
recording tools/source hashes separately without changing the workload JAR.
The optional bounded oracle does not change the deployed workload or policy.

## Canceled-writer temporary files

Default verification remains strict about temporary files. The explicit
`--allow-terminal-orphans` runner flag qualifies them only when REST shows the
sealed job and every vertex FINISHED, source restore receipts match the
checkpoint actually restored, the finalized part-file multiset exactly matches
the independent oracle, and every temporary file's row multiplicities are
already covered by finalized output. Temporary bytes are never committed,
counted as output, deleted or renamed by this verifier. The report retains
each path, hash, size, row count and uncovered multiplicity.

This qualification matches the inspected local filesystem sink lifecycle:
`Buckets.close()` disposes active part writers, their disposal closes the
stream, and `LocalRecoverableFsDataOutputStream.close()` closes its file handle
without deleting the temporary path. An unsnapshotted canceled writer can
therefore leave an unused temporary file while restored processing creates
finalized output. This is not permission to ignore temporary files while a
writer is active or while committed output is incomplete. A malformed,
uncovered or otherwise unqualified temporary file still fails.

The external verifier's standalone flag also requires a
`--terminal-evidence evidence.json` receipt. For historical runs, write a
separate qualification report and retain the original failed runner result.
The first SHARDS transition's original failure is preserved; its independent
`terminal-orphan-qualification.json` records exact 167,750 finalized rows and
2,800 fully covered orphan rows with verified checkpoint-12 restoration.

Current control/adaptive manifests explicitly enable RocksDB cache capacity,
cache usage, active/all memtable size, live SST size, byte reads/writes,
running/pending flushes and cache hit/miss metrics. Physical cache capacity is
collected directly, rather than inferred from the managed-memory reservation.

## Adaptive qualification correction after the first P1 calibration launch

The future adaptive/calibration driver now qualifies every observed
post-startup target/profile/attempt change, including memory-only actions at
parallelism 1 and successive actions. Each needs a complete RUNNING roster and
a checkpoint triggered afterward. Superseded or unfinished actions remain
explicit unqualified outcomes. A request that never produces an observed
applied change cannot pass this action gate.

Any attempt greater than zero, reported restored checkpoint, or logged source
restore requires actual checkpoint IDs and exact snapshot/restore receipts for
all source partitions, independently of temporary-file presence. All observed
or logged restored checkpoint IDs are checked. A no-change calibration needs
no restoration. Job-ID changes are unsupported and fail qualification. Actions
wholly hidden between collector polls still require log audit; observation
timestamps are not exact request or cancellation times.

The running first P1 calibration retained its original snapshotted driver;
this correction applies to later launches. The workload JAR and control runner
were not changed. Calibration analysis additionally reports source-arrival-
inferred duration alongside collector wall time because MetricFetcher can
reuse older snapshots. Positive logical backlog growth remains evidence of
queue growth; strict sustainability is not relaxed by the diagnostic timing
band.
