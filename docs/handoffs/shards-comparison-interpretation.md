# Interpreting the Azure SHARDS/QuickMRC comparisons

The question is whether estimator choice improves A4S's complete stateful
scaling outcome. Correct output and usable recovery qualify a trial; throughput,
backlog, resource time and corrective actions determine whether it helped.
A curve difference alone does not answer that question.

## What the controls establish

The [fixed SHARDS control](../../outputs/azure-shards-quickmrc-suite-20261203/q8-fixed-shards-02/qualification.md)
finished its sealed 60-second, 900-events/s input with completed checkpoints and
exactly 61,850 committed oracle rows. Its original collector failure remains:
Justin becomes unavailable after the JobMaster finishes, which hid FINISHED
from the old sampler. Independent output and lifecycle evidence qualify this
bounded fixed-allocation run; they do not turn its collector receipt into a
successful collection.

The [SHARDS forced-transition qualification](../../outputs/azure-shards-quickmrc-suite-20261203/q8-transition-shards-01/terminal-orphan-qualification.json)
uses a different, 120-second input. The join changed from one to two tasks,
all four source offsets matched restored checkpoint 12, the new roster ran,
later checkpoints completed, and 167,750 finalized rows matched the independent
oracle exactly. Its original strict failure is retained. A 2,800-row temporary
file from a canceled writer was fully covered by committed output; it was
neither counted nor committed. The explicit terminal-orphan qualification
requires FINISHED writers, restoration receipts and exact committed output.

These controls establish a working mechanism for these bounded inputs,
resources and artifacts. The forced action does not test whether A4S would
choose it. New RUNNING tasks do not establish recovered capacity. The
QuickMRC counterpart is pending at this document's creation; its own receipts
must establish the same properties before either arm is qualified. Differences
in control duration or newly enabled instrumentation preclude treating their
raw rates as a matched estimator result.

## Why the old 30k case should no longer select 12 MiB

The repaired common MPC logic rejects an inverse-curve fallback when no
observed point satisfies the required miss rate. With configured hit cost
5 microseconds and total miss cost 5 milliseconds, a 30,000-record/s target
requires miss fraction at most 0.00567 at P=1 or 0.01235 at P=2. The archived
regression curve bottoms out near 0.04262; at its actual modeled demand
28,729.75, the limits are still only 0.00597 and 0.01294. No represented
capacity meets either target. The [regression test](../../sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/test/java/org/apache/flink/autoscaler/a4s/MemoryParallelismCurveTest.java)
therefore expects an empty MPC for P<=2.

For that curve and those assumptions, expect no A4S memory override and
preservation of the applied profile. Ordinary throughput scaling can still
recommend parallelism changes. This is model infeasibility, not proof that the
physical machine cannot process 30k/s or that a different future curve will
remain infeasible. The repair does not calibrate fixed service costs, cache
capacity versus managed memory, or a safe minimum memory allocation.

## How to score subsequent paired trials

- Qualify the same artifacts, input schedule, output oracle, allocation,
  source partitioning, storage and effective policy settings in both arms.
  Record the common memory-base reservation and actual requested/applied
  managed memory, cache capacity, memtables and flushing.
- Require a calibrated low/high capacity gap. Fixed source generation, the
  join, output encoding/commits and checkpoint I/O share the VM. Backlog alone
  does not identify which component saturated. Achieved offered-limited
  throughput is a capacity lower bound, not a ceiling.
- Compare decision-to-sustained-processing and backlog clearance, including
  restore, cold caches, interrupted service and resource time. Use source
  logical positions and same-attempt task deltas; do not count replay as new
  logical progress or equate source counters with committed output.
- Score holds, deferred actions, failed recovery and unnecessary rescaling.
  QuickMRC's reset intervals and SHARDS's cache-lifetime history differ;
  distinguish new cache generations from stale cumulative history. Keep the
  3-minute metrics window and 2-minute stabilization equal across paired arms.
- Retain CPU-credit, disk and placement evidence. A miss may hit the OS page
  cache. Smaller task profiles on one fixed VM do not demonstrate cloud-cost
  savings. Use alternating pairs and retain failures rather than selecting
  only recovered trials.
