# Handoff: evaluate SHARDS through stateful scaling

## Execution status (2026-12-03)

- The unsafe 12 MiB path was reproduced from archived Azure curves and repaired in the common operator MPC/A4S feasibility logic. Twenty-five focused Java 11 tests passed. This is not estimator tuning and does not establish a calibrated safe memory floor.
- A deterministic checkpointed Q8 workload with stable UIDs, checkpoint-committed output and a bounded independent output oracle was built locally; deployed correctness remains a gate.
- The [comparison suite](shards-comparison-suite.md) declares qualification, paired trials, metrics and cutoffs. The [generality handoff](shards-generality.md) records the controlled locality workload and second-query work.
- Azure session started at 18:54:57 UTC with an independent 45-minute deallocation timer. The fixed-P Q8 control finished with checkpoint 20 and independently matched all61,850 oracle rows; original collector falsely timed out on terminal Justin500 and its failed receipt is retained. Both estimator forced transitions are qualified: exactly 167,750 committed rows each, all four source offsets restored from checkpoint 12, post-scale checkpoints complete, and about 6.5 seconds request-to-roster in these small-state controls. SHARDS retained one independently qualified canceled-writer temporary orphan; original failure receipt preserved. Capacity calibration and adaptive results are pending. Evidence lives in `outputs/azure-shards-quickmrc-suite-20261203/`; do not treat source/build tests as experiments.

## Objective

Evaluate whether SHARDS, compared with QuickMRC, helps A4S sustain changing workloads with correct state and output, timely recovery, and efficient CPU and memory allocation. The primary evidence is the complete scaling outcome: throughput, backlog, latency, recovery time, applied resources, and number of corrective actions. MRC accuracy and estimator overhead are diagnostic evidence, not the end goal. Do not improve overhead at the expense of throughput or adaptation without explicitly reporting the trade-off.

## Current evidence and limitations

- The earlier fixed-resource Q8 comparison showed materially different estimated curves and broadly similar throughput, with QuickMRC somewhat better over much of the run. The curves represent different observation periods: QuickMRC resets on metric updates, whereas SHARDS is cumulative for the physical cache lifetime. Without a matched reference, the curve plot alone does not establish accuracy. Fixed allocation also prevents either estimator from improving the allocation through scaling. See [prior Q8 measurements](../q8-shards-issue-19/README.md).
- In the Azure 30k Q8 run, separate slot-sharing groups allowed a real join scale-up from one subtask to two. The applied managed memory fell to 12 MiB per subtask, throughput collapsed, RocksDB warned about constant memtable flushing, and no post-scale checkpoint completed before cutoff. This proves an action occurred, not healthy scaling or a SHARDS-versus-QuickMRC outcome. See [run results](../../outputs/azure-q8-30k-isolated-20261203/RESULT.md) and its accompanying logs and manifest.
- In the earlier shared-slot run, A4S deferred the action because applied profiles could not be preserved. Separate groups resolved that specific precondition; always verify actual profiles and placement.
- Q8's current main sources and discard sink do not establish state/output correctness across rescaling. The Azure diagnostic used a separately rebuilt timed Q8 workload with checkpointed source offsets; preserve its artifact provenance and verify its source-parallelism restrictions.
- The available Azure VM is a temporary, constrained, burstable single-node setup. A fixed VM cannot demonstrate cloud-cost savings merely from smaller task profiles. Monitor credits and actual disk configuration, and use the user's revised $1.00 maximum per experiment when extra runtime adds useful evidence, tracking approximately $100 of phase credits; target $0.10–$0.25 for short diagnostics. Confirm the cost envelope and cutoff before each run.

## 1. Make stateful scaling trustworthy

First run a controlled actuation test with a stateful operator at parallelism 1 and a known 1→2 change. Choose a memory allocation based on observed usable capacity; 128 MiB per subtask is only an unverified starting candidate. Verify actual resource profiles, physical cache and write-buffer allocations, placement, and available slots.

Require a completed checkpoint before the action, restored source offsets and state, deterministic input and a committed output/state oracle, complete new running roster, resumed and sustained processing, and a completed post-scale checkpoint. Measure decision, request, cancellation, restore, running, processing recovery and backlog clearance separately. A forced action tests the mechanism, not the policy.

Investigate the unsafe 12 MiB result before an unrestricted policy comparison: trace the decision through MRC, MPC, selected memory, executor and actual resource profile; examine the cache-size-to-managed-memory conversion, write-buffer requirements, model costs and feasibility. Fix or constrain the responsible behavior using evidence. A common safety floor is acceptable if documented and its activation is reported. A fixed memory override is useful for actuation diagnostics but masks memory-selection differences and cannot be the decisive SHARDS comparison.

## 2. Compare adaptive outcomes on Q8

Run QuickMRC + A4S and SHARDS + the same A4S with the same image, native/runtime/operator revisions, workload and input schedule, storage, initial state, profiles, quotas and policy settings. Use fresh run-owned state and verify actual allocations and independently preservable profiles before releasing input. Do not force policy decisions in the comparison.

Use an open-loop low→high input step and continue long enough to assess recovery and backlog clearance. Calibrate first: the low rate must be sustainable at parallelism 1, while the high rate must exceed that capacity and be sustainable at parallelism 2 with enough spare capacity to clear backlog. The suggested 15k→30k is a candidate, not a validated profile; the previous run did not establish two-subtask capacity. If no useful gap exists on the current VM, adjust the workload/rate or wait for quota rather than treating physical infeasibility as a policy failure.

Use alternating paired trials, starting with two pairs and adding repetitions when variability warrants. Record CPU credits and storage conditions. Keep the autoscaler's metrics window, stabilization, utilization target and all other settings equal between arms. The previous three-minute metrics window and two-minute stabilization can dominate adaptation; test shorter settings separately. The prior one-hour scale-down interval is unsuitable for a short scale-down trial.

Declare the load schedule, arrival and backlog accounting, catch-up criterion, cutoff and safety limits before the run. Retain failures, held or deferred actions, and runs that do not recover; do not exclude them simply because the policy performed badly. Input offsets and replayed records need attempt-aware accounting. Do not infer correctness from source counters alone.

For every run collect:

- Offered, consumed and processed input, committed output, backlog trajectory and meaningful end-to-end latency where supported.
- MRC status, observation window and cache identity; MPC points, target demand, recommendation, requested/acknowledged/applied profiles, actual task attempts and scaling reasons.
- CPU and memory requested/applied/used over time, CPU credits, RocksDB cache and write-buffer data, flushes/compaction, disk reads/writes, latency and queueing, and checkpoint/restore timing.
- Number of actual resource changes, deferred actions, time to sustained catch-up and backlog clearance, and post-scale correctness.

Compare service and resource use jointly, including resource time during transition. A cache miss can be served by the OS page cache, so do not equate miss counts with physical disk reads. On this fixed VM report task allocations and VM provisioned resources separately; demonstrate actual cloud savings only with a setup that can change provisioned workers or VMs.

## 3. Check generality

After Q8 scaling works, use (a) a controlled keyed-state workload with a change in working set or locality at steady arrival rate, so that a memory response is meaningful, and (b) a second realistic stateful query such as Q5 or a suitable SQL workload after reviewing its source, state, sink and checkpoint contracts. Include a scenario that should not scale, to measure unnecessary disruption and overprovisioning.

The existing `ReadOnly` and `Update` motivation workloads name keyed state using the subtask index; inspect and repair this before relying on state preservation across parallelism changes. Their discard sinks also do not provide correctness evidence. Existing SQL replay/reset flows and imported checkpoint-aware tooling have different image and input contracts; do not assume they preserve continuous input without verification.

## 4. Hill climb SHARDS based on outcomes

SHARDS freshness after an abrupt change is a priority: cache-lifetime history can mix old and new behavior, while cache recreation during scaling may reset that history. Preserve cache/attempt identity and distinguish both cases. Evaluate whether a change reduces time to a useful decision and the need for corrective rescaling while preserving correctness, throughput and resource efficiency.

Use trace replay for targeted accuracy and sampling questions, and fixed-resource trials for diagnosing overhead or a specific causal hypothesis. Neither replaces adaptive tests. Compare identical access populations and time windows against an independent reference where possible; the prior cold-start trace is useful evidence but does not establish performance at a new decision boundary or after a workload change. Change one estimator parameter or implementation factor at a time and validate promising changes through the adaptive workload suite.

## Immediate next step

Prepare and execute the safe stateful transition and correctness gate, then calibrate the Q8 low/high rates and run the matched adaptive comparison. Stay on Azure; do not use the shared lab cluster for new experiments. Preserve existing unrelated workspace edits and use run-owned resources, evidence directories and cleanup.
