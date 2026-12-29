# Handoff: evaluate SHARDS through stateful scaling

## Execution status

- The unsafe 12 MiB path was reproduced from archived Azure curves and repaired in the common operator MPC/A4S feasibility logic. Twenty-seven focused Java 11 tests passed on the rebased checkout on December 11. This is not estimator tuning and does not establish a calibrated safe memory floor.
- A deterministic checkpointed Q8 workload with stable UIDs, checkpoint-committed output and a bounded independent output oracle was built. The original small fixed and forced controls passed the qualified checks below; different workload, checkpoint and runtime configurations must be checked separately.
- The [comparison suite](shards-comparison-suite.md) declares qualification, paired trials, metrics and cutoffs. The [generality handoff](shards-generality.md) records the controlled locality workload and second-query work.
- Azure session started at 18:54:57 UTC with an independent 45-minute deallocation timer. The fixed-P Q8 control finished with checkpoint 20 and independently matched all61,850 oracle rows; original collector falsely timed out on terminal Justin500 and its failed receipt is retained. Both estimator forced transitions are qualified: exactly 167,750 committed rows each, all four source offsets restored from checkpoint 12, post-scale checkpoints complete, and about 6.5 seconds request-to-roster in these small-state controls. SHARDS retained one independently qualified canceled-writer temporary orphan; original failure receipt preserved. Capacity calibration and adaptive results are pending. Evidence lives in `outputs/azure-shards-quickmrc-suite-20261203/`; do not treat source/build tests as experiments.
- As of December 11, repeated Q8 capacity checks have not found a reliable load at which one join task falls behind and two can catch up with the protocol's margin. There is still no calibrated memory floor or matched adaptive result. The [December 11 handoff](shards-20261211-progress.md) summarizes the runs and the checkpoint-mode configuration mistake.
- Local verification on December 11: 20 Q8/comparison Python tests, 10 generality Python tests and 4 cloud-renderer Python tests passed, in addition to the 27 Java tests above. No new Azure trial or image build was run for this plan update.
- The read-mostly locality experiment subsequently completed both fixed allocations, both forced restores, and the four adaptive trials. The larger fixed cache reduced expanded-phase work per record. SHARDS made larger autonomous increases than QuickMRC, but its final increases arrived only 15 and 8 seconds before input stopped; a sustained service benefit was not established. All eight live trials passed exact output. See the [locality pilot result](../../outputs/locality-adaptive-qu-20261211223255/RESULT.md). The VM is deallocated; Q8, Q5 and the separate no-locality-change comparison remain open.

## Decision, 2026-12-11: stop the open-ended Q8 search

**The next question is what is limiting the test, not which Q8 rate to try
next.** Spend at most two new short Q8 runs on the specific check below.
Then either use a clearly supported remedy or move the primary experiment to
the controlled locality workload. Do not continue changing one rate, window
or checkpoint interval at a time without a stated question and stopping point.

Be realistic about next experiment steps. Hill climbing by "changing a parameter by 0.01" is useless and slowing us down. Be bolder with experiments.

### What the existing data says about hardware

- The Azure node reported **four vCPUs**; the Q8 deployment requested three
  for the TaskManager and 0.5 for the JobManager, with Kubernetes and the
  operator sharing the same VM. More vCPUs might help, but this is not proof
  that the vCPU allocation is the limiting resource.
- In the December 11 P2, 10-second-checkpoint run, the nominal 20k/s window
  processed about 16.7k/s and backlog grew by about 388,000 records. From
  the saved host `/proc/stat` samples nearest the observed window endpoints
  (17:38:15–17:40:05 UTC),
  approximately **20.8%** of aggregate CPU time was user/system/interrupt
  execution, **36.7%** was Linux I/O wait, and **42.3%** was idle. These are
  percentages across all four vCPUs, not per-task CPU or a measurement of
  how long a particular Flink operator waited. Linux I/O wait is time that
  CPUs were idle while I/O was outstanding; it does not identify the waiting
  process or prove the disk hit its provisioned limit. The same window had
  roughly 58 MB/s host writes, 16 MB/s host reads and 67% device busy time.
  See the [result and qualifications](../../outputs/azure-p2-20261211/RESULT.md),
  `node-telemetry.txt` and `provisional.json`.
- This is not just one isolated I/O-wait reading: in an earlier P1 run, the
  last 50 seconds of the high-load stage showed about 40% host I/O wait and
  179 ms average write wait on `sda`. Coverage started late, so those figures
  do not describe the whole stage. That run did not capture container CPU
  throttling. The December 3 Azure inventory described a 64 GiB Standard SSD
  OS disk with 500 IOPS and 100 MB/s configured; verify the current mapping,
  caching and limits before relating those numbers to guest disk traffic.
  See the [P1 diagnostic](../../outputs/azure-shards-quickmrc-suite-20261203/q8-cal-p1-01/node-telemetry-diagnostic.md).
- This is **evidence of significant I/O pressure**, not a demonstrated CPU
  shortage or a proven hardware bottleneck. One busy core, a container CPU
  quota, task skew, checkpointing, compaction, output writing or another
  single-threaded part of the job could still be important. Host CPU
  averages and Flink's busy-time metric cannot distinguish them. CPU credits
  increased during this run, so credit exhaustion is not supported as its
  explanation.
- Q8's correctness sink adds substantial work: the 9k/15k/20k staircase
  nominally offered 7.92 million input records and produced 13.29 million
  committed output rows. The 20-second-window variant produced 20.21 million
  rows for the same staircase and did not establish a usable gap. This does
  not make Q8 invalid, but it makes the sink, checkpoints and state writes
  plausible competitors with the join for this VM.

### Choose the workload deliberately

| Workload | Decision |
| --- | --- |
| Existing bounded Q8 | Keep as a realistic join and for the already-qualified forced-restore controls. Pause further rate/window searches until the output-path check below. Its full-output oracle is valuable but can be costly on this single VM. |
| Controlled locality workload | **First candidate if the Q8 check does not reveal a practical fix.** It can change the keys accessed while input rate stays constant, directly testing whether cache behavior and memory choices matter. It is synthetic, not a replacement for a realistic query. It reads, rewrites and emits a row for each event; it can also be CPU- or I/O-heavy. The default expanded state is only 16 MiB of logical payload and may fit in cache. It has not passed a live fixed or restore gate. |
| Q5 count variant | Possible later short, second-query candidate. It is a 20-second/5-second sliding-count variant, not full Nexmark hot-auction Q5. Its state may be too small to exercise cache sizing, and live output/restore remain unqualified. |
| Q20 | Defer until we have a working smaller test or a better-supported environment. The existing SQL setup specifies 100 million mixed events, an 8-CPU TaskManager and external Kafka/producer machinery. Its legacy coordinator resets and replays input after scaling. A shorter Q20 variant could be useful later, but needs its own correctness and resource qualification; its elapsed time on this VM has not been measured here. |

### Next actions and stopping rules

1. **First, use what was already collected.** Review per-task rates and
   backpressure, checkpoint sizes/durations, RocksDB and output growth, host
   CPU/I/O and the VM's actual disk mapping. Determine whether per-vCPU usage
   and container CPU throttling were captured; if not, say so. Do not claim
   that checkpointing, compaction, the sink or Azure's disk limit caused the
   slowdown based on host totals alone. Record the loaded runtime/JNI and
   operator identities: the December 3 deployed image predates the later
   rebased source and its QuickMRC changes.
2. **If a useful answer is still missing, run at most two Q8 P2 diagnostics:**
   one normal correctness-sink baseline and one otherwise identical run with
   the file sink replaced by a discard sink. Keep the join's existing output
   row construction unchanged. Use the same fresh-state
   24k/s input history, 10-second window, 30-second incremental checkpoint
   interval, resources and estimator; use at least a 60-second warm-up and
   a 120-second measurement. The second run needs an explicitly built and
   identified diagnostic artifact. It is **not** a correctness or adaptive
   test: a discard sink cannot prove output preservation. Keep the sink's
   placement/chaining and the rest of the graph as comparable as possible.
   Capture per-vCPU and container CPU usage/throttling, source/join/sink
   rates and backpressure, disk throughput/latency/queue and device limits,
   checkpoint and RocksDB metrics, and credits. Preserve failures.
   The earlier P2 runs processed about 20.5–21.2k/s at 24k offered, so this
   load leaves room to observe an improvement; verify the sources can
   actually offer it. An improvement of at least 10% in sustained join rate,
   together with a clear reduction in output-path work, would justify
   investigating that path. One pair cannot separate sink CPU from disk I/O
   or prove causation. A
   smaller or inconsistent change is inconclusive given previous variability.
   Do not silently run additional Q8 sweeps: report the result and choose
   the controlled workload or a specifically justified environment change.
3. **Try the controlled locality workload next if needed.** First run a
   short fixed-allocation control and verify the full committed output.
   Measure actual cache capacity, SST size, eligible accesses/misses, CPU,
   disk and processing rate before and after the locality change. Do not
   infer memory pressure from the configured key count. If there is no
   measurable cache or processing response, stop and report that the
   workload is not suitable rather than tuning it indefinitely. If it is
   promising, run a forced 1→2 restore control for both estimators and check
   restored offsets, output and post-scale checkpoints before adaptive use.
   For a memory-response comparison, also show that changing the *applied*
   memory at fixed input changes measured cache behavior or service; a visible
   curve alone is not enough. The runner and oracle are described in
   [the generality handoff](shards-generality.md).
4. **Then run an actual policy comparison, not another forced test.** Once
   the chosen scenario and safe allocations are qualified, run matched
   QuickMRC and SHARDS trials with the autoscaler making its own decisions.
   For a load-step test, still require one task to fall behind and two to
   catch up; for a locality test, a qualified steady-load memory response
   can be tested without manufacturing a parallelism gap. Keep the no-scale
   result as a valid outcome. Compare output correctness, processing and
   backlog, requested/applied resources, and disruptive actions. Start with
   two alternating pairs, and retain holds and failures.

Each new benchmark must stop within **600 seconds** under the workspace rule,
even where older templates below say 12 minutes. Make the full schedule,
metrics window, stabilization, recovery and drain fit, or declare the
experiment infeasible; do not silently run past the cutoff. Changing a
checkpoint interval, workload or runtime artifact requires the applicable
fixed and restore qualification again. Refresh Azure quota, prices and
ownership before a run; only the previously authorized temporary Azure VM is
currently in scope. These are planned actions, not newly executed trials.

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

Compare service and resource use jointly, including resource time during transition. A cache miss can be served by the OS page cache, so do not equate miss counts with physical disk reads. On the fixed single VM report task allocations and VM provisioned resources separately; demonstrate actual cloud savings only with a setup that can change provisioned workers or VMs.

## 3. Check generality

After Q8 scaling works, use (a) a controlled keyed-state workload with a change in working set or locality at steady arrival rate, so that a memory response is meaningful, and (b) a second realistic stateful query such as Q5 or a suitable SQL workload after reviewing its source, state, sink and checkpoint contracts. Include a scenario that should not scale, to measure unnecessary disruption and overprovisioning.

The existing `ReadOnly` and `Update` motivation workloads name keyed state using the subtask index; inspect and repair this before relying on state preservation across parallelism changes. Their discard sinks also do not provide correctness evidence. Existing SQL replay/reset flows and imported checkpoint-aware tooling have different image and input contracts; do not assume they preserve continuous input without verification.

## 4. Hill climb SHARDS based on outcomes

SHARDS freshness after an abrupt change is a priority: cache-lifetime history can mix old and new behavior, while cache recreation during scaling may reset that history. Preserve cache/attempt identity and distinguish both cases. Evaluate whether a change reduces time to a useful decision and the need for corrective rescaling while preserving correctness, throughput and resource efficiency.

Use trace replay for targeted accuracy and sampling questions, and fixed-resource trials for diagnosing overhead or a specific causal hypothesis. Neither replaces adaptive tests. Compare identical access populations and time windows against an independent reference where possible; the prior cold-start trace is useful evidence but does not establish performance at a new decision boundary or after a workload change. Change one estimator parameter or implementation factor at a time and validate promising changes through the adaptive workload suite.

## Immediate next step

Follow the December 11 decision above: inspect existing evidence, perform no
more than the two specified Q8 diagnostics if needed, and decide whether to
continue with Q8 or qualify the locality workload. Stay on the authorized
Azure environment; do not use the shared lab cluster for new experiments.
Preserve existing unrelated workspace edits and use run-owned resources,
evidence directories and cleanup.
