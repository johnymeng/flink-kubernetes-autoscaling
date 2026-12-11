# Azure SHARDS / QuickMRC comparison suite

Prepared 2026-12-03 from checkout `71cbf577cf0b9a2b05a260361f93baa9079e47b6` (`azure-single-node-smoke`). This is an execution protocol, not a report of completed experiments. Preserve existing uncommitted edits. The governing objective and prior evidence are in [the stateful-scaling handoff](shards-stateful-scaling-plan.md).

**December 11 update:** The [governing plan](shards-stateful-scaling-plan.md)
now limits further Q8 diagnosis and considers the locality workload first if
Q8 remains unsuitable. Its 600-second maximum for new benchmarks overrides
the older 12-minute schedules below. The matrix remains a record of the
intended comparisons, not authorization to run an overlong trial.

## Question and scope

Does changing only the cache estimator improve A4S's ability to sustain changing demand and preserve state/output with timely recovery and efficient resource use? Run current SHARDS and QuickMRC without estimator tuning. Compare complete transitions, including failed/deferred actions and cold-cache recovery. Curve accuracy and overhead are diagnostics, not primary success criteria.

Use only the existing Azure experiment environment. Do not create the multi-node AKS profile, use the shared lab, or start simultaneous performance jobs on the constrained single VM. Preparation can run in parallel; performance trials run serially.

## Per-run contract and cost cutoff

Before starting compute, save a run-owned `outputs/<run-id>/protocol.json` declaring namespace/context, owned deployment and state paths, source/runtime/native/operator hashes and deployed image digests, effective configuration, load schedule, expected roster, oracle, memory guard, sampling interval, and UTC/monotonic cutoffs. Declare a single Azure operator responsible for VM lifecycle; child workers must not independently start/deallocate it.

Refresh the actual VM SKU, region, billing currency/rate, disks and other chargeable services from Azure before allocating. Historical AKS prices do not price the current temporary VM. Target $0.10–$0.25 for short diagnostics; the user authorized up to $1.00 per experiment when additional runtime provides useful analytical evidence, within approximately $100 of credits for this experimentation phase. Include startup, collection, cleanup and deallocation, and track cumulative phase spending. If fixed charges and a measured conservative runtime estimate do not fit, do not start that run. Record whether amounts are USD or converted and the conversion source/date.

Calculate a wall-clock cutoff from `(1.00 - reserved_noncompute_cost - cleanup_reserve) / aggregate_hourly_rate`, then choose the earlier of this and the scientific cutoff below. Include all allocated startup time. Reserve at least five minutes for cleanup, or more if measured cleanup takes longer; terminate the workload before this reserve begins. Record allocation/deallocation receipts and estimated versus actual cost. Use an independent bounded watchdog rather than relying solely on the collector's finally block. Never deallocate infrastructure owned by another active run.

A proposed experiment is not executable until its minimum useful observation time fits this envelope. Failed startup consumes a run budget and is retained as evidence.

## Qualification gates

1. **Identity and observability:** inspect live node capacity, disk configuration, CPU credits and unrelated activity. Verify exact operator watch scope, JNI/JAR/image identity, run-owned storage, independent applied vertex profiles and one stateful backend per physical cache/slot. Confirm both estimator selections actually appear in fresh-cache telemetry. Persistent missing/invalid curves remain a reported estimator failure, not a silently excluded trial.
2. **Safe forced transition:** deterministic bounded Q8 input at source parallelism fixed to the workload's supported value, join parallelism 1→2, and memory selected from measured usable allocations. The earlier 128 MiB suggestion is unvalidated. Require a completed pre-action checkpoint, exact restored source offsets/state, complete new running roster, sustained output, completed post-action checkpoint and committed output/state matching an independent oracle. Distinguish request/ACK/cancellation/restore/RUNNING/processing/catch-up timestamps. Run each estimator with the same forced target; this isolates actuation, not policy quality. Proposed cap: 10 minutes after input release, shortened by cost cutoff. No post-scale checkpoint or correctness match means this gate fails.
3. **Memory safety:** trace the previous 109→12 MiB action through MRC, MPC, selected managed memory and physical cache/write-buffer allocations. Apply an evidence-supported common floor or repair before unrestricted trials. Document floor activations and candidates rejected. Disable a constant memory override for decisive adaptive tests, since it masks memory selection.
4. **Capacity calibration:** with scaling disabled, measure sustained join service at parallelism 1 and 2 using the same safe memory budget and controlled offered load. Proposed 3-minute steady measurement following warm-up per point, requiring at least two completed checkpoints and no growing backlog in sustainable points. Retain saturation points. Choose low load at or below 70% of measured one-task capacity; choose high load above one-task capacity and at or below 80% of measured two-task capacity. These margins are protocol choices, not measured capacities. The old 15k→30k schedule is only a candidate. If no interval exists, change workload intensity or report this VM cannot support the comparison.

Do not proceed through a failed gate as though it passed. Collect evidence and correct the owning mechanism; do not tune SHARDS to compensate for workload, scheduler or memory-accounting defects.

## Adaptive comparison matrix

Use two alternating pairs initially: QuickMRC-1, SHARDS-1, SHARDS-2, QuickMRC-2. Each run gets fresh state/cache and the identical deterministic logical input. CPU-credit and disk conditions must be recorded; delay or label a hardware-confounded pair rather than pooling it invisibly. No forced policy decisions.

| Scenario | Input and proposed scientific cutoff | Required outcome |
| --- | --- | --- |
| Q8 load increase | 4 minutes calibrated low, then 8 minutes calibrated high; 12 minutes after release | Correct output/state, sustained high service, backlog clearance, resource and recovery comparison |
| No-scale control | 8 minutes calibrated sustainable constant load | Correctness and stable service; count unnecessary changes, interruption and overprovisioning |
| Working-set/locality change | Controlled keyed-state workload, 4 minutes initial locality then 8 minutes changed locality at unchanged sustainable arrival rate | Memory response and service recovery; stable keyed-state descriptors and oracle required |
| Second realistic query | Q5 or reviewed SQL query; repeat calibrated low→high protocol | Same correctness and adaptive outcomes beyond Q8 |
| Scale-down, optional separate block | High→low with an explicitly shortened, identical scale-down policy and sufficient observation time | Correctness, disruption and resource-time reduction |

The last two generality workloads require implementation/contract qualification before their trials can start. Apply the same ABBA block to each scenario once qualified. Add matched blocks only if observed variability prevents a stable conclusion, and state the additional run count before launching them. Report all original outcomes. Scale-down is a separate policy experiment; the inherited one-hour interval cannot establish short-run scale-down behavior.

Keep metrics window, stabilization, utilization, catch-up assumptions, quotas, checkpoint intervals, source parallelism, slot groups and memory guard identical between estimator arms. The existing 3-minute window/2-minute stabilization are part of the initial baseline. Any shorter-window experiment is a separate matched block. If those settings plus recovery cannot fit the cost/time envelope, declare the conflict before launch.

## Measurements and analysis

Collect raw evidence every five seconds where feasible; timestamp events at log resolution. Capture offered logical input, restored/consumed offsets, attempt-aware processing, committed output, backlog, end-to-end latency where defined, MRC statuses/settings/observation scope/cache identities, MPC and target demand, recommendations/reasons, requested/ACK/applied profiles, actual attempts, checkpoint/restore events, CPU/memory, credits, disk I/O/queueing, cache/write buffers, flushes and compaction.

Define backlog from logical arrival offsets minus distinct consumed logical positions, rather than summing restarted attempt counters. Validate committed output separately. Define sustained catch-up as 60 seconds of service meeting offered rate with backlog nonincreasing; define cleared as backlog below one second of offered input for 60 seconds. Report metric sampling uncertainty, both conditions and timeouts. Separate source exhaustion/draining from meeting live high demand.

For every pair report correctness, time to decision, request-to-full-roster, processing interruption, time to sustained catch-up/clearance, peak and integral backlog, latency, actual changes/deferred actions, and CPU-core-seconds/managed-memory-GiB-seconds across the full transition. Show absolute outcomes and paired differences; two pairs are pilot evidence, not a strong statistical claim. Preserve raw failed runs and explicit cutoff reasons. QuickMRC metric-interval and SHARDS cache-lifetime curves have different histories; plots alone do not establish accuracy. Do not label miss counts as physical disk reads. On this fixed VM, task allocation reductions are not demonstrated cloud savings.

## Existing executable components and gaps

- `experiments/run_nexmark.py` with `experiments/cloud_profile.py` renders cloud deployments and enforces fresh run/context conventions. `cluster/cloud/azure-q8/temporary-single-node/q8-smoke.json` is a smoke profile, not a validated adaptive performance setup. Read runner flags/source before use.
- `outputs/azure-q8-30k-isolated-20261203/run.py` is an archived working collection example for the current k3s experiment. It records REST profiles, checkpoints, subtask attempts and metrics every five seconds and performs scoped deployment cleanup and VM deallocation. It hardcodes names/paths, schedules only constant input, and has no committed correctness oracle or independent budget watchdog. Do not rerun it unchanged.
- That output's `deployment-template.yaml`, `run.json` and `RESULT.md` pin the isolated timed Q8 diagnostic. The rebuilt archived workload is distinct from current-main Query8. Checkpointed cursors alone do not establish output continuity; source rescaling restrictions must be verified. The historical hostPath state survives task recreation but not VM loss.
- Existing `ReadOnly`/`Update` workloads use subtask-index state names and discard sinks: repair and validate before using their state across rescaling. Q5 and SQL need independent source/window/sink/recovery review.
- `experiments/1729-checkpoint-aware-rescaling` requires its upstream runtime/operator contract; legacy Kafka coordinator reset/replay semantics cannot substitute for continuous input preservation here.

Current missing evidence: measured sustainable one/two-subtask capacity and a useful load gap; paired adaptive results; live locality/second-query qualification. The common feasibility repair passed 25 tests, bounded Q8 correctness and both forced transitions are qualified, and current Azure compute pricing/cutoff receipts are recorded. See the suite RESULT.md for actual evidence and retained failures.

## Kickoff status and next commands

Parent's read-only Azure inventory on 2026-12-03 identified `a4s-k3s-smoke`, resource group `A4S-K3S-SMOKE-NCUS-20261202`, region `northcentralus`, SKU `Standard_B4as_v2`, deallocated. Keep it off during preparation. Work is on `experiment/shards-quickmrc-azure-suite`. No trial has been launched by this protocol preparation.

- [x] Handoff, relevant repository rules and previous isolated-run evidence inspected.
- [x] Trial matrix, qualification gates, proposed scientific cutoffs and cost calculation specified.
- [x] Correctness workload/oracle built; common model-feasibility repair tested and deployed.
- [ ] Calibrated operating memory floor and cache-to-managed conversion (not established by the repair).
- [x] Current Azure rate, session budget and independent cutoff recorded.
- [x] Both estimator controlled transitions completed with exact output/source-restore oracles and post-scale checkpoints; SHARDS terminal orphan retained and explicitly qualified.
- [ ] One/two-task capacity calibrated and final low/high schedule frozen.
- [ ] Two alternating Q8 pairs executed and analyzed.
- [ ] No-scale, locality and second-query blocks qualified and executed.

Safe local next commands (no compute allocation):

```bash
python3 experiments/run_nexmark.py --help
python3 -m unittest discover -s experiments -p 'test_cloud_nexmark.py'
```

These verify interfaces/tooling only. The implemented live gate/calibration/adaptive commands are in `experiments/shards-comparison/README.md`; generality commands are in `docs/handoffs/shards-generality.md`. Each actual run captures its command, manifest, source/JAR hashes, observations and outcome. The archived `run.py` is retained as historical evidence.
