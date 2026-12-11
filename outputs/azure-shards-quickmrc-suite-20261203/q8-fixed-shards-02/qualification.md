# Fixed SHARDS control: startup qualification

Inspected live Kubernetes logs, pod image identity, native library, workload JAR and collector samples without changing the deployment.

## Startup receipt

At collector epoch 1796324360.076 (2026-12-03 18:59:20 UTC), all five subtasks were RUNNING at attempt 0: two Person sources, two Auction sources, one chained join/output task. All were placed on the single TaskManager. TaskManager logs show distinct slot allocation IDs for the five subtasks and one RocksDB keyed backend for the join. Checkpoint 2 completed, with all five subtasks acknowledged, 48 ms duration, and 21,309 bytes reported state. This checkpoint precedes input release and does not establish populated-state correctness.

The three vertices each expose an independently preservable applied profile: managed memory 153,391,689 bytes (approximately 146.286 MiB), CPU 0.42857142, heap 162,019,970 bytes, network 39,306,620 bytes. The nominal requested profile advertises 158 MiB managed memory and 1 CPU; use the applied values for transition requests. The runner's force_body preserves the complete applied profile including exact byte values.

SHARDS configuration in TaskManager logs: sampling rate 0.01, hash seed 0, bin size 1,048,576 bytes, max distance 4,294,967,296 bytes. NO_SAMPLES before release is expected. No constant-memtable-flushing warning was observed during startup inspection.

## Memory qualification

The log `Obtained shared RocksDB cache of size 153391689 bytes` prints `sharedResources.getSize()`, the shared allocation size; it does not directly report physical cache capacity. With the default write-buffer ratio 0.5, current allocator formulas imply physical cache capacity 127,826,407 bytes and write-buffer-manager capacity 51,130,563 bytes. These are source-derived values, not direct native measurements. The WBM charges the shared cache; do not add these budgets as independent cache memory. Its derived mutable limit is approximately 44,739,242 bytes, above the default 8 MiB arena threshold. This avoids the previously observed structural warning but does not prove adequate processing capacity.

The `managed=false` log alone does not establish unmanaged operation: the current source's SLOT_SHARED_MANAGED enum constructor also passes false to the logging field. Actual allocation path and effective settings take precedence over that label.

## Artifact receipts

- Runtime configured image: localhost/a4s-q8-isolated:20261203.
- Live pod imageID: docker.io/library/import-2026-12-03@sha256:4f472082802e2a40cca2adff9499254da17a21681d76e113f23baa0500d708b4.
- Live flink-dist-1.18-SNAPSHOT.jar SHA256: 51aad29c0bd9369b84ab3f700091beae2640abc24338b91149639e69714777f4.
- Live /a4s-run-state/Query8.jar SHA256: 6036253a4d3feada8e2814c6f0560a4f76abfc776caa0e6a37ea7ed7c5104ad0, matching artifact-sha256.json.
- Loaded native library /tmp/tm_q8-fixed-shards-02-taskmanager-1-1/tmp/rocksdb-lib-75c3cee6c527869f09c9397966032290/librocksdbjni-linux64.so SHA256: 6192fa365dbf2faff3c7027be15213f4b600692cb03cd5b9b4d1f0337bea14da.

Initial REST forwarding failed while the JobManager REST listener was still starting. The runner recovered and produced successful samples. These connection errors are startup observations, not a workload failure.

## Remaining boundaries

This is a fixed, low-rate correctness control with autoscaling disabled. It cannot qualify a forced transition, adaptive policy, high-rate capacity, cache accuracy, estimator overhead, or resource savings. A later transition needs a populated-state checkpoint, restored state/source continuity, a complete new roster, sustained processing, post-change checkpoint and committed output oracle. Preserve the current source parallelism at two; the source restore contract rejects changes. Fixed service costs and capacity-axis-to-managed-memory conversion remain uncalibrated model boundaries; the feasibility repair prevents unsupported targets from becoming 12 MiB allocations but does not calibrate them. One stateful backend per slot and homogeneous applied profiles must be checked again after any actuation.

## Final postmortem

The original result.json remains `passed=false` with a cutoff error. Independent archived evidence shows this verdict arose from terminal-state telemetry handling, not workload failure:

- At 2026-12-03 19:02:11.664 UTC, checkpoint 20 completed, 15,911,602 bytes, checkpointDuration 100 ms. Checkpoints 14 through 20 completed after input release.
- All four source subtasks and the join/output subtask finished at attempt 0 between 19:02:11.683 and 19:02:11.719 UTC. The job entered FINISHED at 19:02:11.750 UTC, about 60.537 seconds after scheduled release, consistent with the 60-second sealed plan. No rescale or recovery occurred.
- After finish, the dispatcher stopped/cleaned the active JobMaster. The runner fetched /jobs/:id/justin before examining FINISHED status; that active-job-only endpoint returned HTTP 500 with FlinkJobNotFoundException. sample() discarded the whole sample, so the runner never observed the already-completed job and continued to cutoff. This is a harness failure and a runtime endpoint error response boundary; it is not evidence that processing failed to drain.
- Five finalized part files were retained under partial-output. Independent Q8Oracle for plan60:100:350, source parallelisms2/2, window10 produced exactly61,850 expected rows. verify_output found61,850 committed rows, zero missing/extra multiplicities and no pending files. See independent-output-check.json for hashes. The oracle source matches the frozen source receipt. This supports fixed-run output correctness only.
- taskmanager.txt is empty: Kubernetes removed the completed TaskManager before final log collection. Thus durable terminal source-offset logs are unavailable. Startup live inspection and archived samples remain available, but this run cannot supply restore receipts (it never restored). Subsequent forced controls must capture TaskManager logs during execution, before pod deletion.

The fixed control therefore has independently verified successful workload completion and committed output despite its preserved failed harness verdict. Do not silently rewrite that verdict; carry both observations into the next corrected harness run. Remaining model/scheduler risks listed above remain unqualified.

Collector error audit: 36 complete samples (34 RUNNING, two CREATED); 34 HTTP500 failures all follow workload completion in archived JobManager logs and originate from JustinResourceRequirementsHandler/FlinkJobNotFoundException. Last complete sample timestamp1796324531.3065 precedes FINISHED by roughly0.4435seconds. No separate pre-finish metrics500 cause appears in fixed02 evidence. Five connection-refused, three closed-connection and two waiting-for-job observations belong to startup.
