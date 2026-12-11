# Azure comparison suite — in progress

No adaptive comparison conclusion is available yet.

## Qualified evidence

- Common MPC/A4S feasibility repair: 25 focused Java11 tests passed; repaired operator deployed. Image and source provenance: artifacts/operator-build/.
- q8-fixed-shards-01: harness permission failure before Flink deployment; retained, cleaned.
- q8-fixed-shards-02: all five attempt-0 tasks finished at2026-12-03 19:02:11.750UTC; checkpoint 20 completed100ms. Independent output oracle matched61,850 committed rows exactly with no pending files. Original result.json is false because terminal Justin500 hid finished state; retained as collected. See qualification.md and independent-output-check.json inside run directory.

## Ownership and limits

Only Azure VM a4s-k3s-smoke, namespace a4s-smoke, run-owned hostPaths under /var/lib/a4s-runs. Parent owns VM lifecycle; one worker at a time owns serial trial execution. Independent systemd cutoff45minutes from18:54:42UTC. Current compute price$0.15/hour; session estimate reserve$0.10 noncompute, not an invoice. User permits$1/experiment with useful evidence and approximately$100 phase credits.

- q8-transition-shards-01: restored checkpoint 12; all four source offsets exactly matched snapshots; complete new roster in 6.556 seconds fromrequest; post-scalecheckpoint14 and later completed; committed14parts matched167,750 oracle rows. One 2,800-row uncommitted canceled-writer temp was fully covered by finalized rows; retained originalstrictfailure and independent explicitqualification. See terminal-orphan-qualification.json.

- q8-transition-quickmrc-01: passed collector and qualification, exactly 167,750 committed rows, no temporary orphans; all four source checkpoint 12 offsets matched; request to complete roster in 6.469 seconds and post-scale checkpoints completed.

Both small-state actuation gates are qualified. These individual forced controls do not establish an estimator performance advantage.

Pending: capacity calibration (P1 then P2), adaptive ABBA, no-scale/locality/Q5 count-variant comparisons. No estimator tuning.
