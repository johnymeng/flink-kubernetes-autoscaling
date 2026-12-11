# P1 capacity calibration

The Flink workload finished successfully; an independent postmortem verifies all 13,292,650 committed output rows exactly against the sealed oracle, with 53 finalized part files, no pending files, and zero missing or extra multiplicities. See independent-output-check.json. Original result.json remains false because the first local verifier exhausted the /tmp disk quota; qualified-result.json explicitly records the successful retry on the same archived data with disk-backed scratch space. No cloud trial was repeated to obtain that verdict.

The staircase offered nominal 9k, 15k, and 20k records/s for 180 seconds each. Source parallelism remained 2+2, join parallelism 1, autoscaling disabled, no source or join attempt changes, and applied profiles unchanged. Final 120-second windows had 95% or greater temporal coverage. Preliminary service results, subject to the frozen analyzer's final accounting:

| Nominal offered rate | Join processing rate | Logical source backlog change | Strict service outcome |
| --- | --- | --- | --- |
| 9,000/s | 8,535.7/s | 35 → 30 (-5) | Met actual-arrival criterion |
| 15,000/s | 13,800.8/s | 15,215 → 55,145 (+39,930) | Did not meet criterion |
| 20,000/s | 12,610.3/s | 334,901 → 1,056,140 (+721,239) | Did not meet criterion |

These rates compare polled record-count deltas against actual offered-counter deltas, not an assumption that nominal rates equal interval arrivals. Sequential metric polling, metric caching and in-flight records create boundary uncertainty. Offered-limited throughput is a capacity lower bound, not a ceiling. The stage2 near-boundary uncertainty and much larger stage3 deficit must be distinguished.

The sealed input ended at 19:32:29.211 UTC. JobManager logs report FINISHED at 19:33:56.303 UTC, roughly 87.1 seconds later; the collector observed it at 19:34:01.299 UTC. Checkpoints 1–71 included 70 completed and one failed. The failure was checkpoint62 at 19:33:32.726, requested immediately after Person sources finished; it reported an unknown finished task. Checkpoints63–71 completed afterwards, with final checkpoint71 completed before terminal job state. This is a terminal boundary failure, preserved in the evidence, not a steady-state checkpoint outage.

Direct block-cache-capacity gauges report 127,826,407 bytes for the one physical stateful backend cache, repeated per column family. The applied shared managed-memory reservation is 153,391,689 bytes per slot. Default write-buffer-manager capacity 51,130,563 bytes follows from current allocator source; it is not an independent directly observed budget. Native IO/cache/memtable gauges and checkpoint history are retained in samples.

Azure monitor receipts before and after are archived. At latest available 19:33 minute, credits remaining were164.98 and average VM CPU19.275%; credits increased during this trial, providing no evidence of credit exhaustion. Node disk/CPU/IO-pressure telemetry starts around19:31, covering late stage3 and drain; stages1/2 lack that detailed host coverage. No full-trial host diskstats baseline was captured. Kubernetes pod CPU/memory telemetry started after P1 finished. Do not claim complete P1 resource-use diagnostics or blame the estimator for service deficits.

The calibrated P1 outcome alone does not authorize an adaptive high step. A matched P2 trial must demonstrate enough sustainable spare capacity for catch-up; a P2 offered-limited measurement is only a lower bound. All source, state, output and log evidence remains archived under this run directory.
