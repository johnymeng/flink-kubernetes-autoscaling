# Q8 P2 capacity calibration, 2026-12-11

The matched P2 staircase completed, but it does not establish the required low/high operating gap. The same workload JAR and runtime image digest as P1 were used, with scaling disabled, join parallelism 2, and the same input plan and managed-memory configuration. The original collector receipt remains `passed: false`: output copying failed with unexpected EOF. A separate SSH copy of the run-owned output passed the independent exact oracle: 13,292,650 committed rows, 110 parts, no pending files, and no missing or extra rows. The oracle was the archived P1 oracle for the identical sealed plan and workload artifact. See `independent-output-check.json` and the original `q8-cal-p2-20261211/result.json`.

The action tracker also recorded an incomplete action when the bounded person source finished while other tasks drained. Autoscaling was disabled. The original samples show unchanged attempt identities, followed by normal FINISHED state. Replaying those samples with the corrected tracker gives no observed actions (`action-reanalysis.json`). This does not prove that actions hidden between samples are impossible; the deployment and operator receipts remain available for audit.

| Nominal rate | Join rate using arrival clock | Source backlog change | Window coverage |
| --- | ---: | ---: | ---: |
| 9,000/s | 8,916/s | +7,292 | 97.0% |
| 15,000/s | 14,749/s | +24,938 | 91.3% |
| 20,000/s | 16,660/s | +387,777 | 90.8% |

All three strict service checks show backlog growth. The first two deficits are within the analyzer's diagnostic sampling band and should not be interpreted as precise capacity boundaries; the third is substantially larger. Arrival-clock rates account for asynchronous/cached polling and are not independently measured physical capacity. Completed checkpoints were observed throughout the windows. See `provisional.json` for the unmodified analyzer output; its `output_exact_after_drain` field remains false because it reads the retained original collector receipt, not the independent recovery.

P1 processed approximately 13,801/s at nominal 15,000/s with backlog growth. P2 processed approximately 16,660/s at nominal 20,000/s with substantial backlog growth. These points do not establish a P2 sustainable rate with the protocol's 20% spare capacity above P1 capacity. Do not launch the planned adaptive comparison at an assumed gap. Further controlled capacity or workload/environment investigation is required.

Azure CPU credits increased from about 126 to 135 over the observed trial; credit exhaustion is not supported as the explanation. The TaskManager's two join subtasks had median reported busy times around 795 and 756 ms/s in the final high-rate window; these metrics and polling are not sufficient to identify the bottleneck. Full host telemetry began before release. The VM was confirmed deallocated, the independent timer stopped after confirmation, and the temporary IP-scoped SSH rule removed. Compute list rate was $0.15/hour, with roughly 18 minutes allocated; this is an estimate, not a billing receipt.

In the final 115 seconds of the nominal 15k stage, host `sda` counters show approximately 62 MB/s writes, 3 MB/s reads, and 61% device busy time; the comparable 20k interval shows 58 MB/s writes, 16 MB/s reads and 67% busy time. Host CPU iowait was approximately 33% and 36% of aggregate CPU time respectively, and I/O pressure was elevated. These are whole-host counters on the shared VM, not attribution to checkpoints, output, RocksDB compaction or an estimator. They motivate measuring those contributors and testing storage/checkpoint conditions before treating the P2 limit as an optimizer or estimator defect.
