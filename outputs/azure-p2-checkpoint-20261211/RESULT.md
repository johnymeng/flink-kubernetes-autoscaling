# Q8 P2 checkpoint-interval diagnostic, 2026-12-11

The 30-second checkpoint run completed on the same image, workload artifact, fixed P2 allocation and 9k/15k/20k staircase as `../azure-p2-20261211`; checkpoint interval was the intended change. The collector's original failure is retained: it used the unbounded oracle and exhausted its 512 MiB heap. Independent verification against the previously generated oracle for the identical sealed workload passed: 13,292,650 exact committed rows, 40 parts, no pending files. The action tracker recorded no actions. This is one unpaired temporal comparison, not an adaptive or estimator result.

| Nominal rate | 10s interval: join rate, backlog change | 30s interval: join rate, backlog change |
| --- | --- | --- |
| 9k/s | 8,916/s; +7,292 | 9,000/s; +17 |
| 15k/s | 14,749/s; +24,938 | 15,002/s; -13 |
| 20k/s | 16,660/s; +387,777 | 19,954/s; +4,414 |

Rates use the analyzer's arrival clock; each window has at least 90% coverage. Small backlog changes are within polling uncertainty, though strict criteria treat any growth as growth. These samples do not establish sustainable 20k/s capacity or a 20% reserve. See `provisional.json`, `independent-output-check.json`, and the original run receipt for evidence and limitations.

Host disk counters do not support a simple claim that the longer interval reduced all I/O: in the high-rate window host writes were approximately 58 vs 82 MB/s and aggregate CPU iowait 36% vs 42% for 10s and 30s respectively. Completed-checkpoint median reported sizes were approximately 296 vs 965 MB, and durations 9.2 vs 16.3 seconds; there were 13 vs 5 sampled checkpoint IDs in that window. These are whole-host and endpoint observations, not causal attribution. Although the configuration default is false, the workload explicitly constructs `EmbeddedRocksDBStateBackend(true)`, so these runs use incremental checkpoints. Repeat under matched conditions and investigate checkpoint/compaction and physical storage before concluding that the interval caused the observed service difference. A longer checkpoint interval changes recovery exposure and needs its own stateful restore qualification.

The run-owned deployment was cleaned, VM deallocation confirmed in `vm-deallocation-receipt.json`, and temporary SSH rule removed. Roughly 18 minutes of VM allocation at the $0.15/hour list rate is an estimate, not a bill. Adaptive and generality steps remain incomplete.
