# Online throughput validation

The Azure Q8 run `q8-azure-cost-20261130041419` exposes the difference between service capacity and realized join input. At P6 and 192 MiB managed per slot (160 MiB native cache), the instrumented controller estimated 152,009 records/s at full busy time. The six task attempts consumed 93,389/s during the following minute. Those tasks spent 36–41% of elapsed time idle during the stable P6 period. In a separate lab trace, foreground miss latency rose from 0.43 to 5.76 ms at the same P12 allocation. A follow-up fixed-P12 run measured persistently higher SSD queues and read wait on one worker. These observations show how an earlier miss-cost estimate can become stale.

## Placement replay

Identical native counter histories, exact MRCs, recorded horizontal proposals and configuration were supplied to the fit and placement methods from `e7cc095a` and `9d9f35dd`. The recorded 70% utilization target and catch-up work both contribute to required service capacity.

| Azure Q8 run | Requested P | Incoming records/s | Required service records/s | Base allowed miss rate before clamping | Corrected allowed miss rate |
| --- | ---: | ---: | ---: | ---: | ---: |
| `q8-azure-cost-20261130005418` | 1 → 6 | 79,554 | 132,153 | 106.54% | 48.07% |
| `q8-azure-cost-20261130014405` | 6 → 8 | 81,156 | 137,814 | 262.62% | 81.57% |

The base proposed 0.050 and 0.225 MiB managed per slot before the override. The corrected planner evaluated the configured 192 MiB reservation. Both revisions would have applied P6 and P8, respectively, with 192 MiB per slot. Across the historical Q8 and Q20 traces the corrected pooled miss-cost fit reproduced measured busy seconds per record at the pooled miss fraction to floating-point precision.

## Next-minute throughput

Forecasts use aggregate join input records/s, verified across matching attempts at the same allocation. Error is the median absolute percentage difference from the following minute's record-counter deltas. Persistence uses the preceding measured wall rate.

| Historical workload | Disjoint future minutes | Full-busy capacity scored as wall rate | Persistence | Wall forecast |
| --- | ---: | ---: | ---: | ---: |
| Q8 | 34 | 29.01% | 6.08% | 6.53% |
| Q20 | 6 | 101.16% | 39.80% | 9.02% |

The prospective Q20 benchmark `q20-azure-forecast-20261130175149` used Kafka and fixed P2 on Azure Premium SSD v2. The two managed-memory profiles were 12 and 24 MiB per slot (10 and 20 MiB native). The wall estimator was frozen before input release. Both revisions were scored on identical traces. The jobs kept their allocations throughout the trial.

The worker VM had a 145 MB/s sustained limit and a 450 MB/s provisioned data disk. The producer VM had an 85 MB/s limit and a 320 MB/s disk. With 10-second checkpoints, six of ten future minutes reached the predeclared 90% threshold for VM or disk bandwidth or IOPS. Only one of the four remaining minutes met the predeclared model lookback on both TaskManager clocks. For that minute, the original full-busy estimate was 20,278/s, the new wall forecast was 13,022/s and the join consumed 12,333/s.

The checkpoint-light repeat `low-checkpoint-202611301810` used the same two profiles. All ten future minutes passed the 90% bandwidth and IOPS gates on both hosts. VM bandwidth utilization also stayed below 60% of the sustained limit on both hosts throughout the scored windows. The worker recorded 64.9–76.8 MB/s. These observations establish bandwidth and IOPS headroom during scoring. Device latency can still contribute to service time. For the nine of ten future minutes with a qualified native lookback, median absolute error was **73.43%** for full-busy capacity scored as wall throughput, **22.20%** for persistence and **3.92%** for the wall forecast. The forecast equaled persistence in six minutes and improved on it in three. Its largest error was +33.5%. The tenth interval's native clock span fell below 60 seconds. In the 12 MiB arm, measured busy time rose from 63.5 to 123.6 µs/record across two observations. The fitted incremental foreground miss contribution changed from 2.65 to 2.80 µs/record. The larger change occurred in the residual service cost.

A separate storage coefficient would require observations that distinguish an independent device limit from delay already included in measured foreground miss latency. The counts here cover two job runs in the checkpoint-light configuration. They measure forecast accuracy at the observed allocations. A closed-loop comparison is needed to quantify gains from changing resources.
