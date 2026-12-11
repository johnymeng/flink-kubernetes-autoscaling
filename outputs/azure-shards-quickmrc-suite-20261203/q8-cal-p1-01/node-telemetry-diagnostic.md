# P1 calibration: late stage 3 and drain

Telemetry begins **19:31:36.858 UTC**, late in stage 3. The table uses only
complete consecutive telemetry intervals within each phase; it cannot describe
stages 1/2 or the whole third stage. The archived job receipt reports FINISHED
at **19:33:56.303 UTC**; input release ended at 19:32:29.211 UTC.

| Whole-node observation | Late stage 3 | Drain |
| --- | ---: | ---: |
| Covered UTC interval | 19:31:36.858–19:32:26.863 | 19:32:31.863–19:33:51.871 |
| Covered seconds / phase coverage | 50.00 / 27.8% | 80.01 / 91.9% |
| CPU busy excluding idle/iowait | 18.3% | 26.2% |
| CPU user / system / iowait | 13.4% / 4.7% / 39.6% | 22.7% / 3.2% / 25.6% |
| `sda` read / write MiB/s | 39.17 / 72.47 | 33.11 / 46.48 |
| `sda` read / write IOPS | 96.7 / 56.6 | 262.4 / 39.5 |
| `sda` busy time | 71.6% | 46.4% |
| `sda` average queue depth | 12.07 | 5.88 |
| `sda` read / write await, ms | 16.57 / 178.63 | 3.76 / 115.26 |
| `sda` flush await, ms | 101.29 | 77.14 |
| I/O PSI some / full stall time | 53.7% / 48.9% | 33.7% / 30.9% |

The real guest block device is `sda` (major 8, minor 0). Loop devices and `sda`
partitions are excluded to avoid double counting. CPU values use aggregate
`/proc/stat` deltas; device rates, busy time, queue depth and await use
`/proc/diskstats` deltas. Sector counters use 512-byte units. Await includes
queueing and is not application latency. PSI uses cumulative stall-time deltas,
not overlapping rolling averages. Full calculations are in
[node-telemetry-diagnostic.json](node-telemetry-diagnostic.json).

This window contains substantial guest I/O activity and stall accounting.
It does not identify a cause or isolate the Flink job from checkpoints,
compaction, output commits and other node activity. Native cache misses are
not physical reads, and these guest block-device counters do not identify
individual media accesses. Busy time alone does not establish device
saturation. Historical cgroup throttling counters were not collected, so no
TaskManager CPU-throttling comparison is available.
