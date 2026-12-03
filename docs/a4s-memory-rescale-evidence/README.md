# A4S memory-only rescaling evidence

Both Azure Nexmark Q8 runs offered 50,000 inputs/s. The worker and control VMs shared a six-vCPU budget. RocksDB used the worker's Premium SSD v2 and checkpoints used the control VM's separate Premium SSD v2.

The join started at P2 and 16 MiB per subtask. The first action raised parallelism to P4 and memory to 32 MiB. The later actions increased only the managed-memory allocation. After P4 was verified, Flink reported four registered TaskManagers, 16 registered slots, and eight occupied slots in every five-second observation through cutoff. The running-subtask series shows brief drops during native redeployment in the 15-minute run.

| Azure run | Verified memory at P4, MiB per join | Observations with 16 registered and eight occupied slots | Evidence |
| --- | --- | ---: | --- |
| 10 minutes | 32 → 64 → 128 | 100 | [Graph](azure-q8-10min.png) · [Five-second samples](azure-q8-10min.csv) |
| 15 minutes | 32 → 64 → 128 → 256 | 161 | [Graph](azure-q8-15min.png) · [Five-second samples](azure-q8-15min.csv) |

The 10-minute run averaged 62,895 join inputs/s over its final three minutes at 128 MiB. In the 15-minute run, the join averaged 59,370/s over 390 seconds at 128 MiB and 53,452/s over 115 verified seconds at 256 MiB. Its final minute averaged 49,322/s, with 9.21 million inputs queued at cutoff.

The CSVs align the benchmark's 60-second rolling join rate from direct TaskManager counters with Flink REST observations at five-second intervals. The memory series requires a complete running join roster and an applied managed-memory reading for each join slot. A blank memory sample indicates that the applied allocation was unavailable or unverified at that instant. Open points mark throughput windows with partial coverage. The figures use the benchmark's Matplotlib renderer.

The project lab archive contains the raw counters, deployment manifests, binary receipts, MRC decisions, and full telemetry under these run IDs.

- `q8-azure-fix-a4s-empty-mrc-windows-20261203T192919Z`
- `q8-azure-fix-a4s-empty-mrc-windows-20261203T202603Z`
