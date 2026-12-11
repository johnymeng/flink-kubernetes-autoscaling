# Incremental checkpoint P2 diagnostic

The 2026-12-11 fixed-P2 run used the same 15k/20k/24k staircase and 30-second checkpoint interval as `../azure-p2-high-20261211`, with `state.backend.incremental: true` as the intended configuration change. **That change was ineffective:** Q8 explicitly constructs `EmbeddedRocksDBStateBackend(true)` and the backend preserves this explicit choice over configuration. Both runs' JobManager logs report `enableIncrementalCheckpointing=TRUE`. This is a repeated incremental-checkpoint observation, not a full-versus-incremental comparison. The run finished with 18,020,600 exact committed rows, no pending output and no observed scaling actions. A forced checkpoint restore was not tested. The first two `kubectl cp` attempts failed and remain separate; the third succeeded and passed the oracle. An additional SSH copy is retained.

| Offered | First run: join rate, backlog change | Repeat run: join rate, backlog change |
| --- | --- | --- |
| 15k/s | 14,328/s; -32 | 15,000/s; -29 |
| 20k/s | 18,189/s; +194,621 | 20,013/s; -168 |
| 24k/s | 20,539/s; +407,767 | 21,196/s; +328,870 |

Rates use the analyzer's arrival clock; all windows have at least 91% coverage. The 20k window in the repeat met the declared service criterion and exact output check. This is one serial comparison with normal execution and storage variability, not proof of causation or a calibrated adaptive operating point. P1 was measured with the same checkpoint settings but a different staircase; a stateful restore with the 30-second interval remains unqualified.

Reported median checkpointed sizes in the 15k/20k/24k windows were approximately 449/780/1,038 MB for the first run and 423/855/1,259 MB for the repeat; durations were 4.2/9.5/13.6 seconds versus 5.4/10.2/17.4 seconds. Host disk measurements for the first run end before its last stage because telemetry began during the failed first preflight. In the 20k window, whole-host writes were about 65 vs 76 MB/s and CPU iowait about 30% vs 36%. These observations show substantial run variability, not an effect of the ineffective toggle. Checkpoint metric semantics, compaction and workload variation need investigation before calling this a performance improvement.

The VM was confirmed deallocated, the temporary SSH rule removed, and the independent watchdog stopped. No adaptive or generality step has been completed.
