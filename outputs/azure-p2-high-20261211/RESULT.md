# Higher-offer Q8 P2 calibration

On 2026-12-11, fixed P2 with 30-second incremental checkpoints ran 180-second stages at nominal 15k, 20k and 24k records/s. The workload explicitly enables incremental checkpoints even though the manifest's setting was false. The first attempted run failed in preflight on a Kubernetes TLS handshake timeout before deployment; that receipt is retained. The fresh retry finished, with 18,020,600 exact committed rows, no pending output and no observed scaling actions.

| Offered | Join rate using arrival clock | Logical backlog change | Outcome |
| --- | ---: | ---: | --- |
| 15k/s | 14,328/s | -32 | Near-boundary service deficit |
| 20k/s | 18,189/s | +194,621 | Not sustainable |
| 24k/s | 20,539/s | +407,767 | Not sustainable |

See `analysis.json` and the run's `result.json`. Asynchronous polling and changing state size limit the precision of the rates. This staircase started at 15k, unlike the earlier P2 30-second checkpoint run that began at 9k; its input and state histories differ, so the results are not a clean repeated pair. Neither run demonstrates a sustainable P2 rate high enough to establish the required 20% spare-capacity margin above measured P1 service. Do not infer estimator or policy failure from this hardware/workload qualification result.

The VM was deallocated and its receipt saved. The temporary SSH rule was removed and the independent watchdog stopped after confirming deallocation. The previous P1 run and this run shared one allocation session, with separate declared experiment cutoffs; list-rate compute estimates are not billing receipts.
