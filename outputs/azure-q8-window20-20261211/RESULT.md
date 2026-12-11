# Q8 20-second-window capacity diagnostic

On 2026-12-11, matching fixed-P1 and P2 Q8 runs used a 20-second tumbling window, a 30-second checkpoint interval and the same 9k/15k/20k input staircase. Both finished with 20,213,291 exact committed rows, no pending output and no observed scaling actions. Their manifests, full receipts and `p1-analysis.json`/`p2-analysis.json` are retained.

| Offered | P1 arrival-clock join rate; backlog change | P2 arrival-clock join rate; backlog change |
| --- | --- | --- |
| 9k/s | 8,931/s; +4,779 | 9,005/s; +4 |
| 15k/s | 14,959/s; +3,261 | 14,999/s; -82 |
| 20k/s | 14,797/s; +581,018 | 17,584/s; +275,547 |

The 9k and 15k changes are small relative to polling uncertainty, but none passed the strict service criterion. Both P1 and P2 fell materially behind at 20k/s. These single trials do not demonstrate a low/high schedule with the declared P2 spare-capacity margin. The variant has not had a forced rescale or restore test, so these fixed runs do not qualify it for adaptive trials.

This is a separately labeled workload variant, not a replacement for the original 10-second-window baseline. No adaptive or generality results were produced. See the VM deallocation receipt and raw telemetry in this directory.
