# Q8 P1 capacity with 30-second checkpoints

On 2026-12-11, a fixed-P1 Q8 staircase used the same image, workload JAR, estimator, 30-second checkpoint interval and allocations as the P2 checkpoint diagnostic. The runner completed successfully: 13,292,650 exact committed rows, no pending output, and no observed scaling actions. See the run's `result.json` and `analysis.json`.

| Nominal rate | Join rate using arrival clock | Logical source backlog change | Outcome |
| --- | ---: | ---: | --- |
| 9k/s | 8,999/s | -12 | Near-boundary measurement deficit |
| 15k/s | 15,031/s | -2,552 | Sustainable under the declared measurement criterion |
| 20k/s | 16,960/s | +354,934 | Not sustainable in the measurement window |

Windows covered at least 92.9% of their declared duration. Polled counters are asynchronous, and a measured saturated throughput is not an exact capacity ceiling. The P2 diagnostic at the same checkpoint interval processed close to 20k/s but had a small positive backlog change, so it does not itself establish the 20% spare-capacity margin required for a load step above P1. A higher-offer P2 diagnostic was initiated separately to investigate that boundary. No adaptive or generality comparison has yet been qualified.
