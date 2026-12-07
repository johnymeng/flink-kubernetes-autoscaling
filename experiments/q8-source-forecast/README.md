# Q8 source-by-source throughput forecast

`forecast_sources()` estimates each generator's output and sums those rates to estimate
join input. It uses timestamped output counters, an allocation identity, and offered input
rates. A recent backlog observation bounds how much a generator can emit. The optional
join baseline adds an aggregate estimate while preserving the source forecasts' proportions.

Build each frame's allocation identity from the job, task attempts, placement, and applied
profiles of the sources and the join. Record when the entire frame became available
and when each counter and backlog was acquired. A forecast uses contiguous, compatible
frames available at issuance. Unknown readings can be omitted and measured zeros are valid.

The replay compares the same future 15-second join-counter windows that were qualified in
the saved A4S replay. It reports error by source in addition to aggregate error. Every archived
join outcome remains in the evaluation, including timestamps that require a baseline
fallback because a source history is unavailable.

```bash
python3 -m unittest discover -s experiments/q8-source-forecast
python3 experiments/q8-source-forecast/replay.py /path/to/archive/inputs /path/to/results
python3 experiments/q8-source-forecast/strict_gate.py /path/to/archive/inputs /path/to/results
```

The replay inputs include compact one-second source counters, the calibrated baseline
and qualified outcomes, and the run IDs and workload settings. The forecast and replay
use Python's standard library.

The strict gate requires each join and source forecast to have less than 5% error
relative to its realized rate. A zero realized rate requires an exact zero prediction.
Missing predictions and unscorable outcomes fail the gate. The expected cohort and
join outcomes come from the original replay inputs. Source outcomes are recomputed
from the original source counters.

The offline checkpoint candidate adjusts the join forecast using earlier cycles at the
same allocation. It estimates the schedule from checkpoint events available at issuance
and weighs earlier cycles by measured RocksDB pressure. The checkpoint inputs are
timestamped snapshots of the Flink checkpoint history.

```bash
python3 experiments/q8-source-forecast/replay_checkpoints.py \
    /path/to/archive/inputs /path/to/checkpoints /path/to/source/results /path/to/refined/results
python3 experiments/q8-source-forecast/strict_gate.py \
    /path/to/archive/inputs /path/to/refined/results --model checkpoint_adjusted
```

For a fresh replay capture, record each active checkpoint's subtask statistics from
the Flink REST interface while the job is running. Use explicit vertex IDs for the
Person source, Auction source, and join.

```bash
python3 experiments/q8-source-forecast/capture_checkpoint_tasks.py \
    --rest http://127.0.0.1:18080 --job "$job_id" \
    --vertex "$person_vertex" --vertex "$auction_vertex" --vertex "$join_vertex" \
    --ticks 601 --interval 1 --out /path/to/run/checkpoint-task-details.jsonl
```

Each payload carries its request and receipt timestamps and an attempt roster
sampled before and after the request. Use `available_at` as its earliest possible
forecast input time. The capture marks missing detail, attempts that changed during
the read, and checkpoints that predate the observed attempts. The raw detail
preserves reported alignment and synchronous/asynchronous snapshot durations.

To replay acknowledgement progress, add `--task-captures /path/to/task-captures` to
`replay_checkpoints.py`. Each available capture is named
`<arm>-checkpoint-task-details.jsonl`. The forecast compares the latest available
per-vertex acknowledgement fractions with earlier cycles at the same checkpoint
age. It uses the checkpoint-adjusted estimate for runs without the additional
capture. The strict checker can score the `checkpoint_progress_adjusted` column.

The `checkpoint_work_adjusted` variant also weights donor cycles using the
most recently completed checkpoint's synchronous, alignment, and asynchronous
durations and referenced state size. It uses each work sample only after a
complete attempt-verified receipt, and only within the observed allocation.
