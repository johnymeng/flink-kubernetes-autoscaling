# Standard Nexmark runs

Use `run_nexmark.py` to run a paced workload with A4S, DS2, or Justin. A run
uses the selected query's workload and resource profile, records samples every
five seconds, and generates a plot with the shared [renderer](plot_run.py).
The default measurement window is 600 seconds.

| Query | Offered load | Input |
| --- | ---: | --- |
| Q4, Q9 | 40,000 events/s | Kafka SQL |
| Q18 | 97,827 events/s | Kafka SQL |
| Q19 | 59,783 events/s | Kafka SQL |
| Q20 | 60,000 events/s | Kafka SQL |
| Q8 | 80,000 records/s | DataStream Person and Auction generators |

The Kafka rates come from the [checkpoint-aware presets](1729-checkpoint-aware-rescaling/run-env.sh)
and apply to the mixed-event producer. A query can consume only part of that
input. Q8 uses two Person subtasks at 8,889 records/s each and two Auction
subtasks at 31,111 records/s each. Use `--tps` to change the offered rate.
Q8 requires an even rate and preserves approximately the same source ratio.

## Launch

Install Python 3.10+, PyYAML, and Matplotlib. For AWS, Azure, or GCP, source a
[provider profile](../cluster/cloud/README.md) with a matching Kubernetes
context, storage URI, and images. Use a dedicated namespace watched by the
compatible operator.

Preview the effective manifest and offered load locally.

```bash
python3 experiments/run_nexmark.py --query q20 --policy a4s \
  --run-id q20-preview --namespace benchmark --dry-run
```

Use a fresh run ID for a live launch. For Kafka, prepare an empty broker
dedicated to the run before using `--prepared-kafka`. The runner starts the
existing producer after the consumer is ready and leaves it active across
native rescaling. The default periodic checkpoint interval is one minute.

```bash
python3 experiments/run_nexmark.py --query q20 --policy a4s \
  --run-id q20-a4s-01 --context my-cluster --namespace benchmark --prepared-kafka
```

For cloud Q8, the default manifest comes from the
[DataStream reference](../docs/q8-datastream-reference.json).
Use a timed Query8 image that supports the reference input plan and release
epoch. The runner verifies the starting resources and zero source output
before the scheduled release. In a lab environment, pass the compatible Q8
manifest using `--manifest`.

Each run saves its manifest, run settings, samples, job timeline, final
deployment and autoscaler state, and `plot.png`. Results default to
`experiments/standard-nexmark/results/<query>/<run-id>/`.
The plot shows measured source throughput, managed memory, and occupied slots.
Recorded zeros stay zero and missing measurements stay blank.

```bash
MPLBACKEND=Agg python3 experiments/1729-checkpoint-aware-rescaling/plot.py \
  --query q20 --run-dir experiments/standard-nexmark/results/q20/q20-a4s-01
```

## Score Q8 A4S forecasts

For the capped GKE scale-out profile, pass
`--manifest experiments/q8-gke-native-rescale.json` to the standard runner
with the GCP environment and the matching A4S runtime and operator images.
The profile selects QuickMRC, enables block-cache capacity telemetry, and
keeps the requested managed allocation at 192 MiB per task.

The Q8 runner records task attempts and join-input counters under
`observer/attempt-samples.jsonl`. For A4S it also captures the cache identity,
capacity and applied managed-memory reservation exposed by Flink. Save
the operator log with Kubernetes timestamps from the operator watching the
run, then score and redraw the run.

```bash
python3 experiments/q8_model_forecast.py "$run_dir" \
  --operator-log "$run_dir/operator.log" --horizon-sec 60
MPLBACKEND=Agg python3 experiments/plot_run.py --query q8 \
  --run-dir "$run_dir" --throughput-target 80000
```

The forecast pairs record the exact issue time, horizon, runtime attempts,
physical cache capacity, applied slot allocation, and covered seconds. The
scorer uses `metrics.read-records-sample-time` from the updated runtime.
This is the JobManager fetch batch start in epoch milliseconds. Individual
worker reads may occur later. The scorer apportions compatible deltas by
the fractional interval at each window boundary. All subtasks must report
the same batch and consecutive batches must advance. The
`join_counter_coverage` column flags missing timestamps in older archives
as `unverified-counter-freshness` and repeated or mixed batches as
`stale-counter`. Equal counters in two fresh batches give a measured zero. It leaves
the realized rate blank after an attempt, cache or allocation change, a
counter reset or coverage gap, or when the horizon extends past cutoff.
The chart displays the latest eligible forecast from each grid bucket at
its issue time beside measured join input, with a separate source meter panel.
