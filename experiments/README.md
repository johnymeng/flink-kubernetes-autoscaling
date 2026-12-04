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
