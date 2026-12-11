# SHARDS on the bounded Nexmark Q8 join

For the Q8 pilot's 106.7 MiB RocksDB cache, use **4 MiB SHARDS bins**. Keep 1% sampling to reproduce the throughput comparison. Use 10% when accuracy near the deployed cache size matters. The cache-size grid then has 1,024 points up to 4 GiB. Sizing decisions requiring finer than 4 MiB resolution need a finer grid.

```yaml
state.backend.rocksdb.a4s.mrc-estimator: shards
state.backend.rocksdb.a4s.shards.sampling-rate: "0.01"
state.backend.rocksdb.a4s.shards.hash-seed: "0"
state.backend.rocksdb.a4s.shards.bin-size: 4mb
state.backend.rocksdb.a4s.shards.max-distance: 4gb
```

## Throughput with a healthy comparison

Issue #19 reported that QuickMRC failed to publish a valid curve in all 50 measurement polls. A prior reproducer showed that a gauge over the 65,535-byte modified UTF limit could leave a partial serialized metric record. For this experiment we set QuickMRC's `state.backend.rocksdb.a4s.quick-mrc.histogram-bin-size` to 256 units of 4 KiB, producing a 1 MiB grid. The runtime uses that setting for both native counts and the exported horizontal scale. SHARDS uses its own byte-based bins. [Original issue](https://github.com/johnymeng/flink-kubernetes-autoscaling/issues/19)

The c167 run order was QuickMRC, SHARDS 1 MiB, SHARDS 4 MiB, SHARDS 4 MiB, SHARDS 1 MiB, QuickMRC. Compare the adjacent SHARDS trials in each direction. At the same 1% sampling rate, changing the bin width improved median throughput by **6.6% and 7.5%** and reduced median TaskManager CPU per join input by **6.7% and 6.6%**. Combining counter deltas across the measurement window gave smaller throughput gains of 4.0% and 2.8%, and CPU reductions of 6.4% and 5.3%. Both calculations use the same Flink vertex and cgroup. The table uses medians of five-second intervals as in #19.

| c167 trial | Estimator | Bin width | Join inputs/s | CPU ms/1,000 inputs | TM MiB | Finish s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | QuickMRC | 1 MiB | 16,480 | 110.5 | 2,397 | 251.6 |
| 2 | SHARDS | 1 MiB | 14,954 | 125.8 | 2,317 | 259.4 |
| 3 | SHARDS | 4 MiB | 15,936 | 117.4 | 2,390 | 243.1 |
| 4 | SHARDS | 4 MiB | 16,573 | 110.7 | 2,382 | 247.3 |
| 5 | SHARDS | 1 MiB | 15,418 | 118.5 | 2,377 | 247.0 |
| 6 | QuickMRC | 1 MiB | 16,854 | 102.9 | 2,453 | 248.3 |

All 11 cluster jobs finished with 3.6 million join inputs and usable curves on all 275 measurement polls. The additional c182 validation at 10% sampling and 4 MiB bins reached 14,935 inputs/s, 106.6 CPU ms/1,000 inputs, 2,237 MiB median TaskManager memory and a 252.3 s finish. This single trial validates operation at the higher rate. The repeated c167 bin-width comparison establishes the steady-state performance result.

Against the mean of the two healthy QuickMRC run medians, SHARDS with 1 MiB bins had 8.9% lower throughput and 14.5% higher CPU per input. At 4 MiB the differences were 2.5% lower throughput and 6.9% higher CPU per input. The two repeats per setting support a Q8-specific choice. They provide limited precision for the size of the remaining gap.

## Where the time goes

- **Native sampling.** On a decoded Q8 trace at 1% sampling, a single-threaded replay took roughly 16 ns of thread CPU per eligible reference, including the sampling hash, reference counter and sampled updates. In the first c167 SHARDS trial the native timer recorded 19.7 ms inside sampled updates across 1.65 million eligible references during a window consuming 224.8 TaskManager CPU seconds. The native timer excludes hashing, lock acquisition, and table-reader preparation.
- **Native lookup.** Six alternating rounds of 500,000 warm random point reads on an immutable local SST gave median thread CPU of 1,489 ns/Get with the estimator off, 1,495 ns/Get with SHARDS and 1,744 ns/Get with healthy-bin QuickMRC. QuickMRC's existing sampled-charge logging was enabled and redirected to a file. This isolates the point-read hook. Q8 also runs iterators, writes, compactions, Flink serialization and source generation.
- **Metric collection.** Moving from 4,096 to 1,024 bins cut the median compact-JSON estimate of the c167 curve response from 249 kB to 62 kB. On the same saved histogram, the native snapshot took 0.93 versus 0.20 microseconds at 1%. In the warmed Java 11 bench, serializing the curve points took about 1.93 versus 0.47 ms of thread CPU. Gauge serialization allocated about 42 versus 12 kB per call and parsing, merging and constructing the curve allocated 362 versus 92 kB. REST serialization runs in the JobManager. These direct costs at the observed polling rate are too small to account for the entire TaskManager CPU difference.
- **Flink data path.** Flight recordings showed Kryo reading strings byte by byte through the network input wrapper. A diagnostic scalar-read patch removed bulk-copy-check samples from both patched join profiles. Its effect on steady-state throughput changed sign between paired trials. Both patched runs finished sooner, in 242.6 and 245.3 s versus 252.6 and 258.6 s in their respective stock comparisons. The archive includes the patch, the test receipts, and the c182 stock / patched / patched / stock results. All four used SHARDS at 1% with 1 MiB bins.

## Curve accuracy

A separate local 90-second Q8 MiniCluster run collected a cold-start prefix with the native RocksDB block-cache tracer at sampling frequency 1. The 128 MiB file contains 1,541,441 records, including 525,915 eligible user data-block references. The repository's replay tool fed exactly that sequence, its block charges and admission flags to independent single-shard byte LRUs and to SHARDS. At full sampling the estimated and exact miss counts agreed at all 14 distinct aligned capacities tested, from 1 to 512 MiB. For all 24 rate/seed combinations, summing each group of four 1 MiB bins reproduced every 4 MiB bin exactly. The wider grid preserves the miss estimate at common capacities and gives up the three intermediate sizing points. The physical cache's 106.67 MiB lies between grid points.

| Sampling | Mean absolute error over capacities and seeds (percentage points) | Median absolute error at 106.67 MiB (percentage points) | Native CPU ns/reference | Tracked blocks at trace end, seed 0 |
| ---: | ---: | ---: | ---: | ---: |
| 1% | 1.60 | 0.99 | 16.2 | 796 |
| 4% | 0.97 | 0.51 | 22.9 | 3,259 |
| 10% | 0.58 | 0.34 | 35.9 | 8,166 |

The table uses 4 MiB bins, seeds 0–7, and the latest published grid point at or below each capacity. It weights each seed and capacity equally. The capacities in MiB were 4, 8, 12, 16, 32, 64, 96, 104, 106.67, 108, 128, 192, 256 and 512. The exact miss rate at the deployed capacity was 15.36%. The trace's curve is relatively flat above 32 MiB. It does not establish the error on other workloads or the accuracy of sizing between grid points on a steep curve. [Per-capacity and per-seed replay results](replay-accuracy.csv)

## Workload and evidence

Each cluster trial used the #19 DataStream image by digest (`sha256:5e370e6b3c661097da5718ec906b6f1ccd67c8c81a401de5e7315fb4e318f53f`), one fresh JobManager and one TaskManager, a 2-CPU / 3,328 MiB TaskManager limit, join parallelism 1 and pod-local RocksDB state. The sealed sources offered 5,000 persons/s and 15,000 auctions/s for 180 seconds. Sampling was every five seconds, with a fixed 45–170 s measurement window and a separate time to drain and finish. Each TaskManager used the same 95-second Java Flight Recorder profile. The worker series used separate namespaces, zero Flink retries and 600-second pod deadlines. Results from different workers are reported separately. The experiment uses neither Kafka nor the Q20 replay coordinator. It measures fixed-resource processing and curve accuracy. Autoscaler decisions and restart timing require a separate experiment.

The checkout was fast-forwarded to a285fcf4. Compared with the pilot image's 8981c332, its native source is identical and the Flink change only reorders a closed-monitor guard. Raw profiles, polls, manifests, source patches, replay commands, and validation scripts are in the local evidence archive. [Run measurements](cluster-runs.csv) · [Local evidence archive](../../../shards-issue19-followup/q8-issue19-evidence.tar.zst)
