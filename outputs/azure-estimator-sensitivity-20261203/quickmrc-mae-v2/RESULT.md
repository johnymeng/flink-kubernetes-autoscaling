# QuickMRC historical trace replay — initial MAE data

## Result

This is a controlled **replay diagnostic**, not an Azure live accuracy
result. The unmodified QuickMRC native cache hooks ran on the historical
size-capped Q8 data-block trace prefix. Independently instantiated reference
LRU caches processed the same references at multiple capacities. Both the
QuickMRC and reference paths used RocksDB's LRU cache implementation;
the references are independent of the QuickMRC *estimator logic* and each
other's capacity state, not an independently implemented cache engine.

After 5 seconds of cache warm-up, eight consecutive 10-second windows were
scored. At each window boundary the QuickMRC histogram/ghost history was
reset by the production native API; the physical cache remained warm.
Reference hit/miss counts were reset without clearing reference cache state.
The final incomplete interval was excluded. No event timestamps crossed a
window boundary out of order in this trace; the reference counts were
checked equal across all five sampling rates for each shard configuration.

At **one shard**, the following is mean absolute miss-fraction error in
percentage points, equally weighted across all eight windows and the three
common supported capacities **1, 2 and 4 MiB**:

| Nominal sampling | Mean error (percentage points) |
| --- | ---: |
| 0.1% | 6.43 |
| 0.5% | 4.42 |
| 1% | 3.81 |
| 3% | 3.38 |
| 10% | 3.65 |

These are not whole-curve or operating-point MAEs. The estimator's finite
range varied across windows; the physical cache point of approximately
106.7 MiB was covered in only 3 of 8 windows at 1%. We do not extrapolate
or score unavailable points.

With **64 shards**, the current implementation's **published 1 MiB point**
was available in all eight windows. Comparing that published point as a
whole-cache capacity against independent 64-shard 1 MiB reference caches
gave mean absolute errors of 33.67, 31.99, 28.24, 26.07 and 26.39 percentage
points at 0.1%, 0.5%, 1%, 3% and 10% sampling respectively. This is a
**one-point error**, not an MRC-wide MAE. It exposes the suspected
per-shard-versus-whole-cache axis mismatch; it is not a calibrated estimate
of estimator accuracy with a corrected axis. No 64-shard published curve
covered the approximately 106.7 MiB physical capacity.

See [plot](quickmrc-historical-mae.png), [summary](summary.json), and the
per-rate/per-shard CSV files. Bars span the eight windows of the same trace,
not independent-run confidence intervals. QuickMRC has a deterministic
per-shard PRNG in this implementation; these are not multiple seed trials.

## Access and capacity contract

- Trace: historical local Q8 128 MiB file-size-capped complete-record
  prefix, 1,541,441 trace records and 525,915 eligible data-block accesses.
- Population: recorded user Get, MultiGet and iterator **data-block** records.
  Real QuickMRC hooks are generic cache lookups and can include other
  populations. Results describe only this controlled replay stream.
- Reference: an independent cache instance at each capacity, with the same
  explicit shard-bit setting as the tested run, `high_pri_pool_ratio=0`,
  no cache-metadata charge, and the trace's `no_insert` flag. It does not
  reproduce pinned handles, write-buffer charges, other block classes,
  concurrent operation order, or all live Flink cache behavior.
- QuickMRC physical cache is 111,848,106 bytes (the historical pilot's
  observed capacity); histogram bin is 256 × 4096 bytes = 1 MiB. The
  cache's compiled defaults use max bucket size 60 and ghost multiplier 1.
  The published QuickMRC byte axis is used as-is, including in 64-shard
  comparisons. Other physical-cache configurations may yield other curves.
- A capacity is supported only if the finite QuickMRC histogram contains its
  nearest-lower grid point. This summary uses 1/2/4 MiB for one shard and
  1 MiB for 64 shards in **every** window and sampling configuration.
- Workload trace SHA-256 and native library/binary/source identities are in
  [provenance.json](provenance.json).

## Validation

`quickmrc_replay --self-test` passed a known hit/miss sequence, no-fill
behavior, histogram accounting at 100% sampling, and post-reset warm-cache
behavior. The 1%/one-shard run was separately rebuilt against the fresh
current-source trace-enabled JNI native library with tracing disabled; its
entire output CSV was byte-for-byte identical to the replay linked to the
prior study's stock JNI library. Both native source trees match this
checkout's FRocksDB source at the inspected revision. These checks do not
prove full live-trace fidelity or independently validate RocksDB's LRU.

Sources: [native replay](/home/jzhang/workspace/flink-kubernetes-autoscaling/experiments/shards-comparison/quickmrc_replay.cc),
[runner](/home/jzhang/workspace/flink-kubernetes-autoscaling/experiments/shards-comparison/run_quickmrc_replay.py),
[analysis and plotting](/home/jzhang/workspace/flink-kubernetes-autoscaling/experiments/shards-comparison/analyze_quickmrc_replay.py).
The runner's fresh output directory must not overwrite these receipts.

## Remaining qualification

Reconcile the interrupted Azure trace's reference population and collection
boundary against the online gauges; collect a complete matched trace where
needed. Validate the effective deployed shard count, production cache
ownership/charge/priority/pinning, and generic QuickMRC access population.
Compare SHARDS and QuickMRC over identical scored trace windows with
estimator-specific semantics and a common qualified reference. This study
does not correct the suspected multi-shard capacity axis.
