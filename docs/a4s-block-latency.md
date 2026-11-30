# Measuring A4S's cache-miss penalty

A4S defaults to the configured `job.autoscaler.a4s.hit-latency-sec` and
`job.autoscaler.a4s.miss-latency-sec` (5 µs and 5 ms). Enable
`job.autoscaler.a4s.online-cache-costs.enabled: true` to fit the cache cost
from previously measured RocksDB hit and miss timings. With this switch on,
an unqualified vertex uses its configured legacy latencies until it has a
qualified window. The offline `job.autoscaler.a4s.calibrated-cache-costs`
map applies when the online estimator is off.

## Enable and smoke-test

The JNI build exports the pinned FRocksDB source and applies the branch's
latency and lookup patches in a temporary build directory.

```sh
git submodule update --init sources/libs/frocksdb
images/frocksdb/build.sh
images/flink-runtime-a4s/build.sh
```

The image build consumes `rocksdbjni-6.20.3-linux64.jar` copied by the first
build script. To validate the matching local JAR by itself:

```sh
jar="$PWD/sources/flink/flink-runtime-1-18-a4s/rocksdbjni-6.20.3-linux64.jar"
tmp="$(mktemp -d)"
javac -cp "$jar" -d "$tmp" scripts/autoscaling/smoke/A4SBlockLatencySmoke.java
FLINK_A4S_SAMPLE_BLOCK_LATENCY=0 java -cp "$jar:$tmp" A4SBlockLatencySmoke "$tmp/off"
FLINK_A4S_SAMPLE_BLOCK_LATENCY=1 java -cp "$jar:$tmp" A4SBlockLatencySmoke "$tmp/on"
# Only where the local filesystem supports direct reads:
FLINK_A4S_SAMPLE_BLOCK_LATENCY=1 java -cp "$jar:$tmp" A4SBlockLatencySmoke "$tmp/direct" direct
javac -cp "$jar" -d "$tmp" scripts/autoscaling/smoke/A4SBlockLatencyCoverageSmoke.java
FLINK_A4S_SAMPLE_BLOCK_LATENCY=1 FLINK_A4S_COUNT_CACHE_LOOKUPS=1 \
    java -cp "$jar:$tmp" A4SBlockLatencyCoverageSmoke "$tmp/coverage"
```

Set `FLINK_A4S_SAMPLE_BLOCK_LATENCY=1` and
`FLINK_A4S_COUNT_CACHE_LOOKUPS=1` in the TaskManager process environment.
Set `state.backend.rocksdb.metrics.a4s-block-latency: true` in Flink and
enable QuickMRC and its stack-distance-histogram metric. The RocksDB patch
checks the environment once per process, then samples only if a RocksDB
statistics instance exists. The Flink option allocates statistics when
needed and exports the gauges. Leave the sampling environment variable unset
to disable sampling. When it is set, other DBs in the process with statistics
can also be sampled. The stock Java/native pair logs unsupported telemetry
and the ABI 1 pair can export diagnostic gauges. Online evaluation requires
the exact lookup-counter patch and timing ABI 2 or 3. ABI 3 identifies
background compaction lookups and keeps them out of the foreground timer.

## What it measures

ABI 3 samples about 1 in 32 eligible foreground attempts before knowing
whether they hit, using a private per-thread stream. ABI 2 sampled 1 in 128.
ABI 3 counts exact background compaction hits and misses at the resident LRU
lookup, including no-fill compaction reads. It times the block
lookup through successful return from the cache or fetch/insert path. Failed
reads, pre-supplied blocks, cache-only reads, no-fill reads, compressed block
caches, memtable reads, and batched MultiGet outside this path are excluded.
ABI 2 includes ordinary iterators/seeks and metadata when they use the same
cache-backed read path. The sampler reports four exclusive classes:

| Class | Meaning |
|---|---|
| `hit` | Hit in the uncompressed RocksDB block cache |
| `miss_direct` | Miss served through a successful call to the direct SST file reader |
| `miss_non_direct_file` | Miss served through the non-direct SST file reader; it may be served by the OS page cache or mmap |
| `miss_other` | Miss served through the prefetch/persistent-cache path instead of a call from this fetcher to the file reader; prefetch may itself do I/O |

Direct read identifies a path, not physical device service: storage, filesystem,
queueing, decompression, checksum verification and cache insertion may all
contribute. The difference in means describes the observed workload. Hit and
miss blocks can differ in size, and iterator prefetch can perform work before
the measured lookup starts.

Per DB, the Flink view uses differences in cumulative histogram count and
sum (nanoseconds) over non-overlapping windows of at least 60 seconds. Each
`rocksdb.a4s_block_<class>_seconds` gauge is
`Δsum_ns / Δcount / 1e9`. The shadow gauge
`rocksdb.a4s_block_miss_penalty_seconds` pools all miss classes by count
before subtracting the hit mean:

```text
(sum_miss_ns / n_miss - sum_hit_ns / n_hit) / 1e9
```

Use the `rocksdb.a4s_block_<class>_samples` gauges to check coverage.
A mean needs at least 64 samples in its population (a penalty needs 64 hits
and 64 pooled misses). Cold starts, observed counter resets, inconsistent
snapshots, expired results (120 s), and nonpositive deltas do not publish an
estimate (NaN). Snapshots compare to the previous poll as well as the window
start; a reset that fully catches up between polls cannot be identified by
counts alone. Closing a DB discards its estimate. Polling reads count and
sum from one native snapshot per class, but these are approximate under
concurrent native updates. Histogram variance is not used. Don't average
penalty gauges across DBs as if they were additive or equally weighted.

No clock or RNG calls are made for the sampler when off. Even off, the patched
native jar allocates four extra histogram slots per statistics shard, roughly
3.5 KB/core/DB with this build; the stock default jar does not incur that cost.

## Online cost and scope

An opted-in request to
`/jobs/<job>/vertices/<vertex>/a4s-metrics?get=cacheCostSamples,cacheCostCompaction`
exports cumulative input records, accumulated task busy time, exact resident
cache lookup and miss counters, eligible timing-path counters, and sampled
hit/miss counts and nanoseconds. The additional selector returns the timing
ABI and, with ABI 3, the exact background compaction counters. The runtime publishes samples for exclusive
single-shard cache owners, identifies the active execution attempt, and omits
ambiguous or stale samples. Flink keeps the existing response shape for calls
without the query parameter.

The autoscaler uses the most recent qualified 60–120 second window in the
existing metric history. Each subtask must have the same execution attempt,
cache identity, capacity and epoch at both ends. The elapsed time comes
from the TaskManager observations. It needs at least 64 timed
hits and 64 timed misses and at least 90% eligible coverage of both exact
foreground populations. ABI 3 subtracts the classified compaction hits and
misses from the exact LRU totals before checking coverage. Unclassified
lookups still count against coverage. ABI 2 checks coverage against all exact
lookups. The up-to-2% allowance above 100% accounts for counters read
separately while the task is running. A changed cache or restarted task warms
up again. Configure `job.autoscaler.metrics.window` to retain at least 60
seconds of samples.

For one subtask, the model is:

```text
extra_seconds_per_foreground_miss = mean_sampled_miss_seconds - mean_sampled_hit_seconds
foreground_miss_count = total_miss_count - compaction_miss_count
foreground_miss_share = foreground_miss_count / total_miss_count
slope = extra_seconds_per_foreground_miss × foreground_miss_share × lookup_count / input_records
zero_miss_cost = (busy_seconds - extra_seconds_per_foreground_miss × foreground_miss_count) / input_records
busy_seconds_per_record(total_miss_fraction) = zero_miss_cost + slope × total_miss_fraction
```

Across subtasks, A4S sums measured foreground miss work in seconds. The
intercept is the remaining busy seconds divided by total input records. The
slope is foreground miss seconds per record divided by the pooled exact miss
fraction (total misses / total lookups). Evaluating the fitted cost at that
fraction reconstructs measured busy seconds per record, including when slow
tasks have a different miss mix. The fixed-baseline option deliberately
replaces this intercept. Projections to other memory allocations assume a
similar foreground share, lookup density and miss service time.

Qualified online placement uses the horizontal scaler's required full-busy
capacity in records/s, including configured target utilization, backlog catch-up
and expected restart work. A managed-memory override restricts candidate
parallelisms to those whose measured curve meets that budget at the configured
cache size per slot. The horizontal scaler
chooses parallelism subject to its exclusions, utilization, quota and alignment
checks. The online model can veto a downscale for which no measured cache
placement meets the target. A checked scale-up without a feasible placement
can still proceed as a best effort with the existing memory-retention policy.
The operator exposes the service target as `A4S_REQUIRED_PROCESSING_CAPACITY`. When any subtask lacks a
qualified miss timing fit, placement uses the configured fixed costs.

The operator also reports two vertex gauges under the online-cache-cost option.
`A4S_OBSERVED_WALL_THROUGHPUT` measures the sum of per-task input records/s over
a completed 60–120 second window. `A4S_CURRENT_WALL_THROUGHPUT_FORECAST`
estimates the next 60 seconds at the same parallelism and native cache allocation.
A complete set of matching task attempts, cache identities, epochs and capacities
is required. Both gauges can be reported when cache hit/miss timings or the MRC
are unavailable. Each subtask must have valid cumulative record counters and
an advancing TaskManager clock. A new allocation starts a new observation window.

The forecast normally repeats recent measured throughput. With three well-spaced
intervals it can project increasing wall time per record. A slope fitted to the
first two intervals must predict the third more accurately than repeating the
second rate. It then uses the smaller of the two observed slopes and limits the
projected decline to half the observed rate. The result assumes comparable future
input, placement and storage conditions. Idle input, downstream backpressure,
skew or storage queues can all affect realized records/s. Placement across allocations uses the service-cost model.

A QuickMRC bin includes references whose inclusive stack distance fits its
upper capacity boundary. The merged curve reports total native cache across
the vertex. For a candidate parallelism, A4S divides this cache across slots
and applies Flink's RocksDB write-buffer ratio to convert it into a managed
reservation per slot. This conversion assumes an even split of the working
set and a dedicated RocksDB managed-memory consumer, as in the Q8 benchmark.
The live native capacity after restore provides a check on both assumptions.

### Forecasts at a live resize

After quota and placement checks, the online controller records
`A4S_TARGET_WALL_THROUGHPUT_FORECAST` in scaling history and emits
`A4S_TARGET_WALL` with the actual proposed parallelism and rounded managed bytes per
slot. The target is the first minute of join/operator input processing on advancing
restored attempts. Restart downtime is measured separately. Kubernetes publishes the
point, requested footprint and evidence in a `TargetThroughputForecast` event.
Use `kubectl get events --field-selector reason=TargetThroughputForecast -n <namespace>`
to see the decision without decoding the autoscaler ConfigMap.

The same structured forecast includes `supportStatus`. Its values are
`PROVISIONAL_UNSEEN_TRANSITION`, `PROVISIONAL_UNSEEN_TRANSITION_WITH_CACHE_PRESSURE`
and `MATCHING_RECOVERY_HISTORY`. The `A4S_TARGET_MATCHING_TRANSITIONS` gauge reports
how many completed local transitions match the old and requested resources.
A provisional point remains visible and countable when the expected recovery is uncertain.

The starting rate comes from the completed current-allocation wall forecast.
For an unseen target the multiplier is the square root of the smaller of the
target/current ratios of parallelism and aggregate native cache. This geometric
midpoint gives partial credit for additional resources under pressure. Growth
is limited by the measured incoming target and catch-up demand. A repeat of the
same transition can instead learn its recovery-to-prior ratio from completed
observations in that vertex's persisted scaling history. One neutral observation
regularizes the median ratio. The available historical minimum and maximum are
reported as scenarios. Cold transitions have no empirical range. Restored
checkpoint input can make measured throughput exceed newly arriving input.

At an input-limited scale-up with preserved aggregate native cache, the controller
can account for the extra work created by restore. It uses the measured arrival
rate and projects source pending records through the same edge selectivities as
ordinary target rates. The latest already completed checkpoint supplies the
origin for estimating replay from the same old task attempts' cumulative input
counters. Close observations bracket the checkpoint trigger when available.
Otherwise the controller extends the recent same-task rate over the uncovered
period, capped by that attempt's accumulated records. The checkpoint trigger
approximates when each source captured its state. Flink's configured or tracked
restart time supplies the estimate of arrivals during the outage.

The resulting available input rate spreads pending records, replay and outage
arrivals over the first minute. A separate productive rate starts at the current
wall forecast and adds some of the busy service observed on the old allocation.
First reserve capacity for the larger of measured arrival and old processed
input. Discount the remaining capacity by the square root of the retained
per-task native cache fraction and the relative support from sustained idle
versus busy time. The relative idle support is the squared idle fraction divided
by the sum of squared idle and busy fractions. This smoothly favors strongly
idle old profiles while giving high-duty profiles little additional credit.
Reduce the credit continuously to zero over five seconds of already pending
arrival. The existing total cache and parallelism factor still applies. This is
a transfer prior for a new allocation. It requires the old wall forecast to
stay within 5% of the old measured rate. The smaller of the available and
productive rates can raise the point when capacity and work support it. Missing
checkpoint, source backlog or native busy counters leave the original estimate
in effect. The same estimate remains in effect for saturated input and aggregate
cache contractions. `A4S_TARGET_REPLAY_WORK` records the issue-time operands,
checkpoint ID and count origin. The decision log and Kubernetes event expose
the available work rate, productive rate and issued point separately.

When a scale-up reduces total native cache and leaves less than one configured
memtable of write-buffer-manager memory per slot, the decision records
`shrinkingCacheBelowWriteBuffer`. A bounded Flink REST lookup records the last
completed checkpoint's per-vertex state size, duration and state-to-target-write-buffer
ratio when available. The nominal memtable size is a pressure indicator. RocksDB
can flush a smaller memtable, and the fraction of state accessed after a restore is
unknown. A cold point estimate at such a placement can be very uncertain. In two
historical Q8 resizes from P1 × 192 MiB, P4 × 41 MiB achieved about 2,310/s after
a remote checkpoint and P4 × 33 MiB achieved about 21,000/s after a local checkpoint.
The pre-resize rates were approximately 26,500/s and 17,200/s. The source mixes
and builds also differed.

A contraction can lower the decision-time point further when a completed
checkpoint provides the vertex's logical state size for the current job
generation. The checkpoint must cover all old subtasks, have finished before
the decision, and be no more than two configured checkpoint intervals old.
Once the state exceeds both target native cache and aggregate write-buffer
bytes, the controller blends toward the geometric mean of aggregate and
per-task cache retention. The blend weight is the share of logical state
outside target cache times the greater of measured old busy duty and the
share of queued work in one old-throughput minute plus that queue. This is
a conservative first-minute prior under measured pressure. The original point
remains when state or load evidence cannot support an adjustment. Future
matching recoveries calibrate the pressure-adjusted prior separately. The
decision event and logs report the checkpoint, original point and multiplier.
Set `execution.checkpointing.interval` to enable the recency check and keep
successful periodic checkpoints enabled. A pressure decision with no qualifying
checkpoint records `A4S_TARGET_CONTRACTION_STATE_EVIDENCE=0` and says so in
the Kubernetes event. RocksDB live-SST gauges describe physical files and may
include reused file content after rescaling. A byte count without comparable
vertex identity and file ownership is insufficient for this logical-state input.

As the new attempts process records, two complete same-attempt native counter
observations at least five seconds apart issue `A4S_RECOVERY_WALL` and update
`A4S_RECOVERY_WALL_THROUGHPUT_FORECAST`, including during scheduling stabilization.
Each forecast covers the next minute. A 15-second prior weight diminishes with
observed time and with disagreement between the prior and new measured throughput.
The original decision forecast and the later forecast are separately timestamped.
For a future matching transition in the same job, training uses each task’s input
counter at its own 60-second boundary. A sample exactly on the boundary supplies
the count directly. Otherwise the controller interpolates only between adjacent
native observations spanning at most 15 seconds. An unsupported boundary leaves
the calibration absent. The observed elapsed time and largest interpolation span
are preserved as `measuredIntervalSeconds` and `maximumInterpolationSeconds`.
Older history can carry the average over the actual 60–75 second interval and
leave `maximumInterpolationSeconds` absent. Each target subtask must show the
expected native cache bytes. A matching positive roster establishes a candidate
origin. Every task clock must advance and the aggregate input counters must
advance before the controller issues a forecast from it. An unfinished origin
can be replaced by a later RUNNING generation of the same job and resize. Once
an episode has issued a forecast, another episode requires the same deployed
application identity and a retry within stabilization. Each episode starts with
fresh counters and an incremented episode number. A changed job or deployment,
superseding resize, late restart or regressing counter closes pending work. The
configured restart-tracking limit bounds eligibility. A completed calibration
stays associated with its original episode.
Duplicate native observations do not issue another update. The target pressure
indicator and historical scenario endpoints are also registered vertex gauges.
The endpoints are absent in a cold-start history. The ordinary one-minute rolling
model continues on the new allocation.

As replay drains, the current and recovery wall forecasts can use a separate
estimate of the work available in the next minute. This applies to vertices
fed directly by single-delivery sources with a single destination. The controller
checks each running source and target attempt, complete task record counters,
and pending and emitted records from each source rank. Two adjacent intervals
of 10–20 seconds infer new arrivals from changes in emitted plus pending
records. The larger estimate and the remaining pending and in-flight work
bound the next-minute point. The cap includes a timing allowance for the age
of the latest observations. An incomplete, stale or inconsistent source view
leaves the original wall point in effect. `A4S_AVAILABLE_INPUT_RATE` and
`A4S_UNCAPPED_CURRENT_WALL_THROUGHPUT_FORECAST` expose the two inputs when
qualified. The `A4S_CURRENT_WALL_INPUT_CAP` and `A4S_RECOVERY_INPUT_CAP` logs
identify reductions and include their source observations. A new resize still
uses the uncapped old wall rate, because it can create additional replay work.
The service capacity model continues to control cache placement.

Online service sizing aligns the short recent miss-rate curve to the native miss
fraction in the fitted busy-cost window at the actual total resident cache bytes.
It uses the change along this curve at candidate cache sizes. An out-of-domain
resident budget or a nonmonotone curve cannot support a cache placement. The
runtime timer counts only the remainder of ongoing idle and backpressure intervals
after a reporting tick, preserving the full elapsed duration for its maximum.

The QuickMRC gauge encodes large histogram strings before Flink's
modified-UTF metric transport. The JobManager decodes them to the original
histogram before merging and building the curve. Deploy the matching metric
publisher and reader together. An empty histogram is treated as a missing
sample so the REST response can still carry cache timing counters.

Fixed-allocation replay can test timing prediction and processing-cost error.
A run with scaling actuation enabled measures effects on memory and slot
decisions.

The validation report records the Q8 placement replays and Azure Q20 forecast measurements. [Online throughput validation](a4s-online-throughput-validation.md)
