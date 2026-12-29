# A4S Codebase Risk Review

**Inspected revision:** `5dfc04c053b80be19e5a0744d1e25ec298c7060c` (`origin/main` including PR #35, rebased onto branch `t3/codebase-risk-review`)
**Scope:** Project-owned code paths across the A4S end-to-end scaling pipeline:
1. FRocksDB MRC generation and JNI (`sources/libs/frocksdb/`)
2. Flink RocksDB state backend integration (`sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/`)
3. Flink Runtime A4S and Justin layers (`sources/flink/flink-runtime-1-18-a4s/`, plus divergence with `sources/flink/flink-1-18-src-from-justin/`)
4. Standalone A4S (`sources/a4s/`) and Flink Kubernetes Operator autoscaler/realizer (`sources/operators/flink-kubernetes-operator-a4s/`)
5. Build/packaging, CI workflows, monitoring/A4S scripts, benchmarks, RocksDB options, and project documentation

Localized bugs, unguarded errors, and broken tests are flagged inline with `AGENT NOTE: MUST FIX:` comments across the codebase (indexed in [Section 6](#6-index-of-inline-agent-note-must-fix-comments)). This document captures the **non-obvious, architectural, and cross-layer risks**, **misleading/low-information test suites and coverage gaps**, and **dead code / removable internal compatibility shims** that warrant design review.

---

## 1. Executive Summary: Fundamental Risks in the End-to-End Scaling Path

Before benchmarking or relying on A4S rescaling decisions, the following systemic issues across layers undermine correctness, stability, or measurement validity:

1. **Three-way operator-total vs. per-task cache/memory accounting divergence:**
   - `MissRateCurve` (in `flink-a4s`) scales per-task capacity by `observedParallelism` (`P_obs`), publishing **operator-wide aggregate bytes**.
   - In the default **Legacy** engine (`A4sEngine.LEGACY`), `MemoryParallelismCurve.forBlockAccessCost()` still divides operator-wide `point.getCacheSizeBytes()` by `observedParallelism` rather than candidate `parallelism` (`MemoryParallelismCurve.fromMissRateCurve()` is now dead in production and retained only for `scripts/a4s/CompareLegacyA4s.java` and tests). Although the Javadoc in `MemoryParallelismCurve` justifies `/ observedParallelism` as estimating from the observed layout, it over-allocates on scale-out and under-allocates on scale-in compared to candidate repartitioning and diverges from `A4sPolicy` (`Mode.CACHE` and `Mode.LEGACY_SLOT_RESERVATION`).
   - In the **Standalone** path (`CORE_EMBEDDED` / `CORE_REMOTE`), `Flink118A4sAdapter` sets `Mode.LEGACY_SLOT_RESERVATION` and passes operator-total MRC capacities straight into `A4sPolicy`, which assigns undivided operator-total bytes to `managedMemoryPerTaskBytes` and checks operator-total bytes against the per-task `600 MiB` cap. Any stateful vertex with `P_obs > 1` is either rejected as infeasible too early or over-allocated by `P_obs`x per task.
2. **Missing write-buffer and metadata conversion between SHARDS MRC bytes and Flink managed memory:**
   - Flink's `RocksDBMemoryControllerUtils` sets `LRUCache` capacity to `(3 - wbr)/3 * M_slot` (`83.3%` at default `wbr = 0.5`), charges `WriteBufferManager` (`2 * wbr / 3 * M_slot`, up to `50%` of `M_slot`) as dummy entries inside that same `LRUCache`, and enables `kFullChargeCacheMetadata` (`~128–160 B` per cached block). Only `~42–50%` of `M_slot` holds user data blocks, yet both A4S engines map MRC data-block bytes directly to `managedMemory` (+ `A4S_MEMORY_BASE_MB`, default `0`).
3. **Plateau fallback in `MissRateCurve.leastMemoryBytesForMissRate()` actively starves low parallelisms (bypassed in live integrated A4S, active trap in legacy callers):**
   - When no MRC point reaches `maximumMissRate`, the fallback scans forward from index `1` for any step drop `< 0.01`. On SHARDS' 1 MiB bins (up to 4096 points) or QuickMRC's 64-shard zero-padded bins, `diff < 0.01` trips immediately at `i = 1`, returning `points[0]` (smallest cache size) for an infeasible low parallelism. Live integrated A4S now bypasses this helper via `MemoryParallelismCurve.forBlockAccessCost()`, leaving it reachable only via `MemoryParallelismCurve.fromMissRateCurve()`, `CompareLegacyA4s.java`, and unit tests.
4. **Incremental rescale restore scans pollute cumulative SHARDS curves:**
   - `RocksDBIncrementalRestoreOperation` opens temporary downloaded RocksDB instances using `resourceContainer.getColumnOptions()`, attaching the slot's SHARDS-enabled `LRUCache`, and sequentially iterates keys during rescaling. Because SHARDS counters are cumulative and never reset, restore scans permanently skew post-rescale MRCs.
5. **QuickMRC default path corrupts recency, ghost state, bin indices, and multi-operator slots:**
   - Off-by-one bin indexing, duplicate resident+ghost entries, `WriteBufferManager` dummy pollution of resident/ghost state, `ResetQuickMRCStats()` wiping ghost history and rebuilding buckets in hash order every 5 seconds, `a4s.cache-item-size-bytes` ignored by native `kQuickMRCBlockSize = 4096`, and missing shared-cache gating across operators in one slot (`CACHE_OWNERSHIP` only suppresses `cumulativeReferences`, without preventing double-resets on `getStackDistanceHistogram()`/`resetQuickMRCStats()`).
6. **Flink `AdaptiveScheduler` / `ResourceProfile` / `DefaultDeclarativeSlotPool` hazards:**
   - `ResourceProfile` has inert unshaded Jackson annotations, captures a JVM stack trace on every hot-path getter/`isMatching()` call, and produces non-singleton Jackson `UNKNOWN` instances that corrupt `DefaultDeclarativeSlotPool.totalResourceRequirements`.
   - `DefaultDeclarativeSlotPool` desyncs across `UNKNOWN <-> concrete` transitions on slot reuse, allowing `releaseIdleSlots()` to evict retained slots during `WaitingForResources`.
   - `JustinResourceRequirements.readFromJobGraph()` has zero callers in `src/main/`, so all Justin/A4S scaling state is lost on JobManager HA failover.
   - `flink-1-18-src-from-justin` (baseline runtime) still carries an infinite `Thread.sleep(1000)` main-thread deadlock in `AdaptiveScheduler.assignSlotsToExecutionGraph()` paired with partial assignments in `JustinSlotAssigner` and `TimerGauge` double-counting.
7. **Conditional A4S deadlock, livelock, and phantom history corruption:**
   - Enabled by default for Native Application `FlinkDeployment` using standalone A4S, `JobAutoScalerImpl` rethrows any transient error when `reconcileConditional=true`, blocking `AbstractFlinkResourceReconciler` from ever running `specDiff`, suspend, or rollback.
   - `NativeFlinkService.reconcileA4sIntent()` livelocks permanently (`PENDING`) if any vertex is `FINISHED` or if an accepted target cannot be scheduled (`expiresAtMillis` is ignored once `target.equals(live)`).
   - `ScalingExecutor` persists `scalingHistory`, an unclosed `ScalingRecord`, clears `delayedScaleDown`, and increments `numScalings` *before* submitting the conditional intent, leaving phantom history/restart state on `DISCARDED`.
8. **DataStream Q8 benchmark validity hazards (`main` branch):**
   - `PersonSourceFunction` and `AuctionSourceFunction` have uncheckpointed counters, generate 100% duplicate streams across `p > 1`, advance event time proportionally to different source rates (causing unbounded RocksDB window state growth), and `Query8.java` crashes on startup if `--auction-srcRate` is omitted while lacking the flags/metrics expected by `docs/q8-datastream-reference.json` and `scripts/a4s/score-q8-crossover.py`.

---

## 2. Non-Obvious & Architectural Findings by Layer

### 2.1 FRocksDB MRC Generation (`sources/libs/frocksdb/`)

- **QuickMRC multi-shard bin inflation (63/64 empty bins) and 1024x bin-size mismatch:**
  - `LRUCache::GetQuickMRCStackDistanceHistogram()` ([lru_cache.cc:908-927](sources/libs/frocksdb/cache/lru_cache.cc#L908-L927)) maps shard bin `j` to `merged[(j + 1) * num_shards_ - 1]`, emitting `num_shards_ - 1` zero-filled bins between every populated bin.
  - Because `RocksDBOptions.A4S_QUICK_MRC_HISTOGRAM_BIN_SIZE` defaults to `1` (whereas FRocksDB's `cache.h:105` defaults to `1024`) and `num_shards_ = 64` for caches >= 32 MiB, a 512 MiB cache emits ~262k buckets (~525 KB JSON per subtask every 5s) that are 98.4% zeros. Downstream, `MissRateCurve.leastMemoryBytesForMissRate()` checks `diff < 0.01` on consecutive points, hitting `diff == 0.0` on the first zero-padded bin and returning `4 KB * P`.
- **QuickMRC doc/code unit mismatches, `O(num_buckets)` scans under shard mutex, and `LRUHandle` bloat:**
  - `cache.h:95` documents `quick_mrc_max_bucket_size` as "Maximum number of entries", but `lru_cache.cc:159,240` accumulates `quick_mrc_charge_units` (4 KB units).
  - `cache.h:98` documents `quick_mrc_ghost_cache_multiplier` as "relative to shard capacity", but `lru_cache.cc:329-330` multiplies `quick_mrc_resident_entries_` (entry count, not bytes). Large dummy entries (e.g. 256 KB `WriteBufferManager` reservations) shrink `resident_entries_` and collapse ghost history.
  - `QuickMRCEstimateDistance`, `QuickMRCRemoveCacheHandleFromBucket`, `QuickMRCInsertGhost`, `QuickMRCProbeGhost`, and `QuickMRCEnforceGhostCapacity` linearly scan `std::deque<QuickMRCBucket>` while holding the shard `mutex_`, and `QuickMRCProbeGhost` allocates `key.ToString()` three times under `mutex_`.
  - `LRUHandle` ([lru_cache.h:80-83](sources/libs/frocksdb/cache/lru_cache.h#L80-L83)) carries 3 `quick_mrc_*` fields (~24 bytes with alignment) on every cache handle even in SHARDS mode, inflating `kFullChargeCacheMetadata` memory overhead.
- **Unsynchronized `SetShardsMrcEstimator` / `LRUCache.enableShardsMrc`:**
  - [include/rocksdb/cache.h:333-342](sources/libs/frocksdb/include/rocksdb/cache.h#L333-L342) and [java/rocksjni/lru_cache.cc:84-113](sources/libs/frocksdb/java/rocksjni/lru_cache.cc#L84-L113) store and read `shards_mrc_estimator_` via an unsynchronized `std::shared_ptr`. Flink calls `enableShardsMrc` before creating any DB, which is safe in Flink's normal flow, but any second or concurrent call on the public API causes a data race / UAF.
- **`tools/quickmrc_benchmark.cc` broken ground-truth and miss-ratio calculations:**
  - `RunQuickMRCPath` (lines 309–317) ignores `rec.no_insert` and `rec.block_size == 0`, does not null-check `NewLRUCache`, and ignores `Insert()` `Status` (aborting debug builds).
  - `QuickMRCMissRatio` (lines 337–345) computes `capacity_bin = ceil(capacity_units / bin_size)` and treats `i >= capacity_bin` as misses, compounding QuickMRC's off-by-one bug.
  - `LoadBlockCacheTraceBinary` (lines 237–239) treats any `s.IsIncomplete()` as clean EOF, swallowing truncated records; `RunGroundTruthPath` (lines 363–367) returns silently on init failure so `Run()` writes bogus `-1` CSV rows with exit code `0`.
- **`GetQuickMRCReferenceCount()` scopes all `LRUCacheShard::Lookup` calls:**
  - Unlike SHARDS's user-data-block-only `total_refs_`, `LRUCacheShard::Lookup` ([lru_cache.cc:536-538](sources/libs/frocksdb/cache/lru_cache.cc#L536-L538)) increments `quick_mrc_reference_count_` on every lookup sharing the cache (including index, filter, metadata, compaction, and checkpoint lookups), skewing per-record block-access ratios in QuickMRC mode.

### 2.2 Flink RocksDB State Backend (`flink-statebackend-rocksdb`)

- **Incremental rescaling restore scans permanently pollute cumulative SHARDS curves:**
  - During rescaling restore, [RocksDBIncrementalRestoreOperation.java:477-503](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/restore/RocksDBIncrementalRestoreOperation.java#L477-L503) opens downloaded temporary RocksDB instances with `this.rocksHandle.getColumnFamilyOptionsFactory()` -> `resourceContainer.getColumnOptions()`, which attaches the slot's shared SHARDS-enabled `LRUCache`. Lines 379–402 then iterate all target key-groups with default `ReadOptions()` (`fill_cache = true`, `TableReaderCaller::kUserIterator`), feeding sequential restore cold scans into the cumulative `ShardsMrcEstimator` that persists for the life of the slot.
- **Managed-memory vs. data-block capacity accounting mismatch:**
  - At default `write-buffer-ratio = 0.5` and `high-prio-pool-ratio = 0.1`, `RocksDBMemoryControllerUtils` sets `LRUCache` capacity to `5/6 * M_slot` and `WriteBufferManager` to `1/3 * M_slot` (charging dummy entries into that `LRUCache`, flushing up to `1.5x = 1/2 * M_slot`). `kFullChargeCacheMetadata` further subtracts `LRUHandle` overhead per block.
  - SHARDS tracks pure data-block `ApproximateMemoryUsage()` bytes (ignoring WBM dummies and `LRUHandle` overhead), whereas `A4S_SLOT_BLOCK_CACHE` and `A4S_SLOT_BLOCK_CACHE_USAGE` report total `LRUCache` capacity/usage including WBM dummies, and the operator maps MRC bytes directly to managed memory with no `write-buffer-ratio` factor.
- **Static `WeakHashMap` `CACHE_OWNERSHIP` workaround:**
  - [RocksDBNativeMetricMonitor.java:89-119](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/RocksDBNativeMetricMonitor.java#L89-L119) checks `lruCache.getShardsMrcHistogram().length > 0` in the constructor — acquiring the native mutex and copying the entire ~4,107-long histogram just to test a boolean.
  - Ownership is flipped unconditionally in the constructor even if `MONITOR_STACK_DISTANCE_HISTOGRAM == false` or `restoreOperation.restore()` later fails/closes. Once marked shared in SHARDS mode, the gauge returns `""`, yet the native `ShardsMrcEstimator` remains attached and continues hashing/locking on every data-block read for the lifetime of the cache; in QuickMRC mode (extended via `CACHE_OWNERSHIP` in PR #35), `isSharedHistogramCache()` only strips `cumulativeReferences`/`referenceEpoch` without gating `getStackDistanceHistogram()` or `resetQuickMRCStats()`.

### 2.3 Flink Runtime A4S & Justin (`flink-runtime-1-18-a4s`)

- **`AdaptiveScheduler.releaseSlotsExceedingDesiredResources()` can keep oversized slots for `UNKNOWN`:**
  - [AdaptiveScheduler.java:1211-1232](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/adaptive/AdaptiveScheduler.java#L1211-L1232) iterates `declarativeSlotPool.getAllSlotsInformation()` in arbitrary `HashMap` order (sorted only by `equals(ResourceProfile.ANY)`). When scaling a concrete vertex down alongside a `defaultSlot`/`UNKNOWN` vertex, a surplus large concrete slot visited before a small slot is matched to `remaining.containsResource(UNKNOWN)` while the smaller slot is released — wasting memory and triggering the `DefaultDeclarativeSlotPool` accounting desync.
- **`A4SAggregatingVertexMetricsHandler` async error asymmetry and double `MetricStore` read:**
  - [A4SAggregatingVertexMetricsHandler.java:134-249](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/rest/handler/job/metrics/A4SAggregatingVertexMetricsHandler.java#L134-L249): async failures in `gateway.requestJob()` bypass the synchronous `try/catch` (`HANDLER_FAILED` logging / `RestHandlerException`), and `graph.exceptionally(failure -> null)` on line 155 does not protect `curve` on line 239 when `taskMetricStore != null`.
  - When optional standalone A4S fields are requested, `MetricStore` is traversed twice (`buildResponse()` then `currentAttemptMetrics()`) with `fetcher.update()` potentially mutating the store in between; `buildResponse()` now checks `accessRoster.putIfAbsent` when `includeAccesses=true` ([lines 597-613](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/rest/handler/job/metrics/A4SAggregatingVertexMetricsHandler.java#L597-L613)), still omits subtask-index bounds validation when `includeAccesses=false`, and attributes `A4S_SLOT_BLOCK_CACHE` (including WBM/metadata overhead) as `uniformCacheBytesPerTask`.
- **`JustinSlotAssigner` ignores locality (`previousAllocations`) and repeats per-slot lookups:**
  - [JustinSlotAssigner.java:68-126](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/adaptive/allocator/JustinSlotAssigner.java#L68-L126) ignores `JobAllocationsInformation previousAllocations`, forfeiting TaskManager local-state recovery on every rescale, recomputes `jobVertexID` and `resourceProfile` inside the inner `candidateSlots` loop, and carries a copy-pasted Javadoc from `DefaultSlotAssigner` ("treats all slots and slot sharing groups equally").
- **Wall-clock / NTP sensitivity in `TaskIOMetricGroup.snapshotTaskTimes()` and `TimerGauge`:**
  - [TaskIOMetricGroup.java:295-322](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/metrics/groups/TaskIOMetricGroup.java#L295-L322) and `TimerGauge.java:92-124` use non-monotonic `SystemClock`. `TimerGauge.markEnd()` and `update()` do not clamp negative deltas; a backward NTP clock step can decrement `accumulatedCount` or break `idle + soft + hard <= elapsed`, causing `snapshotTaskTimes()` to emit `""` and `A4SAggregatingVertexMetricsHandler` to withhold `observedTaskTimes` for the whole vertex.
- **`MetricDumpSerialization.deserializeGauge()` OOM hazard on mismatched/corrupt frames:**
  - [MetricDumpSerialization.java:420-425](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/metrics/dump/MetricDumpSerialization.java#L420-L425) allocates `new byte[length]` before checking `length` against remaining buffer bytes. A mismatched pre-PR#26 `writeUTF` gauge or corrupted length header throws `OutOfMemoryError`, bypassing `catch (Exception)` at line 385.
- **Justin REST / DTO contract inconsistencies:**
  - `JustinResourceRequirementsUpdateHeaders.operationId()` returns `"updateJobResourceRequirements"`, colliding with Flink's built-in `JobResourceRequirementsUpdateHeaders`.
  - `JustinResourceRequirements.equals/hashCode` excludes `executionToken` and `statefulRescaleAvailable`, while `JustinVertexResourceRequirements.equals/hashCode` excludes `appliedResourceProfile`, whereas `JustinResourceRequirementsBody.equals` includes them. `MissRateCurve`, `Point`, and `CacheAccessSample` lack `equals`/`hashCode`, and `isUsable()` accepts `0`-byte cache sizes (`previousSize = -1`).

### 2.4 Standalone A4S & Operator Autoscaler/Realizer (`sources/a4s/`, `flink-kubernetes-operator-a4s`)

- **Target rate omits catch-up and utilization headroom, and merge `bd7a4f79` left `A4S_PREDICTED_CAPACITY` write-only:**
  - Both [ScalingMetricEvaluator.java:125,213](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/ScalingMetricEvaluator.java#L125) and [Flink118A4sAdapter.java:157](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/a4s/Flink118A4sAdapter.java#L157) pass raw `TARGET_DATA_RATE` (100% utilization steady-state rate) rather than DS2's lag + restart catch-up capacity (`AutoScalerUtils.getTargetProcessingCapacity`).
  - PR #35 fixed `JobVertexScaler.detectIneffectiveScaleUp()` ([JobVertexScaler.java:304-328](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/JobVertexScaler.java#L304-L328)) to return `false` on `expectation == null`, `expectedIncrease <= 0`, or non-finite values, **but** PR #35 merge `bd7a4f79` accidentally dropped commit `98789dc1`'s `A4S_PREDICTED_CAPACITY` projection into `EXPECTED_PROCESSING_RATE` (`ScalingExecutor.java:242-246`), reverting to raw `getTargetThroughput()` and leaving `ScalingMetric.A4S_PREDICTED_CAPACITY` write-only.
- **PR #35 `BlockAccessCost` (`accessesPerRecord`) is wired only for `LEGACY` and relies on unaligned cache-size / window assumptions:**
  - `RestApiMetricsCollector` ([lines 195-199](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/RestApiMetricsCollector.java#L195-L199)) skips `cacheAccessSample` when `usesStandaloneA4s(conf)` is `true`, so integrated A4S scales miss latency by empirical `accessesPerRecord` ([BlockAccessCost.java:77-83](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/a4s/BlockAccessCost.java#L77-L83)) while `CORE_EMBEDDED`/`CORE_REMOTE` (`FixedLatencyModel`) still assume 1 access per record.
  - `BlockAccessCost.missFractionAt()` feeds `uniformCacheBytesPerTask * parallelism` (sourced from `A4S_SLOT_BLOCK_CACHE`, which includes WBM/metadata overhead) into the data-block MRC and returns empty whenever total cache bytes exceed QuickMRC's max observed stack distance (instead of clamping to the tail point); meanwhile `accessesPerRecord == 0` skips MPC creation and falls back to DS2.
  - Note: PR #35 resolved the earlier `NullPointerException`/`NoSuchElementException`/`IllegalStateException` crashes in `A4S.place()` and `A4S.increaseParallelism()`, though `A4S.makeDecision()` still overloads empty `Map.of()` for both intentional DS2 fallback and infeasible rejection.
- **`Flink118A4sAdapter.accepts()` prevents `CORE_REMOTE` from running any non-local model:**
  - [Flink118A4sAdapter.java:382-384](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/a4s/Flink118A4sAdapter.java#L382-L384) validates remote runner responses via `new A4sPolicy().isApplicable(...)` (`fixed-latency-v1`, null `MigrationCostModel`). Any remote runner using online cost calibration, migration-aware selection, or another `modelVersion` is rejected as invalid. Conversely, `isApplicable()` does not check whether the remote runner picked the *minimum* feasible parallelism on the frontier.
- **`A4sPolicy.advance()`, `Frontier.atOrAbove()`, `withinWorkerCapacity()`, and `recommend()` algorithmic flaws:**
  - `A4sPolicy.advance()` ([A4sPolicy.java:409-434](sources/a4s/a4s-core/src/main/java/io/a4s/core/A4sPolicy.java#L409-L434)) minimizes `next.modeledMinimumTotalCacheBytes - current.modeledMinimumTotalCacheBytes` across **all** operators regardless of which operator actually violated `maxCachePerTaskBytes`/`maxManagedMemoryPerTaskBytes`, can scale an already-feasible operator while leaving a violating operator unchanged, ignores `minCachePerTaskBytes` floor increases, and spins `maxAttempts` times on CPU-bound infeasibility.
  - `Frontier.atOrAbove()` (lines 582–606) linearly scans up to `maxParallelism` (`1,048,576`) instead of binary-searching monotonic `maximumMissRate`.
  - `A4sPolicy.withinWorkerCapacity()` (lines 320–337, 405–407) charges `growth = Math.max(0, target - current)`, crediting zero memory reductions and rejecting memory-for-parallelism swaps on memory-constrained clusters.
  - `A4sPolicy.recommend()` (lines 202–205) computes `preserveState` only across *changed* operators, missing state-preservation requirements when scaling a stateless operator restarts unchanged stateful operators under whole-job `WITH_RESTART`.
- **Cluster-resource and quota checks blind to vertical memory increases and Flink 1.18's missing `slotSharingGroupId`:**
  - `ScalingExecutor.scalingWouldExceedClusterResources` and `scalingWouldExceedResourceQuota` ([ScalingExecutor.java:896-1102](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/ScalingExecutor.java#L896-L1102)) estimate `newNumTms` strictly from slot counts and TM `TOTAL_PROCESS_MEMORY`, ignoring `a4sProfiles`.
  - Because `flink-runtime-1-18-a4s` does not emit `slotSharingGroupId` in `JobDetailsInfo`, `JobTopology.getSlotSharingGroupMapping()` is always empty: `requiredTaskManagers` overcounts every vertex as unshared, and `Flink118A4sAdapter.exclusiveCpuBudget()` ([Flink118A4sAdapter.java:239-262](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/a4s/Flink118A4sAdapter.java#L239-L262)) cannot detect shared slots, drops the quota completely whenever `currentCores > quota`, and compares slot-level cores against TM-level `CPU_QUOTA`.
  - Both A4S engines hardcode a `600 MiB` per-task managed-memory ceiling; Justin's `getResourceProfile` hardcodes two static TM layouts (`363/343/84 MiB` vs `134/158/39 MiB`).
- **Conditional A4S Cycle-2/Cycle-3 status-vs-ConfigMap split desync:**
  - In [KubernetesScalingRealizer.java:152-163](sources/operators/flink-kubernetes-operator-a4s/flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/autoscaler/KubernetesScalingRealizer.java#L152-L163), once Flink applies a conditional intent, Cycle 2 updates `deployment.status.lastReconciledSpec` to the new overrides and returns `PENDING`, leaving the state store on the old overrides until Cycle 3. Any job restart (new `JobID`) or spec edit between Cycle 2 and Cycle 3 discards `a4sScalingIntent` without updating `stateStore`, causing Cycle 4 `restoreA4sOverrides` to mismatch and trigger an unintended upgrade or `STATELESS` defer loop.
- **Unconditional `ensureA4SMetricsConnectivity()` probe:**
  - [ClusterHealthObserver.java:90-91](sources/operators/flink-kubernetes-operator-a4s/flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/observer/ClusterHealthObserver.java#L90-L91) calls `AbstractFlinkService.ensureA4SMetricsConnectivity()` on every cluster health check even when autoscaling/A4S is disabled, hitting `/a4s-metrics` and discarding the response.
- **Brittle `ResourceProfile.toString()` + `ResourceProfileParser` serialization & raw `Map.class` type erasure:**
  - [ResourceProfileParser.java:28-58](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/utils/justin/ResourceProfileParser.java#L28-L58) and `KubernetesAutoScalerStateStore.java:238-255,362-368` serialize via diagnostic `.toString()`, deserialize via unchecked raw `Map.class`, silently convert malformed strings into `ResourceProfile.UNKNOWN`, and lose extended resources (which then fail round-trip equality in `appliedProfile()`).
- **Operator REST efficiency, timeout truncation, detached history, and single-tick layout check:**
  - `ScalingMetricCollector:127-128` calls `cleanup(ctx.getJobKey())` (removing from `histories`) and then mutates the detached local `metricHistory` without re-inserting it.
  - `RestApiMetricsCollector:147,216,258,323` and `ScalingMetricCollector:608` call `.get()` with no timeout and open a new `RestClusterClient` per vertex inside loops; `NativeFlinkService:523,539,572`, `AbstractFlinkService:979,997,1015,1030`, and `ScalingMetricCollector:648` call `timeout.toSeconds()` (truncating sub-second timeouts to `0`).
  - `JobAutoScalerImpl.sameLayout` checks `GET /justin` only across the single final tick (instead of across the metric window), calls `GET /justin` during stabilization/incomplete windows, and `ScalingExecutor` ignores `currentLayout` in standalone mode and re-queries `GET /justin` 2–4 more times.
  - `AbstractFlinkResourceReconciler:162-169` guards `UpgradeMode.STATELESS` against fallback redeploys only for standalone A4S, not legacy A4S or Justin.
- **ConfigMap trimming & empty ConfigMap creation:**
  - `KubernetesAutoScalerStateStore.trimHistoryToMaxCmSize()` omits non-history keys (overrides, `A4sScalingIntent`, config changes, delayed scale down) from its 1 MiB budget, never trims `ScalingMetricCollector.histories` in memory (causing re-trimming every cycle), and runs before `configMapStore.flush()`, causing `clearAll()+flush()` with `AUTOSCALER_ENABLED=false` to create empty ConfigMaps in Kubernetes. `ConfigMapStore.java:40` also logs under `KubernetesAutoScalerStateStore.class`.
- **`DecisionServer` `/health` starvation & queue overflow:**
  - [DecisionServer.java:42-43,55-63,150-175](sources/a4s/a4s-runner/src/main/java/io/a4s/runner/DecisionServer.java#L42-L63) shares the `http = pool(8, 32)` executor between Kubernetes `livenessProbe`/`readinessProbe` (`/health`) and blocking `evaluation.get(2000ms)` calls; 8 concurrent slow evaluations starve `/health` and overflow throws `RejectedExecutionException` (`AbortPolicy`) rather than HTTP 503.
- **Standalone A4S rough edges:**
  - Clock skew between `ScalingMetricCollector` and `JobAutoScalerImpl` can yield `evaluatedAtMillis < snapshot.measuredAtMillis`, throwing `IllegalArgumentException("Model time precedes snapshot")`.
  - `StackDistanceHistogram.partitions` vs. `current.parallelism` is unvalidated (`OperatorMetrics.java:54` comment even suggests 1-partition histograms, which would under-size `Mode.CACHE` by `P`x).
  - `A4sPolicy.decisionId()` hashes only `(jobId, executionGeneration, snapshotId)`, colliding across different policies/constraints during replay; `Main.java` replay fails on blank lines, masks invalid `--policy` CLI flags as line-1 request errors, and doesn't guard `--policy` + `--verify`.
  - `sources/a4s/.dockerignore` vs `Dockerfile.dockerignore` requires Docker BuildKit (fails on legacy `docker build`).
  - `ScalingExecutor:349-357` skips `scalingSummaries` updates if a remote policy ever scales a non-cache-sensitive vertex and unboxes `@Nullable Double` `targetRecordsPerSecond`; `RestApiMetricsCollector:166-179` / `Flink118A4sAdapter:102-104` inspect raw Flink config keys rather than `RocksDBOptionsFactory` settings.

### 2.5 Build, CI, Monitoring/A4S Tooling, Benchmarks & Documentation

- **Contradictory image build routes and hidden traps:**
  - `scripts/env.sh` defaults `OPERATOR_SOURCE_DIR=sources/operators/flink-kubernetes-operator-a4s` while `OPERATOR_IMAGE_TAG=justin-modified` and `FLINK_RUNTIME_SOURCE_DIR=sources/flink/flink-1-18-src-from-justin`. Building `flink-kubernetes-operator-a4s` fails unless `images/frocksdb/build.sh` already populated `rocksdbjni-6.20.3-linux64.jar` in `FLINK_RUNTIME_A4S_SOURCE`.
  - `images/flink-kubernetes-operator-a4s/build.sh` has no CLI parser (`--help`/`--dry-run` still runs `docker build`) and tags with registry prefix, while `images/flink-runtime-a4s/build.sh` tags without registry prefix; `verify-images.sh` and `push-images.sh` omit `FLINK_RUNTIME_A4S_LOCAL` and `OPERATOR_A4S_LOCAL`.
  - `images/flink-benchmark-runtime/build.sh` silently skips Maven when `target/*.jar` already exists (packaging stale DataStream JARs unless `--force-datastream-build`), runs `mvn dependency:copy` in caller's CWD, and `images/flink-runtime/build.sh` + `images/flink-benchmark-runtime/build.sh` omit `--platform linux/amd64`.
- **CI workflow & script gaps:**
  - `.github/workflows/a4s-standalone.yml` lacks SHA-pinned actions, `ubuntu-24.04` pin, `permissions`, `timeout-minutes`, and `concurrency`.
  - `scripts/ci/install-tools.sh` verifies checksums only for Maven (7 other binaries including `kind`/`kubectl`/`helm`/`shellcheck` have none).
  - `scripts/ci/stateful-smoke.sh` disables the autoscaler (`job.autoscaler.enabled: "false"`), writes only 32–96 integers in `StatefulSmoke.java` (memtable-only, zero cache reads), and only greps logs rather than checking `/a4s-metrics`.
  - `scripts/ci/test-native.sh` archives `HEAD` (ignoring local edits), sends huge Docker context, slices `test-suites.yaml` via `sed`, and omits XML `<testsuites errors>`.
  - `scripts/ci/lint-changes.py` omits `sources/a4s/Dockerfile`; `scripts/ci/check-java-style.sh` omits `sources/a4s`, DataStream benchmarks, `rocksdb-options`, and `scripts/a4s/*.java`; `.github/workflows/release.yml` passes `github.event.before` to `git merge-base` without guarding branch-creation zero SHAs.
- **Monitoring & Q8 script hazards:**
  - `scripts/autoscaling/job-monitoring/port-forward.sh` has a stop/start PID race (returning 0 without starting a new forward while an old process exits) and exposes Flink REST (`web.submit`/`cancel`), Grafana, and Prometheus on `0.0.0.0`.
  - `observe-flink-metrics.py` hardcodes `flink-taskmanager-.*` pod regex and `"Source:"` vertex prefix, drops metrics in multi-deployment namespaces, and parses `EVENTS`/`TPS` env vars inside `build_parser()` (same in `observe-benchmark.py`, where `SOURCE_EVENT_SHARE=0` raises `ZeroDivisionError`, `--rate-window` omits `valid_rate_window`, and unchunked `/vertices/:id/metrics` receives ineffective `agg=sum`).
  - `observe-scaling.py` lacks `--namespace`, hardcodes initial `CurP=1, CurMem=0`, busy-loops on `--interval <= 0`, and emits invalid concatenated multi-line JSON under `--follow --json`.
  - `scripts/a4s/LocalAdaptiveA4sSmoke.java` injects synthetic MRCs with `A4S_MANAGED_MEMORY_OVERRIDE_ENABLED=true` (testing neither RocksDB MRC generation nor memory scaling) and calls `.iterator().next()` without `.hasNext()`; `q8-latency.py:126` leaves `AttributeError` uncaught on malformed JSON.
- **DataStream Q8 / reference contract mismatch:**
  - [docs/q8-datastream-reference.json](docs/q8-datastream-reference.json), [experiments/q8-gke-native-rescale.json](experiments/q8-gke-native-rescale.json), `experiments/run_nexmark.py`, and `scripts/a4s/score-q8-crossover.py` pass `--q8-input-plan`, `--q8-release-epoch-ms`, `--q8-exclusive-slots`, env vars `FLINK_Q8_REPORT_PENDING_RECORDS` / `FLINK_A4S_COUNT_CACHE_LOOKUPS` / `FLINK_A4S_SAMPLE_BLOCK_LATENCY`, config keys `online-cache-costs.*` / `a4s-block-latency`, expect `.q8Offered`/`.q8Backlog`, and reference `local:///opt/flink/usrlib/Query8.jar`. None of these options/flags/env vars/metrics exist on `main` (where `Query8.jar` lives at `/opt/flink/examples/justin/Query8.jar`).
  - `Query3.java:56-61` also omits `.setParallelism(p-auction-source)`, and `SequenceGeneratorSource.java` mutates `monotonousEventTime` outside the checkpoint lock, blocks cancellation on `waitLock`, and uses Kryo fallback for `KeyRangeStates`.
- **Stale / contradictory documentation:**
  - [AGENTS.md](AGENTS.md) still labels `sources/a4s`, `scripts/a4s`, `cluster/a4s/runner.yaml`, `run_nexmark.py`, `plot_run.py`, and the fs.csl/Q8 `docs/experiment-flow.md` as absent/branch-only, falsely claims `CORE_EMBEDDED` is the default engine (actual default in `AutoScalerOptions.java:435` is `LEGACY`), omits `a4s.engine: CORE_REMOTE` for remote evaluation, omits `DATASTREAM_FLINK_VERSION=1.18-SNAPSHOT DATASTREAM_FLINK_SCOPE=provided` from its benchmark build command, and omits `sources/a4s` / `util/shards` / `scripts/a4s` from build/test instructions.
  - [README.md](README.md), [docs/image-builds.md](docs/image-builds.md), and [images/README.md](images/README.md) still point `OPERATOR_SOURCE_DIR` at `flink-kubernetes-operator-justin` (contradicting `scripts/env.sh:42`) and omit `images/frocksdb/build.sh` and the `-a4s` wrappers.
  - [docs/ci.md](docs/ci.md) puts `check-java-style.sh` before `test-native.sh`/`test-java.sh` without `-Dmaven.repo.local=...` and omits `.github/workflows/a4s-standalone.yml`.
  - [docs/shards-upstream-port-plan.md](docs/shards-upstream-port-plan.md) has no historical banner and makes outdated claims about FRocksDB gitlinks and snapshot differencing; [docs/experiment-flow.md](docs/experiment-flow.md) relies on external archived images and flags absent from `main`.

---

## 3. Misleading / Low-Information Unit Tests & Coverage Gaps

### Misleading or Broken Existing Tests
- **FRocksDB / JNI:**
  - `sources/libs/frocksdb/cache/lru_cache_test.cc:206-225` (`QuickMRCHistogramTracksHitsAndGhostHits`): asserts only `total == 2` without verifying bin indices, ghost duplicate corruption, sampling `< 1.0`, or multi-shard behavior.
  - `sources/libs/frocksdb/cache/cache_test.cc:160-232` (`QuickMRCWholeCacheCapacity`): probes only 1 MiB and 4 MiB around a 2 MiB working set, missing the 2 MiB off-by-one boundary error.
  - `sources/libs/frocksdb/java/src/test/java/org/rocksdb/LRUCacheTest.java:37-57` (`newLRUCacheWithQuickMRC`): performs zero cache reads/writes; asserts only `isNotNull()`.
  - `sources/libs/frocksdb/trace_replay/block_cache_tracer_test.cc:440`: tautology `ASSERT_EQ(record.referenced_key.size(), record.referenced_key.size())`.
  - `sources/libs/frocksdb/cache/shards_mrc_estimator_test.cc:291-313, 568-574`: concurrency test runs only at `R = 1.0` on one key with one writer; `OnlineHookMatchesTraceReplay` calls the unbatched `DB::MultiGet` overload (looping `Get`) instead of batched `BlockBasedTable::MultiGet`.
- **Flink RocksDB State Backend:**
  - `RocksDBHistogramLifecycleTest.java:37-70` & `RocksDBNativeMetricMonitorTest.java:215-331`: test detached `RocksDBStackDistanceHistogramView` instances instead of the gauge registered in `MetricGroup`; `RocksDBHistogramLifecycleTest` (QuickMRC) never calls `getValue()` after `close()` (though `RocksDBNativeMetricMonitorTest.testShardsGaugeBecomesUnavailableForSharedAndClosedCaches` now tests `closedView.getValue()` after `close()` for SHARDS); zero tests for `A4S_BLOCK_CACHE_COUNTERS` or `A4S_ROCKSDB_GET_TIMING`.
  - `RocksDBStateBackendConfigTest.java:840-860`: only calls Java setters (missing `fromOtherAndConfiguration` validation bypass) and tests zero A4S/QuickMRC/SHARDS options.
  - `RocksDBMemoryControllerUtilsTest.java:55-84, 145-170`: leaks native `rocksDBSharedResources` and bypasses `RocksDBSharedResourcesFactory` (missing `TM_SHARED_UNMANAGED` / `FIX_PER_SLOT_MEMORY_SIZE` / invalid `ShardsMrcSettings`).
  - `RocksDBResourceContainerTest.java:319` & `RocksDBNativeMetricOptionsTest.java:52-63`: codify the `setPinTopLevelIndexAndFilter(false)` workaround and non-4096 `8192L` item size assumption.
- **Flink Runtime:**
  - `MissRateCurveTest.java:49-77`: `0.38 - 0.37` and `0.5 - 0.49` evaluate to `0.010000000000000009 >= 0.01` in IEEE-754, skipping the plateau loop completely.
  - `StackDistanceHistogramTest.java:69, 115, 132`: stale test names (`extractsCompleteMissesFromLastBucket`, `keepsSparseMapForZeroCountBuckets`, `throwsWhenCountsLengthIsInvalid`) disagree with assertions.
  - `A4SAggregatedMetricsResponseBodyTest.java:44-59`: tests only the legacy 1-arg constructor with `Point(0L, 1.0)`, never testing `observedParallelism` or any of the 7 optional telemetry fields.
  - `JustinResourceRequirementsSerializationTest.java` & `NativeRescaleSlotReuseTest.java:278-291`: test `writeToJobGraph`/`readFromJobGraph` directly, masking that `AdaptiveSchedulerFactory` never calls `readFromJobGraph`.
  - `JustinSlotAssignerTest.java`: omits mixed `UNKNOWN` + concrete `ResourceProfile` and `ResourceProfile.ANY` tests.
- **Operator:**
  - `JobAutoScalerImplTest.java:727-743`: duplicates `getScalingHistory` assertion and silently returns when `scalingEvent == null` in `assertParallelismOverrides`.
  - `AbstractAutoScalerStateStoreTest.java:181-241`: omits `resourceProfileOverrides` and `a4sScalingIntent` from `testDiscardAllState`.
  - `KubernetesAutoScalerStateStoreTest.java:139-167` (`testCompressionMigration`): passes already-compressed `serialize*` strings, never exercising the uncompressed migration branch.
  - `MemoryParallelismCurveTest.java:152-254`: `memoryDecreaseWithParallelism` checks `isLessThanOrEqualTo` on a flat 1600.0 MB line; `formulaVerification` comment cites `0.01s` while passing `0.005s`; `plateauRegion` and `singleParallelism` verify no computed memory values.
  - `A4STest.java:180-183`: `testPlace_operatorWithMissingMPC_usesZeroMemory` asserts omission, not 0 MB; PR #35 added `p < minParallelism` (`searchesPastTheMinimumFeasibleParallelismWhenItNeedsTooMuchMemory`) and `usesTheThroughputRecommendationWhenNoPlacementCoversIt`, while `makeDecision` exhaustion remains untested.
  - `AbstractFlinkServiceTest.java:968-974`: `ensureA4SMetricsConnectivityTest` only asserts `assertDoesNotThrow(...)` on a method that catches `Exception`.
  - `IOMetricsInfoTest.java:19`: placed in wrong package `runtime.rest.messages.job.metrics` and never tests `equals()`.
  - `NativeFlinkServiceTest.java:335-387`: tests `supportsInPlaceScaling` only with `JUSTIN_ENABLED=false`; `ScalingMetricsTest` has zero tests for `hits > 0, misses == 0` or `computeStateLatencyMetrics`.

### Uncovered Modules & Critical Paths
- `sources/a4s/a4s-api`: **0 unit tests** (`src/test` absent) across all 16 contract/invariant classes.
- `sources/a4s/a4s-http`: **0 unit tests** (`src/test` absent) across `Wire`, `DecisionClient`, `SnapshotRecorder`, and `RecordedEvaluation`.
- `sources/a4s/a4s-core`: **0 unit tests** for `A4sPolicy` or `FixedLatencyModel` (only 3 tests in `MissRateCurvesTest`); **0 multi-operator tests** anywhere in `sources/a4s/`.
- `DecisionServerTest`: omits `/health`, `/v1/version`, `404`/`405`/`415`/`500`/`503`, `BoundedBody` overflow, and `Main replay --policy`.
- `JustinResourceRequirementsUpdateHandler`: **0 unit tests** in `flink-runtime/src/test/`.
- `scripts/autoscaling/job-monitoring/tests/` & `scripts/a4s/test_score_q8_crossover.py`: omit coverage for `detect_autoscaler_algo`, `--since`, `parse_number`, `collect_snapshot`, `score()`, `compare_counterbalanced()`, and lag-spike/producer-stop checks during the 30s confirmation window.

---

## 4. Dead Code & Removable Internal Backwards-Compatibility Shims

Because we control FRocksDB, `flink-runtime-1-18-a4s`, `sources/a4s`, and `flink-kubernetes-operator-a4s` end-to-end, the following internal shims and dead artifacts add drift/bug surface and can be deleted or consolidated:

1. **Dual A4S engine maintenance (`AutoScalerOptions.A4S_ENGINE` `LEGACY` vs `CORE_EMBEDDED`/`CORE_REMOTE`):** Maintaining `org.apache.flink.autoscaler.a4s.{A4S,MemoryParallelismCurve}` alongside `Flink118A4sAdapter` + `io.a4s.core.A4sPolicy` duplicates policy math, quota checks (`scalingWouldExceedLegacyA4sQuota`), and `MemoryTuning` hazards. Meanwhile, `Flink118A4sAdapter` leaves `Mode.CACHE`, `StackDistanceHistogram`, `MissRateCurves.{merge,delta,fromHistogram,interpolate}`, `FixedLatencyModel.predict`, `withinWorkerCapacity`, and `MigrationCostModel` unwired (`LEGACY_SLOT_RESERVATION` + `LEGACY_AGGREGATE_BYTES`), plus `OperatorTelemetry`'s 17-arg compat ctor and `Wire.java`'s single-field mixin.
2. **Hand-copied internal REST/DTO classes inside `flink-autoscaler` and `flink-kubernetes-operator`:**
   - 8 hand-copied classes in `flink-autoscaler/src/main/java/org/apache/flink/autoscaler/utils/{a4s,justin}/*` duplicate classes already present via the compile dependency on `flink-a4s:1.18-SNAPSHOT` and `flink-runtime:1.18-SNAPSHOT` (carrying dead `writeToJobGraph`/`readFromJobGraph`/`validate`, unimplemented `Serializable` on `JustinVertexResourceRequirements` with `serialVersionUID`, and `equals`-missing `TaskTimeTotals`/`CacheCounters`/`StateAccessTiming`).
   - Binary-incompatible shadowed `org.apache.flink.runtime.rest.messages.*` classes (`AggregatedMetric` duplicated identically in both `flink-autoscaler` and `flink-kubernetes-operator`, `JobDetailsInfo`, `IOMetricsInfo`, `SlotSharingGroupID*`) rely on dependency ordering without shade `<excludes>` and drop Flink 1.18 constructors.
3. **Legacy strict-client shims in `flink-runtime-1-18-a4s`:**
   - `AdaptiveScheduler.getLegacyFallbackResourceProfile()` ([AdaptiveScheduler.java:1712-1735](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/adaptive/AdaptiveScheduler.java#L1712-L1735)) fabricates hardcoded `363/343/84 MB` or `134/158/39 MB` profiles for `UNKNOWN` slots.
   - 3 boolean opt-in parameters (`include-applied-profile`, `include-default-slot`, `include-execution-token`) + custom `IncludeExecutionTokenParameter` on `GET /jobs/:jobid/justin`.
   - 9 `MetricsFilterParameter` opt-in projections + 12 telescoping overloads (13 constructors total) in `A4SAggregatedMetricsResponseBody`.
   - Null-status fallback in `MissRateCurveObservation`.
4. **Dead code across layers:**
   - FRocksDB: `trace_replay/shards_mrc.{h,cc}` (especially unused `Decay()`) and broken `tools/quickmrc_benchmark.cc`.
   - RocksDB state backend: 10-arg `RocksDBMemoryControllerUtils.allocateRocksDBSharedResources` and 7-arg default `RocksDBMemoryFactory.createCache`.
   - Flink runtime/core: 11 unused A4S constants in `MetricNames.java:138-156`, 14 of 17 unused enum values in `A4SMetricsFlowStep.java`, `TaskManagerOptions.A4S_BUCKET_SIZE_SCALING`, `JobManagerOptions.{SHARED_SLOT,JUSTIN_ENABLED}`, `SlotSharingSlotAllocator.SlotSharingGroupMetaInfo.minLowerBound`, commented-out `JustinSlotAllocator` block in `AdaptiveScheduler.java:1025-1034`, and dead mutable fields `totalMemory`/`operatorsMemory` in `ResourceProfile.java:125-130`.
   - Operator & runtime: `JustinDecision.java`, `MemoryParallelismCurve.fromMissRateCurve()` / `MissRateCurve.leastMemoryBytesForMissRate()` (dead in production; retained only for `CompareLegacyA4s.java` and tests), `ScalingMetric.A4S_PREDICTED_CAPACITY` (write-only due to PR #35 merge `bd7a4f79`), `ScalingConfigurations.currentPeriod`, `ScalingInformation.managedMemoryMB` (making `ScalingExecutor:1171,1186,1203-1208` dead), `ScalingSummary.{currentResourceProfile,newResourceProfile,setNewResourceProfile}`, `KubernetesScalingRealizer.SCALING_CONFIGURATIONS_PERIODS`, `KubernetesAutoScalerStateStore.PREVIOUS_SCALING_DECISION`, `ScalingMetric.RECOMMENDED_RESOURCE_PROFILE`, ~35 unpopulated state-latency/count/RocksDB-busy-time entries in `ScalingMetric.REPORTED_VERTEX_METRICS`, and unused `ARG HTTP_CLIENT=okhttp` / `ARG SKIP_TESTS=true` in Dockerfiles.

---

## 5. Architecture & Risk Summary Table (Non-Obvious Items)

| ID | Layer | Severity | Summary |
| --- | --- | --- | --- |
| R1 | Standalone A4S / Operator | Critical | `LEGACY` vs `LEGACY_SLOT_RESERVATION` vs `CACHE` 3-way operator-total vs per-task memory accounting divergence (also flagged inline) |
| R2 | RocksDB / Operator | High | Write-buffer-ratio (`0.5`) and `kFullChargeCacheMetadata` shrink data-block cache to ~42–50% of managed memory without conversion |
| R3 | RocksDB State Backend | High | Incremental restore temp-DB scans share the slot SHARDS `LRUCache` and permanently pollute cumulative MRCs |
| R4 | Flink Runtime | High | `AdaptiveScheduler.releaseSlotsExceedingDesiredResources` can keep oversized slots for `UNKNOWN` and trigger slot-pool desync |
| R5 | Standalone A4S / Operator | High | `Flink118A4sAdapter.accepts()` locks `CORE_REMOTE` to local `A4sPolicy` + `FixedLatencyModel` |
| R6 | Operator / A4S | High | Integrated/standalone A4S use raw `TARGET_DATA_RATE` without catch-up/headroom; merge `bd7a4f79` left `A4S_PREDICTED_CAPACITY` write-only; `BlockAccessCost` is `LEGACY`-only |
| R7 | Standalone A4S | Medium | `A4sPolicy.advance()` picks wrong delta in `Mode.CACHE` and ignores CPU infeasibility; `Frontier.atOrAbove()` scans linearly; `withinWorkerCapacity` ignores memory reductions |
| R8 | Operator | Medium | Quota & cluster checks ignore `a4sProfiles`; missing `slotSharingGroupId` in Flink 1.18 skews `requiredTaskManagers` and `exclusiveCpuBudget` |
| R9 | Operator | Medium | Conditional A4S Cycle-2/Cycle-3 status-vs-ConfigMap split desync; `STATELESS` fallback guard covers only standalone A4S |
| R10 | Operator / Runner | Medium | `DecisionServer` `/health` shares `http` pool with blocking evaluations; unconditional `ensureA4SMetricsConnectivity()` probe on every health check |
| R11 | Operator | Medium | Brittle `ResourceProfile.toString()` parsing + raw `Map.class`; detached `metricHistory` on restart; un-timed/redundant REST calls; incomplete ConfigMap trimming |
| R12 | Flink Runtime | Medium | `A4SAggregatingVertexMetricsHandler` async error asymmetry & double `MetricStore` read; `JustinSlotAssigner` ignores `previousAllocations`; `TimerGauge` NTP drift; `deserializeGauge` pre-alloc OOM |
| R13 | FRocksDB | Medium | QuickMRC 63/64 zero-padded shard bins + 1024x default bin mismatch; `O(N)` shard-mutex scans; `LRUHandle` bloat; unsynchronized `SetShardsMrcEstimator`; broken `quickmrc_benchmark.cc` |
| R14 | Build / CI / Scripts / Docs | Medium | Contradictory build routes, disabled autoscaler in `stateful-smoke.sh`, unpinned `a4s-standalone.yml`, `port-forward.sh` race/`0.0.0.0`, Q8 reference vs `Query8.java` mismatch, stale `AGENTS.md`/`README.md`/`docs/*` |

---

## 6. Index of Inline `AGENT NOTE: MUST FIX` Comments

### Layer 1: FRocksDB MRC Generation & JNI
| File | Line(s) | Defect Flagged |
| --- | --- | --- |
| [lru_cache.cc (JNI)](sources/libs/frocksdb/java/rocksjni/lru_cache.cc#L21) | 21, 60 | `NewLRUCache` returning `nullptr` wrapped in live `jlong` handle -> SIGSEGV; missing `std::bad_alloc` catch, `size_t -> jsize` truncation, & null-check across QuickMRC/SHARDS JNI helpers (including `getQuickMRCReferenceCount`) |
| [LRUCache.java](sources/libs/frocksdb/java/src/main/java/org/rocksdb/LRUCache.java#L91) | 91, 110, 151 | Missing Java arg validation; `assert (isOwningHandle())` disabled without `-ea` (including `getQuickMRCReferenceCount`); unbounded `num_bins` & double-enable race |
| [shards_estimator.cc](sources/libs/frocksdb/util/shards/shards_estimator.cc#L54) | 54 | `uint64_t` overflow in `max_distance_bytes + bin_bytes - 1`; pre-`assert` div-by-zero; unbounded `histogram_` allocation |
| [lru_cache.cc](sources/libs/frocksdb/cache/lru_cache.cc#L132) | 132, 189, 319, 605, 699, 748, 823, 994 | `1/rate` `uint32_t` cast UB; off-by-one bin indexing; ghost-cache re-insert/overwrite/`WriteBufferManager` dummy corruption; destructive `ResetQuickMRCStats()`; `NaN` & `0.0` sampling biases |
| [block_based_table_reader.cc](sources/libs/frocksdb/table/block_based/block_based_table_reader.cc#L1602) | 1602, 2406 | 0-byte phantom admission on failed read/insert (`value == nullptr`); `Get()` breaks on `no_io` miss before `RecordShardsMrcAccess` |
| [shards_mrc.cc](sources/libs/frocksdb/trace_replay/shards_mrc.cc#L16) | 16, 48 | Superseded prototype with unvalidated `sampling_ratio`, unscaled distances, dead `Decay()`, and misleading unsampled-distance comment |
| [block_cache_tracer_test.cc](sources/libs/frocksdb/trace_replay/block_cache_tracer_test.cc#L440) | 440 | Tautology comparing `record.referenced_key.size()` to itself |
| [lru_cache_test.cc](sources/libs/frocksdb/cache/lru_cache_test.cc#L206) | 206 | Low-information test checking only total count `== 2` |
| [LRUCacheTest.java](sources/libs/frocksdb/java/src/test/java/org/rocksdb/LRUCacheTest.java#L37) | 37 | Low-information QuickMRC test still performing zero cache operations |

### Layer 2: Flink RocksDB State Backend Integration
| File | Line(s) | Defect Flagged |
| --- | --- | --- |
| [RocksDBMemoryConfiguration.java](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/RocksDBMemoryConfiguration.java#L285) | 285, 320 | `fromOtherAndConfiguration` bypasses setters and `validate()` omits `LRUCache`/QuickMRC bounds -> native SIGSEGV |
| [RocksDBSharedResourcesFactory.java](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/RocksDBSharedResourcesFactory.java#L181) | 181 | `MemoryShareScope.TM.getConfiguration()` omits `.validate()`, allowing SHARDS on TM-wide unmanaged cache |
| [RocksDBResourceContainer.java](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/RocksDBResourceContainer.java#L226) | 226 | Hardcodes `setCacheIndexAndFilterBlocks(false)` et al., bypassing managed memory cap and breaking `USE_PARTITIONED_INDEX_FILTERS` |
| [RocksDBNativeMetricMonitor.java](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/RocksDBNativeMetricMonitor.java#L244) | 244, 410, 518 | `setStatistics()` TOCTOU NPE race; QuickMRC still lacks `isSharedHistogramCache()` gate on poll/reset, resets every 5s when disabled, & returns stale histogram on close/shared |
| [RocksDBKeyedStateBackendBuilder.java](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/RocksDBKeyedStateBackendBuilder.java#L408) | 408 | Catch block frees `ColumnFamilyHandle`s before `restoreOperation.close()` closes `nativeMetricMonitor` -> UAF SIGSEGV |
| [EmbeddedRocksDBStateBackend.java](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/EmbeddedRocksDBStateBackend.java#L476) | 476, 524 | Uses raw `nativeMetricOptions` instead of `RocksDBOptionsFactory`-mutated options for statistics and slot-cache gauges |
| [RocksDBNativeMetricOptions.java](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/RocksDBNativeMetricOptions.java#L454) | 454 | `A4S_CACHE_ITEM_SIZE_BYTES` never sent to FRocksDB (`4096` hardcoded); validates QuickMRC options in SHARDS mode |
| [RocksDBMemoryControllerUtils.java](sources/flink/flink-runtime-1-18-a4s/flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/contrib/streaming/state/RocksDBMemoryControllerUtils.java#L52) | 52, 106, 248, 281 | Dead internal overloads; native `Cache` leak if `enableShardsMrc`/`createWriteBufferManager` throws; unguarded `(LRUCache)` cast |

### Layer 3: Flink Runtime A4S & Justin
| File | Line(s) | Defect Flagged |
| --- | --- | --- |
| [MissRateCurve.java](sources/flink/flink-runtime-1-18-a4s/flink-a4s/src/main/java/org/apache/flink/a4s/core/MissRateCurve.java#L169) | 169 | Bypassed by live integrated A4S via `forBlockAccessCost()`, but plateau `< 0.01` heuristic still triggers at `i = 1` on SHARDS 1 MiB / zero-padded QuickMRC bins for legacy callers |
| [MissRateCurveTest.java](sources/flink/flink-runtime-1-18-a4s/flink-a4s/src/test/java/org/apache/flink/a4s/core/MissRateCurveTest.java#L49) | 49, 72 | IEEE-754 `0.38 - 0.37` and `0.5 - 0.49` `> 0.01`, skipping the plateau branch |
| [StackDistanceHistogram.java](sources/flink/flink-runtime-1-18-a4s/flink-a4s/src/main/java/org/apache/flink/a4s/core/StackDistanceHistogram.java#L69) | 69, 384 | Missing `numPartitions > 0`, `sampledRefs <= totalRefs`, and `required = true` JSON guards; fingerprint ignores `shards` |
| [StackDistanceHistogramTest.java](sources/flink/flink-runtime-1-18-a4s/flink-a4s/src/test/java/org/apache/flink/a4s/core/StackDistanceHistogramTest.java#L68) | 68, 116, 135 | Stale/misleading test names |
| [ResourceProfile.java](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/clusterframework/types/ResourceProfile.java#L30) | 30, 271 | Inert unshaded Jackson annotations + dead fields; hot-path `getStackTrace()` allocation; non-singleton `UNKNOWN` breaks `DefaultDeclarativeSlotPool` |
| [AdaptiveSchedulerFactory.java](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/adaptive/AdaptiveSchedulerFactory.java#L128) | 128 | `JustinResourceRequirements.readFromJobGraph` never called -> Justin/A4S scaling lost on JM failover |
| [AdaptiveScheduler.java](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/adaptive/AdaptiveScheduler.java#L1022) | 1022, 1070, 1160, 1202, 1278 | Pre-validation mutation + dead block; `jobGraph` race with `ioExecutor` + mid-loop NPE; `justinRescale` vs `requiresFixedSchedulingPlan` loop; `DefaultDeclarativeSlotPool` `UNKNOWN` desync; shared `SlotSharingGroup` slot overcounting |
| [DefaultVertexParallelismStore.java](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/DefaultVertexParallelismStore.java#L75) | 75 | Unconditional restart on no-op Justin PUTs; propagates `-1` sentinel |
| [JustinResourceRequirements.java](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/jobgraph/justin/JustinResourceRequirements.java#L99) | 99 | Allows `-1` bounds (`ResourceCounter` drops vertex) and omits non-null `resourceProfile` check |
| [Dispatcher.java](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/dispatcher/Dispatcher.java#L1187) | 1187, 1276, 1322 | Unformatted `"%s"` error messages; mutates unsynchronized `pendingJobResourceRequirementsUpdates` `HashSet` on `ioExecutor` |
| [MetricNames.java](sources/flink/flink-runtime-1-18-a4s/flink-runtime/src/main/java/org/apache/flink/runtime/metrics/MetricNames.java#L138) | 138 | 11 unused dead A4S metric constants |
| [A4SMetricsFlowStep.java](sources/flink/flink-runtime-1-18-a4s/flink-a4s/src/main/java/org/apache/flink/a4s/logging/A4SMetricsFlowStep.java#L25) | 25 | 14 of 17 enum values dead/unused |
| [TaskManagerOptions.java](sources/flink/flink-runtime-1-18-a4s/flink-core/src/main/java/org/apache/flink/configuration/TaskManagerOptions.java#L710) | 710 | Dead `A4S_BUCKET_SIZE_SCALING` duplicate option |
| [JobManagerOptions.java](sources/flink/flink-runtime-1-18-a4s/flink-core/src/main/java/org/apache/flink/configuration/JobManagerOptions.java#L720) | 720 | Dead `SHARED_SLOT` and `JUSTIN_ENABLED` options |
| [AdaptiveScheduler.java (justin)](sources/flink/flink-1-18-src-from-justin/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/adaptive/AdaptiveScheduler.java#L1319) | 1319 | Infinite `Thread.sleep(1000)` JobMaster main-thread deadlock still unfixed in baseline runtime tree |

### Layer 4: Standalone A4S & Operator Autoscaler/Realizer
| File | Line(s) | Defect Flagged |
| --- | --- | --- |
| [A4sPolicy.java](sources/a4s/a4s-core/src/main/java/io/a4s/core/A4sPolicy.java#L187) | 187, 262, 294, 633, 645, 684 | `LEGACY_SLOT_RESERVATION` `cache` flag misclassification; multi-op Catch-22; operator-total vs per-task byte mismatch; `Mode.CACHE` overshoot & 1-ULP rejection; `CachePoint(0)` failure |
| [FixedLatencyModel.java](sources/a4s/a4s-core/src/main/java/io/a4s/core/FixedLatencyModel.java#L38) | 38 | `-0.0` target rate yields `-Infinity` `maximumMissRate` |
| [OperatorTelemetry.java](sources/a4s/a4s-api/src/main/java/io/a4s/api/OperatorTelemetry.java#L139) | 139 | Missing non-negative validation on `sourceBacklogRecords` |
| [DecisionClient.java](sources/a4s/a4s-http/src/main/java/io/a4s/http/DecisionClient.java#L40) | 40, 73 | 5s `connectTimeout` > 3s default `A4S_RUNNER_TIMEOUT`; missing `requireNonNull`; sub-ms timeout truncation; discarded error body |
| [SnapshotRecorder.java](sources/a4s/a4s-http/src/main/java/io/a4s/http/SnapshotRecorder.java#L35) | 35, 74 | Missing `requireNonNull` writes `"null\n"`; `truncate` error masks write `IOException` |
| [DecisionServer.java](sources/a4s/a4s-runner/src/main/java/io/a4s/runner/DecisionServer.java#L147) | 147, 169 | Swallowed 400 and 500 exceptions with zero diagnostic logging |
| [Flink118A4sAdapter.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/a4s/Flink118A4sAdapter.java#L222) | 222, 343 | Feeds operator-total MRC bytes into `LEGACY_SLOT_RESERVATION` without per-task division; missing `directory.isBlank()` check |
| [MemoryParallelismCurve.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/a4s/MemoryParallelismCurve.java#L130) | 130, 215, 239 | `forBlockAccessCost` lacks `observedParallelism <= 0` guard and divides by `observedParallelism` instead of candidate `parallelism`; legacy `fromMissRateCurve` (dead in prod) crashes on first infeasible low `p` |
| [JobAutoScalerImpl.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/JobAutoScalerImpl.java#L135) | 135 | Conditional rethrow deadlocks reconciliation; non-conditional standalone `realizeOverrides = false` drops overrides -> unintended full upgrade |
| [ScalingExecutor.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/ScalingExecutor.java#L129) | 129, 215, 241, 260, 467, 947, 1250, 1298, 1435 | Unsynchronized `periods` leak; overloaded empty-map DS2 fallback; `bd7a4f79` reverted `A4S_PREDICTED_CAPACITY` projection; `memoryMb <= 0` crash; premature history/tracking before conditional submit; bypassed legacy quota; NPE without `TOTAL_PROCESS_MEMORY`; broken `policy()` & `p=1` downscale |
| [InMemoryAutoScalerStateStore.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/state/InMemoryAutoScalerStateStore.java#L205) | 205 | `clearAll()` omits `resourceProfileOverridesStore` |
| [ScalingMetrics.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/metrics/ScalingMetrics.java#L286) | 286, 313, 432 | 100% cache-hit rate yields `0.0`; `TRUE_PROCESSING_RATE` null NPE hazard; copy-paste `AGGREGATE_STATE_GET_COUNT` key |
| [FlinkMetric.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/autoscaler/metrics/FlinkMetric.java#L61) | 61 | Broken state-latency metric suffixes and disabled `s -> false` `*_COUNT` predicates |
| [SlotSharingGroupIDDeserializer.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/main/java/org/apache/flink/runtime/rest/messages/json/SlotSharingGroupIDDeserializer.java#L36) | 36 | Passes `JobVertexID.class` instead of `SlotSharingGroupId.class` |
| [IOMetricsInfo.java](sources/operators/flink-kubernetes-operator-a4s/flink-kubernetes-operator/src/main/java/org/apache/flink/runtime/rest/messages/job/metrics/IOMetricsInfo.java#L171) | 171 | Reference equality `==` on boxed `Long`/`Double` fields |
| [JdbcAutoScalerStateStore.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler-plugin-jdbc/src/main/java/org/apache/flink/autoscaler/jdbc/state/JdbcAutoScalerStateStore.java#L64) | 64 | Missing `ResourceProfileOverrides` methods (does not compile) |
| [NativeFlinkService.java](sources/operators/flink-kubernetes-operator-a4s/flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/service/NativeFlinkService.java#L203) | 203, 354 | `justin()` skips `supportsInPlaceScaling()`; `reconcileA4sIntent()` livelocks `PENDING` on `FINISHED` vertices or unschedulable targets |
| [AbstractFlinkResourceReconciler.java](sources/operators/flink-kubernetes-operator-a4s/flink-kubernetes-operator/src/main/java/org/apache/flink/kubernetes/operator/reconciler/deployment/AbstractFlinkResourceReconciler.java#L162) | 162 | `usesStandaloneA4s` ignores `AUTOSCALER_ENABLED` -> defer loop on disable with `STATELESS` |
| [JobAutoScalerImplTest.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/test/java/org/apache/flink/autoscaler/JobAutoScalerImplTest.java#L727) | 727, 740 | Duplicate assertion; `assertParallelismOverrides` passes silently when `scalingEvent == null` |
| [MemoryParallelismCurveTest.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/test/java/org/apache/flink/autoscaler/a4s/MemoryParallelismCurveTest.java#L171) | 171, 219 | Flat 1600 MB curve passes `<=`; `formulaVerification` comment contradicts `0.005` parameter |
| [A4STest.java](sources/operators/flink-kubernetes-operator-a4s/flink-autoscaler/src/test/java/org/apache/flink/autoscaler/a4s/A4STest.java#L180) | 180 | Misleading test name (`usesZeroMemory` asserts omission) |

### Layer 5: Build, CI, Monitoring/A4S Scripts, Benchmarks & Docs
| File | Line(s) | Defect Flagged |
| --- | --- | --- |
| [scripts/env.sh](scripts/env.sh#L18) | 18 | `OPERATOR_A4S_IMAGE_TAG` checks wrong env var `OPERATOR_A4S_TAG`; `cluster/config/env.sh` omits `OPERATOR_A4S_IMAGE` |
| [build-datastream-benchmark-jars.sh](images/flink-benchmark-runtime/scripts/build-datastream-benchmark-jars.sh#L8) | 8 | Defaults `1.18.1` + `compile` shade upstream Flink/RocksDB into benchmark JARs |
| [images/frocksdb/build.sh](images/frocksdb/build.sh#L11) | 11 | Sends `.` context, runs as `root`, omits `DISABLE_WARNING_AS_ERROR=1`, unquoted `cp` glob |
| [Operator Dockerfile](sources/operators/flink-kubernetes-operator-a4s/Dockerfile#L93) | 93 | Semicolon-chained `RUN` commands swallow `apt-get` failures |
| [scripts/ci/test-java.sh](scripts/ci/test-java.sh#L58) | 58 | Builds `sources/a4s` with `-DskipTests`; omits `io.a4s.*` from JaCoCo; `sources/a4s`/`scripts/a4s`/`util/shards` omitted from PR/release gates |
| [observe-benchmark.py](scripts/autoscaling/job-monitoring/observe-benchmark.py#L206) | 206, 509 | 30s confirmation guard ignores producer stop / restart / lag spikes and commits stale status; misclassifies A4S as `justin` |
| [observe-scaling.py](scripts/autoscaling/job-monitoring/observe-scaling.py#L246) | 246, 380 | Naive/aware `datetime` `TypeError` on `--since`; `OverflowError` on lowercase `"inf"`; misclassifies A4S and crashes on YAML booleans |
| [score-live-a4s-client.py](scripts/a4s/score-live-a4s-client.py#L31) | 31 | Standard Log4j2 timestamps silently parsed as local midnight |
| [score-q8-crossover.py](scripts/a4s/score-q8-crossover.py#L138) | 138 | Wrong container name (`"runner"` vs `"a4s"`); `assert` validation skipped under `-O`; depends on absent Q8 flags/metrics |
| [CustomRocksDBOptionsFactoryKubernetesJustin.java](sources/libs/rocksdb-options/src/main/java/com/example/CustomRocksDBOptionsFactoryKubernetesJustin.java#L100) | 100, 347 | Allocates unused native cache / 92 MiB WBM / `StatsLevel.ALL` or bypasses A4S cache; `Unsafe` reflection; global 22B Q9 prefix extractor |
| [Query8.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/nexmark/Query8.java#L66) | 66 | Crashes without `--auction-srcRate`; `disabledOperatorChaining` typo; incomplete slot-sharing group propagation |
| [PersonSourceFunction.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/sources/PersonSourceFunction.java#L16) | 16 | Uncheckpointed state; duplicate streams for `p > 1`; diverging event-time clocks; uninterruptible emit loop |
| [AuctionSourceFunction.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/sources/AuctionSourceFunction.java#L14) | 14 | Uncheckpointed state; duplicate streams for `p > 1`; diverging event-time clocks; uninterruptible emit loop |
| [BidSourceFunction.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/sources/BidSourceFunction.java#L15) | 15 | Uncheckpointed state; duplicate streams for `p > 1`; uninterruptible emit loop |
| [ReadOnly.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/motivation/ReadOnly.java#L46) | 46 | Subtask index in `ValueStateDescriptor` name orphans state on rescale |
| [Update.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/motivation/Update.java#L47) | 47 | Subtask index in `ValueStateDescriptor` name orphans state on rescale |
| [WriteOnly.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/motivation/WriteOnly.java#L47) | 47 | Subtask index in `ValueStateDescriptor` name orphans state on rescale |
| [Query5.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/nexmark/Query5.java#L87) | 87 | Shared mutable `auction` field in `AggregateFunction` corrupts keys |
| [Query11.java](sources/benchmarks/nexmark-datastream-benchmarks-from-justin/src/main/java/be/uclouvain/gepiciad/nexmark/Query11.java#L77) | 77, 138 | `MaxLogEventsTrigger` never registers event-time timer (state leak); shared mutable `bidId` field in `AggregateFunction` |
| [A4S.md](A4S.md#L5) | 5 | Dead link to `docs/a4s-standalone.md`; omits default `a4s.engine=LEGACY`; unquoted YAML booleans |
