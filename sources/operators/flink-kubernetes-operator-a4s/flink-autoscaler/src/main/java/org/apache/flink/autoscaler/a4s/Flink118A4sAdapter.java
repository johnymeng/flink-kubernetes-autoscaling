/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.autoscaler.a4s;

import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.autoscaler.JobVertexScaler.KeyGroupOrPartitionsAdjustMode;
import org.apache.flink.autoscaler.ScalingSummary;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.metrics.EvaluatedMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedMetrics.TaskTimeFractions;
import org.apache.flink.autoscaler.metrics.EvaluatedScalingMetric;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.topology.ShipStrategy;
import org.apache.flink.autoscaler.utils.a4s.A4SAggregatedMetricsResponseBody.CacheCounters;
import org.apache.flink.autoscaler.utils.a4s.A4SAggregatedMetricsResponseBody.StateAccessTiming;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import io.a4s.api.CacheMemoryConversion;
import io.a4s.api.CachePoint;
import io.a4s.api.ClusterSnapshot;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.OperatorTelemetry;
import io.a4s.api.PlatformCapabilities;
import io.a4s.api.PlatformCapabilities.Action;
import io.a4s.api.PlatformCapabilities.Support;
import io.a4s.api.PolicyConfiguration;
import io.a4s.api.PolicyState;
import io.a4s.api.ScalingConstraints;
import io.a4s.api.ScalingPlan;
import io.a4s.core.A4sPolicy;
import io.a4s.http.DecisionClient;
import io.a4s.http.SnapshotRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Converts the operator's execution context and aggregate telemetry to the A4S v1 contract. */
public final class Flink118A4sAdapter {
    private static final Logger LOG = LoggerFactory.getLogger(Flink118A4sAdapter.class);
    private static final long BYTES_PER_MIB = 1024L * 1024L;

    private final A4sPolicy embedded = new A4sPolicy();

    public EvaluationRequest request(
            String jobId,
            String generation,
            Instant now,
            JobTopology topology,
            EvaluatedMetrics evaluated,
            Map<JobVertexID, ScalingSummary> requested,
            Map<JobVertexID, ResourceProfile> profiles,
            Configuration conf,
            boolean statefulRescaleAvailable,
            Map<JobVertexID, Map<String, String>> taskPlacements) {
        var conversion = managedCacheConversion(conf);
        var operators = new ArrayList<OperatorMetrics>();
        for (var id : topology.getVerticesInTopologicalOrder()) {
            var metrics = evaluated.getVertexMetrics().get(id);
            var vertex = topology.get(id);
            int current = vertex.getParallelism();
            var summary = requested.get(id);
            boolean frozen =
                    vertex.isFinished()
                            || conf.get(AutoScalerOptions.VERTEX_EXCLUDE_IDS)
                                    .contains(id.toHexString());
            int start = frozen || summary == null ? current : summary.getNewParallelism();
            var profile = profiles.get(id);
            var observedCapacity = evaluated.getObservedBlockCacheCapacities().get(id);
            MissRateCurve curve = evaluated.getMissRateCurves().get(id);
            boolean useCache =
                    !frozen
                            && curve != null
                            && curve.isUsable()
                            && conversion != null
                            && ownsManagedCache(
                                    topology, id, profile, observedCapacity, conversion);
            var points =
                    useCache
                            ? curve.getPoints().stream()
                                    .map(
                                            p ->
                                                    new CachePoint(
                                                            p.getCacheSizeBytes(), p.getMissRate()))
                                    .collect(Collectors.toList())
                            : List.<CachePoint>of();
            int min =
                    useCache
                            ? Math.min(current, conf.get(AutoScalerOptions.VERTEX_MIN_PARALLELISM))
                            : start;
            int max =
                    useCache
                            ? Math.min(
                                    vertex.getMaxParallelism(),
                                    Math.max(
                                            current,
                                            conf.get(AutoScalerOptions.VERTEX_MAX_PARALLELISM)))
                            : start;
            int divisions = vertex.getNumSourcePartitions();
            if (divisions > 0 && useCache) {
                max = Math.min(max, Math.max(current, divisions));
            }
            if (divisions <= 0 && vertex.getInputs().containsValue(ShipStrategy.HASH)) {
                divisions = vertex.getMaxParallelism();
            }
            var permitted = permittedParallelisms(min, max, current, start, divisions, conf);
            var allocation =
                    new OperatorConfiguration(
                            current,
                            useCache
                                    ? conversion.cacheBytesForManaged(
                                            profile.getManagedMemory().getBytes())
                                    : null,
                            profile.getManagedMemory().getBytes(),
                            profile.getCpuCores().getValue().doubleValue());
            var upstream =
                    vertex.getInputs().keySet().stream()
                            .map(JobVertexID::toHexString)
                            .sorted()
                            .collect(Collectors.toList());
            operators.add(
                    new OperatorMetrics(
                            id.toHexString(),
                            topology.isSource(id) ? "source" : "vertex",
                            useCache ? Boolean.TRUE : null,
                            allocation,
                            min,
                            max,
                            permitted,
                            start,
                            useCache,
                            finite(metrics.get(ScalingMetric.TARGET_DATA_RATE)),
                            upstream,
                            // Flink publishes the observed cache curve in whole-vertex bytes.
                            useCache ? OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES : null,
                            points,
                            null,
                            telemetry(
                                    metrics,
                                    profile,
                                    current,
                                    evaluated.getObservedSourceBacklogs().get(id),
                                    evaluated.getObservedBlockCacheCapacities().get(id),
                                    evaluated.getObservedBlockCacheUsage().get(id),
                                    evaluated.getObservedBlockCacheCounters().get(id),
                                    evaluated.getObservedStateSizes().get(id),
                                    evaluated.getTaskTimeFractions().get(id),
                                    evaluated.getObservedStateAccessTiming().get(id),
                                    taskPlacements.getOrDefault(id, Map.of()))));
        }
        double baseMiB = conf.get(AutoScalerOptions.A4S_MEMORY_BASE_MB);
        if (!Double.isFinite(baseMiB) || baseMiB < 0 || baseMiB > 600) {
            throw new IllegalArgumentException("A4S base memory must be in [0, 600] MiB");
        }
        var capabilities =
                new PlatformCapabilities(
                        Map.of(
                                Action.PARALLELISM,
                                Support.WITH_RESTART,
                                Action.MANAGED_MEMORY_PER_TASK,
                                Support.WITH_RESTART,
                                Action.CACHE_PER_TASK,
                                Support.WITH_RESTART,
                                Action.STATEFUL_RECOVERY,
                                statefulRescaleAvailable
                                        ? Support.WITH_RESTART
                                        : Support.UNSUPPORTED));
        var snapshot =
                new ClusterSnapshot(
                        jobId,
                        UUID.randomUUID().toString(),
                        generation,
                        evaluated.getWindowEnd().toEpochMilli(),
                        evaluated.getWindowStart().toEpochMilli(),
                        evaluated.getWindowEnd().toEpochMilli(),
                        true,
                        operators,
                        List.of(),
                        conf.getString("state.backend", null),
                        null,
                        false,
                        capabilities);
        var constraints =
                new ScalingConstraints(
                        0,
                        Long.MAX_VALUE,
                        null,
                        conversion == null ? null : 600 * BYTES_PER_MIB,
                        exclusiveCpuBudget(conf, topology, operators),
                        0,
                        conf.get(AutoScalerOptions.A4S_SNAPSHOT_MAX_AGE).toMillis(),
                        null,
                        null,
                        null,
                        false);
        Long override =
                conf.get(AutoScalerOptions.A4S_MANAGED_MEMORY_OVERRIDE_ENABLED)
                        ? conf.get(AutoScalerOptions.A4S_MANAGED_MEMORY_OVERRIDE_MB) * BYTES_PER_MIB
                        : null;
        var policy =
                new PolicyConfiguration(
                        PolicyConfiguration.Mode.CACHE,
                        conf.get(AutoScalerOptions.A4S_MAX_ATTEMPTS),
                        conf.get(AutoScalerOptions.A4S_HIT_LATENCY_SEC),
                        conf.get(AutoScalerOptions.A4S_MISS_LATENCY_SEC),
                        conversion == null ? 0 : mibToBytesRoundedUp(baseMiB),
                        conversion == null ? null : override,
                        conversion,
                        conf.get(AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED));
        return new EvaluationRequest(
                EvaluationRequest.SCHEMA_VERSION,
                snapshot,
                constraints,
                policy,
                new PolicyState(1, null),
                now.toEpochMilli());
    }

    /** Converts the RocksDB-owned managed reservation into a physical block cache. */
    @Nullable
    public static CacheMemoryConversion managedCacheConversion(Configuration conf) {
        if (!conf.getBoolean("state.backend.rocksdb.memory.managed", true)
                || conf.getString("state.backend.rocksdb.memory.fixed-per-slot", null) != null
                || conf.getString("state.backend.rocksdb.memory.fixed-per-tm", null) != null) {
            return null;
        }
        double ratio = conf.getDouble("state.backend.rocksdb.memory.write-buffer-ratio", 0.5);
        if (!(ratio > 0 && ratio < 1)) {
            throw new IllegalArgumentException("Expected RocksDB write-buffer ratio in (0, 1)");
        }
        // See RocksDBMemoryControllerUtils.calculateActualCacheCapacity.
        return new CacheMemoryConversion(BigDecimal.valueOf(3.0 - ratio), 3);
    }

    public static boolean ownsManagedCache(
            JobTopology topology,
            JobVertexID vertex,
            ResourceProfile profile,
            @Nullable Long observedCapacity,
            CacheMemoryConversion conversion) {
        long managed = profile.getManagedMemory().getBytes();
        if (managed <= 0
                || topology.getSlotSharingGroupMapping().values().stream()
                        .anyMatch(group -> group.size() > 1 && group.contains(vertex))) {
            return false;
        }
        int parallelism = topology.get(vertex).getParallelism();
        long expectedTaskCache = conversion.cacheBytesForManaged(managed);
        // A reported mismatch points to another memory consumer, shared cache, or override.
        // Absent telemetry leaves the configured exclusive-slot mapping in effect.
        return observedCapacity == null
                || (observedCapacity % parallelism == 0
                        && Math.abs(observedCapacity / parallelism - expectedTaskCache) <= 1);
    }

    public static long mibToBytesRoundedUp(double mib) {
        double bytes = mib * BYTES_PER_MIB;
        if (!(bytes >= 0) || bytes >= Long.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid managed or cache memory size: " + mib);
        }
        return (long) Math.ceil(bytes);
    }

    private static Double exclusiveCpuBudget(
            Configuration conf, JobTopology topology, List<OperatorMetrics> operators) {
        var quota = conf.getOptional(AutoScalerOptions.CPU_QUOTA).orElse(null);
        if (quota == null
                || !Double.isFinite(quota)
                || quota < 0
                || topology.getSlotSharingGroupMapping().values().stream()
                        .anyMatch(group -> group.size() > 1)
                || !topology.getFinishedVertices().isEmpty()) {
            return null;
        }
        // Justin reports applied profiles only for exclusive running slots and creates
        // a group per vertex on update. The executor still checks whole TaskManagers.
        var currentCores =
                operators.stream()
                        .map(
                                operator ->
                                        BigDecimal.valueOf(operator.current.cpuCoresPerTask)
                                                .multiply(
                                                        BigDecimal.valueOf(
                                                                operator.current.parallelism)))
                        .reduce(BigDecimal.ZERO, BigDecimal::add);
        return currentCores.compareTo(BigDecimal.valueOf(quota)) <= 0 ? quota : null;
    }

    private static List<Integer> permittedParallelisms(
            int min, int max, int current, int start, int divisions, Configuration conf) {
        if (divisions <= 0 || min == max) {
            return List.of();
        }
        boolean maximize =
                conf.get(AutoScalerOptions.SCALING_KEY_GROUP_PARTITIONS_ADJUST_MODE)
                        == KeyGroupOrPartitionsAdjustMode.MAXIMIZE_UTILISATION;
        return IntStream.rangeClosed(min, max)
                .filter(
                        p ->
                                p == current
                                        || p == start
                                        || divisions % p == 0
                                        || maximize && p > 1 && divisions / p < divisions / (p - 1))
                .boxed()
                .collect(Collectors.toList());
    }

    private static OperatorTelemetry telemetry(
            Map<ScalingMetric, EvaluatedScalingMetric> metrics,
            ResourceProfile profile,
            int parallelism,
            Long observedSourceBacklog,
            Long observedBlockCacheCapacity,
            Long observedBlockCacheUsage,
            CacheCounters observedBlockCacheCounters,
            Long observedStateSize,
            TaskTimeFractions taskTimes,
            StateAccessTiming stateAccessTiming,
            Map<String, String> taskPlacement) {
        Double legacyBusy = finite(metrics.get(ScalingMetric.LOAD));
        Double busy =
                taskTimes == null
                        ? (legacyBusy != null && legacyBusy <= 1 ? legacyBusy : null)
                        : Double.valueOf(taskTimes.getBusy());
        long bytesPerSlot = profile.getTotalMemory().getBytes();
        Long totalSlotBytes =
                bytesPerSlot <= Long.MAX_VALUE / parallelism ? bytesPerSlot * parallelism : null;
        return new OperatorTelemetry(
                finite(metrics.get(ScalingMetric.INPUT_RATE)),
                finite(metrics.get(ScalingMetric.OUTPUT_RATE)),
                finite(metrics.get(ScalingMetric.TRUE_PROCESSING_RATE)),
                busy,
                taskTimes == null ? null : taskTimes.getIdle(),
                taskTimes == null ? null : taskTimes.getBackpressured(),
                null,
                totalSlotBytes,
                bytesPerSlot,
                observedBlockCacheUsage,
                observedStateSize,
                observedBlockCacheCounters == null ? null : observedBlockCacheCounters.hits,
                observedBlockCacheCounters == null ? null : observedBlockCacheCounters.misses,
                stateAccessTiming == null ? null : stateAccessTiming.nanos,
                stateAccessTiming == null ? null : stateAccessTiming.count,
                observedSourceBacklog,
                taskPlacement,
                observedBlockCacheCapacity);
    }

    private static Double finite(EvaluatedScalingMetric metric) {
        if (metric == null) {
            return null;
        }
        double value = metric.getAverage();
        return Double.isFinite(value) && value >= 0 ? value : null;
    }

    public void record(Configuration conf, EvaluationRequest request, ScalingPlan recommendation)
            throws IOException {
        if (!conf.get(AutoScalerOptions.A4S_DEBUG_ENABLED)) {
            return;
        }
        String filename = conf.get(AutoScalerOptions.A4S_SNAPSHOT_RECORD_FILE);
        if (filename == null) {
            return;
        }
        String directory = System.getenv("A4S_SNAPSHOT_DIR");
        if (directory == null || !filename.matches("[a-zA-Z0-9_-]+[.]jsonl")) {
            throw new IOException(
                    "Snapshot recording requires A4S_SNAPSHOT_DIR and a JSONL basename");
        }
        SnapshotRecorder.append(Path.of(directory).resolve(filename), request, recommendation);
    }

    public ScalingPlan evaluate(Configuration conf, EvaluationRequest request)
            throws IOException, InterruptedException {
        var engine = conf.get(AutoScalerOptions.A4S_ENGINE);
        if (engine == AutoScalerOptions.A4sEngine.CORE_EMBEDDED) {
            return embedded.evaluate(request);
        }
        if (engine != AutoScalerOptions.A4sEngine.CORE_REMOTE) {
            throw new IllegalArgumentException("Expected a standalone A4S engine");
        }
        String remote = conf.get(AutoScalerOptions.A4S_RUNNER_URL);
        if (remote == null || remote.isBlank()) {
            throw new IllegalArgumentException(
                    "CORE_REMOTE requires " + AutoScalerOptions.A4S_RUNNER_URL.key());
        }
        var endpoint = URI.create(remote);
        var timeout = conf.get(AutoScalerOptions.A4S_RUNNER_TIMEOUT);
        if (!conf.get(AutoScalerOptions.A4S_DEBUG_ENABLED)
                || conf.get(AutoScalerOptions.A4S_SNAPSHOT_RECORD_FILE) == null) {
            return Remote.CLIENT.evaluate(endpoint, timeout, request);
        }
        return Remote.CLIENT.evaluate(
                endpoint,
                timeout,
                request,
                timing ->
                        LOG.info(
                                "A4S runner timing job={} snapshot={} requestBytes={} responseBytes={} "
                                        + "encodeNanos={} exchangeNanos={} decodeNanos={}",
                                request.snapshot.jobId,
                                request.snapshot.snapshotId,
                                timing.requestBytes,
                                timing.responseBytes,
                                timing.encodeNanos,
                                timing.exchangeNanos,
                                timing.decodeNanos));
    }

    public boolean accepts(EvaluationRequest request, ScalingPlan plan, Instant now) {
        return embedded.isApplicable(request, Objects.requireNonNull(plan), now.toEpochMilli());
    }

    private static final class Remote {
        private static final DecisionClient CLIENT = new DecisionClient();
    }
}
