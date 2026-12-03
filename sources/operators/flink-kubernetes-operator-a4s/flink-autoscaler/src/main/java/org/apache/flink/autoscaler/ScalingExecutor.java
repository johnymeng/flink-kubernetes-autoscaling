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

package org.apache.flink.autoscaler;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.a4s.CacheCostSample;
import org.apache.flink.autoscaler.a4s.CompactionPressure;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.event.AutoScalerEventHandler;
import org.apache.flink.autoscaler.metrics.CollectedMetricHistory;
import org.apache.flink.autoscaler.metrics.EvaluatedMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedScalingMetric;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.autoscaler.resources.NoopResourceCheck;
import org.apache.flink.autoscaler.resources.ResourceCheck;
import org.apache.flink.autoscaler.state.AutoScalerStateStore;
import org.apache.flink.autoscaler.a4s.A4S;
import org.apache.flink.autoscaler.a4s.A4S.Decision;
import org.apache.flink.autoscaler.a4s.MemoryParallelismCurve;
import org.apache.flink.autoscaler.a4s.OnlineCacheCost;
import org.apache.flink.autoscaler.a4s.RecoveryThroughput;
import org.apache.flink.autoscaler.a4s.RecoveryThroughput.ReplayWork;
import org.apache.flink.autoscaler.a4s.SourceSupply;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatistics.CompletedCheckpointStatistics;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointingStatisticsHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatisticDetailsHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointIdPathParameter;
import org.apache.flink.runtime.checkpoint.CheckpointStatsStatus;
import org.apache.flink.streaming.api.environment.ExecutionCheckpointingOptions;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.tuning.ConfigChanges;
import org.apache.flink.autoscaler.tuning.MemoryTuning;
import org.apache.flink.autoscaler.utils.CalendarUtils;
import org.apache.flink.autoscaler.utils.ResourceCheckUtils;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.instance.SlotSharingGroupId;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.justin.JustinResourceRequirements;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.job.justin.JustinResourceRequirementsHeaders;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.autoscaler.config.AutoScalerOptions.*;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_EXECUTION_DISABLED_REASON;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_SUMMARY_HEADER_SCALING_EXECUTION_DISABLED;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_SUMMARY_HEADER_SCALING_EXECUTION_ENABLED;
import static org.apache.flink.autoscaler.metrics.ScalingHistoryUtils.addToScalingHistoryAndStore;
import static org.apache.flink.autoscaler.metrics.ScalingMetric.*;

/** Class responsible for executing scaling decisions. */
public class ScalingExecutor<KEY, Context extends JobAutoScalerContext<KEY>> {

    public static final String GC_PRESSURE_MESSAGE =
            "GC Pressure %s is above the allowed limit for scaling operations. Please adjust the available memory manually.";

    public static final String HEAP_USAGE_MESSAGE =
            "Heap Usage %s is above the allowed limit for scaling operations. Please adjust the available memory manually.";

    public static final String RESOURCE_QUOTA_REACHED_MESSAGE =
            "Resource usage is above the allowed limit for scaling operations. Please adjust the resource quota manually.";

    private static final Logger LOG = LoggerFactory.getLogger(ScalingExecutor.class);

    private static final ConfigOption<Boolean> EXPLICIT_STARTUP_PROFILES =
            ConfigOptions.key("pipeline.jobvertex-resourceprofile-overrides-on-submit.enabled")
                    .booleanType()
                    .defaultValue(false);

    public static final ConfigOption<Boolean> MEMORY_ONLY_RESCALE_ENABLED =
            ConfigOptions.key("job.autoscaler.a4s.memory-only-rescale.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Allow A4S to grow managed memory at the current parallelism.");

    private final JobVertexScaler<KEY, Context> jobVertexScaler;
    private final AutoScalerEventHandler<KEY, Context> autoScalerEventHandler;
    private final AutoScalerStateStore<KEY, Context> autoScalerStateStore;
    private final ResourceCheck resourceCheck;

    private final ScalingConfigurations scalingConfigurations;

    private static final HashMap<JobID, Integer> periods = new HashMap<>();

    public ScalingExecutor(
            AutoScalerEventHandler<KEY, Context> autoScalerEventHandler,
            AutoScalerStateStore<KEY, Context> autoScalerStateStore) {
        this(autoScalerEventHandler, autoScalerStateStore, null);
    }

    public ScalingExecutor(
            AutoScalerEventHandler<KEY, Context> autoScalerEventHandler,
            AutoScalerStateStore<KEY, Context> autoScalerStateStore,
            @Nullable ResourceCheck resourceCheck) {
        this.jobVertexScaler = new JobVertexScaler<>(autoScalerEventHandler);
        this.autoScalerEventHandler = autoScalerEventHandler;
        this.autoScalerStateStore = autoScalerStateStore;
        this.resourceCheck = resourceCheck != null ? resourceCheck : new NoopResourceCheck();
        this.scalingConfigurations = new ScalingConfigurations();
    }

    public boolean scaleResource(
            Context context,
            EvaluatedMetrics evaluatedMetrics,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> scalingHistory,
            ScalingTracking scalingTracking,
            Instant now,
            JobTopology jobTopology,
            DelayedScaleDown delayedScaleDown)
            throws Exception {
        return scaleResource(context, evaluatedMetrics, scalingHistory, scalingTracking, now,
                jobTopology, delayedScaleDown, null);
    }

    boolean scaleResource(
            Context context,
            EvaluatedMetrics evaluatedMetrics,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> scalingHistory,
            ScalingTracking scalingTracking,
            Instant now,
            JobTopology jobTopology,
            DelayedScaleDown delayedScaleDown,
            @Nullable CollectedMetricHistory collectedMetrics)
            throws Exception {
        var conf = context.getConfiguration();
        var restartTime = scalingTracking.getMaxRestartTimeOrDefault(conf);

        var scalingSummaries =
                computeScalingSummary(
                        context,
                        evaluatedMetrics,
                        scalingHistory,
                        restartTime,
                        jobTopology,
                        delayedScaleDown);

        if (scalingSummaries.isEmpty()) {
            if (scaleManagedMemory(
                    context, evaluatedMetrics, scalingHistory, scalingTracking,
                    now, restartTime, jobTopology, collectedMetrics, false)) {
                return true;
            }
            LOG.info("All job vertices are currently running at their target parallelism.");
            return false;
        }

        updateRecommendedParallelism(evaluatedMetrics.getVertexMetrics(), scalingSummaries);

        if (checkIfBlockedAndTriggerScalingEvent(context, scalingSummaries, conf, now)) {
            return false;
        }

        var configOverrides =
                MemoryTuning.tuneTaskManagerMemory(
                        context,
                        evaluatedMetrics,
                        jobTopology,
                        scalingSummaries,
                        autoScalerEventHandler);

        var memoryTuningEnabled = conf.get(AutoScalerOptions.MEMORY_TUNING_ENABLED);
        if (scalingWouldExceedMaxResources(
                memoryTuningEnabled ? configOverrides.newConfigWithOverrides(conf) : conf,
                jobTopology,
                evaluatedMetrics,
                scalingSummaries,
                context)) {
            return false;
        }

        boolean useA4s = conf.get(JUSTIN_ENABLED) && conf.get(A4S_ENABLED);
        Map<JobVertexID, Decision> a4sDecisions = Map.of();
        Map<JobVertexID, Double> retainedMemory = Map.of();
        Map<JobVertexID, ResourceProfile> currentProfiles = Map.of();
        if (useA4s) {
            LOG.debug("A4S: Evaluated Metrics: {}", evaluatedMetrics);
            a4sDecisions = new A4S(jobTopology, evaluatedMetrics, scalingSummaries).makeDecision(conf);
            if (conf.get(EXPLICIT_STARTUP_PROFILES)) {
                var profiles = readResourceRequirements(context)
                        .flatMap(requirements -> concreteProfiles(requirements, evaluatedMetrics.getVertexMetrics().keySet()));
                if (profiles.isEmpty()) {
                    LOG.warn("A4S: Deferring resize because explicitly configured vertex profiles could not be recovered");
                    return false;
                }
                currentProfiles = profiles.get();
            }
            if (!conf.get(A4S_MANAGED_MEMORY_OVERRIDE_ENABLED)) {
                var retained = retainUnsupportedCacheBudgets(
                        context, evaluatedMetrics, scalingSummaries, a4sDecisions, currentProfiles);
                if (retained.isEmpty()) {
                    return false;
                }
                retainedMemory = retained.get();
            }
        }

        ScalingConfigurations.ScalingConfiguration currentScalingConf = null;
        if (conf.get(JUSTIN_ENABLED)) {
            currentScalingConf =
                    scalingConfigurations.setCurrentConfiguration(
                            context.getJobID(),
                            evaluatedMetrics.getVertexMetrics(),
                            scalingSummaries,
                            periods.getOrDefault(context.getJobID(), 0));
            
            if (useA4s) {
                applyA4sDecisions(
                        conf,
                        currentScalingConf,
                        scalingSummaries,
                        a4sDecisions,
                        retainedMemory,
                        currentProfiles);
                if (conf.get(A4S_ONLINE_CACHE_COSTS_ENABLED)) {
                    if (conf.get(A4S_SHADOW_SERVICE_CAPACITY_ENABLED)) {
                        logCandidateServiceCapacity(conf, context.getJobID(), currentScalingConf,
                                evaluatedMetrics, collectedMetrics, now);
                    }
                    var checkpoint = evaluatedMetrics.getVertexMetrics().values().stream()
                            .anyMatch(metrics -> metrics.containsKey(A4S_OBSERVED_WALL_THROUGHPUT))
                                    ? readLatestCheckpoint(context) : Optional.<CompletedCheckpointStatistics>empty();
                    var work = replayWork(evaluatedMetrics, collectedMetrics, checkpoint, restartTime, now);
                    prepareRecoveryForecasts(conf, context.getJobID(), currentScalingConf, evaluatedMetrics,
                            scalingSummaries, scalingHistory, work, context.getResourceInstanceId().orElse(null));
                    if (collectedMetrics != null && conf.get(A4S_RECOVERY_EARLY_SOURCE_BRIDGE)) {
                        scalingSummaries.forEach((id, summary) -> {
                            var forecast = summary.getRecoveryThroughput();
                            if (forecast != null) {
                                SourceSupply.arrivalAnchor(collectedMetrics.getMetricHistory(), id, now)
                                        .ifPresent(forecast::setOldSourceArrival);
                            }
                        });
                    }
                    checkpoint.filter(latest -> decisionCheckpoint(latest, collectedMetrics, now))
                            .ifPresent(latest -> recordCheckpointPressure(context, scalingSummaries,
                                    scalingHistory, evaluatedMetrics, work, latest, now, collectedMetrics));
                    publishRecoveryForecasts(conf, evaluatedMetrics, scalingSummaries);
                }
            } else {
                policy(context, currentScalingConf, conf);
            }
        }

        addToScalingHistoryAndStore(
                autoScalerStateStore, context, scalingHistory, now, scalingSummaries);

        scalingTracking.addScalingRecord(now, new ScalingRecord());
        autoScalerStateStore.storeScalingTracking(context, scalingTracking);

        autoScalerStateStore.storeParallelismOverrides(
                context,
                getVertexParallelismOverrides(
                        evaluatedMetrics.getVertexMetrics(), scalingSummaries));

        if (currentScalingConf != null) {
            LOG.info(scalingConfigurations.toString());

            autoScalerStateStore.storeParallelismOverrides(
                    context,
                    getVertexParallelismOverrides(currentScalingConf));

            autoScalerStateStore.storeResourceProfileOverrides(
                    context,
                    getVertexResourceProfileOverrides(
                            context.getJobID(), scalingConfigurations, conf, currentProfiles));
        }

        autoScalerStateStore.storeConfigChanges(context, configOverrides);

        scalingSummaries.forEach((id, summary) -> {
            if (summary.getRecoveryThroughput() != null) {
                try {
                    autoScalerEventHandler.handleTargetForecastEvent(context, id, now, summary.getRecoveryThroughput());
                } catch (RuntimeException e) {
                    LOG.warn("Could not publish target throughput event for vertex {}", id, e);
                }
            }
        });

        // Try to clear all delayed scale down requests after scaling.
        delayedScaleDown.clearAll();

        return true;
    }

    boolean scaleManagedMemory(
            Context context,
            EvaluatedMetrics evaluated,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> history,
            ScalingTracking tracking,
            Instant now,
            Duration restartTime,
            JobTopology topology,
            @Nullable CollectedMetricHistory collectedMetrics,
            boolean followUpOnly) throws Exception {
        var conf = context.getConfiguration();
        if (!conf.get(MEMORY_ONLY_RESCALE_ENABLED)
                || !conf.get(JUSTIN_ENABLED)
                || !conf.get(A4S_ENABLED)
                || !conf.get(EXPLICIT_STARTUP_PROFILES)
                || conf.get(A4S_MANAGED_MEMORY_OVERRIDE_ENABLED)
                || !conf.getBoolean("state.backend.rocksdb.memory.managed", true)
                || conf.getString("state.backend.rocksdb.memory.fixed-per-slot", null) != null
                || conf.getString("state.backend.rocksdb.memory.fixed-per-tm", null) != null
                || !conf.get(SCALING_ENABLED)
                || CalendarUtils.inExcludedPeriods(conf, now)) {
            return false;
        }
        var budget = conf.getOptional(TaskManagerOptions.MANAGED_MEMORY_SIZE);
        if (budget.isEmpty() || isJobUnderMemoryPressure(context, evaluated.getGlobalMetrics())) {
            return false;
        }
        // Justin slots use explicit profiles. The worker pool is their physical upper
        // bound; dividing it by nominal slot count assumes equal-sized fixed slots.
        long maxMiB = budget.get().getMebiBytes();
        var excluded = conf.get(AutoScalerOptions.VERTEX_EXCLUDE_IDS);
        var qualifiedInput = verticesWithInputSinceWindowStart(collectedMetrics, followUpOnly);
        var candidates = new ArrayList<JobVertexID>();
        for (var id : topology.getVerticesInTopologicalOrder()) {
            var metrics = evaluated.getVertexMetrics().get(id);
            var lastProbe = latestMemoryProbe(history.getOrDefault(id, Collections.emptySortedMap()));
            if (metrics != null && !excluded.contains(id.toHexString())
                    && (!followUpOnly || lastProbe != null)
                    && metrics.containsKey(A4S_NATIVE_CACHE_BYTES)
                    && (metrics.containsKey(A4S_REQUIRED_PROCESSING_CAPACITY)
                            || metrics.containsKey(A4S_CACHE_TIMING_SAMPLE_SHORTFALL)
                            || lastProbe != null)
                    && hasMemoryGrowthDemand(metrics, restartTime)) {
                if (qualifiedInput.contains(id)) {
                    candidates.add(id);
                } else {
                    LOG.debug("A4S: Holding memory-only resize for {} until its input window starts after source release", id);
                }
            }
        }
        if (candidates.isEmpty()) {
            return false;
        }

        var live = readResourceRequirements(context);
        var profiles = live.flatMap(value -> concreteProfiles(value, evaluated.getVertexMetrics().keySet()));
        if (profiles.isEmpty()) {
            LOG.info("A4S: Holding memory-only resize until all live slot profiles are known");
            return false;
        }
        for (var id : candidates) {
            var metrics = evaluated.getVertexMetrics().get(id);
            int parallelism = (int) metrics.get(PARALLELISM).getCurrent();
            if (live.get().getParallelism(id).getUpperBound() != parallelism) {
                continue;
            }
            var historyForVertex = history.getOrDefault(id, Collections.emptySortedMap());
            if (!historyForVertex.isEmpty()
                    && Duration.between(historyForVertex.lastKey(), now)
                            .compareTo(conf.get(STABILIZATION_INTERVAL)) < 0) {
                continue;
            }
            var profile = profiles.get().get(id);
            long currentBytes = profile.getManagedMemory().getBytes();
            long currentMiB = profile.getManagedMemory().getMebiBytes();
            var lastProbe = latestMemoryProbe(historyForVertex);
            Optional<Double> probeRate =
                    measuredProbeRate(collectedMetrics, id, parallelism, currentBytes, conf,
                            lastProbe == null ? Instant.EPOCH : lastProbe.getKey());
            boolean improved =
                    lastProbe != null
                            && improvedMemoryProbe(lastProbe.getValue(), parallelism, currentBytes,
                                    probeRate, metrics.get(TARGET_DATA_RATE).getAverage());
            if (!improved
                    && (followUpOnly
                            || (!metrics.containsKey(A4S_REQUIRED_PROCESSING_CAPACITY)
                                    && !metrics.containsKey(A4S_CACHE_TIMING_SAMPLE_SHORTFALL)))) {
                continue;
            }
            if (improved && !hasCurrentProbeCurve(collectedMetrics, id, parallelism, conf)) {
                continue;
            }
            // The legacy curve can still serve horizontal scaling. A memory-only size
            // recommendation requires the fitted model.
            boolean timingSampleShortfall = metrics.containsKey(A4S_CACHE_TIMING_SAMPLE_SHORTFALL);
            Optional<Double> proposed =
                    !metrics.containsKey(A4S_REQUIRED_PROCESSING_CAPACITY)
                            ? Optional.empty()
                            : A4S.onlinePlacement(
                                            evaluated.getMemoryParallelismCurves().get(id),
                                            parallelism,
                                            conf)
                                    .map(decision -> decision.getMemoryMB() + conf.get(A4S_MEMORY_BASE_MB));
            if (improved) {
                proposed = proposed.filter(size -> size > currentMiB && size <= maxMiB);
            }
            long target = memoryGrowthTarget(currentMiB, maxMiB, proposed,
                    hasMemoryGrowthProbe(historyForVertex, parallelism) && !improved);
            if (target <= 0) {
                continue;
            }
            var updated = withManagedMemory(profile, target);
            var summary = new ScalingSummary(parallelism, parallelism, metrics);
            summary.setMemoryGrowthProbe(proposed.isEmpty());
            if (summary.isMemoryGrowthProbe()) {
                summary.setMemoryProbeTargetManagedBytes(updated.getManagedMemory().getBytes());
                summary.setMemoryProbeBaselineRecordsPerSecond(probeRate.orElse(null));
            }
            var summaries = Map.of(id, summary);
            if (scalingWouldExceedMaxResources(conf, topology, evaluated, summaries, context)) {
                return false;
            }

            var resourceOverrides = new HashMap<String, String>();
            var parallelismOverrides = new HashMap<String, String>();
            live.get().getJobVertexParallelisms().forEach((vertex, requirements) -> {
                parallelismOverrides.put(vertex.toHexString(),
                        Integer.toString(requirements.getParallelism().getUpperBound()));
                resourceOverrides.put(vertex.toHexString(),
                        (id.equals(vertex) ? updated : requirements.getResourceProfile()).toString());
            });

            addToScalingHistoryAndStore(autoScalerStateStore, context, history, now, summaries);
            tracking.addScalingRecord(now, new ScalingRecord());
            autoScalerStateStore.storeScalingTracking(context, tracking);
            autoScalerStateStore.storeParallelismOverrides(context, parallelismOverrides);
            autoScalerStateStore.storeResourceProfileOverrides(context, resourceOverrides);
            autoScalerStateStore.storeConfigChanges(context, new ConfigChanges());
            LOG.info("A4S_MEMORY_ONLY_RESCALE vertex={} parallelism={} beforeManagedBytes={} "
                            + "afterManagedBytes={} reason={} observedRate={} targetRate={} pendingInput={} "
                            + "timingSampleShortfall={} previousProbeImproved={} measuredProbeRate={}",
                    id, parallelism, profile.getManagedMemory().getBytes(), updated.getManagedMemory().getBytes(),
                    summary.isMemoryGrowthProbe() ? "bounded-growth-probe" : "online-placement",
                    metrics.get(A4S_OBSERVED_WALL_THROUGHPUT).getCurrent(),
                    metrics.get(TARGET_DATA_RATE).getAverage(),
                    metrics.get(A4S_RECOVERY_PENDING_INPUT).getCurrent(),
                    timingSampleShortfall, improved, probeRate.orElse(null));
            try {
                autoScalerEventHandler.handleEvent(
                        context, AutoScalerEventHandler.Type.Normal, "A4SMemoryOnlyRescale",
                        String.format("Vertex %s managed memory %s -> %s at parallelism %d",
                                id, profile.getManagedMemory(), updated.getManagedMemory(), parallelism),
                        id.toHexString(), conf.get(SCALING_EVENT_INTERVAL));
            } catch (RuntimeException e) {
                LOG.warn("Could not publish memory-only rescale event for vertex {}", id, e);
            }
            return true;
        }
        return false;
    }

    @VisibleForTesting
    static Set<JobVertexID> verticesWithInputSinceWindowStart(
            @Nullable CollectedMetricHistory collected) {
        return verticesWithInputSinceWindowStart(collected, false);
    }

    private static Set<JobVertexID> verticesWithInputSinceWindowStart(
            @Nullable CollectedMetricHistory collected, boolean followUpOnly) {
        if (collected == null || (!collected.isFullyCollected() && !followUpOnly)
                || collected.getMetricHistory().size() < 2) {
            return Set.of();
        }
        // The demand estimate uses counter differences across this same window. Wait for
        // its leading sample to show input so pre-release idle time cannot dilute the rate.
        var history = collected.getMetricHistory();
        var initialMetrics = history.get(history.firstKey()).getVertexMetrics();
        var topology = collected.getJobTopology();
        var qualified = new HashSet<JobVertexID>();
        for (var id : topology.getVerticesInTopologicalOrder()) {
            var inputs = topology.get(id).getInputs().keySet();
            if (inputs.isEmpty()) {
                var source = initialMetrics.getOrDefault(id, Map.of());
                double records = source.getOrDefault(NUM_RECORDS_IN, 0.0);
                double lag = source.getOrDefault(LAG, 0.0);
                if (topology.getFinishedVertices().contains(id)
                        || (Double.isFinite(records) && records > 0)
                        || (Double.isFinite(lag) && lag > 0)) {
                    qualified.add(id);
                }
            } else if (qualified.containsAll(inputs)) {
                qualified.add(id);
            }
        }
        return qualified;
    }

    @VisibleForTesting
    static boolean hasMemoryGrowthProbe(
            SortedMap<Instant, ScalingSummary> history, int parallelism) {
        return history.values().stream().anyMatch(summary ->
                summary.isMemoryGrowthProbe()
                        && summary.getCurrentParallelism() == parallelism
                        && summary.getNewParallelism() == parallelism);
    }

    @Nullable
    private static Map.Entry<Instant, ScalingSummary> latestMemoryProbe(
            SortedMap<Instant, ScalingSummary> history) {
        if (history.isEmpty()) {
            return null;
        }
        var at = history.lastKey();
        var summary = history.get(at);
        return summary.isMemoryGrowthProbe() ? Map.entry(at, summary) : null;
    }

    @VisibleForTesting
    static boolean improvedMemoryProbe(
            ScalingSummary prior, int parallelism, long liveManagedBytes,
            Optional<Double> measuredRate, double demand) {
        Double baseline = prior.getMemoryProbeBaselineRecordsPerSecond();
        return prior.isMemoryGrowthProbe()
                && prior.getCurrentParallelism() == parallelism
                && prior.getNewParallelism() == parallelism
                && Objects.equals(prior.getMemoryProbeTargetManagedBytes(), liveManagedBytes)
                && baseline != null && Double.isFinite(baseline) && baseline > 0
                && measuredRate.filter(rate -> rate > baseline && rate < demand).isPresent();
    }

    private static boolean hasCurrentProbeCurve(
            @Nullable CollectedMetricHistory collected, JobVertexID id, int parallelism,
            Configuration conf) {
        if (collected == null || collected.getMetricHistory().isEmpty()) {
            return false;
        }
        var history = collected.getMetricHistory();
        var curves = history.get(history.lastKey()).getMissRateCurves();
        var curve = curves == null ? null : curves.get(id);
        return curve != null && ScalingMetricEvaluator.isCompleteProbeCurve(conf, curve, parallelism);
    }

    @VisibleForTesting
    static Optional<Double> measuredProbeRate(
            @Nullable CollectedMetricHistory collected, JobVertexID id, int parallelism,
            long managedBytes, Configuration conf, Instant after) {
        if (collected == null || collected.getMetricHistory().isEmpty()) {
            return Optional.empty();
        }
        double ratio = conf.getDouble("state.backend.rocksdb.memory.write-buffer-ratio", 0.5);
        long nativeBytes = (long) ((3 - ratio) * managedBytes / 3);
        if (!(ratio > 0 && ratio < 1) || nativeBytes <= 0) {
            return Optional.empty();
        }
        var history = collected.getMetricHistory();
        Instant endTime = history.lastKey();
        var latest = history.get(endTime).getCacheCostSamples();
        var end = latest == null ? List.<CacheCostSample>of() : latest.getOrDefault(id, List.of());
        if (end.size() != parallelism
                || end.stream().anyMatch(s -> s.getCapacityBytes() != nativeBytes)) {
            return Optional.empty();
        }
        long minSeconds = OnlineCacheCost.MIN_WINDOW_SECONDS;
        long maxSeconds = OnlineCacheCost.MAX_WINDOW_SECONDS;
        var starts = new ArrayList<>(history.tailMap(endTime.minusSeconds(maxSeconds)).entrySet());
        for (int index = starts.size() - 1; index >= 0; index--) {
            var entry = starts.get(index);
            if (entry.getKey().isAfter(endTime.minusSeconds(minSeconds))
                    || entry.getKey().isBefore(after)) {
                continue;
            }
            var samples = entry.getValue().getCacheCostSamples();
            var begin = samples == null ? null : samples.get(id);
            if (begin == null
                    || begin.stream().anyMatch(s -> s.getObservedAtMillis() < after.toEpochMilli())) {
                continue;
            }
            var rate = RecoveryThroughput.measuredRate(begin, end, minSeconds, maxSeconds);
            if (rate.isPresent()) {
                return rate;
            }
        }
        return Optional.empty();
    }

    @VisibleForTesting
    static boolean hasMemoryGrowthDemand(
            Map<ScalingMetric, EvaluatedScalingMetric> metrics, Duration restartTime) {
        var demand = metrics.get(TARGET_DATA_RATE);
        var observed = metrics.get(A4S_OBSERVED_WALL_THROUGHPUT);
        var backlog = metrics.get(A4S_RECOVERY_PENDING_INPUT);
        if (demand == null || observed == null || backlog == null) {
            return false;
        }
        double target = demand.getAverage();
        double rate = observed.getCurrent();
        double pending = backlog.getCurrent();
        return Double.isFinite(target) && Double.isFinite(rate) && Double.isFinite(pending)
                && target > 0 && rate > 0 && rate < target
                && pending > target * Math.max(1, restartTime.toMillis() / 1000.0);
    }

    @VisibleForTesting
    static long memoryGrowthTarget(long currentMiB, long limitMiB, Optional<Double> modeledMiB,
            boolean alreadyProbed) {
        if (currentMiB <= 0 || limitMiB <= currentMiB) {
            return 0;
        }
        if (modeledMiB.isPresent()) {
            double recommendation = modeledMiB.get();
            if (Double.isFinite(recommendation) && recommendation > currentMiB && recommendation <= limitMiB) {
                return (long) Math.ceil(recommendation);
            }
            return 0;
        }
        return alreadyProbed ? 0 : Math.min(limitMiB, 2 * currentMiB);
    }

    /** Observe the rounded request before applying it, independently of the recovery model. */
    @VisibleForTesting
    static void logCandidateServiceCapacity(
            Configuration conf,
            JobID jobId,
            ScalingConfigurations.ScalingConfiguration allocation,
            EvaluatedMetrics evaluated,
            @Nullable CollectedMetricHistory collected,
            Instant decisionTime) {
        if (collected == null || collected.getMetricHistory().isEmpty()) {
            return;
        }
        var history = collected.getMetricHistory();
        // The collector indexes observations by its poll start. The scaling decision clock is
        // taken after collection, so a later key or raw sample is incompatible with this issue.
        Instant pollStarted = history.lastKey();
        var latest = history.get(pollStarted);
        boolean managedCache = conf.getBoolean("state.backend.rocksdb.memory.managed", true)
                && conf.getString("state.backend.rocksdb.memory.fixed-per-slot", null) == null
                && conf.getString("state.backend.rocksdb.memory.fixed-per-tm", null) == null;
        double writeBufferRatio = conf.getDouble("state.backend.rocksdb.memory.write-buffer-ratio", 0.5);
        OptionalDouble fixedBaseline = conf.get(A4S_ONLINE_CACHE_COSTS_USE_FIXED_BASELINE)
                ? OptionalDouble.of(conf.get(A4S_HIT_LATENCY_SEC)) : OptionalDouble.empty();
        allocation.getScaling().forEach((vertex, profile) -> {
            var metrics = evaluated.getVertexMetrics().get(vertex);
            var resident = metrics == null ? null : metrics.get(A4S_NATIVE_CACHE_BYTES);
            var curves = latest.getMissRateCurves();
            var mrc = curves == null ? null : curves.get(vertex);
            if (metrics == null || (resident == null && (mrc == null || mrc.getPoints().isEmpty()))) {
                return;
            }
            int residentP = (int) metrics.get(PARALLELISM).getCurrent();
            int targetP = profile.getParallelism();
            long residentBytes = resident == null ? 0 : (long) resident.getCurrent();
            double requestedMiB = profile.getManagedMemoryMB();
            long managedBytes = Double.isFinite(requestedMiB) && requestedMiB > 0
                    ? MemorySize.ofMebiBytes(roundedManagedMemoryMiB(requestedMiB)).getBytes() : 0;
            boolean validRatio = writeBufferRatio > 0 && writeBufferRatio < 1;
            // Match the runtime's operation order, including conversion to whole native bytes.
            long cacheBytes = managedCache && validRatio
                    ? (long) ((3 - writeBufferRatio) * managedBytes / 3) : 0;
            long writeBufferBytes = managedCache && validRatio
                    ? (long) (2 * managedBytes * writeBufferRatio / 3) : 0;
            if (residentBytes > 0 && residentP == targetP && targetP > 0
                    && cacheBytes <= Long.MAX_VALUE / targetP && residentBytes == cacheBytes * targetP) {
                return;
            }
            var roster = latest.getCacheCostSamples();
            var samples = roster == null ? List.<CacheCostSample>of() : roster.getOrDefault(vertex, List.of());
            long firstNativeMs = samples.stream().mapToLong(CacheCostSample::getObservedAtMillis).min().orElse(0);
            long lastNativeMs = samples.stream().mapToLong(CacheCostSample::getObservedAtMillis).max().orElse(0);
            String status;
            MemoryParallelismCurve.CapacityPoint point = null;
            if (pollStarted.isAfter(decisionTime) || lastNativeMs > decisionTime.toEpochMilli()) {
                status = "OBSERVATION_AFTER_DECISION";
            } else if (!managedCache) {
                status = "UNSUPPORTED_CACHE_RESERVATION";
            } else {
                var estimate = MemoryParallelismCurve.estimateHomogeneousCapacity(
                        ScalingMetricEvaluator.onlineCacheCost(history, vertex, residentP),
                        fixedBaseline, mrc, residentBytes, targetP, cacheBytes);
                status = estimate.getStatus().name();
                point = estimate.getPoint().orElse(null);
            }
            LOG.info("A4S_TARGET_SERVICE_CAPACITY model=homogeneousAnchoredMissRate job={} vertex={} "
                            + "decisionEpochMillis={} collectorPollStartedMillis={} "
                            + "earliestNativeObservedMillis={} latestNativeObservedMillis={} "
                            + "residentP={} residentNativeBytes={} targetP={} targetManagedBytesPerSlot={} "
                            + "targetNativeBytesPerSlot={} targetWriteBufferBytesPerSlot={} status={} point={}",
                    jobId, vertex, decisionTime.toEpochMilli(), pollStarted.toEpochMilli(), firstNativeMs,
                    lastNativeMs, residentP, residentBytes, targetP, managedBytes, cacheBytes, writeBufferBytes,
                    status, point);
        });
    }

    @VisibleForTesting
    static void forecastRecovery(
            Configuration conf, JobID jobId, ScalingConfigurations.ScalingConfiguration applied, EvaluatedMetrics evaluated,
            Map<JobVertexID, ScalingSummary> summaries,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> history) {
        prepareRecoveryForecasts(conf, jobId, applied, evaluated, summaries, history, Map.of(), null);
        publishRecoveryForecasts(conf, evaluated, summaries);
    }

    private static void prepareRecoveryForecasts(
            Configuration conf, JobID jobId, ScalingConfigurations.ScalingConfiguration applied, EvaluatedMetrics evaluated,
            Map<JobVertexID, ScalingSummary> summaries,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> history, Map<JobVertexID, ReplayWork> work,
            @Nullable String resourceInstanceId) {
        evaluated.getVertexMetrics().forEach((id, metrics) -> {
            var profile = applied.getScaling().get(id);
            var observed = metrics.get(A4S_OBSERVED_WALL_THROUGHPUT);
            // A stable allocation's finite queue does not include replay or downtime for a new resize.
            var wall = metrics.getOrDefault(A4S_UNCAPPED_CURRENT_WALL_THROUGHPUT_FORECAST,
                    metrics.get(A4S_CURRENT_WALL_THROUGHPUT_FORECAST));
            var nativeBytes = metrics.get(A4S_NATIVE_CACHE_BYTES);
            if (profile == null || observed == null || wall == null || nativeBytes == null) {
                return;
            }
            int newP = profile.getParallelism();
            int oldP = (int) metrics.get(PARALLELISM).getCurrent();
            long oldBytes = (long) nativeBytes.getCurrent();
            long managedBytes = (long) Math.ceil(profile.getManagedMemoryMB()) * (1L << 20);
            if (oldP <= 0 || newP <= 0 || managedBytes <= 0) {
                return;
            }
            // Independent RocksDB cache reservations do not follow the managed slot profile.
            boolean managedCache = conf.getBoolean("state.backend.rocksdb.memory.managed", true)
                    && conf.getString("state.backend.rocksdb.memory.fixed-per-slot", null) == null;
            double writeBuffer = conf.getDouble("state.backend.rocksdb.memory.write-buffer-ratio", 0.5);
            long perSlotCache = managedCache ? (long) ((3 - writeBuffer) * managedBytes / 3)
                    : oldBytes / oldP;
            if (oldP == newP && oldBytes == perSlotCache * newP) {
                return;
            }
            double incoming = metrics.containsKey(TARGET_DATA_RATE)
                    ? metrics.get(TARGET_DATA_RATE).getAverage() : Double.NaN;
            var catchUp = metrics.get(CATCH_UP_DATA_RATE);
            if (catchUp != null && Double.isFinite(catchUp.getCurrent())) {
                incoming += Math.max(0, catchUp.getCurrent());
            }
            long targetNativeBytes = perSlotCache * newP;
            long writeBufferBytes = (long) (2 * managedBytes * writeBuffer / 3);
            long memtableBytes = MemorySize.parse(
                    conf.getString("state.backend.rocksdb.writebuffer.size", "64mb")).getBytes();
            // Integer rounding of each native reservation can lose less than one byte/slot.
            boolean pressure = managedCache && newP > oldP && oldBytes - targetNativeBytes >= newP
                    && writeBufferBytes < memtableBytes;
            String scope = pressure && resourceInstanceId != null
                    ? conf.getOptional(A4S_RECOVERY_CALIBRATION_SCOPE).map(String::trim)
                            .filter(marker -> !marker.isEmpty()).orElse(null)
                    : null;
            var previous = scope == null ? previousRecoveries(history, id, jobId, resourceInstanceId)
                    : List.<RecoveryThroughput>of();
            RecoveryThroughput.predict(oldP, newP, oldBytes, targetNativeBytes, managedBytes,
                    observed.getCurrent(), wall.getCurrent(), incoming, previous, work.get(id),
                    writeBufferBytes, memtableBytes).ifPresent(forecast -> {
                forecast.setJobId(jobId.toString());
                forecast.setResourceInstanceId(resourceInstanceId);
                forecast.setShrinkingCacheBelowWriteBuffer(pressure);
                if (scope != null) {
                    forecast.setPressureCalibrationScope(scope);
                    forecast.setPressureWriteBufferBytesPerSlot(writeBufferBytes);
                    forecast.setPressureMemtableBytes(memtableBytes);
                }
                summaries.computeIfAbsent(id, key -> new ScalingSummary(oldP, newP, metrics))
                        .setRecoveryThroughput(forecast);
            });
        });
    }

    private static List<RecoveryThroughput> previousRecoveries(
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> history, JobVertexID id, JobID jobId,
            @Nullable String resourceInstanceId) {
        var previous = new ArrayList<RecoveryThroughput>();
        history.getOrDefault(id, Collections.emptySortedMap()).values().forEach(record -> {
            var transition = record.getRecoveryThroughput();
            if (transition != null && jobId.toString().equals(transition.getJobId())
                    && Objects.equals(resourceInstanceId, transition.getResourceInstanceId())) {
                previous.add(transition);
            }
        });
        return previous;
    }

    @VisibleForTesting
    static SortedMap<Instant, RecoveryThroughput> pressureRecoveryHistory(
            SortedMap<Instant, ScalingSummary> summaries, Instant decision, Duration maximumAge) {
        var observed = new TreeMap<Instant, RecoveryThroughput>();
        if (maximumAge.isNegative() || maximumAge.isZero()) {
            return observed;
        }
        summaries.subMap(decision.minus(maximumAge), decision).forEach((at, summary) -> {
            var recovery = summary.getRecoveryThroughput();
            if (recovery != null && recovery.getLastObservationMillis() != null
                    && recovery.getLastObservationMillis() >= at.toEpochMilli()
                    && recovery.getLastObservationMillis() <= decision.toEpochMilli()) {
                observed.put(at, recovery);
            }
        });
        return observed;
    }

    private static void publishRecoveryForecasts(Configuration conf, EvaluatedMetrics evaluated,
            Map<JobVertexID, ScalingSummary> summaries) {
        double writeBuffer = conf.getDouble("state.backend.rocksdb.memory.write-buffer-ratio", 0.5);
        long memtableBytes = MemorySize.parse(conf.getString("state.backend.rocksdb.writebuffer.size", "64mb")).getBytes();
        summaries.forEach((id, summary) -> {
            var forecast = summary.getRecoveryThroughput();
            if (forecast == null) {
                return;
            }
            var metrics = evaluated.getVertexMetrics().get(id);
            var wall = metrics.getOrDefault(A4S_UNCAPPED_CURRENT_WALL_THROUGHPUT_FORECAST,
                    metrics.get(A4S_CURRENT_WALL_THROUGHPUT_FORECAST));
            long managedBytes = forecast.getTargetManagedBytesPerSlot();
            long writeBufferBytes = (long) (2 * managedBytes * writeBuffer / 3);
            recordTargetMetrics(metrics, forecast);
            LOG.info("A4S_TARGET_WALL vertex={} oldP={} newP={} managedBytesPerSlot={} "
                            + "oldNativeBytes={} targetNativeBytes={} horizonSeconds=60 "
                            + "horizonStart=firstAdvancingTargetRoster trailing={} currentWall={} "
                            + "demandBound={} prior={} matches={} forecast={} observedMillis={} "
                            + "writeBufferBytesPerSlot={} memtableBytes={} shrinkingCacheBelowWriteBuffer={} "
                            + "historicalLow={} historicalHigh={} supportStatus={} "
                            + "availableWorkRate={} productiveRate={} coldContractionBaseline={} coldContractionMultiplier={}",
                    id, forecast.getOldParallelism(), forecast.getNewParallelism(), managedBytes,
                    forecast.getOldNativeBytes(), forecast.getTargetNativeBytes(),
                    forecast.getTrailingRate(), wall.getCurrent(), forecast.getDemandBound(),
                    forecast.getUncalibratedRate(), forecast.getMatchingTransitions(), forecast.getExpectedRate(),
                    (long) metrics.getOrDefault(A4S_NATIVE_OBSERVED_MILLIS, EvaluatedScalingMetric.of(-1)).getCurrent(),
                    writeBufferBytes, memtableBytes, forecast.isShrinkingCacheBelowWriteBuffer(),
                    forecast.getHistoricalLowRate(), forecast.getHistoricalHighRate(), forecast.getSupportStatus(),
                    forecast.getAvailableWorkRate(), forecast.getProductiveRate(),
                    forecast.getColdContractionBaseline(), forecast.getColdContractionMultiplier());
            if (forecast.getPressureCalibrationScope() != null) {
                LOG.info("A4S_TARGET_PRESSURE_CALIBRATION vertex={} matchingTransitions={} "
                                + "learnedRecoveryRatio={} oldestDecisionMillis={} newestDecisionMillis={} "
                                + "coldPoint={} empiricalPoint={} observedLow={} observedHigh={}",
                        id, forecast.getMatchingTransitions(), forecast.getLearnedRecoveryRatio(),
                        forecast.getOldestLearnedDecisionMillis(), forecast.getNewestLearnedDecisionMillis(),
                        forecast.getUncalibratedRate(), forecast.getExpectedRate(),
                        forecast.getHistoricalLowRate(), forecast.getHistoricalHighRate());
            }
            if (conf.get(A4S_RECOVERY_COMPACTION_TRANSFER) && forecast.getPressureCalibrationScope() != null) {
                var pressure = forecast.getOldCompactionPressure();
                LOG.info("A4S_TARGET_COMPACTION_TRANSFER vertex={} availableMillis={} startMillis={} endMillis={} "
                                + "oldLogicalWriteBytes={} oldCompactionBytes={} oldProcessedRecords={} oldAmplification={} "
                                + "donorDecisionMillis={} donorAmplification={} unadjustedDonorPoint={} "
                                + "adjustedPoint={} coldPoint={} support={}",
                        id, pressure == null ? null : pressure.getAvailableMillis(),
                        pressure == null ? null : pressure.getStartMillis(), pressure == null ? null : pressure.getEndMillis(),
                        pressure == null ? null : pressure.getLogicalWriteBytes(),
                        pressure == null ? null : pressure.getCompactBytes(), pressure == null ? null : pressure.getRecords(),
                        pressure == null ? null : pressure.amplification(), forecast.getCompactionDonorDecisionMillis(),
                        forecast.getCompactionDonorAmplification(), forecast.getCompactionDonorUnadjustedRate(),
                        forecast.getCompactionAdjustedRate(), forecast.getUncalibratedRate(), forecast.getSupportStatus());
            }
            if (forecast.getReplayWork() != null) {
                var inputs = forecast.getReplayWork();
                LOG.info("A4S_TARGET_REPLAY_WORK vertex={} checkpoint={} checkpointTriggerMillis={} "
                                + "checkpointCounterBracketed={} offeredRate={} pendingRecords={} replayRecords={} "
                                + "oldBusyDuty={} restartSeconds={} availableWorkRate={} productiveRate={} "
                                + "productivityBeforeBufferAdjustment={} targetWriteBufferToMemtableRatio={} "
                                + "productiveParallelismScale={}",
                        id, inputs.getCheckpointId(), inputs.getCheckpointTriggerMillis(),
                        inputs.isCheckpointCounterBracketed(), inputs.getOfferedRate(), inputs.getPendingRecords(),
                        inputs.getReplayRecords(), inputs.getOldBusyDuty(), inputs.getRestartSeconds(),
                        forecast.getAvailableWorkRate(), forecast.getProductiveRate(),
                        forecast.getProductiveRateBeforeBufferAdjustment(), forecast.getTargetWriteBufferToMemtableRatio(),
                        forecast.getProductiveParallelismScale());
            }
        });
    }

    static void recordTargetMetrics(Map<ScalingMetric, EvaluatedScalingMetric> metrics, RecoveryThroughput forecast) {
        metrics.put(A4S_TARGET_WALL_THROUGHPUT_FORECAST, EvaluatedScalingMetric.of(forecast.getExpectedRate()));
        metrics.put(A4S_TARGET_MATCHING_TRANSITIONS, EvaluatedScalingMetric.of(forecast.getMatchingTransitions()));
        metrics.put(A4S_TARGET_CACHE_PRESSURE_RISK,
                EvaluatedScalingMetric.of(forecast.isShrinkingCacheBelowWriteBuffer() ? 1 : 0));
        if (forecast.isShrinkingCacheBelowWriteBuffer()) {
            metrics.put(A4S_TARGET_CONTRACTION_STATE_EVIDENCE,
                    EvaluatedScalingMetric.of(forecast.getCompletedCheckpointId() == null ? 0 : 1));
        }
        if (forecast.getHistoricalLowRate() != null) {
            metrics.put(A4S_TARGET_HISTORICAL_LOW, EvaluatedScalingMetric.of(forecast.getHistoricalLowRate()));
            metrics.put(A4S_TARGET_HISTORICAL_HIGH, EvaluatedScalingMetric.of(forecast.getHistoricalHighRate()));
        }
    }

    private Optional<CompletedCheckpointStatistics> readLatestCheckpoint(Context context) {
        try (var client = context.getRestClusterClient()) {
            var headers = CheckpointingStatisticsHeaders.getInstance();
            var parameters = headers.getUnresolvedMessageParameters();
            parameters.jobPathParameter.resolve(context.getJobID());
            return Optional.ofNullable(client.sendRequest(headers, parameters, EmptyRequestBody.getInstance())
                    .get(2, TimeUnit.SECONDS).getLatestCheckpoints().getCompletedCheckpointStatistics());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception unavailable) {
            LOG.debug("Completed checkpoint at the recovery forecast origin is unavailable", unavailable);
        }
        return Optional.empty();
    }

    private static Map<JobVertexID, ReplayWork> replayWork(
            EvaluatedMetrics evaluated, @Nullable CollectedMetricHistory collected,
            Optional<CompletedCheckpointStatistics> latest, Duration restart, Instant decision) {
        if (latest.isEmpty() || !decisionCheckpoint(latest.get(), collected, decision)) {
            return Map.of();
        }
        var checkpoint = latest.get();
        var histories = collected.getMetricHistory();
        var work = new HashMap<JobVertexID, ReplayWork>();
        evaluated.getVertexMetrics().forEach((id, metrics) -> {
            var offered = metrics.get(TARGET_DATA_RATE);
            var pending = metrics.get(A4S_RECOVERY_PENDING_INPUT);
            var parallelism = metrics.get(PARALLELISM);
            if (offered == null || pending == null || parallelism == null
                    || !metrics.containsKey(A4S_OBSERVED_WALL_THROUGHPUT)) {
                return;
            }
            var snapshots = new ArrayList<List<CacheCostSample>>();
            for (var instant : histories.headMap(decision.plusNanos(1)).values()) {
                var cache = instant.getCacheCostSamples();
                var tasks = cache == null ? null : cache.get(id);
                if (tasks != null && tasks.size() == (int) parallelism.getCurrent()
                        && tasks.stream().allMatch(task -> task != null
                        && task.getObservedAtMillis() >= collected.getJobRunningTs().toEpochMilli()
                        && task.getObservedAtMillis() <= decision.toEpochMilli())) {
                    snapshots.add(tasks);
                }
            }
            ReplayWork.from(snapshots, offered.getAverage(), pending.getCurrent(),
                            Math.max(0, restart.toMillis() / 1000.0), checkpoint.getId(), checkpoint.getTriggerTimestamp())
                    .ifPresent(estimate -> work.put(id, estimate));
        });
        return work;
    }

    private static boolean decisionCheckpoint(CompletedCheckpointStatistics checkpoint,
            @Nullable CollectedMetricHistory collected, Instant decision) {
        return collected != null && !checkpoint.isDiscarded()
                && checkpoint.getTriggerTimestamp() >= collected.getJobRunningTs().toEpochMilli()
                && checkpoint.getLatestAckTimestamp() >= checkpoint.getTriggerTimestamp()
                && checkpoint.getLatestAckTimestamp() <= decision.toEpochMilli();
    }

    @VisibleForTesting
    static boolean recentPressureCheckpoint(@Nullable Duration interval, long ageMillis) {
        return interval != null && !interval.isNegative() && !interval.isZero() && ageMillis >= 0
                && Duration.ofMillis(ageMillis).dividedBy(2).compareTo(interval) <= 0;
    }

    private void recordCheckpointPressure(Context context, Map<JobVertexID, ScalingSummary> summaries,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> history, EvaluatedMetrics evaluated,
            Map<JobVertexID, ReplayWork> work, CompletedCheckpointStatistics latest, Instant decision,
            @Nullable CollectedMetricHistory collected) {
        var exposed = new HashMap<JobVertexID, RecoveryThroughput>();
        summaries.forEach((id, summary) -> {
            var forecast = summary.getRecoveryThroughput();
            if (forecast != null && forecast.isShrinkingCacheBelowWriteBuffer()) {
                exposed.put(id, forecast);
            }
        });
        if (exposed.isEmpty()) {
            return;
        }
        var configuredInterval = context.getConfiguration().get(ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL);
        long checkpointAgeMillis = decision.toEpochMilli() - latest.getLatestAckTimestamp();
        if (!recentPressureCheckpoint(configuredInterval, checkpointAgeMillis)) {
            return;
        }
        // The summary endpoint omits per-vertex state. Use only a checkpoint that has already
        // completed, then attribute the detail to the vertex whose cache is changing.
        try (var client = context.getRestClusterClient()) {
            var details = CheckpointStatisticDetailsHeaders.getInstance();
            var path = details.getUnresolvedMessageParameters();
            path.jobPathParameter.resolve(context.getJobID());
            path.getPathParameters().stream().filter(CheckpointIdPathParameter.class::isInstance)
                    .map(CheckpointIdPathParameter.class::cast).findFirst().orElseThrow().resolve(latest.getId());
            var tasks = client.sendRequest(details, path, EmptyRequestBody.getInstance())
                    .get(2, TimeUnit.SECONDS).getCheckpointStatisticsPerTask();
            double writeBuffer = context.getConfiguration().getDouble("state.backend.rocksdb.memory.write-buffer-ratio", 0.5);
            exposed.forEach((id, forecast) -> {
                var task = tasks.get(id);
                if (task != null && task.getCheckpointId() == latest.getId()
                        && task.getCheckpointStatus() == CheckpointStatsStatus.COMPLETED
                        && task.getNumSubtasks() == forecast.getOldParallelism()
                        && task.getNumAckSubtasks() == task.getNumSubtasks()
                        && task.getLatestAckTimestamp() >= latest.getTriggerTimestamp()
                        && task.getLatestAckTimestamp() <= decision.toEpochMilli()) {
                    long perSlot = (long) (2 * forecast.getTargetManagedBytesPerSlot() * writeBuffer / 3);
                    if (perSlot <= 0) {
                        return;
                    }
                    var metrics = evaluated.getVertexMetrics().get(id);
                    var nativeWork = work.get(id);
                    double duty = nativeWork == null
                            ? metrics.getOrDefault(LOAD, EvaluatedScalingMetric.avg(Double.NaN)).getAverage()
                            : nativeWork.getOldBusyDuty();
                    double pending = metrics.getOrDefault(A4S_RECOVERY_PENDING_INPUT,
                            EvaluatedScalingMetric.of(Double.NaN)).getCurrent();
                    boolean scopedCalibration = forecast.getPressureCalibrationScope() != null;
                    var previous = scopedCalibration ? List.<RecoveryThroughput>of()
                            : previousRecoveries(history, id, context.getJobID(), forecast.getResourceInstanceId());
                    forecast.applyContractionPressure(latest.getId(), latest.getLatestAckTimestamp(),
                            task.getStateSize(), perSlot, duty, pending, previous);
                    if (scopedCalibration) {
                        var compatibleHistory = pressureRecoveryHistory(
                                history.getOrDefault(id, Collections.emptySortedMap()), decision,
                                context.getConfiguration().get(VERTEX_SCALING_HISTORY_AGE));
                        forecast.applyPressureRecoveryHistory(compatibleHistory);
                        if (collected != null && context.getConfiguration().get(A4S_RECOVERY_COMPACTION_TRANSFER)) {
                            CompactionPressure.observe(collected.getMetricHistory(), id, context.getJobID().toString(),
                                            collected.getJobRunningTs().toEpochMilli(), decision)
                                    .ifPresent(forecast::setOldCompactionPressure);
                            forecast.applyCompactionRecoveryHistory(compatibleHistory);
                        }
                    }
                    LOG.info("A4S_TARGET_STATE_PRESSURE vertex={} checkpoint={} checkpointTriggerMillis={} "
                                    + "completedMillis={} checkpointAgeMillis={} "
                                    + "vertexStateBytes={} vertexCheckpointMillis={} targetWriteBufferBytesPerSlot={} "
                                    + "stateToTargetWriteBufferRatio={} stateToTargetNativeRatio={} oldBusyDuty={} oldDutyBasis={} "
                                    + "oldPendingRecords={} coldContractionBaseline={} coldContractionMultiplier={}",
                            id, latest.getId(), latest.getTriggerTimestamp(), latest.getLatestAckTimestamp(),
                            checkpointAgeMillis, task.getStateSize(),
                            task.getDuration(), perSlot, forecast.getCheckpointStateToWriteBufferRatio(),
                            forecast.getCheckpointStateToNativeRatio(), forecast.getOldPressureDuty(),
                            nativeWork == null ? "autoscalerLoad" : "sameAttemptNativeCounters",
                            forecast.getOldPressurePendingRecords(), forecast.getColdContractionBaseline(),
                            forecast.getColdContractionMultiplier());
                }
            });
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception unavailable) {
            LOG.debug("Checkpoint state at the recovery forecast origin is unavailable", unavailable);
        }
    }

    private Optional<Map<JobVertexID, Double>> retainUnsupportedCacheBudgets(
            Context context,
            EvaluatedMetrics evaluated,
            Map<JobVertexID, ScalingSummary> summaries,
            Map<JobVertexID, Decision> decisions,
            Map<JobVertexID, ResourceProfile> currentProfiles) throws Exception {
        var candidates = new HashMap<JobVertexID, Integer>();
        evaluated.getVertexMetrics().forEach((id, metrics) -> {
            var curve = evaluated.getMemoryParallelismCurves().get(id);
            var decision = decisions.get(id);
            var summary = summaries.get(id);
            int current = (int) metrics.get(PARALLELISM).getCurrent();
            int requested = decision != null ? decision.getParallelism()
                    : summary != null ? summary.getNewParallelism() : current;
            boolean hasCache = curve != null || metrics.containsKey(ROCKS_DB_BLOCK_CACHE_HIT_RATE)
                    || metrics.containsKey(A4S_REQUIRED_PROCESSING_CAPACITY);
            if (hasCache && (decision == null || curve == null || !curve.hasSupportedCacheSize(requested))) {
                candidates.put(id, requested);
            }
        });
        if (candidates.isEmpty()) {
            return Optional.of(Map.of());
        }

        var profiles = currentProfiles;
        if (profiles.isEmpty()) {
            var resolved = readResourceRequirements(context)
                    .flatMap(requirements -> concreteProfiles(requirements, candidates.keySet()));
            if (resolved.isEmpty()) {
                LOG.warn("A4S: Deferring resize because live managed-memory profiles are unavailable");
                return Optional.empty();
            }
            profiles = resolved.get();
        }
        var retained = new HashMap<JobVertexID, Double>();
        for (var candidate : candidates.entrySet()) {
            var id = candidate.getKey();
            var profile = profiles.get(id);
            if (profile == null || profile.getManagedMemory().getBytes() <= 0) {
                LOG.warn("A4S: Deferring resize because vertex {} has no known managed-memory budget", id);
                return Optional.empty();
            }
            int current = (int) evaluated.getVertexMetrics().get(id).get(PARALLELISM).getCurrent();
            int requested = candidate.getValue();
            long bytesPerSlot = profile.getManagedMemory().getBytes();
            double memoryMb = Math.max(context.getConfiguration().get(A4S_MEMORY_BASE_MB),
                    retainedManagedMemoryMiB(bytesPerSlot, current, requested));
            if (Math.ceil(memoryMb) > A4S.managedMemoryLimitMiB(context.getConfiguration())) {
                LOG.warn("A4S: Deferring resize for vertex {} because the retained budget needs {} MiB per slot", id, memoryMb);
                return Optional.empty();
            }
            LOG.info(
                    "A4S: Using the live managed-memory fallback for vertex {} "
                            + "({} bytes per slot at parallelism {} -> {} MiB per slot at parallelism {})",
                    id,
                    bytesPerSlot,
                    current,
                    memoryMb,
                    requested);
            retained.put(id, memoryMb);
        }
        return Optional.of(retained);
    }

    private Optional<JustinResourceRequirements> readResourceRequirements(Context context)
            throws Exception {
        var headers = JustinResourceRequirementsHeaders.INSTANCE;
        var parameters = headers.getUnresolvedMessageParameters();
        parameters.jobPathParameter.resolve(context.getJobID());
        try (var client = context.getRestClusterClient()) {
            return client.sendRequest(headers, parameters, EmptyRequestBody.getInstance())
                    .get(10, TimeUnit.SECONDS).asJobResourceRequirements();
        }
    }

    static Optional<Map<JobVertexID, ResourceProfile>> concreteProfiles(
            JustinResourceRequirements requirements, Set<JobVertexID> vertices) {
        var profiles = new HashMap<JobVertexID, ResourceProfile>();
        for (var id : vertices) {
            var requirement = requirements.getJobVertexParallelisms().get(id);
            var profile = requirement == null ? null : requirement.getResourceProfile();
            if (profile == null || profile.equals(ResourceProfile.UNKNOWN)
                    || profile.equals(ResourceProfile.ANY)) {
                return Optional.empty();
            }
            profiles.put(id, profile);
        }
        return Optional.of(profiles);
    }

    @VisibleForTesting
    static double retainedManagedMemoryMiB(long bytesPerSlot, int current, int requested) {
        // A scale-up should add slots without shrinking the live cache budget per slot.
        double currentMiB = bytesPerSlot / (1024.0 * 1024.0);
        return requested >= current ? currentMiB : currentMiB * current / requested;
    }

    @VisibleForTesting
    static void applyA4sDecisions(
            Configuration conf,
            ScalingConfigurations.ScalingConfiguration scaling,
            Map<JobVertexID, ScalingSummary> summaries,
            Map<JobVertexID, Decision> decisions,
            Map<JobVertexID, Double> retainedMemory,
            Map<JobVertexID, ResourceProfile> currentProfiles) {
        double base = conf.get(A4S_MEMORY_BASE_MB);
        scaling.getScaling().forEach((id, information) -> {
            var decision = decisions.get(id);
            if (decision != null) {
                information.setParallelism(decision.getParallelism());
            }
            var current = currentProfiles.get(id);
            double defaultMemory = decision == null && current != null
                    ? current.getManagedMemory().getBytes() / (1024.0 * 1024.0)
                    : (decision == null ? 0.0 : decision.getMemoryMB()) + base;
            double memory = retainedMemory.getOrDefault(id, defaultMemory);
            if (conf.get(A4S_MANAGED_MEMORY_OVERRIDE_ENABLED)) {
                memory = conf.get(A4S_MANAGED_MEMORY_OVERRIDE_MB);
            } else if (current != null) {
                var summary = summaries.get(id);
                double currentMemory = current.getManagedMemory().getBytes() / (1024.0 * 1024.0);
                if (summary != null && summary.isScaledUp() && memory < currentMemory) {
                    LOG.info(
                            "A4S: Keeping {} MiB per slot for vertex {} on scale-up instead of the proposed {} MiB",
                            currentMemory,
                            id,
                            memory);
                    memory = currentMemory;
                }
            }
            information.setManagedMemoryMB(memory);
            LOG.debug("A4S: Vertex {} has parallelism {} and memory {}MB", id, information.getParallelism(), memory);
        });
    }

    private void updateRecommendedParallelism(
            Map<JobVertexID, Map<ScalingMetric, EvaluatedScalingMetric>> evaluatedMetrics,
            Map<JobVertexID, ScalingSummary> scalingSummaries) {
        scalingSummaries.forEach(
                (jobVertexID, scalingSummary) ->
                        evaluatedMetrics
                                .get(jobVertexID)
                                .put(
                                        ScalingMetric.RECOMMENDED_PARALLELISM,
                                        EvaluatedScalingMetric.of(
                                                scalingSummary.getNewParallelism())));
    }

    @VisibleForTesting
    static boolean allChangedVerticesWithinUtilizationTarget(
            Map<JobVertexID, Map<ScalingMetric, EvaluatedScalingMetric>> evaluatedMetrics,
            Set<JobVertexID> changedVertices) {
        // No vertices with changed parallelism.
        if (changedVertices.isEmpty()) {
            return true;
        }

        for (JobVertexID vertex : changedVertices) {
            var metrics = evaluatedMetrics.get(vertex);

            double trueProcessingRate = metrics.get(TRUE_PROCESSING_RATE).getAverage();
            double scaleUpRateThreshold = metrics.get(SCALE_UP_RATE_THRESHOLD).getCurrent();
            double scaleDownRateThreshold = metrics.get(SCALE_DOWN_RATE_THRESHOLD).getCurrent();

            if (trueProcessingRate < scaleUpRateThreshold
                    || trueProcessingRate > scaleDownRateThreshold) {
                LOG.debug(
                        "Vertex {} processing rate {} is outside ({}, {})",
                        vertex,
                        trueProcessingRate,
                        scaleUpRateThreshold,
                        scaleDownRateThreshold);
                return false;
            } else {
                LOG.debug(
                        "Vertex {} processing rate {} is within target ({}, {})",
                        vertex,
                        trueProcessingRate,
                        scaleUpRateThreshold,
                        scaleDownRateThreshold);
            }
        }
        LOG.info("All vertex processing rates are within target.");
        return true;
    }

    @VisibleForTesting
    Map<JobVertexID, ScalingSummary> computeScalingSummary(
            Context context,
            EvaluatedMetrics evaluatedMetrics,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> scalingHistory,
            Duration restartTime,
            JobTopology jobTopology,
            DelayedScaleDown delayedScaleDown) {
        LOG.debug("Restart time used in scaling summary computation: {}", restartTime);

        if (isJobUnderMemoryPressure(context, evaluatedMetrics.getGlobalMetrics())) {
            LOG.info("Skipping vertex scaling due to memory pressure");
            return Map.of();
        }

        var out = new HashMap<JobVertexID, ScalingSummary>();

        var excludeVertexIdList =
                context.getConfiguration().get(AutoScalerOptions.VERTEX_EXCLUDE_IDS);
        evaluatedMetrics
                .getVertexMetrics()
                .forEach(
                        (v, metrics) -> {
                            if (excludeVertexIdList.contains(v.toHexString())) {
                                LOG.debug(
                                        "Vertex {} is part of `vertex.exclude.ids` config, Ignoring it for scaling",
                                        v);
                            } else {
                                var currentParallelism =
                                        (int) metrics.get(ScalingMetric.PARALLELISM).getCurrent();

                                var parallelismChange =
                                        jobVertexScaler.computeScaleTargetParallelism(
                                                context,
                                                v,
                                                jobTopology.get(v).getInputs().values(),
                                                metrics,
                                                scalingHistory.getOrDefault(
                                                        v, Collections.emptySortedMap()),
                                                restartTime,
                                                delayedScaleDown);
                                if (parallelismChange.isNoChange()) {
                                    return;
                                }
                                int requested = parallelismChange.getNewParallelism();
                                if (requested < currentParallelism
                                        && context.getConfiguration().get(JUSTIN_ENABLED)
                                        && context.getConfiguration().get(A4S_ENABLED)
                                        && metrics.containsKey(A4S_REQUIRED_PROCESSING_CAPACITY)
                                        && !A4S.hasFeasibleOnlinePlacement(
                                                evaluatedMetrics.getMemoryParallelismCurves().get(v),
                                                requested, context.getConfiguration())) {
                                    LOG.info("A4S: Holding downscale of {} from {} to {} because the online "
                                            + "model has no feasible cache placement at the requested parallelism",
                                            v, currentParallelism, requested);
                                    metrics.remove(EXPECTED_PROCESSING_RATE);
                                    return;
                                }
                                out.put(
                                        v,
                                        new ScalingSummary(
                                                currentParallelism,
                                                parallelismChange.getNewParallelism(),
                                                metrics));
                            }
                        });

        // If the Utilization of all tasks is within range, we can skip scaling.
        if (allChangedVerticesWithinUtilizationTarget(
                evaluatedMetrics.getVertexMetrics(), out.keySet())) {
            return Map.of();
        }

        return out;
    }

    private boolean isJobUnderMemoryPressure(
            Context ctx, Map<ScalingMetric, EvaluatedScalingMetric> evaluatedMetrics) {

        var gcPressure = evaluatedMetrics.get(ScalingMetric.GC_PRESSURE).getCurrent();
        var conf = ctx.getConfiguration();
        if (gcPressure > conf.get(AutoScalerOptions.GC_PRESSURE_THRESHOLD)) {
            autoScalerEventHandler.handleEvent(
                    ctx,
                    AutoScalerEventHandler.Type.Normal,
                    "MemoryPressure",
                    String.format(GC_PRESSURE_MESSAGE, gcPressure),
                    "gcPressure",
                    conf.get(SCALING_EVENT_INTERVAL));
            return true;
        }

        var heapUsage = evaluatedMetrics.get(ScalingMetric.HEAP_MAX_USAGE_RATIO).getAverage();
        if (heapUsage > conf.get(AutoScalerOptions.HEAP_USAGE_THRESHOLD)) {
            autoScalerEventHandler.handleEvent(
                    ctx,
                    AutoScalerEventHandler.Type.Normal,
                    "MemoryPressure",
                    String.format(HEAP_USAGE_MESSAGE, heapUsage),
                    "heapUsage",
                    conf.get(SCALING_EVENT_INTERVAL));
            return true;
        }

        return false;
    }

    @VisibleForTesting
    protected boolean scalingWouldExceedMaxResources(
            Configuration tunedConfig,
            JobTopology jobTopology,
            EvaluatedMetrics evaluatedMetrics,
            Map<JobVertexID, ScalingSummary> scalingSummaries,
            Context ctx) {
        if (scalingWouldExceedClusterResources(
                tunedConfig, evaluatedMetrics, scalingSummaries, ctx)) {
            return true;
        }
        if (scalingWouldExceedResourceQuota(tunedConfig, jobTopology, scalingSummaries, ctx)) {
            autoScalerEventHandler.handleEvent(
                    ctx,
                    AutoScalerEventHandler.Type.Warning,
                    "ResourceQuotaReached",
                    RESOURCE_QUOTA_REACHED_MESSAGE,
                    null,
                    tunedConfig.get(SCALING_EVENT_INTERVAL));
            return true;
        }
        return false;
    }

    private boolean scalingWouldExceedClusterResources(
            Configuration tunedConfig,
            EvaluatedMetrics evaluatedMetrics,
            Map<JobVertexID, ScalingSummary> scalingSummaries,
            JobAutoScalerContext<?> ctx) {

        final double taskManagerCpu = ctx.getTaskManagerCpu().orElse(0.);
        final MemorySize taskManagerMemory = MemoryTuning.getTotalMemory(tunedConfig, ctx);

        if (taskManagerCpu <= 0 || taskManagerMemory.compareTo(MemorySize.ZERO) <= 0) {
            // We can't extract the requirements, we can't make any assumptions
            return false;
        }

        var globalMetrics = evaluatedMetrics.getGlobalMetrics();
        if (!globalMetrics.containsKey(ScalingMetric.NUM_TASK_SLOTS_USED)) {
            LOG.info("JM metrics not ready yet");
            return true;
        }

        int numTaskSlotsUsed =
                (int) globalMetrics.get(ScalingMetric.NUM_TASK_SLOTS_USED).getCurrent();
        final int numTaskSlotsAfterRescale =
                ResourceCheckUtils.estimateNumTaskSlotsAfterRescale(
                        evaluatedMetrics.getVertexMetrics(), scalingSummaries, numTaskSlotsUsed);

        int taskSlotsPerTm = tunedConfig.get(TaskManagerOptions.NUM_TASK_SLOTS);

        int currentNumTms = (int) Math.ceil(numTaskSlotsUsed / (double) taskSlotsPerTm);
        int newNumTms = (int) Math.ceil(numTaskSlotsAfterRescale / (double) taskSlotsPerTm);

        return !resourceCheck.trySchedule(
                currentNumTms, newNumTms, taskManagerCpu, taskManagerMemory);
    }

    protected static boolean scalingWouldExceedResourceQuota(
            Configuration tunedConfig,
            JobTopology jobTopology,
            Map<JobVertexID, ScalingSummary> scalingSummaries,
            JobAutoScalerContext<?> ctx) {

        if (jobTopology == null || jobTopology.getSlotSharingGroupMapping().isEmpty()) {
            return false;
        }

        var cpuQuota = tunedConfig.getOptional(AutoScalerOptions.CPU_QUOTA);
        var memoryQuota = tunedConfig.getOptional(AutoScalerOptions.MEMORY_QUOTA);
        var tmMemory = MemoryTuning.getTotalMemory(tunedConfig, ctx);
        var tmCpu = ctx.getTaskManagerCpu().orElse(0.);

        if (cpuQuota.isPresent() || memoryQuota.isPresent()) {
            var currentSlotSharingGroupMaxParallelisms = new HashMap<SlotSharingGroupId, Integer>();
            var newSlotSharingGroupMaxParallelisms = new HashMap<SlotSharingGroupId, Integer>();
            for (var e : jobTopology.getSlotSharingGroupMapping().entrySet()) {
                int currentMaxParallelism =
                        e.getValue().stream()
                                .filter(scalingSummaries::containsKey)
                                .mapToInt(v -> scalingSummaries.get(v).getCurrentParallelism())
                                .max()
                                .orElse(0);
                currentSlotSharingGroupMaxParallelisms.put(e.getKey(), currentMaxParallelism);
                int newMaxParallelism =
                        e.getValue().stream()
                                .filter(scalingSummaries::containsKey)
                                .mapToInt(v -> scalingSummaries.get(v).getNewParallelism())
                                .max()
                                .orElse(0);
                newSlotSharingGroupMaxParallelisms.put(e.getKey(), newMaxParallelism);
            }

            var numSlotsPerTm = tunedConfig.get(TaskManagerOptions.NUM_TASK_SLOTS);
            var currentTotalSlots =
                    currentSlotSharingGroupMaxParallelisms.values().stream()
                            .mapToInt(Integer::intValue)
                            .sum();
            var currentNumTms = currentTotalSlots / numSlotsPerTm;
            var newTotalSlots =
                    newSlotSharingGroupMaxParallelisms.values().stream()
                            .mapToInt(Integer::intValue)
                            .sum();
            var newNumTms = newTotalSlots / numSlotsPerTm;

            if (newNumTms <= currentNumTms) {
                LOG.debug(
                        "Skipping quota check due to new resource allocation is less or equals than the current");
                return false;
            }

            if (cpuQuota.isPresent()) {
                LOG.debug("CPU resource quota is {}, checking limits", cpuQuota.get());
                double totalCPU = tmCpu * newNumTms;
                if (totalCPU > cpuQuota.get()) {
                    LOG.info("CPU resource quota reached with value: {}", totalCPU);
                    return true;
                }
            }

            if (memoryQuota.isPresent()) {
                LOG.debug("Memory resource quota is {}, checking limits", memoryQuota.get());
                long totalMemory = tmMemory.getBytes() * newNumTms;
                if (totalMemory > memoryQuota.get().getBytes()) {
                    LOG.info(
                            "Memory resource quota reached with value: {}",
                            new MemorySize(totalMemory));
                    return true;
                }
            }
        }

        return false;
    }

    private static Map<String, String> getVertexParallelismOverrides(
            Map<JobVertexID, Map<ScalingMetric, EvaluatedScalingMetric>> evaluatedMetrics,
            Map<JobVertexID, ScalingSummary> summaries) {
        var overrides = new HashMap<String, String>();
        evaluatedMetrics.forEach(
                (id, metrics) -> {
                    if (summaries.containsKey(id)) {
                        overrides.put(
                                id.toString(),
                                String.valueOf(summaries.get(id).getNewParallelism()));
                    } else {
                        overrides.put(
                                id.toString(),
                                String.valueOf(
                                        (int) metrics.get(ScalingMetric.PARALLELISM).getCurrent()));
                    }
                });
        return overrides;
    }

    private static Map<String, String> getVertexParallelismOverrides(
            ScalingConfigurations.ScalingConfiguration scalingConfiguration) {
        var overrides = new HashMap<String, String>();
        scalingConfiguration.getScaling().forEach((
                (jobVertexID, scalingInformation) -> {
                    overrides.put(
                            jobVertexID.toString(),
                            String.valueOf(scalingInformation.getParallelism()));
        }));

        return overrides;
    }

    @VisibleForTesting
    public static Map<String, String> getVertexResourceProfileOverrides(JobID jobID, ScalingConfigurations scalingConfigurations, Configuration conf) {
        return getVertexResourceProfileOverrides(jobID, scalingConfigurations, conf, Map.of());
    }

    private static Map<String, String> getVertexResourceProfileOverrides(
            JobID jobID,
            ScalingConfigurations scalingConfigurations,
            Configuration conf,
            Map<JobVertexID, ResourceProfile> currentProfiles) {
        var overrides = new HashMap<String, String>();
        scalingConfigurations.getCurrentConfiguration(jobID, periods.getOrDefault(jobID, 0)).getScaling().forEach((id, information) -> {
            var managedMemoryMB = information.getManagedMemoryMB();
            var existing = currentProfiles.get(id);
            var profile = existing != null
                    ? withManagedMemory(existing, managedMemoryMB)
                    : managedMemoryMB >= 0
                            ? getResourceProfile(conf, managedMemoryMB)
                            : getResourceProfile(conf, information.getMemoryLevel());
            overrides.put(id.toString(), profile.toString());
        } );
        return overrides;
    }

    static ResourceProfile withManagedMemory(ResourceProfile existing, double managedMemoryMiB) {
        double currentMiB = existing.getManagedMemory().getBytes() / (1024.0 * 1024.0);
        if (managedMemoryMiB == currentMiB) {
            return existing;
        }
        return ResourceProfile.newBuilder(existing)
                .setManagedMemory(MemorySize.ofMebiBytes(roundedManagedMemoryMiB(managedMemoryMiB)))
                .build();
    }


    private boolean checkIfBlockedAndTriggerScalingEvent(
            Context context,
            Map<JobVertexID, ScalingSummary> scalingSummaries,
            Configuration conf,
            Instant now) {
        var scaleEnabled = conf.get(SCALING_ENABLED);
        var isExcluded = CalendarUtils.inExcludedPeriods(conf, now);
        String message;
        if (!scaleEnabled) {
            message =
                    SCALING_SUMMARY_HEADER_SCALING_EXECUTION_DISABLED
                            + String.format(
                                    SCALING_EXECUTION_DISABLED_REASON,
                                    SCALING_ENABLED.key(),
                                    false);
        } else if (isExcluded) {
            message =
                    SCALING_SUMMARY_HEADER_SCALING_EXECUTION_DISABLED
                            + String.format(
                                    SCALING_EXECUTION_DISABLED_REASON,
                                    EXCLUDED_PERIODS.key(),
                                    conf.get(EXCLUDED_PERIODS));
        } else {
            message = SCALING_SUMMARY_HEADER_SCALING_EXECUTION_ENABLED;
        }
        autoScalerEventHandler.handleScalingEvent(
                context, scalingSummaries, message, conf.get(SCALING_EVENT_INTERVAL));

        return !scaleEnabled || isExcluded;
    }

    private static ResourceProfile getResourceProfile(Configuration conf, int memoryLevel) {
        var memory = conf.get(TaskManagerOptions.TOTAL_PROCESS_MEMORY);
        if (memory.getGibiBytes() > 3) { // 4 GB
            return ResourceProfile.newBuilder()
                    .setCpuCores(1.0)
                    .setTaskHeapMemoryMB(363)
                    .setTaskOffHeapMemoryMB(0)
                    .setManagedMemoryMB(memoryLevel == -1 ? 0 : (int) (343 * Math.pow(2, memoryLevel)))
                    .setNetworkMemoryMB(84)
                    .build();
        } else {
            return  ResourceProfile.newBuilder()
                    .setCpuCores(1.0)
                    .setTaskHeapMemoryMB(134)
                    .setTaskOffHeapMemoryMB(0)
                    .setManagedMemoryMB(memoryLevel == -1 ? 0 : (int) (158 * Math.pow(2, memoryLevel)))
                    .setNetworkMemoryMB(39)
                    .build();
        }
    }

    private static int roundedManagedMemoryMiB(double managedMemoryMiB) {
        return (int) Math.ceil(Math.max(0.0, managedMemoryMiB));
    }

    private static ResourceProfile getResourceProfile(Configuration conf, double managedMemoryMB) {
        var memory = conf.get(TaskManagerOptions.TOTAL_PROCESS_MEMORY);
        int roundedManagedMemoryMB = roundedManagedMemoryMiB(managedMemoryMB);
        if (memory.getGibiBytes() > 3) { // 4 GB
            return ResourceProfile.newBuilder()
                    .setCpuCores(1.0)
                    .setTaskHeapMemoryMB(363)
                    .setTaskOffHeapMemoryMB(0)
                    .setManagedMemoryMB(roundedManagedMemoryMB)
                    .setNetworkMemoryMB(84)
                    .build();
        } else {
            return  ResourceProfile.newBuilder()
                    .setCpuCores(1.0)
                    .setTaskHeapMemoryMB(134)
                    .setTaskOffHeapMemoryMB(0)
                    .setManagedMemoryMB(roundedManagedMemoryMB)
                    .setNetworkMemoryMB(39)
                    .build();
        }
    }

    /**
     * Original Justin scaling policy (fallback when A4S is disabled).
     */
    private void policy(Context context, ScalingConfigurations.ScalingConfiguration scaling, Configuration conf) {
        LOG.info("Justin: Applying Justin scaling policy for job {}", context.getJobID());
        scaling.getScaling().forEach((id, information) -> {
            var previousInformation =
                    scalingConfigurations.getPreviousScalingInformation(
                            context.getJobID(),
                            id,
                            periods.getOrDefault(context.getJobID(), 0));
            if (information.getAvgCacheHitRate() == 0.0) { // Stateless
                information.setMemoryLevel(-1);
            } else {
                if (previousInformation != null) {
                    if ( previousInformation.getParallelism() != information.getParallelism()) {
                        if (previousInformation.isVerticalScaling()) { // Previous decision was elastic scaling
                            LOG.info("Justin: Previous decision was elastic scaling");
                            if (((information.getAvgCacheHitRate() - previousInformation.getAvgCacheHitRate() > conf.get(IMPROVED_CACHE_HIT_RATE_THRESHOLD))
                                    || information.getAvgStateLatency() < previousInformation.getAvgStateLatency()) ) { // We see an improvement from vertical scaling

                                LOG.info("Justin: We see an improvement from vertical scaling -> {} {}, {} {}"
                                        , information.getAvgCacheHitRate()
                                        , previousInformation.getAvgCacheHitRate()
                                        , information.getAvgStateLatency()
                                        , previousInformation.getAvgStateLatency());
                                if (information.getAvgThroughput() > previousInformation.getAvgThroughput() * (1.0 + conf.get(MIN_IMPROVED_THROUGHPUT))
                                    && information.getAvgCacheHitRate() < conf.get(MAX_CACHE_HIT_RATE_THRESHOLD)) { // Improved Tput and cache hit ratio below max thold
                                    LOG.info("Justin: Improved Tput and cache hit ratio below max thold -> {} > {} "
                                            , information.getAvgThroughput()
                                            , previousInformation.getAvgThroughput() * (1.0 + conf.get(MIN_IMPROVED_THROUGHPUT)));
                                    if (previousInformation.getMemoryLevel()+1 < ScalingConfigurations.MAX_MEMORY_LEVEL) { // Can scale up
                                        LOG.info("Justin: Cant scale up");
                                        information.setParallelism(previousInformation.getParallelism());
                                        information.setMemoryLevel(previousInformation.getMemoryLevel()+1);
                                        information.setVerticalScaling(true);
                                    } else { // Max level
                                        information.setMemoryLevel(previousInformation.getMemoryLevel());
                                        information.setHorizontalScaling(true);
                                    }

                                } else { // Improvement not enough to increase tput
                                    LOG.info("Justin: Improvement not enough to increase tput");
                                    information.setMemoryLevel(previousInformation.getMemoryLevel());
                                    information.setHorizontalScaling(true);
                                }
                            } else { // We see no an improvement from vertical scaling, rollback
                                LOG.info("Justin: We see no an improvement from vertical scaling, rollback");
                                information.setMemoryLevel(previousInformation.getMemoryLevel()-1);
                                information.setStopVerticalScaling(true);
                                information.setHorizontalScaling(true);
                            }
                        } else {
                            LOG.info("Justin: No previous vertical decision");
                            if (((information.getAvgCacheHitRate() < conf.get(MIN_CACHE_HIT_RATE_THRESHOLD))
                                    || information.getAvgStateLatency() > conf.get(STATE_ACCESS_LATENCY_THRESHOLD))
                              && previousInformation.getMemoryLevel()+1 < ScalingConfigurations.MAX_MEMORY_LEVEL) {
                                LOG.info("Justin: indicators show that we should scale up");
                                information.setParallelism(previousInformation.getParallelism());
                                information.setMemoryLevel(previousInformation.getMemoryLevel()+1);
                                information.setVerticalScaling(true);

                            } else {
                                information.setHorizontalScaling(true);
                                information.setMemoryLevel(previousInformation.getMemoryLevel());
                            }
                        }
                    }
                } else { // First decision
                    LOG.info("Making first scaling decision for job {}", context.getJobID());
                    if (information.getParallelism() != 1) { // Scale out decision
                        if (information.getAvgCacheHitRate() < conf.get(MIN_CACHE_HIT_RATE_THRESHOLD)
                                || information.getAvgStateLatency() > conf.get(STATE_ACCESS_LATENCY_THRESHOLD)) {
                            information.setParallelism(1);
                            information.setMemoryLevel(1);
                            information.setVerticalScaling(true);
                        } else {
                            information.setHorizontalScaling(true);
                        }
                    }
                }
            }
        });
    }

    public static void scalingTriggered(JobID jobID) {
        var newPeriod = periods.getOrDefault(jobID, 0) + 1;
        periods.put(jobID, newPeriod);
        LOG.info("Incrementing scaling period for job {}. New period: {}",
                jobID,
                newPeriod);
    }
}
