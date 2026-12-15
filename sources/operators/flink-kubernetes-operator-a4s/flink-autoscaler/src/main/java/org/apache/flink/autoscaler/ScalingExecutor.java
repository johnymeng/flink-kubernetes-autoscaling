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
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.a4s.A4S;
import org.apache.flink.autoscaler.a4s.Flink118A4sAdapter;
import org.apache.flink.autoscaler.a4s.FlinkThroughputWindows;
import org.apache.flink.autoscaler.a4s.FlinkWritePressureObserver;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.event.AutoScalerEventHandler;
import org.apache.flink.autoscaler.metrics.EvaluatedMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedScalingMetric;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.autoscaler.resources.NoopResourceCheck;
import org.apache.flink.autoscaler.resources.ResourceCheck;
import org.apache.flink.autoscaler.state.A4sScalingIntent;
import org.apache.flink.autoscaler.state.AutoScalerStateStore;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.tuning.ConfigChanges;
import org.apache.flink.autoscaler.tuning.MemoryTuning;
import org.apache.flink.autoscaler.utils.CalendarUtils;
import org.apache.flink.autoscaler.utils.ResourceCheckUtils;
import org.apache.flink.autoscaler.utils.justin.JustinResourceRequirementsBody;
import org.apache.flink.autoscaler.utils.justin.JustinResourceRequirementsHeaders;
import org.apache.flink.autoscaler.utils.justin.JustinVertexResourceRequirements;
import org.apache.flink.autoscaler.utils.justin.ResourceProfileParser;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.instance.SlotSharingGroupId;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsHeaders;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsInfo;

import io.a4s.api.ScalingPlan;
import lombok.Value;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.flink.autoscaler.config.AutoScalerOptions.A4S_CONDITIONAL_JUSTIN_ENABLED;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.A4S_ENABLED;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.A4S_MANAGED_MEMORY_OVERRIDE_ENABLED;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.A4S_MANAGED_MEMORY_OVERRIDE_MB;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.A4S_MEMORY_BASE_MB;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.EXCLUDED_PERIODS;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.FLINK_CLIENT_TIMEOUT;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.IMPROVED_CACHE_HIT_RATE_THRESHOLD;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.JUSTIN_ENABLED;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.MAX_CACHE_HIT_RATE_THRESHOLD;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.MIN_CACHE_HIT_RATE_THRESHOLD;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.MIN_IMPROVED_THROUGHPUT;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.SCALING_ENABLED;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.SCALING_EVENT_INTERVAL;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.STATE_ACCESS_LATENCY_THRESHOLD;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.VERTEX_EXCLUDE_IDS;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.usesStandaloneA4s;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_EXECUTION_DISABLED_REASON;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_SUMMARY_HEADER_SCALING_EXECUTION_DISABLED;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_SUMMARY_HEADER_SCALING_EXECUTION_ENABLED;
import static org.apache.flink.autoscaler.metrics.ScalingHistoryUtils.addToScalingHistoryAndStore;
import static org.apache.flink.autoscaler.metrics.ScalingMetric.EXPECTED_PROCESSING_RATE;
import static org.apache.flink.autoscaler.metrics.ScalingMetric.PARALLELISM;
import static org.apache.flink.autoscaler.metrics.ScalingMetric.SCALE_DOWN_RATE_THRESHOLD;
import static org.apache.flink.autoscaler.metrics.ScalingMetric.SCALE_UP_RATE_THRESHOLD;
import static org.apache.flink.autoscaler.metrics.ScalingMetric.TRUE_PROCESSING_RATE;

/** Class responsible for executing scaling decisions. */
public class ScalingExecutor<KEY, Context extends JobAutoScalerContext<KEY>> {

    private final FlinkWritePressureObserver writePressureObserver = new FlinkWritePressureObserver();
    private final Map<KEY, FlinkThroughputWindows> throughputWindows = new ConcurrentHashMap<>();

    public static final String GC_PRESSURE_MESSAGE =
            "GC Pressure %s is above the allowed limit for scaling operations. Please adjust the available memory manually.";

    public static final String HEAP_USAGE_MESSAGE =
            "Heap Usage %s is above the allowed limit for scaling operations. Please adjust the available memory manually.";

    public static final String RESOURCE_QUOTA_REACHED_MESSAGE =
            "Resource usage is above the allowed limit for scaling operations. Please adjust the resource quota manually.";

    private static final Logger LOG = LoggerFactory.getLogger(ScalingExecutor.class);

    private final JobVertexScaler<KEY, Context> jobVertexScaler;
    private final AutoScalerEventHandler<KEY, Context> autoScalerEventHandler;
    private final AutoScalerStateStore<KEY, Context> autoScalerStateStore;
    private final ResourceCheck resourceCheck;

    private final ScalingConfigurations scalingConfigurations;
    private final Flink118A4sAdapter a4s = new Flink118A4sAdapter();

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
        return scaleResource(
                context,
                evaluatedMetrics,
                scalingHistory,
                scalingTracking,
                now,
                jobTopology,
                delayedScaleDown,
                null);
    }

    boolean scaleResource(
            Context context,
            EvaluatedMetrics evaluatedMetrics,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> scalingHistory,
            ScalingTracking scalingTracking,
            Instant now,
            JobTopology jobTopology,
            DelayedScaleDown delayedScaleDown,
            @Nullable Map<JobVertexID, JustinVertexResourceRequirements> currentLayout)
            throws Exception {
        var conf = context.getConfiguration();
        if (isJobUnderMemoryPressure(context, evaluatedMetrics.getGlobalMetrics())) {
            LOG.info("Skipping scaling due to memory pressure");
            return false;
        }

        boolean justinEnabled = conf.get(JUSTIN_ENABLED);
        boolean a4sEnabled = justinEnabled && conf.get(A4S_ENABLED);
        boolean standaloneA4s = usesStandaloneA4s(conf);
        boolean conditionalJustin = standaloneA4s && conf.get(A4S_CONDITIONAL_JUSTIN_ENABLED);
        String configurationFingerprint =
                conditionalJustin ? A4sScalingIntent.fingerprint(conf) : null;

        var restartTime = scalingTracking.getMaxRestartTimeOrDefault(conf);
        var scalingSummaries =
                new HashMap<>(
                        computeScalingSummary(
                                context,
                                evaluatedMetrics,
                                scalingHistory,
                                restartTime,
                                jobTopology,
                                delayedScaleDown));

        Map<JobVertexID, ResourceProfile> a4sProfiles = new HashMap<>();
        boolean memoryChanged = false;
        boolean statefulRescaleAvailable = !conditionalJustin;
        String executionToken = null;
        RuntimeObservation runtime = null;
        Map<JobVertexID, JustinVertexResourceRequirements> a4sRequirements = null;
        ScalingPlan plan = null;
        long evaluationStart = System.nanoTime();
        if (a4sEnabled && !standaloneA4s) {
            var conversion = Flink118A4sAdapter.managedCacheConversion(conf);
            var decisions =
                    conversion == null
                            ? Map.<JobVertexID, A4S.Decision>of()
                            : new A4S(jobTopology, evaluatedMetrics, scalingSummaries)
                                    .makeDecision(conf);
            if (!decisions.isEmpty() || !scalingSummaries.isEmpty()) {
                var currentRequirements =
                        currentLayout == null ? readResourceRequirements(context) : currentLayout;
                var excluded = conf.get(VERTEX_EXCLUDE_IDS);
                for (var entry : evaluatedMetrics.getVertexMetrics().entrySet()) {
                    var id = entry.getKey();
                    var metrics = entry.getValue();
                    var currentProfile = appliedProfile(currentRequirements.get(id));
                    if (currentProfile == null) {
                        LOG.warn(
                                "A4S: Deferring rescale because the applied resource profile for vertex {} cannot be preserved",
                                id);
                        return false;
                    }
                    var profile = currentProfile;
                    var decision = decisions.get(id);
                    if (decision != null
                            && !excluded.contains(id.toHexString())
                            && Flink118A4sAdapter.ownsManagedCache(
                                    jobTopology,
                                    id,
                                    currentProfile,
                                    evaluatedMetrics.getObservedBlockCacheCapacities().get(id),
                                    conversion)) {
                        int currentParallelism = (int) metrics.get(PARALLELISM).getCurrent();
                        int targetParallelism = decision.getParallelism();
                        if (currentParallelism == targetParallelism) {
                            scalingSummaries.remove(id);
                        } else {
                            metrics.put(
                                    EXPECTED_PROCESSING_RATE,
                                    EvaluatedScalingMetric.of(
                                            evaluatedMetrics
                                                    .getMemoryParallelismCurves()
                                                    .get(id)
                                                    .getTargetThroughput()));
                            scalingSummaries.put(
                                    id,
                                    new ScalingSummary(
                                            currentParallelism, targetParallelism, metrics));
                        }
                        // The legacy MPC already returns a per-task cache size. Convert its
                        // byte domain once, without applying another parallelism divisor.
                        long managedBytes =
                                conf.get(A4S_MANAGED_MEMORY_OVERRIDE_ENABLED)
                                        ? MemorySize.ofMebiBytes(
                                                        conf.get(A4S_MANAGED_MEMORY_OVERRIDE_MB))
                                                .getBytes()
                                        : Math.addExact(
                                                conversion.managedBytesForCache(
                                                        Flink118A4sAdapter.mibToBytesRoundedUp(
                                                                decision.getMemoryMB())),
                                                Flink118A4sAdapter.mibToBytesRoundedUp(
                                                        conf.get(A4S_MEMORY_BASE_MB)));
                        if (managedBytes <= 0) {
                            throw new IllegalArgumentException(
                                    "Invalid A4S managed memory: " + managedBytes);
                        }
                        profile =
                                ResourceProfile.newBuilder(currentProfile)
                                        .setManagedMemory(new MemorySize(managedBytes))
                                        .build();
                    }
                    // Vertices without a usable A4S decision retain their deployed resources.
                    a4sProfiles.put(id, profile);
                    memoryChanged |= !profile.equals(currentProfile);
                }
            }
        } else if (standaloneA4s) {
            if (evaluatedMetrics.getWindowEnd() == null
                    || (scalingSummaries.isEmpty()
                            && evaluatedMetrics.getMissRateCurves().isEmpty())) {
                return false;
            }
            runtime = readRuntimeObservation(context, evaluatedMetrics, jobTopology);
            if (conditionalJustin) {
                var requirements = readConditionalRequirements(context);
                statefulRescaleAvailable = requirements.hasStatefulRescaleSupport();
                executionToken =
                        requirements
                                .executionToken()
                                .filter(token -> !token.isBlank())
                                .orElse(null);
                if (executionToken == null) {
                    LOG.info("A4S deferred until Flink supplies an execution token");
                    return false;
                }
                a4sRequirements =
                        requirements
                                .asJustinResourceRequirements()
                                .orElseThrow()
                                .getJobVertexParallelisms();
            } else {
                a4sRequirements = readResourceRequirements(context);
            }
            var profiles = appliedProfiles(a4sRequirements, jobTopology);
            if (runtime == null
                    || profiles == null
                    || (!conditionalJustin
                            && !previousOverridesApplied(context, jobTopology, profiles))) {
                LOG.info("A4S deferred pending a stable generation and confirmed applied profiles");
                return false;
            }
            try {
                var request =
                        a4s.request(
                                context.getJobID().toString(),
                                runtime.getGeneration(),
                                now,
                                jobTopology,
                                evaluatedMetrics,
                                scalingSummaries,
                                profiles,
                                conf,
                                statefulRescaleAvailable,
                                runtime.getTaskPlacements());
                if (conf.get(AutoScalerOptions.A4S_THROUGHPUT_CALIBRATION_ENABLED)) {
                    var windows = throughputWindows.getOrDefault(
                            context.getJobKey(), new FlinkThroughputWindows());
                    request = windows.attach(request, profiles, runtime.getTaskAttempts(),
                            conf.get(AutoScalerOptions.A4S_THROUGHPUT_CALIBRATION_WINDOW),
                            conf.get(AutoScalerOptions.A4S_THROUGHPUT_CALIBRATION_WEIGHT));
                }
                try {
                    plan = a4s.evaluate(conf, request);
                } finally {
                    try {
                        a4s.record(conf, request, plan);
                    } catch (IOException e) {
                        LOG.warn("A4S snapshot recording failed", e);
                    }
                }
                writePressureObserver.observe(context, request, plan);
                if (plan.action != ScalingPlan.Action.RESCALE) {
                    LOG.debug(
                            "A4S held job {} with outcome {} ({})",
                            request.snapshot.jobId,
                            plan.action,
                            plan.rationale);
                    return false;
                }
                if (!a4s.accepts(
                        request, plan, now.plusNanos(System.nanoTime() - evaluationStart))) {
                    LOG.warn("A4S recommendation failed snapshot or resource validation");
                    return false;
                }
                LOG.info(
                        "A4S evaluated job {} snapshot {} generation {} decision {}",
                        plan.jobId,
                        plan.snapshotId,
                        plan.executionGeneration,
                        plan.decisionId);
                for (var operator : request.snapshot.operators) {
                    var id = JobVertexID.fromHexString(operator.operatorId);
                    var metrics = evaluatedMetrics.getVertexMetrics().get(id);
                    var current = profiles.get(id);
                    var target = plan.operators.get(operator.operatorId).target;
                    if (target.parallelism == operator.current.parallelism) {
                        scalingSummaries.remove(id);
                    } else if (operator.cacheSensitive) {
                        metrics.put(
                                EXPECTED_PROCESSING_RATE,
                                EvaluatedScalingMetric.of(operator.targetRecordsPerSecond));
                        scalingSummaries.put(
                                id,
                                new ScalingSummary(
                                        operator.current.parallelism, target.parallelism, metrics));
                    }
                    var profile = current;
                    if (target.managedMemoryPerTaskBytes != current.getManagedMemory().getBytes()) {
                        profile =
                                ResourceProfile.newBuilder(current)
                                        .setManagedMemory(
                                                new MemorySize(target.managedMemoryPerTaskBytes))
                                        .build();
                    }
                    a4sProfiles.put(id, profile);
                    memoryChanged |= !profile.equals(current);
                }
            } catch (IOException | IllegalArgumentException | ArithmeticException e) {
                LOG.warn("A4S evaluation failed. Holding the current configuration.", e);
                return false;
            }
        }

        if (scalingSummaries.isEmpty() && !memoryChanged) {
            LOG.info("Job resources already match the scaling recommendation.");
            return false;
        }

        updateRecommendedParallelism(evaluatedMetrics.getVertexMetrics(), scalingSummaries);

        if (checkIfBlockedAndTriggerScalingEvent(context, scalingSummaries, conf, now)) {
            return false;
        }

        // A4S changes vertex slot profiles through Justin. Deployment-wide memory tuning
        // creates an upgrade alongside the slot overrides and can discard job state.
        var configOverrides =
                standaloneA4s
                        ? new ConfigChanges()
                        : MemoryTuning.tuneTaskManagerMemory(
                                context,
                                evaluatedMetrics,
                                jobTopology,
                                scalingSummaries,
                                autoScalerEventHandler);

        var memoryTuningEnabled =
                !standaloneA4s && conf.get(AutoScalerOptions.MEMORY_TUNING_ENABLED);
        if (scalingWouldExceedMaxResources(
                memoryTuningEnabled ? configOverrides.newConfigWithOverrides(conf) : conf,
                jobTopology,
                evaluatedMetrics,
                scalingSummaries,
                context)) {
            return false;
        }

        var parallelismOverrides =
                getVertexParallelismOverrides(
                        evaluatedMetrics.getVertexMetrics(), scalingSummaries);
        Map<String, String> profileOverrides = Map.of();
        if (a4sEnabled) {
            profileOverrides =
                    a4sProfiles.entrySet().stream()
                            .collect(
                                    Collectors.toMap(
                                            e -> e.getKey().toString(),
                                            e -> e.getValue().toString()));
        } else if (justinEnabled) {
            var currentScalingConf =
                    scalingConfigurations.setCurrentConfiguration(
                            context.getJobID(),
                            evaluatedMetrics.getVertexMetrics(),
                            scalingSummaries,
                            periods.getOrDefault(context.getJobID(), 0));

            policy(context, currentScalingConf, conf);

            LOG.info(scalingConfigurations.toString());

            var profiles = getJustinResourceProfiles(context, currentScalingConf);
            if (profiles.isEmpty()) {
                return false;
            }
            profileOverrides = profiles.get();
            parallelismOverrides = getVertexParallelismOverrides(currentScalingConf);
        }

        if (plan != null
                && !runtimeStillMatches(
                        context,
                        evaluatedMetrics,
                        jobTopology,
                        runtime,
                        a4sRequirements,
                        executionToken,
                        now,
                        evaluationStart,
                        plan.expiresAtMillis)) {
            LOG.info("A4S recommendation expired or the runtime changed during evaluation");
            return false;
        }

        if (conditionalJustin) {
            var lowerBounds = new HashMap<String, Integer>();
            for (var entry : parallelismOverrides.entrySet()) {
                var current = a4sRequirements.get(JobVertexID.fromHexString(entry.getKey()));
                if (current == null) {
                    return false;
                }
                lowerBounds.put(
                        entry.getKey(),
                        Math.min(
                                Integer.parseInt(entry.getValue()),
                                current.getParallelism().getLowerBound()));
            }
            autoScalerStateStore.storeA4sScalingIntent(
                    context,
                    new A4sScalingIntent(
                            context.getJobID().toString(),
                            executionToken,
                            plan.expiresAtMillis,
                            configurationFingerprint,
                            parallelismOverrides,
                            profileOverrides,
                            lowerBounds));
        }

        addToScalingHistoryAndStore(
                autoScalerStateStore, context, scalingHistory, now, scalingSummaries);
        scalingTracking.addScalingRecord(now, new ScalingRecord());
        autoScalerStateStore.storeScalingTracking(context, scalingTracking);
        if (!conditionalJustin) {
            autoScalerStateStore.storeParallelismOverrides(context, parallelismOverrides);
            if (justinEnabled) {
                autoScalerStateStore.storeResourceProfileOverrides(context, profileOverrides);
            }
        }
        autoScalerStateStore.storeConfigChanges(context, configOverrides);

        // Try to clear all delayed scale down requests after scaling.
        delayedScaleDown.clearAll();

        return true;
    }

    /** The execution identity and the TaskManager placement observed in the same REST reads. */
    @Value
    static class RuntimeObservation {
        String generation;
        Map<JobVertexID, Map<String, String>> taskPlacements;
        Map<JobVertexID, Map<Integer, String>> taskAttempts;

        RuntimeObservation(String generation, Map<JobVertexID, Map<String, String>> taskPlacements) {
            this(generation, taskPlacements, Map.of());
        }

        RuntimeObservation(
                String generation,
                Map<JobVertexID, Map<String, String>> taskPlacements,
                Map<JobVertexID, Map<Integer, String>> taskAttempts) {
            this.generation = generation;
            this.taskPlacements = taskPlacements;
            this.taskAttempts = taskAttempts;
        }
    }

    Map<JobVertexID, Map<Integer, FlinkThroughputWindows.TaskCounter>> readThroughputCounters(
            Context context, Set<JobVertexID> vertices) throws InterruptedException {
        boolean nativeCounters =
                context.getConfiguration().get(AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED);
        var requests = new HashMap<JobVertexID, CompletableFuture<JobVertexDetailsInfo>>();
        try (var client = context.getRestClusterClient()) {
            for (var vertex : vertices) {
                requests.put(
                        vertex,
                        queryVertexDetails(client, context.getJobID(), vertex, nativeCounters));
            }
            CompletableFuture.allOf(requests.values().toArray(new CompletableFuture<?>[0]))
                    .get(context.getConfiguration().get(FLINK_CLIENT_TIMEOUT).toMillis(), TimeUnit.MILLISECONDS);
            var replies = new HashMap<JobVertexID, JobVertexDetailsInfo>();
            requests.forEach((vertex, future) -> replies.put(vertex, future.join()));
            return FlinkThroughputWindows.counters(replies, nativeCounters);
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            LOG.debug("A4S throughput counters unavailable for job {}", context.getJobID(), e);
            return Map.of();
        }
    }

    void observeThroughput(
            Context context,
            long sampledAtMillis,
            Map<JobVertexID, Map<Integer, FlinkThroughputWindows.TaskCounter>> counters,
            JobTopology topology,
            Map<JobVertexID, JustinVertexResourceRequirements> before,
            Map<JobVertexID, JustinVertexResourceRequirements> after,
            Map<JobVertexID, Long> backlogs) {
        var configuration = context.getConfiguration();
        var window = configuration.get(AutoScalerOptions.A4S_THROUGHPUT_CALIBRATION_WINDOW);
        var weight = configuration.get(AutoScalerOptions.A4S_THROUGHPUT_CALIBRATION_WEIGHT);
        if (window.toMillis() <= 0 || !Double.isFinite(weight) || weight < 0 || weight > 1) {
            throw new IllegalArgumentException("Invalid A4S throughput calibration window or weight");
        }
        var profiles = sameRequirements(before, after) ? appliedProfiles(after, topology) : null;
        if (profiles == null || counters.isEmpty()) {
            clearThroughputWindows(context.getJobKey());
            return;
        }
        throughputWindows
                .computeIfAbsent(context.getJobKey(), id -> new FlinkThroughputWindows())
                .observe(
                        context.getJobID().toString(),
                        sampledAtMillis,
                        counters,
                        profiles,
                        backlogs,
                        window,
                        configuration.get(AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED));
    }

    void clearThroughputWindows(KEY jobKey) {
        throughputWindows.remove(jobKey);
    }

    private static CompletableFuture<JobVertexDetailsInfo> queryVertexDetails(
            RestClusterClient<?> client, JobID job, JobVertexID vertex, boolean includeCounterSamples)
            throws IOException {
        var headers = JobVertexDetailsHeaders.getInstance();
        var parameters = headers.getUnresolvedMessageParameters();
        parameters.jobPathParameter.resolve(job);
        parameters.jobVertexIdPathParameter.resolve(vertex);
        if (includeCounterSamples) {
            parameters.taskCounterSampleParameter.resolve(List.of(true));
        }
        return client.sendRequest(headers, parameters, EmptyRequestBody.getInstance());
    }

    @VisibleForTesting
    RuntimeObservation readRuntimeObservation(
            Context context, EvaluatedMetrics evaluated, JobTopology topology) throws Exception {
        if (evaluated.getJobRunningSince() == null || evaluated.getWindowStart() == null) {
            return null;
        }
        Duration timeout = context.getConfiguration().get(FLINK_CLIENT_TIMEOUT);
        long deadline = System.nanoTime() + timeout.toNanos();
        try (var client = context.getRestClusterClient()) {
            var job =
                    client.getJobDetails(context.getJobID())
                            .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (!context.getJobID().equals(job.getJobId())
                    || job.getJobStatus() != JobStatus.RUNNING
                    || !Objects.equals(
                            job.getTimestamps().get(JobStatus.RUNNING),
                            evaluated.getJobRunningSince().toEpochMilli())
                    || job.getJobVertexInfos().size() != topology.getVertexInfos().size()) {
                return null;
            }
            var identity = new TreeMap<String, String>();
            var pending = new HashMap<JobVertexID, CompletableFuture<JobVertexDetailsInfo>>();
            for (var vertex : job.getJobVertexInfos()) {
                var id = vertex.getJobVertexID();
                var live = topology.get(id);
                if (live == null
                        || live.getParallelism() != vertex.getParallelism()
                        || live.isFinished()
                                != (vertex.getExecutionState() == ExecutionState.FINISHED)
                        || (!live.isFinished()
                                && vertex.getTasksPerState().getOrDefault(ExecutionState.RUNNING, 0)
                                        != live.getParallelism())) {
                    return null;
                }
                identity.put(
                        id.toHexString(),
                        vertex.getParallelism()
                                + "/"
                                + vertex.getExecutionState()
                                + "/"
                                + vertex.getStartTime());
                if (!live.isFinished()) {
                    pending.put(id, queryVertexDetails(client, context.getJobID(), id, false));
                }
            }
            CompletableFuture.allOf(pending.values().toArray(new CompletableFuture<?>[0]))
                    .get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            long windowStart = evaluated.getWindowStart().toEpochMilli();
            var placements = new HashMap<JobVertexID, Map<String, String>>();
            var taskAttempts = new HashMap<JobVertexID, Map<Integer, String>>();
            for (var entry : pending.entrySet()) {
                var id = entry.getKey();
                int parallelism = topology.get(id).getParallelism();
                var subtasks = entry.getValue().join().getSubtasks();
                var attempts = new TreeMap<Integer, String>();
                var taskPlacement = new HashMap<String, String>();
                for (var task : subtasks) {
                    int index = task.getSubtaskIndex();
                    if (index < 0
                            || index >= parallelism
                            || task.getStatus() != ExecutionState.RUNNING
                            || task.getAttempt() < 0
                            || task.getStartTime() <= 0
                            || task.getStartTime() > windowStart
                            || task.getTaskmanagerId().isBlank()
                            || "(unassigned)".equals(task.getTaskmanagerId())
                            || !task.getOtherConcurrentAttempts().isEmpty()
                            || attempts.putIfAbsent(
                                            index,
                                            FlinkThroughputWindows.attemptIdentity(task))
                                    != null) {
                        return null;
                    }
                    taskPlacement.put(Integer.toString(index), task.getTaskmanagerId());
                }
                if (attempts.size() != parallelism) {
                    return null;
                }
                identity.computeIfPresent(
                        id.toHexString(), (key, vertex) -> vertex + "/" + attempts);
                placements.put(id, Map.copyOf(taskPlacement));
                taskAttempts.put(id, Map.copyOf(attempts));
            }
            String key =
                    job.getJobId()
                            + "/"
                            + job.getStartTime()
                            + "/"
                            + evaluated.getJobRunningSince()
                            + "/"
                            + identity;
            return new RuntimeObservation(
                    UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString(),
                    Map.copyOf(placements),
                    Map.copyOf(taskAttempts));
        }
    }

    private static Map<JobVertexID, ResourceProfile> appliedProfiles(
            Map<JobVertexID, JustinVertexResourceRequirements> requirements, JobTopology topology) {
        if (!requirements.keySet().equals(topology.getVertexInfos().keySet())) {
            return null;
        }
        var profiles = new HashMap<JobVertexID, ResourceProfile>();
        for (var entry : requirements.entrySet()) {
            var id = entry.getKey();
            var profile = entry.getValue().getAppliedResourceProfile();
            if (profile == null
                    || profile.equals(ResourceProfile.UNKNOWN)
                    || profile.equals(ResourceProfile.ANY)
                    || !profile.equals(ResourceProfileParser.parse(profile.toString()))) {
                return null;
            }
            profiles.put(id, profile);
        }
        return profiles;
    }

    private boolean previousOverridesApplied(
            Context context, JobTopology topology, Map<JobVertexID, ResourceProfile> profiles)
            throws Exception {
        for (var entry : autoScalerStateStore.getParallelismOverrides(context).entrySet()) {
            var vertex = topology.get(JobVertexID.fromHexString(entry.getKey()));
            if (vertex == null || vertex.getParallelism() != Integer.parseInt(entry.getValue())) {
                return false;
            }
        }
        for (var entry : autoScalerStateStore.getResourceProfileOverrides(context).entrySet()) {
            var profile = profiles.get(JobVertexID.fromHexString(entry.getKey()));
            if (!Objects.equals(profile, ResourceProfileParser.parse(entry.getValue()))) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameRequirements(
            Map<JobVertexID, JustinVertexResourceRequirements> before,
            Map<JobVertexID, JustinVertexResourceRequirements> after) {
        if (!before.equals(after)) {
            return false;
        }
        return before.entrySet().stream()
                .allMatch(
                        entry ->
                                Objects.equals(
                                        entry.getValue().getAppliedResourceProfile(),
                                        after.get(entry.getKey()).getAppliedResourceProfile()));
    }

    private boolean runtimeStillMatches(
            Context context,
            EvaluatedMetrics evaluated,
            JobTopology topology,
            RuntimeObservation runtime,
            Map<JobVertexID, JustinVertexResourceRequirements> requirements,
            @Nullable String executionToken,
            Instant evaluationTime,
            long evaluationStart,
            long expiresAtMillis)
            throws Exception {
        if (!Objects.equals(runtime, readRuntimeObservation(context, evaluated, topology))) {
            return false;
        }
        Map<JobVertexID, JustinVertexResourceRequirements> current;
        if (executionToken != null) {
            var response = readConditionalRequirements(context);
            if (!executionToken.equals(response.executionToken().orElse(null))
                    || !response.hasStatefulRescaleSupport()) {
                return false;
            }
            current =
                    response.asJustinResourceRequirements()
                            .orElseThrow()
                            .getJobVertexParallelisms();
        } else {
            current = readResourceRequirements(context);
        }
        return sameRequirements(requirements, current)
                && evaluationTime.plusNanos(System.nanoTime() - evaluationStart).toEpochMilli()
                        <= expiresAtMillis;
    }

    @VisibleForTesting
    JustinResourceRequirementsBody readConditionalRequirements(Context context) throws Exception {
        return readAppliedRequirements(context, true, false);
    }

    @VisibleForTesting
    Map<JobVertexID, JustinVertexResourceRequirements> readResourceRequirements(Context context)
            throws Exception {
        return readResourceRequirements(context, false);
    }

    private Map<JobVertexID, JustinVertexResourceRequirements> readResourceRequirements(
            Context context, boolean includeDefaultSlot) throws Exception {
        return readAppliedRequirements(context, false, includeDefaultSlot)
                .asJustinResourceRequirements()
                .orElseThrow()
                .getJobVertexParallelisms();
    }

    private JustinResourceRequirementsBody readAppliedRequirements(
            Context context, boolean includeToken, boolean includeDefaultSlot) throws Exception {
        try (var client = context.getRestClusterClient()) {
            return JustinResourceRequirementsHeaders.INSTANCE.readAppliedRequirements(
                    client,
                    context.getJobID(),
                    context.getConfiguration().get(FLINK_CLIENT_TIMEOUT),
                    includeToken,
                    includeDefaultSlot);
        }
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
        var conf = ctx.getConfiguration();
        boolean legacyA4s =
                conf.get(JUSTIN_ENABLED) && conf.get(A4S_ENABLED) && !usesStandaloneA4s(conf);
        if (legacyA4s
                ? scalingWouldExceedLegacyA4sQuota(tunedConfig, jobTopology, scalingSummaries, ctx)
                : scalingWouldExceedResourceQuota(
                        tunedConfig, jobTopology, scalingSummaries, ctx)) {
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

    private static boolean scalingWouldExceedLegacyA4sQuota(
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

    protected static boolean scalingWouldExceedResourceQuota(
            Configuration tunedConfig,
            JobTopology jobTopology,
            Map<JobVertexID, ScalingSummary> scalingSummaries,
            JobAutoScalerContext<?> ctx) {

        var cpuQuota = tunedConfig.getOptional(AutoScalerOptions.CPU_QUOTA);
        var memoryQuota = tunedConfig.getOptional(AutoScalerOptions.MEMORY_QUOTA);
        if (jobTopology == null || cpuQuota.isEmpty() && memoryQuota.isEmpty()) {
            return false;
        }

        var currentConfig = ctx.getConfiguration();
        long currentTaskManagers =
                requiredTaskManagers(
                        jobTopology,
                        Map.of(),
                        currentConfig.get(TaskManagerOptions.NUM_TASK_SLOTS));
        long targetTaskManagers =
                requiredTaskManagers(
                        jobTopology,
                        scalingSummaries,
                        tunedConfig.get(TaskManagerOptions.NUM_TASK_SLOTS));
        boolean addsTaskManagers = targetTaskManagers > currentTaskManagers;

        if (addsTaskManagers
                && cpuQuota.isPresent()
                && cpuQuota.get() != Double.POSITIVE_INFINITY) {
            double workerCores = ctx.getTaskManagerCpu().orElse(0.);
            double limit = cpuQuota.get();
            if (!Double.isFinite(workerCores) || workerCores <= 0 || !Double.isFinite(limit)) {
                LOG.info("Could not verify the CPU quota for the proposed TaskManagers");
                return true;
            }
            var targetCores =
                    BigDecimal.valueOf(workerCores)
                            .multiply(BigDecimal.valueOf(targetTaskManagers));
            if (targetCores.compareTo(BigDecimal.valueOf(limit)) > 0) {
                LOG.info("CPU resource quota reached with requested cores {}", targetCores);
                return true;
            }
        }

        if (memoryQuota.isPresent()) {
            long targetWorkerBytes = MemoryTuning.getTotalMemory(tunedConfig, ctx).getBytes();
            if (addsTaskManagers && targetWorkerBytes == 0) {
                LOG.info("Could not verify the memory quota for the proposed TaskManagers");
                return true;
            }
            long currentWorkerBytes = MemoryTuning.getTotalMemory(currentConfig, ctx).getBytes();
            var currentBytes =
                    BigInteger.valueOf(currentWorkerBytes)
                            .multiply(BigInteger.valueOf(currentTaskManagers));
            var targetBytes =
                    BigInteger.valueOf(targetWorkerBytes)
                            .multiply(BigInteger.valueOf(targetTaskManagers));
            // Allow an allocation that does not increase use of this quota.
            if (targetBytes.compareTo(currentBytes) > 0
                    && targetBytes.compareTo(BigInteger.valueOf(memoryQuota.get().getBytes()))
                            > 0) {
                LOG.info("Memory resource quota reached with requested bytes {}", targetBytes);
                return true;
            }
        }
        return false;
    }

    private static long requiredTaskManagers(
            JobTopology topology,
            Map<JobVertexID, ScalingSummary> summaries,
            int slotsPerTaskManager) {
        if (slotsPerTaskManager <= 0) {
            throw new IllegalArgumentException("TaskManager slot count must be positive");
        }
        var sharedSlots = new HashMap<SlotSharingGroupId, Integer>();
        long unsharedSlots = 0;
        for (var entry : topology.getVertexInfos().entrySet()) {
            var vertex = entry.getValue();
            if (vertex.isFinished()) {
                continue;
            }
            var summary = summaries.get(entry.getKey());
            int parallelism =
                    summary == null ? vertex.getParallelism() : summary.getNewParallelism();
            var group = vertex.getSlotSharingGroupId();
            if (group == null) {
                unsharedSlots += parallelism;
            } else {
                sharedSlots.merge(group, parallelism, Math::max);
            }
        }
        long totalSlots =
                unsharedSlots + sharedSlots.values().stream().mapToLong(Integer::longValue).sum();
        return (totalSlots + slotsPerTaskManager - 1) / slotsPerTaskManager;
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
        scalingConfiguration
                .getScaling()
                .forEach(
                        ((jobVertexID, scalingInformation) -> {
                            overrides.put(
                                    jobVertexID.toString(),
                                    String.valueOf(scalingInformation.getParallelism()));
                        }));

        return overrides;
    }

    @Nullable
    private static ResourceProfile appliedProfile(
            @Nullable JustinVertexResourceRequirements current) {
        var profile = current == null ? null : current.getAppliedResourceProfile();
        if (profile == null
                || profile.equals(ResourceProfile.UNKNOWN)
                || profile.equals(ResourceProfile.ANY)
                || !profile.equals(ResourceProfileParser.parse(profile.toString()))) {
            return null;
        }
        return profile;
    }

    private Optional<Map<String, String>> getJustinResourceProfiles(
            Context context, ScalingConfigurations.ScalingConfiguration scaling) throws Exception {
        var conf = context.getConfiguration();
        Map<JobVertexID, JustinVertexResourceRequirements> live = null;
        var overrides = new HashMap<String, String>();
        for (var entry : scaling.getScaling().entrySet()) {
            var id = entry.getKey();
            var information = entry.getValue();
            ResourceProfile profile;
            // Horizontal scaling and unchanged vertices retain the slot they were using.
            // A rollback uses the policy's selected memory level just like a vertical resize.
            boolean resizeMemory =
                    hasCacheHits(information)
                            && (information.isVerticalScaling()
                                    || information.isStopVerticalScaling()
                                    || information.getManagedMemoryMB() >= 0);
            if (!resizeMemory) {
                if (live == null) {
                    live = readResourceRequirements(context, true);
                }
                var current = live.get(id);
                profile =
                        current != null && current.isDefaultSlot()
                                ? ResourceProfile.UNKNOWN
                                : appliedProfile(current);
                if (profile == null) {
                    LOG.warn(
                            "Justin: Deferring rescale until the applied resource profile for {} is available",
                            id);
                    return Optional.empty();
                }
            } else {
                var memoryMb = information.getManagedMemoryMB();
                profile =
                        memoryMb >= 0
                                ? getResourceProfile(conf, memoryMb)
                                : getResourceProfile(conf, information.getMemoryLevel());
            }
            overrides.put(id.toString(), profile.toString());
        }
        return Optional.of(overrides);
    }

    private static boolean hasCacheHits(ScalingConfigurations.ScalingInformation information) {
        double hitRate = information.getAvgCacheHitRate();
        return Double.isFinite(hitRate) && hitRate > 0;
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
                    .setManagedMemoryMB(
                            memoryLevel == -1 ? 0 : (int) (343 * Math.pow(2, memoryLevel)))
                    .setNetworkMemoryMB(84)
                    .build();
        } else {
            return ResourceProfile.newBuilder()
                    .setCpuCores(1.0)
                    .setTaskHeapMemoryMB(134)
                    .setTaskOffHeapMemoryMB(0)
                    .setManagedMemoryMB(
                            memoryLevel == -1 ? 0 : (int) (158 * Math.pow(2, memoryLevel)))
                    .setNetworkMemoryMB(39)
                    .build();
        }
    }

    private static ResourceProfile getResourceProfile(Configuration conf, double managedMemoryMB) {
        var memory = conf.get(TaskManagerOptions.TOTAL_PROCESS_MEMORY);
        int roundedManagedMemoryMB = (int) Math.ceil(Math.max(0.0, managedMemoryMB));
        if (memory.getGibiBytes() > 3) { // 4 GB
            return ResourceProfile.newBuilder()
                    .setCpuCores(1.0)
                    .setTaskHeapMemoryMB(363)
                    .setTaskOffHeapMemoryMB(0)
                    .setManagedMemoryMB(roundedManagedMemoryMB)
                    .setNetworkMemoryMB(84)
                    .build();
        } else {
            return ResourceProfile.newBuilder()
                    .setCpuCores(1.0)
                    .setTaskHeapMemoryMB(134)
                    .setTaskOffHeapMemoryMB(0)
                    .setManagedMemoryMB(roundedManagedMemoryMB)
                    .setNetworkMemoryMB(39)
                    .build();
        }
    }

    /** Original Justin scaling policy (fallback when A4S is disabled). */
    private void policy(
            Context context,
            ScalingConfigurations.ScalingConfiguration scaling,
            Configuration conf) {
        LOG.info("Justin: Applying Justin scaling policy for job {}", context.getJobID());
        scaling.getScaling()
                .forEach(
                        (id, information) -> {
                            var previousInformation =
                                    scalingConfigurations.getPreviousScalingInformation(
                                            context.getJobID(),
                                            id,
                                            periods.getOrDefault(context.getJobID(), 0));
                            if (!hasCacheHits(information)) {
                                if (previousInformation != null) {
                                    information.setMemoryLevel(
                                            previousInformation.getMemoryLevel());
                                }
                            } else {
                                if (previousInformation != null) {
                                    if (previousInformation.getParallelism()
                                            != information.getParallelism()) {
                                        if (previousInformation
                                                .isVerticalScaling()) { // Previous decision was
                                            // elastic scaling
                                            LOG.info(
                                                    "Justin: Previous decision was elastic scaling");
                                            if (((information.getAvgCacheHitRate()
                                                                    - previousInformation
                                                                            .getAvgCacheHitRate()
                                                            > conf.get(
                                                                    IMPROVED_CACHE_HIT_RATE_THRESHOLD))
                                                    || information.getAvgStateLatency()
                                                            < previousInformation
                                                                    .getAvgStateLatency())) { // We
                                                // see
                                                // an
                                                // improvement from vertical scaling

                                                LOG.info(
                                                        "Justin: We see an improvement from vertical scaling -> {} {}, {} {}",
                                                        information.getAvgCacheHitRate(),
                                                        previousInformation.getAvgCacheHitRate(),
                                                        information.getAvgStateLatency(),
                                                        previousInformation.getAvgStateLatency());
                                                if (information.getAvgThroughput()
                                                                > previousInformation
                                                                                .getAvgThroughput()
                                                                        * (1.0
                                                                                + conf.get(
                                                                                        MIN_IMPROVED_THROUGHPUT))
                                                        && information.getAvgCacheHitRate()
                                                                < conf.get(
                                                                        MAX_CACHE_HIT_RATE_THRESHOLD)) { // Improved Tput and cache hit ratio below max thold
                                                    LOG.info(
                                                            "Justin: Improved Tput and cache hit ratio below max thold -> {} > {} ",
                                                            information.getAvgThroughput(),
                                                            previousInformation.getAvgThroughput()
                                                                    * (1.0
                                                                            + conf.get(
                                                                                    MIN_IMPROVED_THROUGHPUT)));
                                                    if (previousInformation.getMemoryLevel() + 1
                                                            < ScalingConfigurations
                                                                    .MAX_MEMORY_LEVEL) { // Can
                                                        // scale up
                                                        LOG.info("Justin: Cant scale up");
                                                        information.setParallelism(
                                                                previousInformation
                                                                        .getParallelism());
                                                        information.setMemoryLevel(
                                                                previousInformation.getMemoryLevel()
                                                                        + 1);
                                                        information.setVerticalScaling(true);
                                                    } else { // Max level
                                                        information.setMemoryLevel(
                                                                previousInformation
                                                                        .getMemoryLevel());
                                                        information.setHorizontalScaling(true);
                                                    }

                                                } else { // Improvement not enough to increase tput
                                                    LOG.info(
                                                            "Justin: Improvement not enough to increase tput");
                                                    information.setMemoryLevel(
                                                            previousInformation.getMemoryLevel());
                                                    information.setHorizontalScaling(true);
                                                }
                                            } else { // We see no an improvement from vertical
                                                // scaling, rollback
                                                LOG.info(
                                                        "Justin: We see no an improvement from vertical scaling, rollback");
                                                information.setMemoryLevel(
                                                        previousInformation.getMemoryLevel() - 1);
                                                information.setStopVerticalScaling(true);
                                                information.setHorizontalScaling(true);
                                            }
                                        } else {
                                            LOG.info("Justin: No previous vertical decision");
                                            if (((information.getAvgCacheHitRate()
                                                                    < conf.get(
                                                                            MIN_CACHE_HIT_RATE_THRESHOLD))
                                                            || information.getAvgStateLatency()
                                                                    > conf.get(
                                                                            STATE_ACCESS_LATENCY_THRESHOLD))
                                                    && previousInformation.getMemoryLevel() + 1
                                                            < ScalingConfigurations
                                                                    .MAX_MEMORY_LEVEL) {
                                                LOG.info(
                                                        "Justin: indicators show that we should scale up");
                                                information.setParallelism(
                                                        previousInformation.getParallelism());
                                                information.setMemoryLevel(
                                                        previousInformation.getMemoryLevel() + 1);
                                                information.setVerticalScaling(true);

                                            } else {
                                                information.setHorizontalScaling(true);
                                                information.setMemoryLevel(
                                                        previousInformation.getMemoryLevel());
                                            }
                                        }
                                    }
                                } else { // First decision
                                    LOG.info(
                                            "Making first scaling decision for job {}",
                                            context.getJobID());
                                    if (information.getParallelism() != 1) { // Scale out decision
                                        if (information.getAvgCacheHitRate()
                                                        < conf.get(MIN_CACHE_HIT_RATE_THRESHOLD)
                                                || information.getAvgStateLatency()
                                                        > conf.get(
                                                                STATE_ACCESS_LATENCY_THRESHOLD)) {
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
        LOG.info("Incrementing scaling period for job {}. New period: {}", jobID, newPeriod);
    }
}
