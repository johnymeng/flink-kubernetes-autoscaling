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

import org.apache.flink.autoscaler.a4s.SourceSupply;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.event.AutoScalerEventHandler;
import org.apache.flink.autoscaler.exceptions.NotReadyException;
import org.apache.flink.autoscaler.metrics.AutoscalerFlinkMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedMetrics;
import org.apache.flink.autoscaler.metrics.CollectedMetricHistory;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.autoscaler.metrics.EvaluatedScalingMetric;
import org.apache.flink.autoscaler.a4s.RecoveryThroughput;
import org.apache.flink.autoscaler.a4s.CacheCostSample;
import org.apache.flink.autoscaler.a4s.OnlineWallThroughput;
import org.apache.flink.autoscaler.realizer.ScalingRealizer;
import org.apache.flink.autoscaler.state.AutoScalerStateStore;
import org.apache.flink.autoscaler.tuning.ConfigChanges;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.util.Preconditions;
import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.time.Duration;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.SortedMap;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.flink.autoscaler.config.AutoScalerOptions.AUTOSCALER_ENABLED;
import static org.apache.flink.autoscaler.config.AutoScalerOptions.JUSTIN_ENABLED;
import static org.apache.flink.autoscaler.metrics.AutoscalerFlinkMetrics.initRecommendedParallelism;
import static org.apache.flink.autoscaler.metrics.AutoscalerFlinkMetrics.resetRecommendedParallelism;
import static org.apache.flink.autoscaler.metrics.ScalingHistoryUtils.getTrimmedScalingHistory;
import static org.apache.flink.autoscaler.metrics.ScalingHistoryUtils.getTrimmedScalingTracking;

/** The default implementation of {@link JobAutoScaler}. */
public class JobAutoScalerImpl<KEY, Context extends JobAutoScalerContext<KEY>>
        implements JobAutoScaler<KEY, Context> {

    private static final Logger LOG = LoggerFactory.getLogger(JobAutoScalerImpl.class);

    @VisibleForTesting protected static final String AUTOSCALER_ERROR = "AutoscalerError";

    private final ScalingMetricCollector<KEY, Context> metricsCollector;
    private final ScalingMetricEvaluator evaluator;
    private final ScalingExecutor<KEY, Context> scalingExecutor;
    private final AutoScalerEventHandler<KEY, Context> eventHandler;
    private ScalingRealizer<KEY, Context> scalingRealizer;
    private final AutoScalerStateStore<KEY, Context> stateStore;

    private Clock clock = Clock.systemDefaultZone();

    @VisibleForTesting
    final Map<KEY, EvaluatedMetrics> lastEvaluatedMetrics = new ConcurrentHashMap<>();

    @VisibleForTesting
    final Map<KEY, AutoscalerFlinkMetrics> flinkMetrics = new ConcurrentHashMap<>();

    public JobAutoScalerImpl(
            ScalingMetricCollector<KEY, Context> metricsCollector,
            ScalingMetricEvaluator evaluator,
            ScalingExecutor<KEY, Context> scalingExecutor,
            AutoScalerEventHandler<KEY, Context> eventHandler,
            ScalingRealizer<KEY, Context> scalingRealizer,
            AutoScalerStateStore<KEY, Context> stateStore) {
        this.metricsCollector = metricsCollector;
        this.evaluator = evaluator;
        this.scalingExecutor = scalingExecutor;
        this.eventHandler = eventHandler;
        this.scalingRealizer = scalingRealizer;
        this.stateStore = stateStore;
    }

    @Override
    public void scale(Context ctx) throws Exception {
        var autoscalerMetrics = getOrInitAutoscalerFlinkMetrics(ctx);
        try {
            if (!ctx.getConfiguration().getBoolean(AUTOSCALER_ENABLED)) {
                LOG.debug("Autoscaler is disabled");
                stateStore.clearAll(ctx);
                stateStore.flush(ctx);
                return;
            }

            if (ctx.getJobStatus() != JobStatus.RUNNING) {
                LOG.debug("Autoscaler is waiting for stable, running state");
                lastEvaluatedMetrics.remove(ctx.getJobKey());
                return;
            }

            runScalingLogic(ctx, autoscalerMetrics);
            stateStore.flush(ctx);
        } catch (NotReadyException e) {
            LOG.debug("Not ready for scaling", e);
        } catch (Throwable e) {
            onError(ctx, autoscalerMetrics, e);
        } finally {
            try {
                if (ctx.getConfiguration().getBoolean(JUSTIN_ENABLED)) {
                    applyResourceProfileOverrides(ctx);
                } else {
                    applyParallelismOverrides(ctx);
                }
                applyConfigOverrides(ctx);
            } catch (Exception e) {
                LOG.error("Error applying overrides.", e);
                onError(ctx, autoscalerMetrics, e);
            }
        }
    }

    @Override
    public void cleanup(KEY jobKey) {
        LOG.info("Cleaning up autoscaling meta data");
        metricsCollector.cleanup(jobKey);
        lastEvaluatedMetrics.remove(jobKey);
        flinkMetrics.remove(jobKey);
        stateStore.removeInfoFromCache(jobKey);
    }

    @VisibleForTesting
    protected Map<String, String> getParallelismOverrides(Context ctx) throws Exception {
        return stateStore.getParallelismOverrides(ctx);
    }

    @VisibleForTesting
    protected Map<String, String> getResourceProfileOverrides(Context ctx) throws Exception {
        return stateStore.getResourceProfileOverrides(ctx);
    }

    /**
     * If there are any parallelism overrides by the {@link JobAutoScaler} apply them to the
     * scalingRealizer.
     *
     * @param ctx Job context
     */
    @VisibleForTesting
    protected void applyParallelismOverrides(Context ctx) throws Exception {
        var overrides = getParallelismOverrides(ctx);
        if (overrides.isEmpty()) {
            return;
        }
        LOG.debug("Applying parallelism overrides: {}", overrides);

        var conf = ctx.getConfiguration();
        var userOverrides = new HashMap<>(conf.get(PipelineOptions.PARALLELISM_OVERRIDES));
        var exclusions = conf.get(AutoScalerOptions.VERTEX_EXCLUDE_IDS);

        overrides.forEach(
                (k, v) -> {
                    // Respect user override for excluded vertices
                    if (exclusions.contains(k)) {
                        userOverrides.putIfAbsent(k, v);
                    } else {
                        userOverrides.put(k, v);
                    }
                });
        scalingRealizer.realizeParallelismOverrides(ctx, userOverrides);
    }

    /**
     * If there are any parallelism overrides by the {@link JobAutoScaler} apply them to the
     * scalingRealizer.
     *
     * @param ctx Job context
     */
    @VisibleForTesting
    protected void applyResourceProfileOverrides(Context ctx) throws Exception {
        var parallelismOverrides = getParallelismOverrides(ctx);
        var resourceProfileOverrides = getResourceProfileOverrides(ctx);
        if (parallelismOverrides.isEmpty() && resourceProfileOverrides.isEmpty()) {
            return;
        }
        LOG.debug("Applying parallelism overrides: {}, {}", parallelismOverrides, resourceProfileOverrides);

        scalingRealizer.realizeParallelismOverrides(ctx, parallelismOverrides, resourceProfileOverrides);
    }

    @VisibleForTesting
    void applyConfigOverrides(Context ctx) throws Exception {
        if (!ctx.getConfiguration().get(AutoScalerOptions.MEMORY_TUNING_ENABLED)) {
            return;
        }

        ConfigChanges configChanges = stateStore.getConfigChanges(ctx);
        LOG.debug("Applying config overrides: {}", configChanges);
        scalingRealizer.realizeConfigOverrides(ctx, configChanges);
    }

    /** Refresh only the latest authorized transition, including collections inside stabilization. */
    @VisibleForTesting
    static boolean updateRecoveryForecasts(
            CollectedMetricHistory collected,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> scalingHistory, ScalingTracking tracking,
            JobID jobId, Duration maximumPendingAge, Map<JobVertexID, Double> issued) {
        return updateRecoveryForecasts(collected, scalingHistory, tracking, jobId, null,
                maximumPendingAge, Duration.ZERO, issued);
    }

    static boolean updateRecoveryForecasts(
            CollectedMetricHistory collected,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> scalingHistory, ScalingTracking tracking,
            JobID jobId, String resourceInstanceId, Duration maximumPendingAge, Duration stabilizationInterval,
            Map<JobVertexID, Double> issued) {
        return updateRecoveryForecasts(collected, scalingHistory, tracking, jobId, resourceInstanceId,
                maximumPendingAge, stabilizationInterval, issued, null);
    }

    static boolean updateRecoveryForecasts(
            CollectedMetricHistory collected,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> scalingHistory, ScalingTracking tracking,
            JobID jobId, String resourceInstanceId, Duration maximumPendingAge, Duration stabilizationInterval,
            Map<JobVertexID, Double> issued, Instant issueTime) {
        var history = collected.getStabilizationHistory() != null
                ? collected.getStabilizationHistory() : collected.getMetricHistory();
        if (history.isEmpty()) {
            return false;
        }
        var active = tracking.getLatestScalingRecordEntry();
        var latest = history.get(history.lastKey()).getCacheCostSamples();
        if (active.isEmpty() || latest == null) {
            return false;
        }
        boolean changed = false;
        for (var item : scalingHistory.entrySet()) {
            var decisions = item.getValue();
            if (decisions.isEmpty()) {
                continue;
            }
            Instant decision = decisions.lastKey();
            var forecast = decisions.get(decision).getRecoveryThroughput();
            if (forecast == null || forecast.getMeasuredFirstMinute() != null || forecast.isClosed()) {
                continue;
            }
            Instant running = collected.getJobRunningTs();
            var start = forecast.getStartSamples();
            if (!decision.equals(active.get().getKey())
                    || (forecast.getJobId() != null && !forecast.getJobId().equals(jobId.toString()))
                    || (forecast.getResourceInstanceId() != null
                            && !forecast.getResourceInstanceId().equals(resourceInstanceId))
                    || running.isAfter(decision.plus(maximumPendingAge))) {
                forecast.close();
                changed = true;
                continue;
            }
            if (!running.isAfter(decision) || !history.lastKey().isAfter(decision)) {
                continue;
            }
            if (start != null && forecast.getRunningGenerationMillis() != null
                    && running.toEpochMilli() != forecast.getRunningGenerationMillis()) {
                if (!canRetryRecovery(forecast, collected, resourceInstanceId, stabilizationInterval)) {
                    forecast.close();
                    changed = true;
                    continue;
                }
                LOG.info("A4S_RECOVERY_EPISODE_RETRY vertex={} decision={} previousEpisode={} "
                                + "previousRunningMillis={} newRunningMillis={} previousEpisodeAdvanced={}",
                        item.getKey(), decision, forecast.getRecoveryEpisode(), forecast.getRunningGenerationMillis(),
                        running.toEpochMilli(), forecast.hasAdvancingEpisode());
                forecast.discardPendingEpisode();
                start = null;
                changed = true;
            }
            var samples = latest.get(item.getKey());
            if (samples == null || samples.isEmpty() || samples.stream().anyMatch(
                    task -> task == null || task.getObservedAtMillis() < running.toEpochMilli())) {
                continue;
            }
            if (!forecast.matchesTarget(samples)) {
                if (!forecast.isTargetMismatchReported() && samples.size() == forecast.getNewParallelism()
                        && samples.stream().allMatch(task -> task.getCapacityBytes() > 0)) {
                    forecast.setTargetMismatchReported(true);
                    changed = true;
                    var sizes = samples.stream().mapToLong(CacheCostSample::getCapacityBytes).summaryStatistics();
                    LOG.info("A4S_RECOVERY_ALLOCATION_MISMATCH vertex={} decision={} newP={} "
                                    + "targetNativeBytesPerSlot={} observedMinNativeBytes={} observedMaxNativeBytes={}",
                            item.getKey(), decision, forecast.getNewParallelism(),
                            forecast.getTargetNativeBytes() / forecast.getNewParallelism(), sizes.getMin(), sizes.getMax());
                }
                continue;
            }
            long lastObserved = samples.stream().mapToLong(CacheCostSample::getObservedAtMillis).max().orElseThrow();
            if (forecast.countersRegressed(samples)) {
                forecast.close();
                changed = true;
                continue;
            }
            if (forecast.getLastObservationMillis() != null && lastObserved <= forecast.getLastObservationMillis()) {
                continue;
            }
            if (start == null) {
                if (samples.stream().noneMatch(task -> task.getRecordsIn() > 0)) {
                    continue;
                }
                // A zero-input attempt can fail during the authorized resize. Bind the restart
                // generation only when the physically matching roster starts processing input.
                if (lastObserved > running.plusSeconds(60).toEpochMilli()) {
                    forecast.close();
                } else {
                    forecast.beginEpisode(running.toEpochMilli(), samples, lastObserved);
                }
                changed = true;
                continue;
            }
            double elapsed = 0;
            long shortestMillis = Long.MAX_VALUE;
            for (int i = 0; i < samples.size(); i++) {
                long millis = samples.get(i).getObservedAtMillis() - start.get(i).getObservedAtMillis();
                shortestMillis = Math.min(shortestMillis, millis);
                elapsed += millis / (1000.0 * samples.size());
            }
            if (shortestMillis < 5_000) {
                continue;
            }
            var measured = RecoveryThroughput.measuredRate(start, samples, 5, 90);
            if (measured.isEmpty()) {
                // A new attempt, counter reset or long observation gap invalidates this origin.
                forecast.close();
                changed = true;
                continue;
            }
            // A positive cumulative snapshot can come from a task that has already stalled.
            // A valid delta on every clock and an advancing input count confirm the episode.
            if (!forecast.hasAdvancingEpisode() && measured.get() <= 0) {
                continue;
            }
            forecast.setEpisodeAdvanced(true);
            boolean finished = forecast.captureFirstMinute(samples, elapsed);
            forecast.remember(samples, lastObserved);
            changed = true;
            double uncapped = forecast.update(measured.get(), elapsed);
            var arrivalAnchor = forecast.getOldSourceArrival();
            var assessment = SourceSupply.assessRecovery(history, item.getKey(), issueTime, arrivalAnchor);
            var supply = assessment.getEstimate();
            var expectedWork = assessment.getExpectedWork();
            double ceiling = supply.map(SourceSupply.Estimate::getAvailableRate).orElse(Double.POSITIVE_INFINITY);
            double available = expectedWork.map(SourceSupply.ExpectedWork::getAvailableRate).orElse(ceiling);
            double updated = Math.min(uncapped, Math.min(ceiling, available));
            issued.put(item.getKey(), updated);
            LOG.info("A4S_RECOVERY_WALL vertex={} decision={} newP={} managedBytesPerSlot={} "
                            + "nativeBytes={} observedMillis={} elapsedSeconds={} horizonSeconds=60 "
                            + "prior={} observed={} forecast={} targetSupportStatus={} "
                            + "basis={} recoveryEpisode={} runningGenerationMillis={} "
                            + "uncappedForecast={} availableInputRate={} inputSupplyStatus={} expectedAvailableInputRate={}",
                    item.getKey(), decision, forecast.getNewParallelism(), forecast.getTargetManagedBytesPerSlot(),
                    forecast.getTargetNativeBytes(), lastObserved, elapsed,
                    forecast.getExpectedRate(), measured.get(), updated, forecast.getSupportStatus(),
                    forecast.usesObservedRecoveryRate(measured.get()) ? "observedTargetCounters" : "observedTargetCountersAndPrior",
                    forecast.getRecoveryEpisode(), forecast.getRunningGenerationMillis(), uncapped,
                    supply.map(SourceSupply.Estimate::getAvailableRate).orElse(null), assessment.getStatus(),
                    expectedWork.map(SourceSupply.ExpectedWork::getAvailableRate).orElse(null));
            if (updated < uncapped) {
                var evidence = supply.orElseThrow();
                LOG.info("A4S_RECOVERY_INPUT_CAP vertex={} decision={} recoveryEpisode={} arrivalRate={} "
                                + "pendingRecords={} inFlightRecords={} sampledMillis={} dataAgeMillis={} "
                                + "previousWindowMillis={} recentWindowMillis={} sourceChainInventoryRecords={} "
                                + "preResizeArrivalRate={} preResizeObservationMillis={} "
                                + "expectedArrivalRate={} expectedLatestInFlightRecords={} expectedObservationIntervalMillis={}",
                        item.getKey(), decision, forecast.getRecoveryEpisode(), evidence.getArrivalRate(),
                        evidence.getPendingRecords(), evidence.getInFlightRecords(), evidence.getSampledMillis(),
                        evidence.getDataAgeMillis(), evidence.getPreviousWindowMillis(), evidence.getRecentWindowMillis(),
                        evidence.getSourceChainInventoryRecords(),
                        assessment.getStatus() == SourceSupply.Status.ELIGIBLE_WITH_OLD_ARRIVAL
                                ? arrivalAnchor.getArrivalRate() : null,
                        assessment.getStatus() == SourceSupply.Status.ELIGIBLE_WITH_OLD_ARRIVAL
                                ? arrivalAnchor.getSampledMillis() : null,
                        expectedWork.map(SourceSupply.ExpectedWork::getArrivalRate).orElse(null),
                        expectedWork.map(SourceSupply.ExpectedWork::getLatestInFlightRecords).orElse(null),
                        expectedWork.map(SourceSupply.ExpectedWork::getObservationIntervalMillis).orElse(null));
            }
            if (finished) {
                if (issueTime != null && forecast.getOldCompactionPressure() != null
                        && forecast.getMeasuredFirstMinute() != null) {
                    long startMillis = start.stream().mapToLong(CacheCostSample::getObservedAtMillis).max().orElseThrow();
                    long endMillis = startMillis + 1_000L * OnlineWallThroughput.FORECAST_SECONDS;
                    forecast.setTargetBackloggedMillis(SourceSupply.observedBacklogMillis(history, item.getKey(),
                            jobId.toString(), running.toEpochMilli(), startMillis, endMillis, issueTime));
                    LOG.info("A4S_RECOVERY_TARGET_BACKLOG vertex={} decision={} recoveryEpisode={} observedBacklogMillis={}",
                            item.getKey(), decision, forecast.getRecoveryEpisode(), forecast.getTargetBackloggedMillis());
                }
                forecast.close();
            }
        }
        return changed;
    }

    private static boolean canRetryRecovery(RecoveryThroughput forecast, CollectedMetricHistory collected,
            String resourceInstanceId, Duration stabilizationInterval) {
        long previous = forecast.getRunningGenerationMillis();
        long replacement = collected.getJobRunningTs().toEpochMilli();
        if (replacement <= previous) {
            return false;
        }
        if (!forecast.hasAdvancingEpisode()) {
            return true;
        }
        return resourceInstanceId != null && resourceInstanceId.equals(forecast.getResourceInstanceId())
                && collected.getStabilizationHistory() != null
                && forecast.getLastObservationMillis() != null
                && forecast.getLastObservationMillis() <= previous + stabilizationInterval.toMillis()
                && replacement <= forecast.getLastObservationMillis() + stabilizationInterval.toMillis();
    }

    @VisibleForTesting
    static void publishRecoveryMetrics(EvaluatedMetrics evaluated, Map<JobVertexID, Double> rates,
            Map<JobVertexID, SortedMap<Instant, ScalingSummary>> histories) {
        rates.forEach((id, rate) -> {
            var metrics = evaluated.getVertexMetrics().computeIfAbsent(id, key -> new EnumMap<>(ScalingMetric.class));
            var records = histories.get(id);
            var prior = records.get(records.lastKey()).getRecoveryThroughput();
            ScalingExecutor.recordTargetMetrics(metrics, prior);
            metrics.put(ScalingMetric.A4S_RECOVERY_WALL_THROUGHPUT_FORECAST, EvaluatedScalingMetric.of(rate));
        });
    }

    private void runScalingLogic(Context ctx, AutoscalerFlinkMetrics autoscalerMetrics)
            throws Exception {

        var justinEnabled = ctx.getConfiguration().getBoolean(JUSTIN_ENABLED);

        var collectedMetrics = metricsCollector.updateMetrics(ctx, stateStore);
        var jobTopology = collectedMetrics.getJobTopology();

        var now = clock.instant();
        var scalingTracking = getTrimmedScalingTracking(stateStore, ctx, now);
        var scalingHistory = getTrimmedScalingHistory(stateStore, ctx, now);
        // A scaling tracking without an end time gets created whenever a scaling decision is
        // applied. Here, we record the end time for it (runScalingLogic is only called when the job
        // transitions back into the RUNNING state).
        if (scalingTracking.recordRestartDurationIfTrackedAndParallelismMatches(
                collectedMetrics.getJobRunningTs(), jobTopology, scalingHistory)) {
            stateStore.storeScalingTracking(ctx, scalingTracking);
        }

        var issuedRecovery = new HashMap<JobVertexID, Double>();
        if (ctx.getConfiguration().get(AutoScalerOptions.A4S_ONLINE_CACHE_COSTS_ENABLED)
                && updateRecoveryForecasts(collectedMetrics, scalingHistory, scalingTracking, ctx.getJobID(),
                        ctx.getResourceInstanceId().orElse(null),
                        ctx.getConfiguration().get(AutoScalerOptions.TRACKED_RESTART_TIME_LIMIT),
                        ctx.getConfiguration().get(AutoScalerOptions.STABILIZATION_INTERVAL), issuedRecovery, now)) {
            stateStore.storeScalingHistory(ctx, scalingHistory);
        }

        // We require at least 2 metric collections for evaluation as required by rate computations
        // from accumulated metrics
        if (collectedMetrics.getMetricHistory().size() < 2) {
            // A job leaving RUNNING clears its last evaluated metrics. Keep the early forecast
            // visible even after that clear, without exposing a stale pre-restart load or P.
            if (!issuedRecovery.isEmpty()) {
                var recoveryOnly = new EvaluatedMetrics(new HashMap<>(), Map.of());
                publishRecoveryMetrics(recoveryOnly, issuedRecovery, scalingHistory);
                lastEvaluatedMetrics.put(ctx.getJobKey(), recoveryOnly);
                autoscalerMetrics.registerScalingMetrics(jobTopology.getVerticesInTopologicalOrder(),
                        () -> lastEvaluatedMetrics.get(ctx.getJobKey()));
            } else if (ctx.getConfiguration().get(AutoScalerOptions.A4S_ONLINE_CACHE_COSTS_ENABLED)) {
                lastEvaluatedMetrics.remove(ctx.getJobKey());
            }
            return;
        }
        LOG.debug("Collected metrics: {}", collectedMetrics);

        // Scaling tracking data contains previous restart times that are taken into account
        var restartTime = scalingTracking.getMaxRestartTimeOrDefault(ctx.getConfiguration());
        var evaluatedMetrics =
                evaluator.evaluate(ctx.getConfiguration(), collectedMetrics, restartTime, now);
        LOG.debug("Evaluated metrics: {}", evaluatedMetrics);
        publishRecoveryMetrics(evaluatedMetrics, issuedRecovery, scalingHistory);
        lastEvaluatedMetrics.put(ctx.getJobKey(), evaluatedMetrics);

        initRecommendedParallelism(evaluatedMetrics.getVertexMetrics());
        autoscalerMetrics.registerScalingMetrics(
                jobTopology.getVerticesInTopologicalOrder(),
                () -> lastEvaluatedMetrics.get(ctx.getJobKey()));

        if (!collectedMetrics.isFullyCollected()) {
            // After stabilization, an applied memory probe can have a complete
            // before/after counter comparison while ordinary scaling is still warming up.
            resetRecommendedParallelism(evaluatedMetrics.getVertexMetrics());
            if (scalingExecutor.scaleManagedMemory(
                    ctx, evaluatedMetrics, scalingHistory, scalingTracking, now, restartTime,
                    jobTopology, collectedMetrics, true)) {
                autoscalerMetrics.incrementScaling();
            }
            return;
        }

        var delayedScaleDown = stateStore.getDelayedScaleDown(ctx);
        var parallelismChanged =
                scalingExecutor.scaleResource(
                        ctx,
                        evaluatedMetrics,
                        scalingHistory,
                        scalingTracking,
                        now,
                        jobTopology,
                        delayedScaleDown,
                        collectedMetrics);

        if (delayedScaleDown.isUpdated()) {
            stateStore.storeDelayedScaleDown(ctx, delayedScaleDown);
        }

        if (parallelismChanged) {
            autoscalerMetrics.incrementScaling();
        } else {
            autoscalerMetrics.incrementBalanced();
        }
    }

    private void onError(Context ctx, AutoscalerFlinkMetrics autoscalerMetrics, Throwable e) {
        LOG.error("Error while scaling job", e);
        autoscalerMetrics.incrementError();
        eventHandler.handleException(ctx, AUTOSCALER_ERROR, e);
    }

    private AutoscalerFlinkMetrics getOrInitAutoscalerFlinkMetrics(Context ctx) {
        return this.flinkMetrics.computeIfAbsent(
                ctx.getJobKey(),
                id -> new AutoscalerFlinkMetrics(ctx.getMetricGroup().addGroup("AutoScaler")));
    }

    @VisibleForTesting
    void setClock(Clock clock) {
        this.clock = Preconditions.checkNotNull(clock);
    }
}
