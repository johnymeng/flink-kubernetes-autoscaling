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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.SortedMap;

/** Decision-time estimate of the first minute of processing on a restored allocation. */
@Data
@NoArgsConstructor
public class RecoveryThroughput {
    private static final double MAX_CURRENT_WALL_DECLINE = 0.05;
    private static final double EMPTY_QUEUE_SECONDS = 5;
    private static final double PRESSURE_COMPARABILITY_SECONDS = 5;
    private static final long MIN_TARGET_BACKLOG_MILLIS = 1_000L * OnlineWallThroughput.FORECAST_SECONDS / 2;

    private String jobId;
    private String resourceInstanceId;
    private Long runningGenerationMillis;
    private int recoveryEpisode;
    private Boolean episodeAdvanced;
    private Long lastObservationMillis;
    private long[] lastRecords;
    private long[] lastTaskMillis;
    private Double measuredIntervalSeconds;
    private Double[] firstMinuteInputCounts;
    private Double maximumInterpolationSeconds;
    private int oldParallelism;
    private int newParallelism;
    private long oldNativeBytes;
    private long targetNativeBytes;
    private long targetManagedBytesPerSlot;
    private double trailingRate;
    private double demandBound;
    private double uncalibratedRate;
    private double expectedRate;
    private ReplayWork replayWork;
    private Double availableWorkRate;
    private Double productiveRate;
    private Double productiveRateBeforeBufferAdjustment;
    private Double targetWriteBufferToMemtableRatio;
    private Double productiveParallelismScale;
    private SourceSupply.ArrivalAnchor oldSourceArrival;
    private CompactionPressure.Observation oldCompactionPressure;
    private long targetBackloggedMillis;
    private Double compactionAdjustedRate;
    private Double compactionDonorUnadjustedRate;
    private Double compactionDonorAmplification;
    private Long compactionDonorDecisionMillis;
    private int matchingTransitions;
    private Double historicalLowRate;
    private Double historicalHighRate;
    private boolean shrinkingCacheBelowWriteBuffer;
    private Long completedCheckpointId;
    private Long completedCheckpointMillis;
    private Long completedCheckpointStateBytes;
    private Double checkpointStateToWriteBufferRatio;
    private Double checkpointStateToNativeRatio;
    private Double oldPressureDuty;
    private Double oldPressurePendingRecords;
    private Double coldContractionBaseline;
    private Double coldContractionMultiplier;
    private String pressureCalibrationScope;
    private Long pressureWriteBufferBytesPerSlot;
    private Long pressureMemtableBytes;
    private Double learnedRecoveryRatio;
    private Long oldestLearnedDecisionMillis;
    private Long newestLearnedDecisionMillis;
    private Double measuredFirstMinute;
    private boolean closed;
    private boolean targetMismatchReported;
    private List<CacheCostSample> startSamples;

    public static Optional<RecoveryThroughput> predict(
            int oldP, int newP, long oldBytes, long targetBytes, long managedBytes,
            double trailing, double wall, double demand, List<RecoveryThroughput> history) {
        return predict(oldP, newP, oldBytes, targetBytes, managedBytes, trailing, wall, demand, history, null);
    }

    public static Optional<RecoveryThroughput> predict(
            int oldP, int newP, long oldBytes, long targetBytes, long managedBytes,
            double trailing, double wall, double demand, List<RecoveryThroughput> history, ReplayWork work) {
        return predict(oldP, newP, oldBytes, targetBytes, managedBytes, trailing, wall, demand,
                history, work, 0, 0);
    }

    public static Optional<RecoveryThroughput> predict(
            int oldP, int newP, long oldBytes, long targetBytes, long managedBytes,
            double trailing, double wall, double demand, List<RecoveryThroughput> history, ReplayWork work,
            long targetWriteBufferBytesPerSlot, long memtableBytes) {
        if (oldP <= 0 || newP <= 0 || oldBytes <= 0 || targetBytes <= 0 || managedBytes <= 0
                || !Double.isFinite(wall) || wall < 0 || !Double.isFinite(trailing) || trailing < 0) {
            return Optional.empty();
        }
        RecoveryThroughput out = new RecoveryThroughput();
        out.oldParallelism = oldP;
        out.newParallelism = newP;
        out.oldNativeBytes = oldBytes;
        out.targetNativeBytes = targetBytes;
        out.targetManagedBytesPerSlot = managedBytes;
        out.trailingRate = trailing;
        // With an unseen footprint, interpolate on the ratio scale between no throughput
        // change and proportional scaling of the tighter of task slots and aggregate cache.
        double resources = Math.min((double) newP / oldP, (double) targetBytes / oldBytes);
        out.uncalibratedRate = wall * Math.sqrt(resources);
        // Extra capacity is usable only if incoming or queued work supplies it.
        double demandBound = Double.isFinite(demand) && demand >= 0 ? Math.max(wall, demand) : wall;
        out.demandBound = demandBound;
        out.uncalibratedRate = Math.min(out.uncalibratedRate, demandBound);
        if (newP > oldP && oldBytes - targetBytes < newP && work != null
                && observesInputLimitedWork(trailing, wall, work.offeredRate, work.pendingRecords, work.oldBusyDuty)
                && Double.isFinite(work.replayRecords) && work.replayRecords >= 0
                && Double.isFinite(work.restartSeconds) && work.restartSeconds >= 0) {
            double perTaskRetention = Math.min(1, (double) targetBytes / newP / ((double) oldBytes / oldP));
            double idle = 1 - work.oldBusyDuty;
            double busyCapacity = trailing / work.oldBusyDuty;
            double spare = Math.max(0, busyCapacity - Math.max(trailing, work.offeredRate));
            // Relative cache per task discounts old idle headroom after partitioning.
            // A sufficiently sized absolute write buffer can support that headroom
            // even when each new task holds a smaller share of the total native cache.
            double idleSupport = idle * idle / (idle * idle + work.oldBusyDuty * work.oldBusyDuty);
            double queueSupport = Math.max(0, 1 - work.pendingRecords / (work.offeredRate * EMPTY_QUEUE_SECONDS));
            double cacheSupport = Math.sqrt(perTaskRetention);
            double bufferSupport = memtableBytes > 0 && targetWriteBufferBytesPerSlot > 0
                    ? Math.min(1, (double) targetWriteBufferBytesPerSlot / memtableBytes) : 0;
            double supportedHeadroom = spare * idleSupport * queueSupport;
            double retainedResourceScale = Math.sqrt(resources);
            // Extra task slots can contribute despite a flat aggregate cache. Give partial
            // credit within the original geometric parallelism prior where old activity and
            // its idle headroom were observed and the target write buffer supports the split.
            double parallelismReserve = Math.sqrt((double) newP / oldP) - retainedResourceScale;
            double supportedScale = retainedResourceScale
                    + parallelismReserve * bufferSupport * idleSupport * work.oldBusyDuty;
            double productive = (wall + supportedHeadroom * (cacheSupport + bufferSupport * (1 - cacheSupport)))
                    * supportedScale;
            if (bufferSupport > 0) {
                out.productiveRateBeforeBufferAdjustment = (wall + supportedHeadroom * cacheSupport)
                        * retainedResourceScale;
                out.targetWriteBufferToMemtableRatio = (double) targetWriteBufferBytesPerSlot / memtableBytes;
                out.productiveParallelismScale = supportedScale;
            }
            double available = work.offeredRate + (work.pendingRecords + work.replayRecords
                    + work.offeredRate * work.restartSeconds) / OnlineWallThroughput.FORECAST_SECONDS;
            if (Double.isFinite(productive) && Double.isFinite(available)) {
                out.replayWork = work;
                out.productiveRate = productive;
                out.availableWorkRate = available;
                out.uncalibratedRate = Math.min(available, Math.max(out.uncalibratedRate, productive));
            }
        }
        out.calibrate(history);
        return Optional.of(out);
    }

    /** Adjust a severe contraction using decision-visible logical state and old load. */
    public void applyContractionPressure(long checkpointId, long completedMillis, long stateBytes,
            long targetWriteBufferBytesPerSlot, double duty, double pendingRecords,
            List<RecoveryThroughput> history) {
        if (!shrinkingCacheBelowWriteBuffer || targetNativeBytes <= 0 || oldNativeBytes <= targetNativeBytes
                || targetWriteBufferBytesPerSlot <= 0 || stateBytes < 0 || coldContractionMultiplier != null) {
            return;
        }
        completedCheckpointId = checkpointId;
        completedCheckpointMillis = completedMillis;
        completedCheckpointStateBytes = stateBytes;
        double targetWbmBytes = (double) targetWriteBufferBytesPerSlot * newParallelism;
        checkpointStateToWriteBufferRatio = stateBytes / targetWbmBytes;
        checkpointStateToNativeRatio = (double) stateBytes / targetNativeBytes;
        if (Double.isFinite(duty) && duty >= 0 && duty <= 1) {
            oldPressureDuty = duty;
        }
        if (Double.isFinite(pendingRecords) && pendingRecords >= 0) {
            oldPressurePendingRecords = pendingRecords;
        }
        if (stateBytes <= Math.max(targetNativeBytes, targetWbmBytes) || uncalibratedRate <= 0
                || oldParallelism <= 0 || newParallelism <= oldParallelism) {
            return;
        }
        double queuedShare = oldPressurePendingRecords == null || oldPressurePendingRecords == 0 ? 0
                : oldPressurePendingRecords / (oldPressurePendingRecords + trailingRate * OnlineWallThroughput.FORECAST_SECONDS);
        double pressure = Math.max(oldPressureDuty == null ? 0 : oldPressureDuty, queuedShare);
        if (!(pressure > 0)) {
            return;
        }
        // Per-task cache loss can expose more work to writes and compaction after repartitioning.
        // The geometric midpoint of aggregate and per-task retention is a cold prior, blended
        // with the original aggregate-only point by the measured state shortfall and load.
        double perTaskRetention = ((double) targetNativeBytes / newParallelism) / ((double) oldNativeBytes / oldParallelism);
        double uncoveredState = uncoveredStateShare();
        coldContractionBaseline = uncalibratedRate;
        coldContractionMultiplier = 1 - uncoveredState * pressure * (1 - Math.sqrt(perTaskRetention));
        uncalibratedRate *= coldContractionMultiplier;
        calibrate(history);
    }

    /** Learn from completed first-minute observations of this job and deployment. */
    public void applyPressureRecoveryHistory(SortedMap<Instant, RecoveryThroughput> history) {
        if (learnedRecoveryRatio != null || !hasPressureCalibrationEvidence()) {
            return;
        }
        var ratios = new ArrayList<Double>();
        for (var entry : history.entrySet()) {
            var previous = entry.getValue();
            if (matchesPressureRecovery(previous)) {
                ratios.add(previous.measuredFirstMinute / previous.trailingRate);
                if (oldestLearnedDecisionMillis == null) {
                    oldestLearnedDecisionMillis = entry.getKey().toEpochMilli();
                }
                newestLearnedDecisionMillis = entry.getKey().toEpochMilli();
            }
        }
        if (ratios.isEmpty()) {
            return;
        }
        Collections.sort(ratios);
        matchingTransitions = ratios.size();
        int middle = ratios.size() / 2;
        learnedRecoveryRatio = (ratios.get((matchingTransitions - 1) / 2) + ratios.get(middle)) / 2;
        expectedRate = trailingRate * learnedRecoveryRatio;
        if (matchingTransitions >= 2) {
            historicalLowRate = trailingRate * ratios.get(0);
            historicalHighRate = trailingRate * ratios.get(matchingTransitions - 1);
        }
    }

    private boolean hasPressureCalibrationEvidence() {
        return shrinkingCacheBelowWriteBuffer && pressureCalibrationScope != null && resourceInstanceId != null
                && jobId != null && coldContractionMultiplier != null && completedCheckpointStateBytes != null
                && pressureWriteBufferBytesPerSlot != null && pressureMemtableBytes != null
                && oldPressureDuty != null && oldPressurePendingRecords != null && trailingRate > 0;
    }

    private boolean matchesPressureRecovery(RecoveryThroughput other) {
        return isComparablePressureRecovery(other)
                && Math.abs(oldPressurePendingRecords / trailingRate - other.oldPressurePendingRecords / other.trailingRate)
                        <= PRESSURE_COMPARABILITY_SECONDS;
    }

    private boolean isComparablePressureRecovery(RecoveryThroughput other) {
        if (other == null || !other.hasPressureCalibrationEvidence() || !other.closed || !other.hasAdvancingEpisode()
                || other.measuredFirstMinute == null || !Double.isFinite(other.measuredFirstMinute)
                || other.measuredFirstMinute <= 0 || other.maximumInterpolationSeconds == null
                || !Double.isFinite(other.maximumInterpolationSeconds) || other.maximumInterpolationSeconds > 15 || other.maximumInterpolationSeconds < 0
                || other.measuredIntervalSeconds == null || !Double.isFinite(other.measuredIntervalSeconds)
                || other.measuredIntervalSeconds < OnlineWallThroughput.FORECAST_SECONDS) {
            return false;
        }
        // Compare the uncovered share so more logical state in an already out-of-cache
        // regime need not invalidate a donor. Allow at most one short observation's worth
        // of difference over the first minute in state exposure and old busy time.
        return pressureCalibrationScope.equals(other.pressureCalibrationScope)
                && Objects.equals(resourceInstanceId, other.resourceInstanceId)
                && Objects.equals(jobId, other.jobId)
                && oldParallelism == other.oldParallelism && newParallelism == other.newParallelism
                && oldNativeBytes == other.oldNativeBytes && targetNativeBytes == other.targetNativeBytes
                && targetManagedBytesPerSlot == other.targetManagedBytesPerSlot
                && pressureWriteBufferBytesPerSlot.equals(other.pressureWriteBufferBytesPerSlot)
                && pressureMemtableBytes.equals(other.pressureMemtableBytes)
                && Math.abs(uncoveredStateShare() - other.uncoveredStateShare())
                        * OnlineWallThroughput.FORECAST_SECONDS <= PRESSURE_COMPARABILITY_SECONDS
                && Math.abs(oldPressureDuty - other.oldPressureDuty) * OnlineWallThroughput.FORECAST_SECONDS
                        <= PRESSURE_COMPARABILITY_SECONDS;
    }

    /** Downward compaction-work adjustment for a verified in-job donor rejected by queue growth. */
    public void applyCompactionRecoveryHistory(SortedMap<Instant, RecoveryThroughput> history) {
        if (learnedRecoveryRatio != null || matchingTransitions > 0 || !hasPressureCalibrationEvidence()
                || oldCompactionPressure == null || oldPressurePendingRecords < 0) {
            return;
        }
        for (var entry : history.entrySet()) {
            var other = entry.getValue();
            if (!isComparablePressureRecovery(other) || other.oldCompactionPressure == null
                    || completedCheckpointStateBytes < other.completedCheckpointStateBytes
                    || other.targetBackloggedMillis < MIN_TARGET_BACKLOG_MILLIS
                    || oldPressurePendingRecords / trailingRate - other.oldPressurePendingRecords / other.trailingRate
                        <= PRESSURE_COMPARABILITY_SECONDS
                    || other.oldPressurePendingRecords / other.trailingRate < EMPTY_QUEUE_SECONDS
                    || Math.min(oldPressureDuty, other.oldPressureDuty) < 0.75
                    || !oldCompactionPressure.hasComparableWrites(other.oldCompactionPressure, pressureMemtableBytes)) {
                continue;
            }
            double donorAmplification = other.oldCompactionPressure.amplification();
            double currentAmplification = oldCompactionPressure.amplification();
            if (!Double.isFinite(donorAmplification) || !Double.isFinite(currentAmplification)
                    || donorAmplification <= 0 || currentAmplification <= donorAmplification) {
                continue;
            }
            double donorRate = other.measuredFirstMinute / other.trailingRate * trailingRate;
            double adjusted = donorRate * donorAmplification / currentAmplification;
            double work = availableWorkRate == null ? demandBound : availableWorkRate;
            double point = Math.min(work, Math.min(demandBound, adjusted));
            if (!Double.isFinite(point) || point <= 0 || point >= uncalibratedRate
                    || oldPressurePendingRecords < point * OnlineWallThroughput.FORECAST_SECONDS) {
                continue;
            }
            compactionAdjustedRate = point;
            compactionDonorUnadjustedRate = donorRate;
            compactionDonorAmplification = donorAmplification;
            compactionDonorDecisionMillis = entry.getKey().toEpochMilli();
        }
        if (compactionAdjustedRate != null) {
            expectedRate = compactionAdjustedRate;
        }
    }

    private double uncoveredStateShare() {
        return 1 - (double) targetNativeBytes / completedCheckpointStateBytes;
    }

    private void calibrate(List<RecoveryThroughput> history) {
        List<Double> ratios = new ArrayList<>();
        for (RecoveryThroughput previous : history) {
            if (previous != null && previous.oldParallelism == oldParallelism && previous.newParallelism == newParallelism
                    && previous.oldNativeBytes == oldNativeBytes && previous.targetNativeBytes == targetNativeBytes
                    && previous.targetManagedBytesPerSlot == targetManagedBytesPerSlot
                    && (previous.replayWork == null) == (replayWork == null)
                    && (previous.coldContractionMultiplier == null) == (coldContractionMultiplier == null)
                    && previous.uncalibratedRate > 0 && previous.measuredFirstMinute != null
                    && Double.isFinite(previous.measuredFirstMinute) && previous.measuredFirstMinute >= 0) {
                ratios.add(previous.measuredFirstMinute / previous.uncalibratedRate);
            }
        }
        matchingTransitions = ratios.size();
        historicalLowRate = null;
        historicalHighRate = null;
        if (!ratios.isEmpty()) {
            historicalLowRate = uncalibratedRate * Collections.min(ratios);
            historicalHighRate = uncalibratedRate * Collections.max(ratios);
        }
        ratios.add(1.0);  // One neutral observation regularizes sparse transition history.
        Collections.sort(ratios);
        int middle = ratios.size() / 2;
        double ratio = (ratios.get(middle) + ratios.get((ratios.size() - 1) / 2)) / 2;
        // The productive estimate can use historical evidence. The current decision's
        // checkpoint replay, pending input and new arrivals still bound total work.
        expectedRate = uncalibratedRate * ratio;
        if (availableWorkRate != null) {
            expectedRate = Math.min(expectedRate, availableWorkRate);
            if (historicalLowRate != null) {
                historicalLowRate = Math.min(historicalLowRate, availableWorkRate);
                historicalHighRate = Math.min(historicalHighRate, availableWorkRate);
            }
        }
    }

    public static boolean observesInputLimitedWork(
            double trailing, double wall, double incoming, double backlog, double duty) {
        return Double.isFinite(trailing) && trailing > 0 && Double.isFinite(wall)
                && Double.isFinite(incoming) && incoming > 0
                && Double.isFinite(backlog) && backlog >= 0 && backlog <= incoming * EMPTY_QUEUE_SECONDS
                && Double.isFinite(duty) && duty > 0 && duty < 1
                && incoming < trailing / duty
                && wall >= trailing * (1 - MAX_CURRENT_WALL_DECLINE);
    }

    /** Work at the decision origin, in vertex input records and records per second. */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ReplayWork {
        private double offeredRate;
        private double pendingRecords;
        private double replayRecords;
        private double restartSeconds;
        private double oldBusyDuty;
        private long checkpointId;
        private long checkpointTriggerMillis;
        private boolean checkpointCounterBracketed;

        /** Recover the old vertex's replay debt and measured duty from one stable roster. */
        public static Optional<ReplayWork> from(
                List<List<CacheCostSample>> snapshots, double offered, double pending, double restartSeconds,
                long checkpointId, long checkpointMillis) {
            if (snapshots.isEmpty()) {
                return Optional.empty();
            }
            var current = snapshots.get(snapshots.size() - 1);
            double busyDuty = 0;
            double replayRecords = 0;
            boolean allBracketed = true;
            for (int task = 0; task < current.size(); task++) {
                var end = current.get(task);
                if (!OnlineCacheCost.sameAllocation(end, end, task)
                        || end.getObservedAtMillis() <= checkpointMillis || end.getRecordsIn() < 0) {
                    return Optional.empty();
                }
                CacheCostSample start = null;
                CacheCostSample after = end;
                Double checkpointCount = null;
                for (int i = snapshots.size() - 2; i >= 0; i--) {
                    var row = snapshots.get(i);
                    if (row == null || row.size() != current.size()) {
                        break;
                    }
                    var before = row.get(task);
                    if (!OnlineCacheCost.sameAllocation(end, before, task)
                            || before.getObservedAtMillis() <= 0 || before.getRecordsIn() < 0
                            || before.getObservedAtMillis() > after.getObservedAtMillis()
                            || before.getRecordsIn() > after.getRecordsIn()) {
                        break;
                    }
                    long span = end.getObservedAtMillis() - before.getObservedAtMillis();
                    if (span >= 60_000 && span <= 120_000) {
                        start = before;
                    }
                    long interval = after.getObservedAtMillis() - before.getObservedAtMillis();
                    if (before.getObservedAtMillis() == checkpointMillis) {
                        checkpointCount = (double) before.getRecordsIn();
                    } else if (before.getObservedAtMillis() < checkpointMillis
                            && checkpointMillis <= after.getObservedAtMillis() && interval <= 15_000) {
                        double fraction = (double) (checkpointMillis - before.getObservedAtMillis()) / interval;
                        checkpointCount = before.getRecordsIn() + (after.getRecordsIn() - before.getRecordsIn()) * fraction;
                    }
                    after = before;
                }
                if (start == null) {
                    return Optional.empty();
                }
                long elapsed = end.getObservedAtMillis() - start.getObservedAtMillis();
                double duty = (end.getBusyMillis() - start.getBusyMillis()) / elapsed;
                if (!Double.isFinite(duty) || duty < 0 || duty > 1) {
                    return Optional.empty();
                }
                busyDuty += duty / current.size();
                if (checkpointCount == null) {
                    allBracketed = false;
                    // Fall back to the recent same-task rate, capped by this attempt's total.
                    double recentRatePerMillis = (double) (end.getRecordsIn() - start.getRecordsIn()) / elapsed;
                    double unobserved = Math.max(0, after.getObservedAtMillis() - checkpointMillis) * recentRatePerMillis;
                    replayRecords += checkpointMillis < after.getObservedAtMillis()
                            ? end.getRecordsIn() - after.getRecordsIn() + Math.min(after.getRecordsIn(), unobserved)
                            : Math.min(end.getRecordsIn(), recentRatePerMillis * (end.getObservedAtMillis() - checkpointMillis));
                } else {
                    replayRecords += end.getRecordsIn() - checkpointCount;
                }
            }
            return current.isEmpty() ? Optional.empty() : Optional.of(new ReplayWork(
                    offered, pending, replayRecords, restartSeconds, busyDuty,
                    checkpointId, checkpointMillis, allBracketed));
        }
    }

    public enum SupportStatus {
        PROVISIONAL_UNSEEN_TRANSITION,
        PROVISIONAL_UNSEEN_TRANSITION_WITH_CACHE_PRESSURE,
        MATCHING_RECOVERY_HISTORY,
        SINGLE_MATCHING_CACHE_PRESSURE_RECOVERY,
        MATCHING_CACHE_PRESSURE_RECOVERY,
        AMPLIFICATION_ADJUSTED_CACHE_PRESSURE_RECOVERY
    }

    /** The support for the pre-resize point, including in serialized scaling history. */
    @JsonProperty(access = JsonProperty.Access.READ_ONLY)
    public SupportStatus getSupportStatus() {
        if (compactionAdjustedRate != null) {
            return SupportStatus.AMPLIFICATION_ADJUSTED_CACHE_PRESSURE_RECOVERY;
        }
        if (learnedRecoveryRatio != null) {
            return matchingTransitions == 1 ? SupportStatus.SINGLE_MATCHING_CACHE_PRESSURE_RECOVERY
                    : SupportStatus.MATCHING_CACHE_PRESSURE_RECOVERY;
        }
        if (matchingTransitions > 0) {
            return SupportStatus.MATCHING_RECOVERY_HISTORY;
        }
        return shrinkingCacheBelowWriteBuffer
                ? SupportStatus.PROVISIONAL_UNSEEN_TRANSITION_WITH_CACHE_PRESSURE
                : SupportStatus.PROVISIONAL_UNSEEN_TRANSITION;
    }

    public boolean matchesTarget(List<CacheCostSample> samples) {
        if (newParallelism <= 0 || samples == null || samples.size() != newParallelism) {
            return false;
        }
        long perSlotBytes = targetNativeBytes / newParallelism;
        for (int i = 0; i < samples.size(); i++) {
            CacheCostSample sample = samples.get(i);
            if (!OnlineCacheCost.sameAllocation(sample, sample, i)
                    || sample.getCapacityBytes() != perSlotBytes
                    || sample.getObservedAtMillis() <= 0 || sample.getRecordsIn() < 0) {
                return false;
            }
        }
        return true;
    }

    /** Achieved wall rate on a complete unchanged roster; independent of busy and cache timing. */
    public static Optional<Double> measuredRate(
            List<CacheCostSample> start, List<CacheCostSample> end, double minSeconds, double maxSeconds) {
        if (start == null || end == null || start.isEmpty() || start.size() != end.size()) {
            return Optional.empty();
        }
        double rate = 0;
        for (int i = 0; i < start.size(); i++) {
            CacheCostSample a = start.get(i);
            CacheCostSample b = end.get(i);
            if (!OnlineCacheCost.sameAllocation(a, b, i) || a.getObservedAtMillis() <= 0
                    || a.getRecordsIn() < 0 || b.getRecordsIn() < a.getRecordsIn()) {
                return Optional.empty();
            }
            double seconds = (b.getObservedAtMillis() - a.getObservedAtMillis()) / 1000.0;
            if (seconds < minSeconds || seconds > maxSeconds || seconds <= 0) {
                return Optional.empty();
            }
            rate += (b.getRecordsIn() - a.getRecordsIn()) / seconds;
        }
        return Optional.of(rate);
    }

    /** Allow verified slower counters to supersede an uncalibrated cache-pressure prior. */
    public boolean usesObservedRecoveryRate(double measuredRate) {
        return shrinkingCacheBelowWriteBuffer && matchingTransitions == 0 && measuredRate < expectedRate;
    }

    /** Update from the qualified replacement roster, discounting the prior on disagreement. */
    public double update(double measuredRate, double elapsedSeconds) {
        if (usesObservedRecoveryRate(measuredRate) || expectedRate <= 0 || measuredRate <= 0) {
            return measuredRate;
        }
        double agreement = Math.min(expectedRate, measuredRate) / Math.max(expectedRate, measuredRate);
        double priorSeconds = 15 * agreement;
        double priorWeight = priorSeconds / (priorSeconds + elapsedSeconds);
        return measuredRate * Math.exp(priorWeight * Math.log(expectedRate / measuredRate));
    }

    public boolean countersRegressed(List<CacheCostSample> samples) {
        if (lastRecords == null || lastTaskMillis == null) {
            return false;
        }
        for (int i = 0; i < samples.size(); i++) {
            if (samples.get(i).getObservedAtMillis() < lastTaskMillis[i]
                    || samples.get(i).getRecordsIn() < lastRecords[i]) {
                return true;
            }
        }
        return false;
    }

    public void remember(List<CacheCostSample> samples, long timestamp) {
        lastObservationMillis = timestamp;
        lastRecords = samples.stream().mapToLong(CacheCostSample::getRecordsIn).toArray();
        lastTaskMillis = samples.stream().mapToLong(CacheCostSample::getObservedAtMillis).toArray();
    }

    /**
     * Capture each task's cumulative input at its own 60-second boundary. Only the final
     * bracketing interval is interpolated. A long or missing bracket cannot train later decisions.
     * Returns true when the pending observation is complete or has expired.
     */
    public boolean captureFirstMinute(List<CacheCostSample> samples, double elapsedSeconds) {
        if (elapsedSeconds > 75) {
            return true;
        }
        for (int i = 0; i < samples.size(); i++) {
            var start = startSamples.get(i);
            var end = samples.get(i);
            long boundary = start.getObservedAtMillis() + 60_000;
            long endMillis = end.getObservedAtMillis();
            if (endMillis < boundary || (firstMinuteInputCounts != null && firstMinuteInputCounts[i] != null)) {
                continue;
            }
            long previousMillis = lastTaskMillis == null ? start.getObservedAtMillis() : lastTaskMillis[i];
            long previousRecords = lastRecords == null ? start.getRecordsIn() : lastRecords[i];
            if (endMillis - boundary > 15_000 || previousMillis > boundary) {
                return true;
            }
            if (firstMinuteInputCounts == null) {
                firstMinuteInputCounts = new Double[samples.size()];
                maximumInterpolationSeconds = 0.0;
            }
            if (endMillis == boundary) {
                firstMinuteInputCounts[i] = (double) (end.getRecordsIn() - start.getRecordsIn());
            } else {
                long bracket = endMillis - previousMillis;
                if (bracket > 15_000 && previousMillis != boundary) {
                    return true;
                }
                double fraction = (double) (boundary - previousMillis) / bracket;
                firstMinuteInputCounts[i] = (previousRecords - start.getRecordsIn())
                        + (end.getRecordsIn() - previousRecords) * fraction;
                if (previousMillis != boundary) {
                    maximumInterpolationSeconds = Math.max(maximumInterpolationSeconds, bracket / 1000.0);
                }
            }
        }
        if (firstMinuteInputCounts == null || Arrays.asList(firstMinuteInputCounts).contains(null)) {
            return false;
        }
        measuredFirstMinute = Arrays.stream(firstMinuteInputCounts).mapToDouble(Double::doubleValue).sum() / 60;
        measuredIntervalSeconds = elapsedSeconds;
        return true;
    }

    public boolean hasAdvancingEpisode() {
        if (episodeAdvanced != null) {
            return episodeAdvanced;
        }
        // Legacy history marked an origin on its first positive sample and persisted later issues.
        return startSamples != null && lastObservationMillis != null
                && lastObservationMillis > startSamples.stream()
                        .mapToLong(CacheCostSample::getObservedAtMillis).max().orElse(Long.MAX_VALUE);
    }

    public void beginEpisode(long running, List<CacheCostSample> samples, long timestamp) {
        recoveryEpisode++;
        runningGenerationMillis = running;
        episodeAdvanced = false;
        targetBackloggedMillis = 0;
        startSamples = samples;
        remember(samples, timestamp);
    }

    public void discardPendingEpisode() {
        runningGenerationMillis = null;
        episodeAdvanced = false;
        targetBackloggedMillis = 0;
        lastObservationMillis = null;
        clearEpisodeSamples();
    }

    public void close() {
        closed = true;
        clearEpisodeSamples();
    }

    private void clearEpisodeSamples() {
        startSamples = null;
        firstMinuteInputCounts = null;
        if (measuredFirstMinute == null) {
            maximumInterpolationSeconds = null;
        }
        lastRecords = null;
        lastTaskMillis = null;
    }
}
