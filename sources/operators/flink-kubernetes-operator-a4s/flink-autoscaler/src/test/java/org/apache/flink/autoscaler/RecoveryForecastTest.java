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

import org.apache.flink.autoscaler.event.AutoScalerEventHandler;
import org.apache.flink.autoscaler.a4s.CacheCostSample;
import org.apache.flink.autoscaler.a4s.MemoryParallelismCurve;
import org.apache.flink.autoscaler.a4s.RecoveryThroughput;
import org.apache.flink.autoscaler.metrics.CollectedMetricHistory;
import org.apache.flink.autoscaler.metrics.CollectedMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedScalingMetric;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.Duration;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.*;

class RecoveryForecastTest {
    @Test
    void growthDependsOnResourceSupportAndInputDemand() {
        var plentiful = RecoveryThroughput.predict(1, 4, 1000, 4000, 1200,
                100, 90, 300, List.of()).orElseThrow();
        assertEquals(180, plentiful.getExpectedRate());
        assertEquals(110, RecoveryThroughput.predict(1, 4, 1000, 4000, 1200,
                100, 90, 110, List.of()).orElseThrow().getExpectedRate());
        assertEquals(90, RecoveryThroughput.predict(1, 4, 1000, 1000, 300,
                100, 90, 300, List.of()).orElseThrow().getExpectedRate());
        assertTrue(RecoveryThroughput.predict(0, 4, 1000, 1000, 300,
                100, 90, 300, List.of()).isEmpty());
        plentiful.setMeasuredFirstMinute(90.0);
        assertEquals(135, RecoveryThroughput.predict(1, 4, 1000, 4000, 1200,
                100, 90, 300, List.of(plentiful)).orElseThrow().getExpectedRate());
        assertEquals(0, RecoveryThroughput.predict(1, 4, 1000, 4000, 1199,
                100, 90, 300, List.of(plentiful)).orElseThrow().getMatchingTransitions());
    }

    @Test
    void replaySupplyAndProductiveHeadroomIndependentlyLimitTheTargetPoint() {
        var replay = new RecoveryThroughput.ReplayWork(100, 50, 2_000, 15, 0.25, 9, 120_000, true);
        var forecast = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of(), replay).orElseThrow();
        assertEquals(100 + 3_550 / 60.0, forecast.getAvailableWorkRate());
        double productive = 100 + 300 * .9 * .9 * Math.sqrt(.5);
        assertEquals(productive, forecast.getProductiveRate(), 1e-10);
        assertEquals(forecast.getAvailableWorkRate(), forecast.getExpectedRate());

        replay.setReplayRecords(20_000);
        var oldColdHistory = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of()).orElseThrow();
        oldColdHistory.setMeasuredFirstMinute(212.5);
        forecast = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of(oldColdHistory), replay).orElseThrow();
        assertEquals(productive, forecast.getExpectedRate(), 1e-10);
        assertEquals(0, forecast.getMatchingTransitions());

        replay.setOldBusyDuty(.9);
        var saturated = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                80, 80, 100, List.of(), replay).orElseThrow();
        assertNull(saturated.getReplayWork());
        assertEquals(80, saturated.getExpectedRate());
        replay.setOldBusyDuty(.25);
        replay.setOfferedRate(90);
        assertTrue(RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 90, List.of(), replay).orElseThrow().getExpectedRate() > 200);
        replay.setOfferedRate(100);
        var shrink = RecoveryThroughput.predict(1, 2, 1000, 500, 300,
                100, 100, 100, List.of(), replay).orElseThrow();
        assertNull(shrink.getReplayWork());
        assertEquals(100 * Math.sqrt(0.5), shrink.getExpectedRate());
        replay.setPendingRecords(501);
        assertNull(RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of(), replay).orElseThrow().getReplayWork());
    }

    @Test
    void givesPartialParallelismCreditWhenAbsoluteBufferSupportsInputLimitedWork() {
        var work = new RecoveryThroughput.ReplayWork(100, 20, 25_000, 15, 0.36, 9, 120_000, true);
        var original = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of(), work).orElseThrow();
        var narrow = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of(), work, 40, 100).orElseThrow();
        var wider = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of(), work, 67, 100).orElseThrow();

        assertEquals(original.getProductiveRate(), wider.getProductiveRateBeforeBufferAdjustment());
        assertTrue(wider.getProductiveRate() > narrow.getProductiveRate());
        assertTrue(narrow.getProductiveRate() > original.getProductiveRate());
        assertTrue(wider.getProductiveParallelismScale() > 1);
        assertTrue(wider.getProductiveParallelismScale() < Math.sqrt(2));
    }

    @Test
    void inputAvailabilityBoundsPersistenceAndEvenMatchedHistoricalProductivity() {
        var abundant = new RecoveryThroughput.ReplayWork(100, 0, 25_000, 15, 0.36, 9, 120_000, true);
        var previous = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of(), abundant, 67, 100).orElseThrow();
        previous.setMeasuredFirstMinute(400.0);

        var scarce = new RecoveryThroughput.ReplayWork(90, 0, 0, 0, 0.36, 10, 220_000, true);
        var forecast = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 90, List.of(previous), scarce, 67, 100).orElseThrow();
        assertEquals(1, forecast.getMatchingTransitions());
        assertEquals(90, forecast.getAvailableWorkRate());
        assertEquals(90, forecast.getExpectedRate());
        assertEquals(90, forecast.getHistoricalHighRate());
    }

    @Test
    void replayUsesCheckpointCounterBracketsAndBoundsMissingHistoryByAttemptCount() {
        var snapshots = new java.util.ArrayList<List<CacheCostSample>>();
        for (int seconds = 0; seconds <= 75; seconds += 15) {
            var sample = sample(0, seconds, 1_000 + 100L * seconds);
            sample.setBusyMillis(250.0 * seconds);
            snapshots.add(List.of(sample));
        }
        var bracketed = RecoveryThroughput.ReplayWork.from(snapshots, 100, 0, 15,
                9, 152_500).orElseThrow();
        assertTrue(bracketed.isCheckpointCounterBracketed());
        assertEquals(5_250, bracketed.getReplayRecords());
        assertEquals(0.25, bracketed.getOldBusyDuty());

        var older = RecoveryThroughput.ReplayWork.from(snapshots, 100, 0, 15,
                9, 105_000).orElseThrow();
        assertFalse(older.isCheckpointCounterBracketed());
        assertEquals(8_500, older.getReplayRecords());
        assertTrue(RecoveryThroughput.ReplayWork.from(snapshots, 100, 0, 15,
                9, 210_000).isEmpty());

        snapshots.get(3).get(0).setAttempt("another-attempt");
        assertTrue(RecoveryThroughput.ReplayWork.from(snapshots, 100, 0, 15,
                9, 152_500).isEmpty());
    }

    @Test
    void pressureCorrectionRequiresVerifiedContractionStateAndChangesSmoothlyWithOldLoad() {
        var fallback = coldContraction();
        double original = fallback.getExpectedRate();
        fallback.applyContractionPressure(4, 2000, 1000, 50, Double.NaN, Double.NaN, List.of());
        assertEquals(original, fallback.getExpectedRate());
        assertNull(fallback.getColdContractionMultiplier());

        var healthy = coldContraction();
        healthy.applyContractionPressure(4, 2000, 400, 50, 1, 0, List.of());
        assertEquals(original, healthy.getExpectedRate());

        var onset = coldContraction();
        onset.applyContractionPressure(4, 2000, 401, 50, 0.9, 0, List.of());
        assertTrue(onset.getExpectedRate() < original && onset.getExpectedRate() > original * 0.998);

        var strong = coldContraction();
        strong.applyContractionPressure(4, 2000, 1000, 50, 0.8, 0, List.of());
        double expectedMultiplier = 1 - 0.6 * 0.8 * (1 - Math.sqrt(0.2));
        assertEquals(original * expectedMultiplier, strong.getExpectedRate(), 1e-9);
        assertEquals(10, strong.getCheckpointStateToWriteBufferRatio());
        assertEquals(2.5, strong.getCheckpointStateToNativeRatio());

        var retained = RecoveryThroughput.predict(1, 2, 1000, 1000, 600,
                100, 100, 100, List.of()).orElseThrow();
        retained.setShrinkingCacheBelowWriteBuffer(true);
        retained.applyContractionPressure(4, 2000, 100_000, 50, 1, 100_000, List.of());
        assertEquals(100, retained.getExpectedRate());

        var growsPerSlot = RecoveryThroughput.predict(1, 2, 30L << 20, 71_652_692, 41L << 20,
                100, 100, 300, List.of()).orElseThrow();
        // A 41 MiB managed target can expand native cache per task. An old risk marker may
        // be present in serialized history but the physical contraction guard still applies.
        growsPerSlot.setShrinkingCacheBelowWriteBuffer(true);
        growsPerSlot.applyContractionPressure(4, 2000, 1000L << 20, 14L << 20, 1, 100_000, List.of());
        assertEquals(100 * Math.sqrt(2), growsPerSlot.getExpectedRate(), 1e-9);
        assertNull(growsPerSlot.getColdContractionMultiplier());

        var queued = coldContraction();
        queued.applyContractionPressure(4, 2000, 1000, 50, Double.NaN, 6000, List.of());
        assertEquals(original * (1 - 0.6 * 0.5 * (1 - Math.sqrt(0.2))), queued.getExpectedRate(), 1e-9);
    }

    @Test
    void pressureHistoryCalibratesOnlyMatchingPressureAdjustedTransitions() {
        var legacy = coldContraction();
        legacy.setMeasuredFirstMinute(1000.0);
        var adjusted = coldContraction();
        adjusted.applyContractionPressure(4, 2000, 1000, 50, 0.8, 0, List.of(legacy));
        assertEquals(0, adjusted.getMatchingTransitions());
        double prior = adjusted.getExpectedRate();
        adjusted.setMeasuredFirstMinute(prior * 0.8);

        var repeated = coldContraction();
        repeated.applyContractionPressure(7, 5000, 1000, 50, 0.8, 0, List.of(legacy, adjusted));
        assertEquals(1, repeated.getMatchingTransitions());
        assertEquals(prior * 0.9, repeated.getExpectedRate(), 1e-9);
    }

    @Test
    void checkpointPressureEvidenceExpiresAfterTwoConfiguredIntervals() {
        assertFalse(ScalingExecutor.recentPressureCheckpoint(null, 5000));
        assertFalse(ScalingExecutor.recentPressureCheckpoint(Duration.ZERO, 5000));
        assertFalse(ScalingExecutor.recentPressureCheckpoint(Duration.ofSeconds(90), -1));
        assertTrue(ScalingExecutor.recentPressureCheckpoint(Duration.ofSeconds(90), 180_000));
        assertFalse(ScalingExecutor.recentPressureCheckpoint(Duration.ofSeconds(90), 180_001));
    }

    @Test
    void unseenPressureUpdateUsesVerifiedLowerThroughputAndDampensUpwardBursts() {
        var forecast = coldContraction();
        forecast.applyContractionPressure(4, 2000, 1000, 50, 0.8, 0, List.of());
        double observed = forecast.getExpectedRate() / 3;
        assertTrue(forecast.usesObservedRecoveryRate(observed));
        assertEquals(observed, forecast.update(observed, 5));
        assertEquals(observed, forecast.update(observed, 15));
        assertEquals(0, forecast.update(0, 15));

        double burst = forecast.getExpectedRate() * 3;
        assertFalse(forecast.usesObservedRecoveryRate(burst));
        assertTrue(forecast.update(burst, 5) < burst);

        forecast.setMatchingTransitions(1);
        assertFalse(forecast.usesObservedRecoveryRate(observed));
        assertTrue(forecast.update(observed, 15) > observed);

        forecast.setMatchingTransitions(0);
        forecast.setShrinkingCacheBelowWriteBuffer(false);
        assertFalse(forecast.usesObservedRecoveryRate(observed));
        assertTrue(forecast.update(observed, 15) > observed);
    }

    @Test
    void learnsPressureRecoveryFromClosedExactGeometryWithinTheSameDeclaredScope() {
        var observed = new TreeMap<Instant, RecoveryThroughput>();
        var first = Instant.ofEpochSecond(200);
        var second = first.plusSeconds(100);
        observed.put(first, pressuredEpisode(22));
        var one = pressuredEpisode(0);
        double cold = one.getUncalibratedRate();
        one.applyPressureRecoveryHistory(observed);
        assertEquals(22.0, one.getExpectedRate(), 1e-9);
        assertEquals(cold, one.getUncalibratedRate());
        assertNull(one.getHistoricalLowRate());
        assertEquals(RecoveryThroughput.SupportStatus.SINGLE_MATCHING_CACHE_PRESSURE_RECOVERY, one.getSupportStatus());

        observed.put(second, pressuredEpisode(34));
        var changedScope = pressuredEpisode(1);
        changedScope.setPressureCalibrationScope("new-storage-generation");
        observed.put(second.plusSeconds(1), changedScope);
        var changedPressure = pressuredEpisode(1);
        changedPressure.setOldPressureDuty(0.5);
        observed.put(second.plusSeconds(2), changedPressure);
        var changedDeployment = pressuredEpisode(1);
        changedDeployment.setResourceInstanceId("another-deployment");
        observed.put(second.plusSeconds(3), changedDeployment);
        var changedJob = pressuredEpisode(1);
        changedJob.setJobId("other-job");
        observed.put(second.plusSeconds(4), changedJob);
        var changedGeometry = pressuredEpisode(1);
        changedGeometry.setTargetManagedBytesPerSlot(241);
        observed.put(second.plusSeconds(5), changedGeometry);
        observed.put(second.plusSeconds(6), pressuredEpisode(0));

        var repeated = pressuredEpisode(0);
        repeated.applyPressureRecoveryHistory(observed);
        assertEquals(2, repeated.getMatchingTransitions());
        assertEquals(0.28, repeated.getLearnedRecoveryRatio(), 1e-9);
        assertEquals(28.0, repeated.getExpectedRate(), 1e-9);
        assertEquals(22.0, repeated.getHistoricalLowRate(), 1e-9);
        assertEquals(34.0, repeated.getHistoricalHighRate(), 1e-9);
        assertEquals(first.toEpochMilli(), repeated.getOldestLearnedDecisionMillis());
        assertEquals(second.toEpochMilli(), repeated.getNewestLearnedDecisionMillis());

        var coldWithoutScope = pressuredEpisode(0);
        coldWithoutScope.setPressureCalibrationScope(null);
        coldWithoutScope.applyPressureRecoveryHistory(observed);
        assertEquals(cold, coldWithoutScope.getExpectedRate());
    }

    @Test
    void pressureHistoryExcludesExpiredAndNotYetIssuedDecisions() {
        var now = Instant.ofEpochSecond(600);
        var summary = new ScalingSummary(1, 2, Map.of());
        var observed = pressuredEpisode(22);
        observed.setLastObservationMillis(now.minusSeconds(30).toEpochMilli());
        summary.setRecoveryThroughput(observed);

        var futureObservation = new ScalingSummary(1, 2, Map.of());
        var notYetObserved = pressuredEpisode(22);
        notYetObserved.setLastObservationMillis(now.plusSeconds(1).toEpochMilli());
        futureObservation.setRecoveryThroughput(notYetObserved);
        var previous = new TreeMap<>(Map.of(now.minusSeconds(121), summary, now.minusSeconds(120), summary,
                now.minusSeconds(91), summary, now.minusSeconds(90), futureObservation, now, summary,
                now.plusSeconds(1), summary));
        var eligible = ScalingExecutor.pressureRecoveryHistory(previous, now, Duration.ofSeconds(120));
        assertEquals(List.of(now.minusSeconds(120), now.minusSeconds(91)), List.copyOf(eligible.keySet()));
        assertTrue(ScalingExecutor.pressureRecoveryHistory(previous, now, Duration.ZERO).isEmpty());
    }

    @Test
    void matchesNormalizedCacheExposureAcrossLargeLogicalStateGrowth() {
        var oldPressure = pressuredEpisode(22, 10_000);
        var lowerExposure = pressuredEpisode(60, 700);
        var current = pressuredEpisode(0, 50_000);
        var histories = new TreeMap<>(Map.of(Instant.ofEpochSecond(200), oldPressure,
                Instant.ofEpochSecond(300), lowerExposure));
        current.applyPressureRecoveryHistory(histories);
        assertEquals(1, current.getMatchingTransitions());
        assertEquals(22.0, current.getExpectedRate(), 1e-9);
    }

    @Test
    void adjustsAQualifiedSameJobDonorForHigherMeasuredCompactionPressure() {
        var donor = pressuredEpisode(22, 10_000);
        donor.setOldPressurePendingRecords(600.0);
        donor.setTargetBackloggedMillis(40_000);
        donor.setOldCompactionPressure(new org.apache.flink.autoscaler.a4s.CompactionPressure.Observation(
                140_000, 190_000, 190_100, 10_000, 1_000_000, 4_000_000, 80, 120));
        Instant previous = Instant.ofEpochSecond(200);
        var history = new TreeMap<>(Map.of(previous, donor));
        var current = compactionReturn();
        current.applyPressureRecoveryHistory(history);
        assertEquals(0, current.getMatchingTransitions());
        current.applyCompactionRecoveryHistory(history);
        assertEquals(11.0, current.getExpectedRate(), 1e-9);
        assertEquals(22.0, current.getCompactionDonorUnadjustedRate(), 1e-9);
        assertEquals(RecoveryThroughput.SupportStatus.AMPLIFICATION_ADJUSTED_CACHE_PRESSURE_RECOVERY,
                current.getSupportStatus());
        assertEquals(previous.toEpochMilli(), current.getCompactionDonorDecisionMillis());
        assertNull(current.getHistoricalLowRate());

        donor.setTargetBackloggedMillis(29_999);
        var insufficientTargetQueue = compactionReturn();
        insufficientTargetQueue.applyCompactionRecoveryHistory(history);
        assertNull(insufficientTargetQueue.getCompactionAdjustedRate());
        assertEquals(insufficientTargetQueue.getUncalibratedRate(), insufficientTargetQueue.getExpectedRate());

        donor.setTargetBackloggedMillis(40_000);
        donor.setJobId("unrelated");
        var separate = compactionReturn();
        separate.applyCompactionRecoveryHistory(history);
        assertNull(separate.getCompactionAdjustedRate());
        donor.setJobId("job");

        var incompatibleWrites = compactionReturn();
        incompatibleWrites.getOldCompactionPressure().setMaxWriteBytesPerRecord(45);
        incompatibleWrites.applyCompactionRecoveryHistory(history);
        assertNull(incompatibleWrites.getCompactionAdjustedRate());
    }

    private static RecoveryThroughput compactionReturn() {
        var forecast = pressuredEpisode(0, 20_000);
        forecast.setOldPressurePendingRecords(1_500.0);
        forecast.setOldCompactionPressure(new org.apache.flink.autoscaler.a4s.CompactionPressure.Observation(
                8_100_000, 8_150_000, 8_150_100, 10_000, 1_000_000, 8_000_000, 85, 115));
        return forecast;
    }

    private static RecoveryThroughput pressuredEpisode(long measuredRate) {
        return pressuredEpisode(measuredRate, 1_000);
    }

    private static RecoveryThroughput pressuredEpisode(long measuredRate, long stateBytes) {
        var forecast = coldContraction();
        forecast.setJobId("job");
        forecast.setResourceInstanceId("deployment");
        forecast.setPressureCalibrationScope("workload/runtime/volume generation");
        forecast.setPressureWriteBufferBytesPerSlot(50L);
        forecast.setPressureMemtableBytes(100L);
        forecast.applyContractionPressure(4, 2_000, stateBytes, 50, 0.8, 20, List.of());
        if (measuredRate > 0) {
            var start = List.of(sample(0, 0, 100), sample(1, 0, 100));
            var end = List.of(sample(0, 60, 100 + measuredRate * 30),
                    sample(1, 60, 100 + measuredRate * 30));
            start.forEach(task -> task.setCapacityBytes(200));
            end.forEach(task -> task.setCapacityBytes(200));
            assertTrue(forecast.matchesTarget(start));
            assertTrue(forecast.matchesTarget(end));
            forecast.beginEpisode(129_000, start, 130_000);
            forecast.setEpisodeAdvanced(true);
            assertTrue(forecast.captureFirstMinute(end, 60));
            forecast.remember(end, 190_000);
            forecast.close();
        }
        return forecast;
    }

    private static RecoveryThroughput coldContraction() {
        var forecast = RecoveryThroughput.predict(1, 2, 1000, 400, 240,
                100, 100, 100, List.of()).orElseThrow();
        forecast.setShrinkingCacheBelowWriteBuffer(true);
        return forecast;
    }

    @Test
    void publishedFootprintIssuesBeforeRestoreAndUpdatesInsideStabilization() {
        var id = new JobVertexID();
        var metrics = new EnumMap<ScalingMetric, EvaluatedScalingMetric>(ScalingMetric.class);
        metrics.put(ScalingMetric.PARALLELISM, EvaluatedScalingMetric.of(1));
        metrics.put(ScalingMetric.TRUE_PROCESSING_RATE, EvaluatedScalingMetric.avg(26000));
        metrics.put(ScalingMetric.A4S_NATIVE_CACHE_BYTES, EvaluatedScalingMetric.of(139810133));
        metrics.put(ScalingMetric.A4S_OBSERVED_WALL_THROUGHPUT, EvaluatedScalingMetric.of(22000));
        metrics.put(ScalingMetric.A4S_CURRENT_WALL_THROUGHPUT_FORECAST, EvaluatedScalingMetric.of(5000));
        metrics.put(ScalingMetric.A4S_UNCAPPED_CURRENT_WALL_THROUGHPUT_FORECAST, EvaluatedScalingMetric.of(20000));
        metrics.put(ScalingMetric.TARGET_DATA_RATE, EvaluatedScalingMetric.avg(32000));
        var evaluated = new EvaluatedMetrics(Map.of(id, metrics), Map.of());
        var summary = new ScalingSummary(1, 2, metrics);
        Map<JobVertexID, ScalingSummary> summaries = new HashMap<>(Map.of(id, summary));
        var applied = new ScalingConfigurations.ScalingConfiguration(evaluated.getVertexMetrics(), summaries);
        applied.getScaling().get(id).setManagedMemoryMB(79.5);
        var job = new JobID();
        ScalingExecutor.forecastRecovery(new Configuration(), job, applied, evaluated, summaries, Map.of());
        RecoveryThroughput forecast = summary.getRecoveryThroughput();
        assertEquals(80L << 20, forecast.getTargetManagedBytesPerSlot());
        assertEquals(139810132, forecast.getTargetNativeBytes());
        assertEquals(20000, forecast.getExpectedRate(), 0.001);
        assertTrue(metrics.containsKey(ScalingMetric.A4S_TARGET_WALL_THROUGHPUT_FORECAST));

        var start = Instant.ofEpochSecond(100);
        SortedMap<Instant, ScalingSummary> decisions = new TreeMap<>(Map.of(start, summary));
        var collected = new CollectedMetricHistory(null, Collections.emptySortedMap(), start.plusSeconds(30));
        var history = new TreeMap<Instant, CollectedMetrics>();
        collected.setStabilizationHistory(history);
        var issued = new HashMap<JobVertexID, Double>();
        var tracking = new ScalingTracking();
        tracking.addScalingRecord(start, new ScalingRecord(Duration.ofSeconds(30)));
        for (int elapsed : new int[]{0, 15, 55, 61}) {
            var snapshot = new CollectedMetrics();
            var first = sample(0, elapsed, 100L + elapsed * 5000L);
            var second = sample(1, elapsed, 200L + elapsed * 5000L);
            snapshot.setCacheCostSamples(Map.of(id, List.of(first, second)));
            history.put(start.plusSeconds(30 + elapsed), snapshot);
            boolean persisted = JobAutoScalerImpl.updateRecoveryForecasts(collected, Map.of(id, decisions), tracking, job, Duration.ofMinutes(15), issued);
            assertTrue(persisted);
            if (elapsed == 15) {
                assertTrue(issued.get(id) > 10000 && issued.get(id) < 15000);
                var empty = new EvaluatedMetrics(new HashMap<>(), Map.of());
                JobAutoScalerImpl.publishRecoveryMetrics(empty, issued, Map.of(id, decisions));
                assertEquals(0, empty.getVertexMetrics().get(id).get(ScalingMetric.A4S_TARGET_CACHE_PRESSURE_RISK).getCurrent());
                assertNotNull(empty.getVertexMetrics().get(id).get(ScalingMetric.A4S_RECOVERY_WALL_THROUGHPUT_FORECAST));
                assertFalse(empty.getVertexMetrics().get(id).containsKey(ScalingMetric.TRUE_PROCESSING_RATE));
                issued.clear();
                assertFalse(JobAutoScalerImpl.updateRecoveryForecasts(collected, Map.of(id, decisions),
                        tracking, job, Duration.ofMinutes(15), issued));
                assertTrue(issued.isEmpty());
            }
        }
        assertEquals(10000.0, forecast.getMeasuredFirstMinute());
        assertNull(forecast.getStartSamples());
        assertEquals(61.0, forecast.getMeasuredIntervalSeconds());
        assertTrue(collected.getMetricHistory().isEmpty());
    }

    @Test
    void staleJobInterveningRestartAndSupersededRequestsCannotSeedACalibration() {
        var id = new JobVertexID();
        var job = new JobID();
        Instant decision = Instant.ofEpochSecond(80);
        var snapshot = new CollectedMetrics();
        snapshot.setCacheCostSamples(Map.of(id, List.of(sample(0, 10, 400))));
        for (int scenario = 0; scenario < 4; scenario++) {
            var recovery = RecoveryThroughput.predict(2, 1, 200000000, 69905066, 80L << 20,
                    100, 90, 200, List.of()).orElseThrow();
            recovery.setJobId(job.toString());
            var summary = new ScalingSummary(2, 1, Map.of());
            summary.setRecoveryThroughput(recovery);
            var decisions = new TreeMap<>(Map.of(decision, summary));
            var tracker = new ScalingTracking();
            tracker.addScalingRecord(scenario == 0 ? decision.plusSeconds(1) : decision, new ScalingRecord());
            if (scenario == 1) {
                recovery.setRunningGenerationMillis(90000L);
                recovery.setStartSamples(List.of(sample(0, -30, 1)));
                recovery.setEpisodeAdvanced(true);
            }
            var samples = new TreeMap<>(Map.of(Instant.ofEpochSecond(140), snapshot));
            var collected = new CollectedMetricHistory(null, samples,
                    scenario == 3 ? decision.plusSeconds(901) : Instant.ofEpochSecond(130));
            var issued = new HashMap<JobVertexID, Double>();
            assertTrue(JobAutoScalerImpl.updateRecoveryForecasts(collected, Map.of(id, decisions), tracker,
                    scenario == 2 ? new JobID() : job, Duration.ofMinutes(15), issued));
            assertTrue(recovery.isClosed());
            assertNull(recovery.getStartSamples());
            assertTrue(issued.isEmpty());
        }
    }

    @Test
    void failedZeroReadAttemptsLeaveTheAuthorizedForecastPendingUntilInputResumes() {
        var id = new JobVertexID();
        var job = new JobID();
        Instant decision = Instant.ofEpochSecond(80);
        var forecast = RecoveryThroughput.predict(1, 2, 139810133, 139810132, 80L << 20,
                12000, 12000, 12000, List.of()).orElseThrow();
        forecast.setJobId(job.toString());
        var summary = new ScalingSummary(1, 2, Map.of());
        summary.setRecoveryThroughput(forecast);
        var decisions = Map.<JobVertexID, SortedMap<Instant, ScalingSummary>>of(
                id, new TreeMap<>(Map.of(decision, summary)));
        var tracker = new ScalingTracking();
        tracker.addScalingRecord(decision, new ScalingRecord());
        var issued = new HashMap<JobVertexID, Double>();

        for (int attempt = 0; attempt < 2; attempt++) {
            var start = Instant.ofEpochSecond(130 + 10 * attempt);
            var snapshot = recoverySnapshot(id, attempt, 5 + 10 * attempt, 0);
            var collected = new CollectedMetricHistory(null,
                    new TreeMap<>(Map.of(start.plusSeconds(5), snapshot)), start);
            assertFalse(JobAutoScalerImpl.updateRecoveryForecasts(collected, decisions, tracker,
                    job, Duration.ofMinutes(15), issued));
            assertFalse(forecast.isClosed());
            assertNull(forecast.getRunningGenerationMillis());
            assertNull(forecast.getStartSamples());
            assertTrue(issued.isEmpty());
        }

        // Older serialized forecasts recorded a running generation even before they saw input.
        forecast.setRunningGenerationMillis(140_000L);
        var running = Instant.ofEpochSecond(150);
        var history = new TreeMap<>(Map.of(running.plusSeconds(5), recoverySnapshot(id, 2, 25, 150)));
        var collected = new CollectedMetricHistory(null, history, running);
        assertTrue(JobAutoScalerImpl.updateRecoveryForecasts(collected, decisions, tracker,
                job, Duration.ofMinutes(15), issued));
        assertEquals(150_000L, forecast.getRunningGenerationMillis());
        assertTrue(issued.isEmpty());

        history.put(running.plusSeconds(20), recoverySnapshot(id, 2, 40, 75_150));
        assertTrue(JobAutoScalerImpl.updateRecoveryForecasts(collected, decisions, tracker,
                job, Duration.ofMinutes(15), issued));
        assertTrue(issued.get(id) < 12000 && issued.get(id) > 10000);

        var postProductivityRestart = running.plusSeconds(25);
        var other = new CollectedMetricHistory(null, new TreeMap<>(Map.of(
                postProductivityRestart.plusSeconds(5), recoverySnapshot(id, 3, 50, 150))),
                postProductivityRestart);
        issued.clear();
        assertTrue(JobAutoScalerImpl.updateRecoveryForecasts(other, decisions, tracker,
                job, Duration.ofMinutes(15), issued));
        assertTrue(forecast.isClosed());
        assertNull(forecast.getMeasuredFirstMinute());
        assertTrue(issued.isEmpty());
    }

    @Test
    void stalledPositiveAndInterruptedAdvancingRostersKeepSeparateRecoveryEpisodes() {
        var id = new JobVertexID();
        var job = new JobID();
        Instant decision = Instant.ofEpochSecond(80);
        var forecast = RecoveryThroughput.predict(1, 2, 139810133, 139810132, 80L << 20,
                12000, 12000, 12000, List.of()).orElseThrow();
        forecast.setJobId(job.toString());
        forecast.setResourceInstanceId("uid");
        var summary = new ScalingSummary(1, 2, Map.of());
        summary.setRecoveryThroughput(forecast);
        var decisions = Map.<JobVertexID, SortedMap<Instant, ScalingSummary>>of(
                id, new TreeMap<>(Map.of(decision, summary)));
        var tracking = new ScalingTracking();
        tracking.addScalingRecord(decision, new ScalingRecord());
        var issued = new HashMap<JobVertexID, Double>();

        var history = new TreeMap<Instant, CollectedMetrics>();
        var first = new CollectedMetricHistory(null, Collections.emptySortedMap(), Instant.ofEpochSecond(130));
        first.setStabilizationHistory(history);
        history.put(Instant.ofEpochSecond(135), recoverySnapshot(id, 1, 5, 100));
        assertTrue(JobAutoScalerImpl.updateRecoveryForecasts(first, decisions, tracking, job,
                "uid", Duration.ofMinutes(15), Duration.ofSeconds(90), issued));
        var stalled = recoverySnapshot(id, 1, 20, 100);
        stalled.getCacheCostSamples().get(id).get(0).setObservedAtMillis(135_000);
        history.put(Instant.ofEpochSecond(150), stalled);
        assertFalse(JobAutoScalerImpl.updateRecoveryForecasts(first, decisions, tracking, job,
                "uid", Duration.ofMinutes(15), Duration.ofSeconds(90), issued));
        assertFalse(forecast.hasAdvancingEpisode());
        assertTrue(issued.isEmpty());

        for (int attempt = 2; attempt <= 3; attempt++) {
            Instant running = Instant.ofEpochSecond(240 + (attempt - 2) * 30);
            int offset = (int) (running.getEpochSecond() - 130);
            var episode = new CollectedMetricHistory(null, Collections.emptySortedMap(), running);
            var observations = new TreeMap<>(Map.of(running.plusSeconds(5), recoverySnapshot(id, attempt, offset + 5, 10)));
            episode.setStabilizationHistory(observations);
            assertTrue(JobAutoScalerImpl.updateRecoveryForecasts(episode, decisions, tracking, job,
                    "uid", Duration.ofMinutes(15), Duration.ofSeconds(90), issued));
            assertEquals(attempt, forecast.getRecoveryEpisode());
            assertFalse(forecast.hasAdvancingEpisode());
            assertNull(forecast.getMeasuredFirstMinute());
            assertTrue(issued.isEmpty());

            observations.put(running.plusSeconds(20), recoverySnapshot(id, attempt, offset + 20, 60_010));
            assertTrue(JobAutoScalerImpl.updateRecoveryForecasts(episode, decisions, tracking, job,
                    "uid", Duration.ofMinutes(15), Duration.ofSeconds(90), issued));
            assertTrue(forecast.hasAdvancingEpisode());
            assertEquals(forecast.update(8_000, 15), issued.remove(id));
        }

        var replaced = new CollectedMetricHistory(null, history, Instant.ofEpochSecond(300));
        assertTrue(JobAutoScalerImpl.updateRecoveryForecasts(replaced, decisions, tracking, job,
                "different-uid", Duration.ofMinutes(15), Duration.ofSeconds(90), issued));
        assertTrue(forecast.isClosed());
        assertTrue(issued.isEmpty());
    }

    @Test
    void publicPointCarriesProvisionalSupportAndRiskAtTheRequestedFootprint() throws Exception {
        var vertex = new JobVertexID();
        var decision = Instant.ofEpochSecond(100);
        var forecast = RecoveryThroughput.predict(1, 4, 160000000, 125000000, 41L << 20,
                26000, 25000, 80000, List.of()).orElseThrow();
        forecast.setShrinkingCacheBelowWriteBuffer(true);
        assertEquals(RecoveryThroughput.SupportStatus.PROVISIONAL_UNSEEN_TRANSITION_WITH_CACHE_PRESSURE,
                forecast.getSupportStatus());
        var metrics = new EnumMap<ScalingMetric, EvaluatedScalingMetric>(ScalingMetric.class);
        ScalingExecutor.recordTargetMetrics(metrics, forecast);
        assertEquals(0, metrics.get(ScalingMetric.A4S_TARGET_MATCHING_TRANSITIONS).getCurrent());
        assertEquals(1, metrics.get(ScalingMetric.A4S_TARGET_CACHE_PRESSURE_RISK).getCurrent());
        assertEquals(0, metrics.get(ScalingMetric.A4S_TARGET_CONTRACTION_STATE_EVIDENCE).getCurrent());
        var messages = new HashMap<String, String>();
        AutoScalerEventHandler<Integer, JobAutoScalerContext<Integer>> handler =
                (ctx, type, reason, message, key, interval) -> messages.put(reason, message);
        handler.handleTargetForecastEvent(null, vertex, decision, forecast);
        var message = messages.get("TargetThroughputForecast");
        assertTrue(message.contains("P4 with 41.0 MiB"));
        assertTrue(message.contains("22097 input records/s"));
        assertTrue(message.contains("Provisional"));
        assertTrue(message.contains("can be much lower"));
        assertTrue(message.contains("Insufficient recent logical vertex state"));
        var mapper = new org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper();
        var stored = mapper.writeValueAsString(forecast);
        assertTrue(stored.contains("PROVISIONAL_UNSEEN_TRANSITION_WITH_CACHE_PRESSURE"));
        assertEquals(forecast, mapper.readValue(stored, RecoveryThroughput.class));

        forecast.setMeasuredFirstMinute(2000.0);
        var repeat = RecoveryThroughput.predict(1, 4, 160000000, 125000000, 41L << 20,
                26000, 25000, 80000, List.of(forecast)).orElseThrow();
        assertEquals(RecoveryThroughput.SupportStatus.MATCHING_RECOVERY_HISTORY, repeat.getSupportStatus());
        handler.handleTargetForecastEvent(null, vertex, decision, repeat);
        assertTrue(messages.get("TargetThroughputForecast").contains("historical ratios gives 2000 to 2000"));
    }

    @Test
    void firstMinuteEndsAtEachTaskBoundaryDespiteNonuniformRatesAndClocks() throws Exception {
        var id = new JobVertexID();
        var job = new JobID();
        var start = Instant.ofEpochSecond(100);
        var forecast = RecoveryThroughput.predict(1, 2, 139810133, 139810132, 80L << 20,
                100, 90, 200, List.of()).orElseThrow();
        forecast.setJobId(job.toString());
        var summary = new ScalingSummary(1, 2, Map.of());
        summary.setRecoveryThroughput(forecast);
        var decisions = new TreeMap<>(Map.of(start, summary));
        var tracker = new ScalingTracking();
        tracker.addScalingRecord(start, new ScalingRecord(Duration.ofSeconds(30)));
        var history = new TreeMap<Instant, CollectedMetrics>();
        var collected = new CollectedMetricHistory(null, history, start.plusSeconds(30));
        var issued = new HashMap<JobVertexID, Double>();
        // At the third poll one task has crossed its minute and the second is still at 58s.
        for (long[] tick : new long[][] {
                {0, 100, 0, 200}, {50, 600, 50, 700}, {62, 1800, 58, 700}, {72, 8800, 68, 1700}}) {
            var first = sample(0, (int) tick[0], tick[1]);
            var second = sample(1, (int) tick[2], tick[3]);
            var snapshot = new CollectedMetrics();
            snapshot.setCacheCostSamples(Map.of(id, List.of(first, second)));
            history.put(Instant.ofEpochMilli(Math.max(first.getObservedAtMillis(), second.getObservedAtMillis())), snapshot);
            JobAutoScalerImpl.updateRecoveryForecasts(collected, Map.of(id, decisions), tracker,
                    job, Duration.ofMinutes(15), issued);
            if (tick[0] == 62) {
                assertFalse(forecast.isClosed());
                var mapper = new org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper();
                forecast = mapper.readValue(mapper.writeValueAsBytes(forecast), RecoveryThroughput.class);
                summary.setRecoveryThroughput(forecast);
            }
        }
        // At t=60 the two tasks have processed 1500 and 700 records, respectively.
        assertEquals(2200.0 / 60.0, forecast.getMeasuredFirstMinute(), 1e-10);
        assertEquals(70.0, forecast.getMeasuredIntervalSeconds());
        assertEquals(12.0, forecast.getMaximumInterpolationSeconds());
        assertTrue(forecast.isClosed());
    }

    @Test
    void sparseCalibrationRequiresAnExactMinuteOrACloseBracketingSample() {
        for (int elapsed : new int[] {60, 69}) {
            var forecast = RecoveryThroughput.predict(1, 1, 3000000, 69905066, 80L << 20,
                    100, 90, 200, List.of()).orElseThrow();
            var first = List.of(sample(0, 0, 100));
            forecast.setStartSamples(first);
            forecast.remember(first, first.get(0).getObservedAtMillis());
            assertTrue(forecast.captureFirstMinute(List.of(sample(0, elapsed, 6100)), elapsed));
            if (elapsed == 60) {
                assertEquals(100, forecast.getMeasuredFirstMinute());
                assertEquals(0, forecast.getMaximumInterpolationSeconds());
            } else {
                assertNull(forecast.getMeasuredFirstMinute());
            }
        }
    }

    @Test
    void resetsAndUnrealizedGeometryCannotCalibrateTheTarget() {
        var before = sample(0, 1, 100);
        var after = sample(0, 16, 500);
        after.setAttempt("replacement");
        assertTrue(RecoveryThroughput.measuredRate(List.of(before), List.of(after), 5, 60).isEmpty());
        after.setAttempt(before.getAttempt());
        after.setRecordsIn(50);
        assertTrue(RecoveryThroughput.measuredRate(List.of(before), List.of(after), 5, 60).isEmpty());
        var forecast = RecoveryThroughput.predict(1, 1, 100, 200, 256, 100, 100, 100, List.of()).orElseThrow();
        assertFalse(forecast.matchesTarget(List.of(before)));
        var balanced = RecoveryThroughput.predict(1, 2, 100, 139810132, 80L << 20,
                100, 100, 100, List.of()).orElseThrow();
        var left = sample(0, 10, 10);
        var right = sample(1, 10, 10);
        left.setCapacityBytes(left.getCapacityBytes() - 1);
        right.setCapacityBytes(right.getCapacityBytes() + 1);
        assertFalse(balanced.matchesTarget(List.of(left, right)));
        balanced.remember(List.of(left, right), right.getObservedAtMillis());
        right.setRecordsIn(9);
        assertTrue(balanced.countersRegressed(List.of(left, right)));
        right.setRecordsIn(10);
        left.setObservedAtMillis(left.getObservedAtMillis() - 1);
        assertTrue(balanced.countersRegressed(List.of(left, right)));
        balanced.close();
        assertNull(balanced.getLastRecords());
        assertEquals(0, forecast.update(0, 15));
        assertTrue(forecast.update(1, 15) < 2);
    }

    @Test
    void plannerAnchorsTheShortCurveAtTheActualLongWindowMissFraction() {
        var curve = new MissRateCurve(List.of(new MissRateCurve.Point(50L << 20, 0.9),
                new MissRateCurve.Point(100L << 20, 0.1), new MissRateCurve.Point(200L << 20, 0.05)));
        // At P1, 50% resident misses means 15 microseconds per input despite the last MRC at 10%.
        var exact = MemoryParallelismCurve.fromAnchoredMissRateCurve(1 / 15e-6, 10e-6, 10e-6,
                1, 2, curve, Double.NaN, 100L << 20, 0.5);
        assertEquals(100, exact.getMemoryMbForParallelism(1).orElseThrow());
        assertFalse(exact.hasSupportedCacheSize(2));
        var tooFast = MemoryParallelismCurve.fromAnchoredMissRateCurve(1 / 14e-6, 10e-6, 10e-6,
                1, 1, curve, Double.NaN, 100L << 20, 0.5);
        assertTrue(tooFast.getPoints().isEmpty());
        var outside = MemoryParallelismCurve.fromAnchoredMissRateCurve(10, 10e-6, 10e-6,
                1, 2, curve, Double.NaN, 220L << 20, 0.5);
        assertTrue(outside.getPoints().isEmpty());
    }

    private static CacheCostSample sample(int subtask, int seconds, long records) {
        var sample = new CacheCostSample();
        sample.setSubtask(subtask);
        sample.setAttempt("attempt-" + subtask);
        sample.setCacheId(47 + subtask);
        sample.setCapacityBytes(69905066);
        sample.setObservedAtMillis(130000 + 1000L * seconds);
        sample.setRecordsIn(records);
        return sample;
    }

    private static CollectedMetrics recoverySnapshot(JobVertexID vertex, int attempt, int seconds, long records) {
        var first = sample(0, seconds, records);
        var second = sample(1, seconds, records);
        first.setAttempt(attempt + "-0");
        second.setAttempt(attempt + "-1");
        var snapshot = new CollectedMetrics();
        snapshot.setCacheCostSamples(Map.of(vertex, List.of(first, second)));
        return snapshot;
    }
}
