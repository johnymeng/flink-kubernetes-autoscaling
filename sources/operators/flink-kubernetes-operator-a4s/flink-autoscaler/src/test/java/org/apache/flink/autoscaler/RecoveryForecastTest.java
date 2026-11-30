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
    void publishedFootprintIssuesBeforeRestoreAndUpdatesInsideStabilization() {
        var id = new JobVertexID();
        var metrics = new EnumMap<ScalingMetric, EvaluatedScalingMetric>(ScalingMetric.class);
        metrics.put(ScalingMetric.PARALLELISM, EvaluatedScalingMetric.of(1));
        metrics.put(ScalingMetric.TRUE_PROCESSING_RATE, EvaluatedScalingMetric.avg(26000));
        metrics.put(ScalingMetric.A4S_NATIVE_CACHE_BYTES, EvaluatedScalingMetric.of(139810133));
        metrics.put(ScalingMetric.A4S_OBSERVED_WALL_THROUGHPUT, EvaluatedScalingMetric.of(22000));
        metrics.put(ScalingMetric.A4S_CURRENT_WALL_THROUGHPUT_FORECAST, EvaluatedScalingMetric.of(20000));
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
        for (int elapsed : new int[]{0, 15, 61}) {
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
}
