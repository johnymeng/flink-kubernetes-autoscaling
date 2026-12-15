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


package io.a4s.core;

import io.a4s.api.CacheMemoryConversion;
import io.a4s.api.CachePoint;
import io.a4s.api.CacheTimingSample;
import io.a4s.api.CacheTimingWindow;
import io.a4s.api.ClusterSnapshot;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.OperatorTelemetry;
import io.a4s.api.PlatformCapabilities;
import io.a4s.api.PolicyConfiguration;
import io.a4s.api.PolicyState;
import io.a4s.api.ScalingConstraints;
import io.a4s.api.ScalingPlan;
import io.a4s.api.ThroughputCalibration;
import io.a4s.api.Worker;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OnlineCacheCostTest {
    private static final long NOW = 200_000L;
    private static final long CAPACITY = 56L << 20;

    @Test
    void independentlyLearnsDifferentBaselinesAndMissCostsFromTheSameProtocol() {
        checkFit(4, 2, 24, 9, 0);
        checkFit(4, 3, 40, 33, 4);
        checkFit(3, 5, 18, 17, 5);
        checkFit(2, 7, 53, 65, 7);
    }

    @Test
    void dropsPreviousAttemptStaleSkewedAndUnqualifiedWindows() {
        var config = new OperatorConfiguration(1, CAPACITY, 64L << 20, 1.0);
        var before = List.of(sample(0, "first", NOW - 60_000, 0, 0, 0, 0, 0));
        var after = List.of(sample(0, "first", NOW, 600_000, 2, 20, 4, 5));
        assertTrue(OnlineCacheCost.fit(window(config, before, after), NOW).isPresent());
        assertTrue(OnlineCacheCost.fit(window(config, before, after), NOW + 12_001).isEmpty());
        assertTrue(OnlineCacheCost.fit(window(config, before, before), NOW).isEmpty());
        var restarted = List.of(sample(0, "second", NOW, 600_000, 2, 20, 4, 5));
        assertTrue(OnlineCacheCost.fit(window(config, before, restarted), NOW).isEmpty());
        var tooFewMissTimings = List.of(sample(0, "first", NOW, 60, 2, 20, 4, 5));
        assertTrue(OnlineCacheCost.fit(window(config, before, tooFewMissTimings), NOW).isEmpty());
        assertTrue(OnlineCacheCost.fit(window(config, before, List.of()), NOW).isEmpty());
        var wide = new OperatorConfiguration(2, CAPACITY, 64L << 20, 1.0);
        var skewedBefore = List.of(before.get(0), sample(1, "other", NOW - 62_001, 0, 0, 0, 0, 0));
        var skewedAfter = List.of(after.get(0), sample(1, "other", NOW - 2_001, 600_000, 2, 20, 4, 5));
        assertTrue(OnlineCacheCost.fit(window(wide, skewedBefore, skewedAfter), NOW).isEmpty());
    }

    @Test
    void picksABoundedSameParallelismTrialOnlyWhenQualifiedTimingsSupportIt() {
        var conversion = new CacheMemoryConversion(new BigDecimal("3"), 3);
        var allocation = new OperatorConfiguration(2, CAPACITY, CAPACITY, 1.0);
        var telemetry = new OperatorTelemetry(30_000.0, null, 30_000.0, .96, .02, .02,
                null, 720L << 20, 180L << 20, CAPACITY * 2, 400L << 20, 120_000L, 110_000L,
                null, null, null, Map.of("0", "a", "1", "b"), CAPACITY * 2);
        var operator = new OperatorMetrics("test", "vertex", true, allocation,
                2, 2, List.of(2), 2, true, 40_000.0, List.of(),
                OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES,
                List.of(new CachePoint(2 * CAPACITY, .50), new CachePoint(4 * CAPACITY, .30)),
                null, telemetry);
        var support = PlatformCapabilities.Support.WITH_RESTART;
        var capabilities = new PlatformCapabilities(Map.of(
                PlatformCapabilities.Action.PARALLELISM, support,
                PlatformCapabilities.Action.CACHE_PER_TASK, support,
                PlatformCapabilities.Action.MANAGED_MEMORY_PER_TASK, support,
                PlatformCapabilities.Action.STATEFUL_RECOVERY, support));
        var snapshot = new ClusterSnapshot("job", "snapshot", "generation", NOW, 100_000, NOW,
                true, List.of(operator), List.of(new Worker("a", 512L << 20, 4.0),
                        new Worker("b", 512L << 20, 4.0)), null, null, false, capabilities);
        var constraints = new ScalingConstraints(0, Long.MAX_VALUE, null, 2 * CAPACITY, 8.0,
                0, 60_000, null, null, null, false, true);
        var policy = new PolicyConfiguration(PolicyConfiguration.Mode.CACHE, 4, 20e-6, 70e-6,
                0, null, conversion, true);
        var capacity = new ThroughputCalibration.CapacityEvidence(.96, .02, .02, 1.0, .50);
        var calibration = new ThroughputCalibration("job", "generation", allocation, NOW - 20_000, NOW,
                600_000, true, .75, new ThroughputCalibration.ObservedRateRange(30_000, 30_000),
                ThroughputCalibration.Kind.CAPACITY, capacity);
        var cold = new EvaluationRequest(EvaluationRequest.SCHEMA_VERSION, snapshot, constraints, policy,
                new PolicyState(1, null), NOW, null, null, Map.of("test", calibration));
        var engine = new A4sPolicy();
        assertEquals(ScalingPlan.Action.INFEASIBLE_CONFIGURATION, engine.evaluate(cold).action);

        var before = List.of(sample(0, "a", NOW - 61_000, 0, 0, 0, 0, 0),
                sample(1, "b", NOW - 61_000, 0, 0, 0, 0, 0));
        var after = List.of(sample(0, "a", NOW - 1000, 600_000, 2, 20, 40, 0),
                sample(1, "b", NOW - 1000, 600_000, 2, 20, 40, 0));
        var learned = cold.withCacheTimingWindows(Map.of("test", window(allocation, before, after)));
        var plan = engine.evaluate(learned);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action, plan.rationale);
        assertEquals(A4sPolicy.ONLINE_CACHE_MODEL_VERSION, plan.modelVersion);
        var decision = plan.operators.get("test");
        assertEquals(2, decision.target.parallelism);
        assertEquals(2 * CAPACITY, decision.target.managedMemoryPerTaskBytes);
        assertNull(decision.predictedRecordsPerSecond);
        assertTrue(engine.isApplicable(learned, plan, NOW));
        assertFalse(engine.isApplicable(learned, plan, NOW + 11_001));

        var brief = withCapacityWindows(learned, allocation, capacity, 36_700, 36_700, 1);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, engine.evaluate(brief).action);
        assertFalse(engine.isApplicable(brief, plan, NOW));

        var sustained = withCapacityWindows(learned, allocation, capacity, 36_700, 37_100, 2);
        var sustainedPlan = engine.evaluate(sustained);
        assertEquals(ScalingPlan.Action.RESCALE, sustainedPlan.action, sustainedPlan.rationale);
        assertEquals("ONLINE_CACHE_MEMORY_TRIAL", sustainedPlan.operators.get("test").limitingResource);
        assertTrue(engine.isApplicable(sustained, sustainedPlan, NOW));

        var newerShortfall = withCapacityWindows(learned, allocation, capacity,
                36_700, 41_000, 3, new ThroughputCalibration.CapacityWindow(NOW - 40_000, NOW - 20_000, 36_900));
        assertEquals("ONLINE_CACHE_MEMORY_TRIAL",
                engine.evaluate(newerShortfall).operators.get("test").limitingResource);

        var nearTarget = withCapacityWindows(learned, allocation, capacity, 36_700, 41_000, 2);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, engine.evaluate(nearTarget).action);

        var wrongExecution = new CacheTimingWindow("job", "old", allocation, before, after);
        assertEquals(ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                engine.evaluate(cold.withCacheTimingWindows(Map.of("test", wrongExecution))).action);
    }

    private static EvaluationRequest withCapacityWindows(EvaluationRequest request,
            OperatorConfiguration allocation, ThroughputCalibration.CapacityEvidence evidence,
            long rate, long maximumRate, int windows) {
        return withCapacityWindows(request, allocation, evidence, rate, maximumRate, windows, null);
    }

    private static EvaluationRequest withCapacityWindows(EvaluationRequest request,
            OperatorConfiguration allocation, ThroughputCalibration.CapacityEvidence evidence,
            long rate, long maximumRate, int windows, ThroughputCalibration.CapacityWindow previous) {
        long duration = windows * 20_000L;
        var timing = new ThroughputCalibration.ObservedTiming(rate, NOW,
                duration * 1_000_000L, duration * 1_000_000L, 0);
        var regime = new ThroughputCalibration.ReferenceRegime(NOW - 20_000, rate, windows, 15_000, previous);
        var calibration = new ThroughputCalibration("job", "generation", allocation, NOW - duration, NOW,
                duration * rate / 1000, true, .75, new ThroughputCalibration.ObservedRateRange(rate, maximumRate),
                ThroughputCalibration.Kind.CAPACITY, evidence, timing, regime);
        return new EvaluationRequest(request.schemaVersion, request.snapshot, request.constraints,
                request.policy, request.previousState, NOW, null, null, Map.of("test", calibration))
                .withCacheTimingWindows(request.cacheTimingWindows);
    }

    private static void checkFit(int parallelism, int lookupsPerRecord, int baselineMicros,
            int incrementalMissMicros, int compactionLookupsPerTenRecords) {
        var config = new OperatorConfiguration(parallelism, CAPACITY, 64L << 20, 1.0);
        var start = new ArrayList<CacheTimingSample>();
        var end = new ArrayList<CacheTimingSample>();
        for (int task = 0; task < parallelism; task++) {
            start.add(sample(task, "attempt-" + task, NOW - 60_000, 0, 0, 0, 0, 0));
            end.add(sample(task, "attempt-" + task, NOW, 300_000, lookupsPerRecord, baselineMicros,
                    incrementalMissMicros, compactionLookupsPerTenRecords));
        }
        var cost = OnlineCacheCost.fit(window(config, start, end), NOW).orElseThrow();
        double background = compactionLookupsPerTenRecords / 10.0;
        double foregroundMissesPerRecord = lookupsPerRecord / 5.0;
        double missShare = foregroundMissesPerRecord / (foregroundMissesPerRecord + background / 2);
        assertEquals(baselineMicros * 1e-6, cost.baselineSecondsPerRecord, 1e-12);
        assertEquals(incrementalMissMicros * 1e-6 * missShare * (lookupsPerRecord + background),
                cost.missPenaltySecondsPerRecord, 1e-12);
    }

    private static CacheTimingWindow window(OperatorConfiguration allocation,
            List<CacheTimingSample> before, List<CacheTimingSample> after) {
        return new CacheTimingWindow("job", "generation", allocation, before, after);
    }

    private static CacheTimingSample sample(int task, String attempt, long time, long records,
            long lookupsPerRecord, long baselineMicros, long incrementalMissMicros, long compactionPerTenRecords) {
        long foreground = records * lookupsPerRecord;
        long background = records * compactionPerTenRecords / 10;
        long misses = foreground / 5;
        long hits = foreground - misses;
        long sampledHits = hits / 32;
        long sampledMisses = misses / 32;
        return new CacheTimingSample(task, attempt, task + 1, CAPACITY, 0, foreground + background,
                misses + background / 2, hits, misses, sampledHits, sampledMisses, sampledHits * 4_000,
                sampledMisses * (4 + incrementalMissMicros) * 1_000, records,
                (baselineMicros * records + incrementalMissMicros * misses) / 1_000.0,
                time, 3, background - background / 2, background / 2);
    }
}
