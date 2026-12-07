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
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ManagedCachePlacementTest {
    private static final long MIB = 1024L * 1024L;
    private static final CacheMemoryConversion ROCKSDB =
            new CacheMemoryConversion(new BigDecimal("2.5"), 3);

    @Test
    void reserves120MibPerTaskFor400MibAggregatePhysicalCacheAtP4() {
        var policy = new A4sPolicy();
        var request = request(120 * MIB, null, 544 * MIB);
        var plan = policy.evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        var decision = plan.operators.get("join");
        assertEquals(400 * MIB, decision.modeledMinimumTotalCacheBytes);
        assertEquals(400 * MIB, decision.targetTotalCacheBytes);
        assertEquals(4, decision.target.parallelism);
        assertEquals(100 * MIB, decision.target.cachePerTaskBytes);
        assertEquals(120 * MIB, decision.target.managedMemoryPerTaskBytes);
        // 544 MiB = four 136 MiB slots. A second charge for physical cache would reject it.
        assertTrue(policy.isApplicable(request, plan, 1000L));
    }

    @Test
    void rejectsInsufficientWorkerBudgetAndSanityChecksTheOverride() {
        var policy = new A4sPolicy();
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                policy.evaluate(request(119 * MIB, null, 544 * MIB)).action);
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                policy.evaluate(request(120 * MIB, null, 544 * MIB - 1)).action);
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                policy.evaluate(request(200 * MIB, 119 * MIB, 600 * MIB)).action);
        var plan = policy.evaluate(request(130 * MIB, 125 * MIB, 600 * MIB));
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(125 * MIB, plan.operators.get("join").target.managedMemoryPerTaskBytes);
        assertEquals(
                ROCKSDB.cacheBytesForManaged(125 * MIB),
                plan.operators.get("join").target.cachePerTaskBytes);
        assertEquals(2L, ROCKSDB.managedBytesForCache(1L));
    }

    @Test
    void scaleUpRetainsTheRunningCacheInsteadOfTakingTheOnlineMinimum() {
        var planner = new A4sPolicy();
        var request = onlineResize(160 * MIB, 25_000.0, 192 * MIB, 416 * MIB, null);
        var plan = planner.evaluate(request);

        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        var join = plan.operators.get("join");
        assertEquals(4, join.target.parallelism);
        assertEquals(3 * MIB / 2, join.modeledMinimumTotalCacheBytes.longValue());
        assertEquals(160 * MIB, join.target.cachePerTaskBytes.longValue());
        assertEquals(192 * MIB, join.target.managedMemoryPerTaskBytes.longValue());
        assertEquals(640 * MIB, join.targetTotalCacheBytes.longValue());
        assertEquals(100_000.0, join.predictedRecordsPerSecond, 1e-6);
        assertTrue(planner.isApplicable(request, plan, 1000L));
    }

    @Test
    void adjustableCalibrationMovesFixedPredictionsInBothDirections() {
        var original = onlineResize(160 * MIB, 25_000.0, 192 * MIB, 416 * MIB, null);
        var join = original.snapshot.operators.get(0);
        double fixed = new FixedLatencyModel(original.policy).predict(join, join.current).orElseThrow();
        for (long records : List.of(24_000L, 40_000L)) {
            var request = calibrated(original, original.snapshot.executionGeneration, 1000L, records, true);
            var calibrated = new CalibratedLatencyModel(original.policy, request.throughputCalibrations.get("join"));
            double prediction = calibrated.predict(join, join.current).orElseThrow();
            assertEquals(.25 * fixed + .75 * records, prediction, 1e-6);
            assertEquals(records > fixed, prediction > fixed);
        }
    }

    @Test
    void localCalibrationBoundsTheNominalRateOnBothSides() {
        var original = onlineResize(160 * MIB, 25_000.0, 192 * MIB, 416 * MIB, null);
        var join = original.snapshot.operators.get(0);
        var nominal = new FixedLatencyModel(original.policy).predict(join, join.current).orElseThrow();
        for (long observed : List.of(10_000L, 40_000L)) {
            double minimum = observed - 100;
            double maximum = observed + 100;
            var calibration = new ThroughputCalibration(
                    original.snapshot.jobId, original.snapshot.executionGeneration,
                    join.current, 0, 1000, observed, true, .75,
                    new ThroughputCalibration.ObservedRateRange(minimum, maximum));
            double expected = .75 * observed + .25 * Math.max(minimum, Math.min(maximum, nominal));
            assertEquals(expected, new CalibratedLatencyModel(original.policy, calibration)
                    .predict(join, join.current).orElseThrow(), 1e-6);
        }
    }

    @Test
    void singleLocalWindowAnchorsTheScaleOutForecastAndUsesANewModelVersion() {
        var planner = new A4sPolicy();
        var original = onlineResize(160 * MIB, 25_000.0, 192 * MIB, 416 * MIB, null);
        var join = original.snapshot.operators.get(0);
        var calibration = new ThroughputCalibration(
                original.snapshot.jobId, original.snapshot.executionGeneration,
                join.current, 0, 1000, 25_000, true, .75,
                new ThroughputCalibration.ObservedRateRange(25_000, 25_000));
        var request = new EvaluationRequest(original.schemaVersion, original.snapshot,
                original.constraints, original.policy, original.previousState,
                original.evaluatedAtMillis, null, null, Map.of("join", calibration));
        var plan = planner.evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(A4sPolicy.LOCAL_CALIBRATED_MODEL_VERSION, plan.modelVersion);
        assertEquals(192 * MIB, plan.operators.get("join").target.managedMemoryPerTaskBytes);
        assertEquals(100_000.0, plan.operators.get("join").predictedRecordsPerSecond, 1e-6);
        assertTrue(planner.isApplicable(request, plan, 1000L));
    }

    @Test
    void calibrationChangesRescaleFeasibilityAndKeepsTheAppliedCache() {
        var planner = new A4sPolicy();
        var original = onlineResize(160 * MIB, 25_000.0, 192 * MIB, 416 * MIB, null);
        var generation = original.snapshot.executionGeneration;
        assertEquals(ScalingPlan.Action.RESCALE, planner.evaluate(original).action);
        assertEquals(ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(calibrated(original, generation, 1000L, 12_000, true)).action);
        var calibrated = calibrated(original, generation, 1000L, 25_000, true);
        var plan = planner.evaluate(calibrated);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(A4sPolicy.CALIBRATED_MODEL_VERSION, plan.modelVersion);
        var join = plan.operators.get("join");
        assertEquals(192 * MIB, join.target.managedMemoryPerTaskBytes);
        var operator = original.snapshot.operators.get(0);
        double fixed = new FixedLatencyModel(original.policy).predict(operator, operator.current).orElseThrow();
        assertEquals(4 * (.25 * fixed + .75 * 25_000), join.predictedRecordsPerSecond, 1e-6);
        assertTrue(planner.isApplicable(calibrated, plan, 1000L));
    }

    @Test
    void holdsForUnbackloggedFutureExpiredOrOldGenerationCalibration() {
        var planner = new A4sPolicy();
        var original = onlineResize(160 * MIB, 25_000.0, 192 * MIB, 416 * MIB, null);
        var generation = original.snapshot.executionGeneration;
        for (var request : List.of(
                calibrated(original, generation, 1000L, 25_000, false),
                calibrated(original, "retired", 1000L, 25_000, true),
                calibrated(original, generation, 1001L, 25_000, true))) {
            assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, planner.evaluate(request).action);
        }
        var older = calibrated(original, generation, 900L, 25_000, true);
        var evaluatedLater = new EvaluationRequest(older.schemaVersion, older.snapshot, older.constraints,
                older.policy, older.previousState, 1901L, null, null, older.throughputCalibrations);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, planner.evaluate(evaluatedLater).action);
    }

    private static EvaluationRequest calibrated(
            EvaluationRequest original, String generation, long end, long records, boolean backlogged) {
        var window = new ThroughputCalibration(original.snapshot.jobId, generation,
                original.snapshot.operators.get(0).current, 0, end, records, backlogged, .75);
        return new EvaluationRequest(original.schemaVersion, original.snapshot, original.constraints,
                original.policy, original.previousState, original.evaluatedAtMillis, null, null, Map.of("join", window));
    }

    @Test
    void rejectsScaleUpWhenTheRetainedProfileDoesNotFit() {
        var planner = new A4sPolicy();
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(onlineResize(160 * MIB, 25_000.0, 191 * MIB, 416 * MIB, null))
                        .action);
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(onlineResize(160 * MIB, 25_000.0, 192 * MIB, 416 * MIB - 1, null))
                        .action);
    }

    @Test
    void rejectsScaleUpWhenTheRunningAllocationCannotSupportThePrediction() {
        var planner = new A4sPolicy();
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(onlineResize(null, 25_000.0, 192 * MIB, 416 * MIB, null)).action);
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(onlineResize(159 * MIB, 25_000.0, 192 * MIB, 416 * MIB, null))
                        .action);
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(onlineResize(160 * MIB, 17_000.0, 192 * MIB, 416 * MIB, null))
                        .action);
    }

    @Test
    void respectsAnExplicitManagedMemoryOverrideDuringScaleUp() {
        var request = onlineResize(160 * MIB, 25_000.0, 192 * MIB, 416 * MIB, 48 * MIB);
        var plan = new A4sPolicy().evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(
                48 * MIB, plan.operators.get("join").target.managedMemoryPerTaskBytes.longValue());
    }

    @Test
    void retainsAppliedMemoryAtFixedParallelism() {
        var planner = new A4sPolicy();
        assertEquals(
                ScalingPlan.Action.NO_CHANGE,
                planner.evaluate(steadyOnlineRequest(4, 40_000.0)).action);
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(steadyOnlineRequest(4, 80_000.0)).action);
    }

    @Test
    void searchesHigherParallelismUsingTheMeasuredRateOfTheRetainedCache() {
        var planner = new A4sPolicy();
        var request = steadyOnlineRequest(8, 80_000.0);
        var plan = planner.evaluate(request);

        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        var join = plan.operators.get("join");
        assertEquals(8, join.target.parallelism);
        assertEquals(192 * MIB, join.target.managedMemoryPerTaskBytes.longValue());
        assertEquals(1_280 * MIB, join.targetTotalCacheBytes.longValue());
        assertEquals(84_000.0, join.predictedRecordsPerSecond, 1e-6);
        assertTrue(planner.isApplicable(request, plan, 1000L));
    }

    private static EvaluationRequest steadyOnlineRequest(int limit, double targetRate) {
        var telemetry =
                new OperatorTelemetry(
                        null, null, 42_000.0, null, null, null, null, 832 * MIB, 208 * MIB,
                        null, null, null, null, null, null, null, Map.of(), 640 * MIB);
        var join =
                new OperatorMetrics(
                        "join",
                        "vertex",
                        true,
                        new OperatorConfiguration(4, 160 * MIB, 192 * MIB, 1.0),
                        4,
                        limit,
                        limit == 4 ? List.of(4) : List.of(4, 6, 8),
                        4,
                        true,
                        targetRate,
                        List.of(),
                        OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES,
                        List.of(
                                new CachePoint(MIB, 0.71),
                                new CachePoint(8 * MIB, 0.58),
                                new CachePoint(640 * MIB, 0.20)),
                        null,
                        telemetry);
        return request(
                join,
                192 * MIB,
                List.of(new Worker("worker-a", 832 * MIB, 4.0),
                        new Worker("worker-b", 832 * MIB, 4.0)),
                new PolicyConfiguration(
                        PolicyConfiguration.Mode.CACHE,
                        4,
                        21.66254e-6,
                        69.62373e-6,
                        32 * MIB,
                        null,
                        ROCKSDB));
    }

    private static EvaluationRequest onlineResize(
            Long observedCache,
            double processingCapacity,
            long managedBudget,
            long workerBytes,
            Long override) {
        var telemetry =
                new OperatorTelemetry(
                        null, null, processingCapacity, null, null, null, null, 208 * MIB, 208 * MIB,
                        null, null, null, null, null, null, null, Map.of(), observedCache);
        var join =
                new OperatorMetrics(
                        "join",
                        "vertex",
                        true,
                        new OperatorConfiguration(1, 160 * MIB, 192 * MIB, 1.0),
                        1,
                        4,
                        List.of(4),
                        4,
                        true,
                        79_160.19,
                        List.of(),
                        OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES,
                        List.of(
                                new CachePoint(MIB / 2, 0.75),
                                new CachePoint(3 * MIB / 2, 0.59),
                                new CachePoint(128 * MIB, 0.28),
                                new CachePoint(160 * MIB, 0.20)),
                        null,
                        telemetry);
        var policy =
                new PolicyConfiguration(
                        PolicyConfiguration.Mode.CACHE,
                        4,
                        21.66254e-6,
                        69.62373e-6,
                        32 * MIB,
                        override,
                        ROCKSDB);
        return request(
                join,
                managedBudget,
                List.of(
                        new Worker("worker-a", workerBytes, 2.0),
                        new Worker("worker-b", workerBytes, 2.0)),
                policy);
    }

    private static EvaluationRequest request(long managedBudget, Long override, long workerBytes) {
        var telemetry =
                new OperatorTelemetry(
                        null, null, null, null, null, null, null, 64 * MIB, 64 * MIB, null, null,
                        null, null, null, null, null, Map.of());
        var join =
                new OperatorMetrics(
                        "join",
                        "vertex",
                        true,
                        new OperatorConfiguration(1, 40 * MIB, 48 * MIB, 1.0),
                        1,
                        4,
                        List.of(),
                        4,
                        true,
                        80000.0,
                        List.of(),
                        OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES,
                        List.of(
                                new CachePoint(0, 0.9),
                                new CachePoint(400 * MIB, 0.005),
                                new CachePoint(800 * MIB, 0.001)),
                        null,
                        telemetry);
        return request(
                join,
                managedBudget,
                List.of(new Worker("worker", workerBytes, 4.0)),
                new PolicyConfiguration(
                        PolicyConfiguration.Mode.CACHE, 4, 0.000005, 0.005, 0, override, ROCKSDB));
    }

    private static EvaluationRequest request(
            OperatorMetrics join,
            long managedBudget,
            List<Worker> workers,
            PolicyConfiguration policy) {
        var support = PlatformCapabilities.Support.WITH_RESTART;
        var snapshot =
                new ClusterSnapshot(
                        "q8",
                        "snapshot",
                        "attempt",
                        1000L,
                        999L,
                        1000L,
                        true,
                        List.of(join),
                        workers,
                        null,
                        null,
                        false,
                        new PlatformCapabilities(
                                Map.of(
                                        PlatformCapabilities.Action.PARALLELISM, support,
                                        PlatformCapabilities.Action.CACHE_PER_TASK, support,
                                        PlatformCapabilities.Action.MANAGED_MEMORY_PER_TASK,
                                                support,
                                        PlatformCapabilities.Action.STATEFUL_RECOVERY, support)));
        var constraints =
                new ScalingConstraints(
                        0,
                        Long.MAX_VALUE,
                        null,
                        managedBudget,
                        null,
                        0,
                        1000,
                        null,
                        null,
                        null,
                        false);
        return new EvaluationRequest(
                EvaluationRequest.SCHEMA_VERSION,
                snapshot,
                constraints,
                policy,
                new PolicyState(1, null),
                1000L);
    }
}
