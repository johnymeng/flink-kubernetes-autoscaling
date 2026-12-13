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
import io.a4s.api.JointWriteDemand;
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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReadCachePlannerTest {
    private static final long MIB = 1L << 20;
    private static final long NOW = 100_000;
    private static final CacheMemoryConversion CONVERSION =
            new CacheMemoryConversion(new BigDecimal("2.5"), 3);

    @Test
    void triesMemoryAtParallelismCeilingWithoutPromisingCapacity() {
        var request = request(.95, .30, 192 * MIB, NOW - 1000);
        var policy = new A4sPolicy();
        var plan = policy.evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        var decision = plan.operators.get("stateful");
        assertEquals(ReadCachePlanner.TRIAL, decision.limitingResource);
        assertEquals(4, decision.target.parallelism);
        assertEquals(128 * MIB, decision.target.managedMemoryPerTaskBytes);
        assertNull(decision.predictedRecordsPerSecond);
        assertTrue(policy.isApplicable(request, plan, NOW));
    }

    @Test
    void oneLowWindowCannotTriggerAMemoryResize() {
        var request = request(.95, .30, 192 * MIB, NOW - 1000, 1);
        var plan = new A4sPolicy().evaluate(request);
        assertNotEquals(ScalingPlan.Action.RESCALE, plan.action);
    }

    @Test
    void rejectsIdleOrFlatCurveAndExpiredEvidence() {
        var policy = new A4sPolicy();
        assertNotEquals(ScalingPlan.Action.RESCALE, policy.evaluate(request(.65, .30, 192 * MIB, NOW - 1000)).action);
        assertNotEquals(ScalingPlan.Action.RESCALE, policy.evaluate(request(.95, .52, 192 * MIB, NOW - 1000)).action);
        assertNotEquals(ScalingPlan.Action.RESCALE, policy.evaluate(request(.95, .30, 192 * MIB, NOW - 13_000)).action);
    }

    @Test
    void respectsTheConfiguredMemoryCap() {
        var policy = new A4sPolicy();
        var plan = policy.evaluate(request(.95, .30, 125 * MIB, NOW - 1000));
        assertEquals(125 * MIB, plan.operators.get("stateful").target.managedMemoryPerTaskBytes);
    }

    private static EvaluationRequest request(double busy, double largerMiss, long cap, long sampleEnd) {
        return request(busy, largerMiss, cap, sampleEnd, 2);
    }

    private static EvaluationRequest request(double busy, double largerMiss, long cap, long sampleEnd,
            int windows) {
        var allocation = new OperatorConfiguration(4, CONVERSION.cacheBytesForManaged(64 * MIB), 64 * MIB, 1.0);
        var totalCache = allocation.totalCacheBytes();
        var telemetry = new OperatorTelemetry(24_000.0, null, null, busy, 1 - busy, 0.0,
                null, 720 * MIB, 180 * MIB, totalCache, 400 * MIB, 120_000L, 110_000L,
                null, null, null, Map.of("0", "one", "1", "one", "2", "two", "3", "two"), totalCache);
        var curve = List.of(new CachePoint(totalCache, .58),
                new CachePoint(4 * CONVERSION.cacheBytesForManaged(128 * MIB), largerMiss));
        var operator = new OperatorMetrics("stateful", "vertex", true, allocation,
                1, 4, List.of(1, 2, 4), 4, true, 40_000.0, List.of(),
                OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES, curve, null, telemetry);
        var support = PlatformCapabilities.Support.WITH_RESTART;
        var capabilities = new PlatformCapabilities(Map.of(
                PlatformCapabilities.Action.PARALLELISM, support,
                PlatformCapabilities.Action.CACHE_PER_TASK, support,
                PlatformCapabilities.Action.MANAGED_MEMORY_PER_TASK, support,
                PlatformCapabilities.Action.STATEFUL_RECOVERY, support));
        var snapshot = new ClusterSnapshot("job", "snapshot", "generation", NOW, 60_000, NOW,
                true, List.of(operator), List.of(new Worker("one", 1200 * MIB, 4.0),
                        new Worker("two", 1200 * MIB, 4.0)), null, null, false, capabilities);
        var constraints = new ScalingConstraints(0, Long.MAX_VALUE, null, cap, 12.0,
                0, 60_000, null, null, null, false, true);
        var policy = new PolicyConfiguration(PolicyConfiguration.Mode.CACHE, 4, .00001, .00005,
                0, null, CONVERSION);
        long observedNanos = windows * 20_000_000_000L;
        var timing = new ThroughputCalibration.ObservedTiming(24_000, NOW - 1000,
                observedNanos, observedNanos, 0);
        var regime = new ThroughputCalibration.ReferenceRegime(79_000, 24_000, windows, 15_000);
        var calibration = new ThroughputCalibration("job", "generation", allocation,
                NOW - 1000 - windows * 20_000L, NOW - 1000, windows * 480_000L,
                true, .75, new ThroughputCalibration.ObservedRateRange(24_000, 24_000),
                ThroughputCalibration.Kind.REALIZED_FLOW, null, timing, regime);
        var demand = new JointWriteDemand("generation", allocation, sampleEnd - 20_000,
                sampleEnd, 600, 1_000_000, .7, 192 * MIB, 0L);
        return new EvaluationRequest(EvaluationRequest.SCHEMA_VERSION, snapshot, constraints, policy,
                new PolicyState(1, null), NOW, null, null, Map.of("stateful", calibration),
                null, null, Map.of("stateful", demand));
    }
}
