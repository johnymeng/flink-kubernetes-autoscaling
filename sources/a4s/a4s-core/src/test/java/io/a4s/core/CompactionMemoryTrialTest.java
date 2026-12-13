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
import io.a4s.api.CompactionBacklog;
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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CompactionMemoryTrialTest {
    private static final long MIB = 1L << 20;

    @Test
    void growsOnlyManagedMemoryForFreshPressureAndSustainedShortfall() {
        var planner = new A4sPolicy();
        var request = request(400 * MIB, 30_000, 92_000, 900 * MIB);
        var plan = planner.evaluate(request);

        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        var join = plan.operators.get("join");
        assertEquals(3, join.target.parallelism);
        assertEquals(128 * MIB, join.target.managedMemoryPerTaskBytes);
        assertEquals(1.0, join.target.cpuCoresPerTask);
        assertEquals(A4sPolicy.COMPACTION_MEMORY_TRIAL, join.limitingResource);
        assertNull(join.predictedRecordsPerSecond);
        assertTrue(planner.isApplicable(request, plan, 92_000));
        assertFalse(planner.isApplicable(request, plan, 103_001));
    }

    @Test
    void holdsWhenPressureIsFlatStaleDemandIsMetOrWorkerMemoryIsInsufficient() {
        var planner = new A4sPolicy();
        for (var request : List.of(
                request(256 * MIB, 30_000, 92_000, 900 * MIB),
                request(400 * MIB, 40_000, 92_000, 900 * MIB),
                request(400 * MIB, 30_000, 105_000, 900 * MIB),
                request(400 * MIB, 30_000, 92_000, 600 * MIB))) {
            assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, planner.evaluate(request).action);
        }
    }

    private static EvaluationRequest request(
            long endPending, double latestRate, long evaluatedAt, long workerBytes) {
        var conversion = new CacheMemoryConversion(new BigDecimal("2.5"), 3);
        var allocation = new OperatorConfiguration(3, conversion.cacheBytesForManaged(64 * MIB), 64 * MIB, 1.0);
        var telemetry = new OperatorTelemetry(
                null, null, null, null, null, null, null, 540 * MIB, 180 * MIB,
                null, null, null, null, null, null, null,
                Map.of("0", "worker", "1", "worker", "2", "worker"), allocation.totalCacheBytes());
        var join = new OperatorMetrics("join", "vertex", true, allocation,
                1, 4, List.of(), 3, true, 40_000.0, List.of(),
                OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES, List.of(new CachePoint(0, .5)),
                null, telemetry);
        var support = PlatformCapabilities.Support.WITH_RESTART;
        var capabilities = new PlatformCapabilities(Map.of(
                PlatformCapabilities.Action.PARALLELISM, support,
                PlatformCapabilities.Action.CACHE_PER_TASK, support,
                PlatformCapabilities.Action.MANAGED_MEMORY_PER_TASK, support,
                PlatformCapabilities.Action.STATEFUL_RECOVERY, support));
        var snapshot = new ClusterSnapshot("job", "snapshot", "generation", 92_000, 50_000, 92_000,
                true, List.of(join), List.of(new Worker("worker", workerBytes, 4.0)),
                null, null, false, capabilities);
        var constraints = new ScalingConstraints(0, Long.MAX_VALUE, null, 192 * MIB, 4.0,
                0, 60_000, null, null, null, false, true);
        var config = new PolicyConfiguration(PolicyConfiguration.Mode.CACHE, 4, .00001, .00005,
                0, null, conversion);
        var flow = new ThroughputCalibration("job", "generation", allocation, 71_000, 91_000,
                600_000, true, .75, null, ThroughputCalibration.Kind.REALIZED_FLOW, null);
        var pressure = new CompactionBacklog("generation", allocation, 51_000, 71_000, 91_000,
                256 * MIB, 300 * MIB, endPending, 25_000, latestRate, 192 * MIB);
        return new EvaluationRequest(EvaluationRequest.SCHEMA_VERSION, snapshot, constraints, config,
                new PolicyState(1, null), evaluatedAt, null, null, Map.of("join", flow),
                null, Map.of("join", pressure));
    }
}
