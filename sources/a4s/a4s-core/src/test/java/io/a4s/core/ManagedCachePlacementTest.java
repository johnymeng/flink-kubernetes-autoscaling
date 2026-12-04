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
                        List.of(new Worker("worker", workerBytes, 4.0)),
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
                new PolicyConfiguration(
                        PolicyConfiguration.Mode.CACHE, 4, 0.000005, 0.005, 0, override, ROCKSDB),
                new PolicyState(1, null),
                1000L);
    }
}
