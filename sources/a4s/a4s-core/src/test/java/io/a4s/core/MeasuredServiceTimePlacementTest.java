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
import io.a4s.api.ClusterSnapshot;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.PlatformCapabilities;
import io.a4s.api.PolicyConfiguration;
import io.a4s.api.PolicyState;
import io.a4s.api.ScalingConstraints;
import io.a4s.api.ScalingPlan;
import io.a4s.api.ServiceTimeObservation;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MeasuredServiceTimePlacementTest {
    private static final long MIB = 1L << 20;
    private static final CacheMemoryConversion ROCKSDB =
            new CacheMemoryConversion(new BigDecimal("2.5"), 3);
    private static final OperatorConfiguration P4_RETAINED = profile(4, 192 * MIB);
    private static final ServiceTimeObservation RETAINED = window(P4_RETAINED, 2_557_147);
    private static final ServiceTimeObservation SMALL =
            window(profile(4, 36_071_015), 313_384);

    @Test
    void measuredWallTimeRejectsTheRecordedShrunkenProfile() {
        var planner = new A4sPolicy();
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(request(80_000, List.of(RETAINED, SMALL))).action);
        assertEquals(
                ScalingPlan.Action.NO_CHANGE,
                planner.evaluate(request(40_000, List.of(RETAINED, SMALL))).action);
        assertEquals(765.8336, SMALL.taskSecondsPerRecord() * 1e6, 1e-3);
    }

    @Test
    void choosesASmallerMeasuredAllocationWhenItMeetsDemand() {
        var planner = new A4sPolicy();
        var request = request(40_000, List.of(RETAINED, SMALL, window(profile(4, 144 * MIB), 2_700_000)));
        var plan = planner.evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(A4sPolicy.MEASURED_MODEL_VERSION, plan.modelVersion);
        var target = plan.operators.get("join");
        assertEquals(4, target.target.parallelism);
        assertEquals(144 * MIB, target.target.managedMemoryPerTaskBytes.longValue());
        assertEquals(45_000.0, target.predictedRecordsPerSecond, 1e-6);
        assertTrue(planner.isApplicable(request, plan, 1000L));
    }

    @Test
    void usesTheSlowestWindowAtTheSameAllocation() {
        var planner = new A4sPolicy();
        var eightTasks = profile(8, 160 * MIB);
        var fast = window(eightTasks, 5_040_000);
        var slow = window(eightTasks, 4_680_000);

        var plan = planner.evaluate(request(80_000, List.of(RETAINED, SMALL, fast)));
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(8, plan.operators.get("join").target.parallelism);
        assertEquals(84_000.0, plan.operators.get("join").predictedRecordsPerSecond, 1e-6);
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(request(80_000, List.of(RETAINED, SMALL, fast, slow))).action);
    }

    @Test
    void missingMeasuredWindowsHoldInsteadOfUsingTheLatencyModel() {
        var plan = new A4sPolicy().evaluate(request(80_000, List.of()));
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, plan.action);
        assertEquals(A4sPolicy.MEASURED_MODEL_VERSION, plan.modelVersion);
    }

    private static OperatorConfiguration profile(int parallelism, long managed) {
        return new OperatorConfiguration(
                parallelism, ROCKSDB.cacheBytesForManaged(managed), managed, 1.0);
    }

    private static ServiceTimeObservation window(OperatorConfiguration allocation, long records) {
        return new ServiceTimeObservation(allocation, records, 60_000);
    }

    private static EvaluationRequest request(
            double target, List<ServiceTimeObservation> observations) {
        var join =
                new OperatorMetrics(
                        "join", "vertex", true, P4_RETAINED, 4, 8, List.of(4, 6, 8), 4, true,
                        target, List.of(), null, List.of(), null, null);
        var support = PlatformCapabilities.Support.WITH_RESTART;
        var snapshot =
                new ClusterSnapshot(
                        "q8", "measured", "generation", 1000L, 999L, 1000L, true,
                        List.of(join), List.of(), null, null, false,
                        new PlatformCapabilities(
                                Map.of(
                                        PlatformCapabilities.Action.PARALLELISM, support,
                                        PlatformCapabilities.Action.CACHE_PER_TASK, support,
                                        PlatformCapabilities.Action.MANAGED_MEMORY_PER_TASK, support,
                                        PlatformCapabilities.Action.STATEFUL_RECOVERY, support)));
        var constraints =
                new ScalingConstraints(
                        0, Long.MAX_VALUE, null, 600 * MIB, 8.0, 0, 1000,
                        null, null, null, false);
        var policy =
                new PolicyConfiguration(
                        PolicyConfiguration.Mode.CACHE, 4, 21.66254e-6, 69.62373e-6,
                        32 * MIB, null, ROCKSDB);
        return new EvaluationRequest(
                EvaluationRequest.SCHEMA_VERSION, snapshot, constraints, policy,
                new PolicyState(1, null), 1000L, Map.of("join", observations));
    }
}
