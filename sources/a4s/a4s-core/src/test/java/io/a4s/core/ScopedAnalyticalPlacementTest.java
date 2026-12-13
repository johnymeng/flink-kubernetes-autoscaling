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

import io.a4s.api.AnalyticalCostProfile;
import io.a4s.api.AnalyticalCostProfile.FlowAvailability;
import io.a4s.api.AnalyticalCostProfile.RocksDbBackgroundDemand;
import io.a4s.api.AnalyticalCostProfile.StreamDemand;
import io.a4s.api.AnalyticalCostProfile.TaskDemand;
import io.a4s.api.AnalyticalCostProfile.WorkerDemand;
import io.a4s.api.AnalyticalEvidence;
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
import io.a4s.api.RocksDbWriteBuffer;
import io.a4s.api.RocksDbWritePressure;
import io.a4s.api.RocksDbWritePressure.Queue;
import io.a4s.api.ScalingConstraints;
import io.a4s.api.ScalingPlan;
import io.a4s.api.Worker;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ScopedAnalyticalPlacementTest {
    private static final long MIB = 1L << 20;
    private static final CacheMemoryConversion CONVERSION = new CacheMemoryConversion(new BigDecimal("2.5"), 3);
    private static final OperatorConfiguration RUNNING = allocation(2);
    private static final OperatorConfiguration CANDIDATE = allocation(4);

    @Test
    void spreadPlacementCannotStandInForUnconstrainedScheduler() {
        var planner = new A4sPolicy();
        var spread = scenario(3, false);
        var packed = scenario(0, false);
        assertEquals(50_000, AnalyticalThroughputModel.estimate(spread).recordsPerSecond, 1e-6);
        assertEquals(25_000, AnalyticalThroughputModel.estimate(packed).recordsPerSecond, 1e-6);
        assertEquals(ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(qualified(List.of(spread), evidence("generation"))).action);

        var covered = everyAssignment(false);
        var request = qualified(covered, evidence("generation"));
        var plan = planner.evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        var prediction = plan.operators.get("join");
        assertEquals(25_000, prediction.predictedRecordsPerSecond, 1e-6);
        assertEquals(20_000, prediction.predictedRealizedRecordsPerSecond, 1e-6);
        assertEquals(15_000, prediction.forecastHorizonMillis);
        assertTrue(planner.isApplicable(request, plan, 1000));

        var partial = new ArrayList<>(covered);
        partial.remove(3); // This leaves other 2+2 scenarios with different subtask assignments.
        assertEquals(ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(qualified(partial, evidence("generation"))).action);
    }

    @Test
    void activePressureCanRejectTheSameFullyCoveredPlacement() {
        var plan = new A4sPolicy().evaluate(qualified(everyAssignment(true), evidence("generation")));
        assertEquals(ScalingPlan.Action.INFEASIBLE_CONFIGURATION, plan.action);
    }

    @Test
    void livePlacementRequiresEvidenceAndRejectsOldGeneration() {
        var planner = new A4sPolicy();
        var noAnalytical = qualified(null, null);
        assertEquals(ScalingPlan.Action.INFEASIBLE_CONFIGURATION, planner.evaluate(noAnalytical).action);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS,
                planner.evaluate(qualified(everyAssignment(false), null)).action);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS,
                planner.evaluate(qualified(everyAssignment(false), evidence("older"))).action);
        var request = qualified(everyAssignment(false), evidence("generation"));
        var expired = new EvaluationRequest(1, request.snapshot, request.constraints, request.policy,
                request.previousState, 3_000, null, request.analyticalCostProfiles,
                null, request.analyticalEvidence);
        assertFalse(planner.isApplicable(request, planner.evaluate(request), 3_000));
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, planner.evaluate(expired).action);
    }

    @Test
    void deliveredInputMixAndSkewBoundCapacityBeforeFlow() {
        var person = new StreamDemand("person", .75, 10e-6, 0, 0, 0, 0);
        var auction = new StreamDemand("auction", .25, 20e-6, 2, .5, 8e-6, 2e-6);
        var w = new WorkerDemand("worker-a", 2, 4, 0, 1, 0, 0, null, 60_000., 1.);
        var demands = List.of(
                new TaskDemand("worker-a", .75, RUNNING.cachePerTaskBytes, "LRU_CACHE_LOOKUPS", List.of(person, auction)),
                new TaskDemand("worker-a", .25, RUNNING.cachePerTaskBytes, "LRU_CACHE_LOOKUPS", List.of(person, auction)));
        var withoutNetwork = new WorkerDemand("worker-a", 2, 4, 0, 1, 0, 0);
        var profile = new AnalyticalCostProfile(RUNNING, 0, 0, 0, 0, 0, List.of(withoutNetwork), null, null,
                demands, new FlowAvailability(15_000, 35_000, 70_000, 1_000, 2_000, 300_000));
        var estimate = AnalyticalThroughputModel.estimate(profile);
        assertEquals(1 / (.75 * 15e-6), estimate.recordsPerSecond, 1e-6);
        assertEquals("TASK:worker-a", estimate.limitingResource);
        assertEquals(55_000, estimate.realizedRecordsPerSecond, 1e-6);
        var constrained = new AnalyticalCostProfile(RUNNING, 0, 0, 0, 0, 0, List.of(w), null, null,
                demands, new FlowAvailability(15_000, 35_000, 70_000, 1_000, 2_000, 300_000));
        estimate = AnalyticalThroughputModel.estimate(constrained);
        assertEquals(60_000, estimate.recordsPerSecond, 1e-6);
        assertEquals("NETWORK:worker-a", estimate.limitingResource);
        assertEquals(48_000, estimate.realizedRecordsPerSecond, 1e-6);
    }

    private static OperatorConfiguration allocation(int p) {
        return new OperatorConfiguration(p, 160 * MIB, 192 * MIB, 1.0);
    }

    private static List<AnalyticalCostProfile> everyAssignment(boolean pressure) {
        var scenarios = new ArrayList<AnalyticalCostProfile>();
        for (int mask = 0; mask < 16; mask++) {
            scenarios.add(scenario(mask, pressure));
        }
        return scenarios;
    }

    private static AnalyticalCostProfile scenario(int mask, boolean withPressure) {
        var demands = new ArrayList<TaskDemand>();
        var stream = new StreamDemand("join-input", 1, 20e-6, 0, 0, 0, 0);
        for (int i = 0; i < 4; i++) {
            String worker = (mask & (1 << i)) == 0 ? "a" : "b";
            demands.add(new TaskDemand(worker, .25, CANDIDATE.cachePerTaskBytes,
                    "LRU_CACHE_LOOKUPS", List.of(stream)));
        }
        var workers = new ArrayList<WorkerDemand>();
        for (String id : List.of("a", "b")) {
            int tasks = (int) demands.stream().filter(task -> task.workerId.equals(id)).count();
            if (tasks > 0) {
                workers.add(new WorkerDemand(id, tasks, 4, tasks * 1e-6, 1.,
                        tasks * 5e-6, tasks * 5e-6,
                        withPressure ? new RocksDbBackgroundDemand(0, 0, 0, 0) : null,
                        500_000., 1.));
            }
        }
        return new AnalyticalCostProfile(CANDIDATE, 0, 0, 0, 0, 0, workers,
                withPressure ? new RocksDbWriteBuffer(192 * MIB, 64 * MIB, 1., .5) : null,
                withPressure ? new RocksDbWritePressure("q8", "generation", 990, 15,
                        List.of(new Queue("task-0", 20, 20, 36, .01, 1e-6, 1e-6, null))) : null,
                demands, new FlowAvailability(15_000, 60_000, 60_000, 3_000));
    }

    private static AnalyticalEvidence evidence(String generation) {
        return new AnalyticalEvidence("q8", generation, 0, 990, 15_000,
                Map.of("join", RUNNING), Set.of("a", "b"));
    }

    private static EvaluationRequest qualified(List<AnalyticalCostProfile> profiles, AnalyticalEvidence evidence) {
        var telemetry = new OperatorTelemetry(20_000., 20_000., 25_000., .9, .05, .05, null,
                384 * MIB, 192 * MIB, null, null, null, null, null, null, 20L,
                Map.of("0", "a", "1", "b"), 320 * MIB);
        var join = new OperatorMetrics("join", "window", true, RUNNING, 2, 4, List.of(4), 4, true,
                20_000., List.of(), OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES,
                List.of(new CachePoint(MIB, .9), new CachePoint(320 * MIB, .1),
                        new CachePoint(640 * MIB, .01)), null, telemetry);
        var actions = new java.util.EnumMap<PlatformCapabilities.Action, PlatformCapabilities.Support>(
                PlatformCapabilities.Action.class);
        for (var action : PlatformCapabilities.Action.values()) {
            actions.put(action, PlatformCapabilities.Support.WITH_RESTART);
        }
        var snapshot = new ClusterSnapshot("q8", "placed", "generation", 1000L, 0L, 1000L, true,
                List.of(join), List.of(new Worker("a", 832 * MIB, 4.), new Worker("b", 832 * MIB, 4.)),
                "rocksdb", null, false, new PlatformCapabilities(actions));
        var constraints = new ScalingConstraints(0, Long.MAX_VALUE, null, 600 * MIB, 8., 0, 1000,
                null, null, null, false);
        var policy = new PolicyConfiguration(PolicyConfiguration.Mode.CACHE, 4, 21e-6, 69e-6, 0, null, CONVERSION);
        return new EvaluationRequest(EvaluationRequest.SCHEMA_VERSION, snapshot, constraints, policy,
                new PolicyState(1, null), 1000L, null,
                profiles == null ? null : Map.of("join", profiles), null, evidence);
    }
}
