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
import io.a4s.api.AnalyticalCostProfile.RocksDbBackgroundDemand;
import io.a4s.api.AnalyticalCostProfile.WorkerDemand;
import io.a4s.api.CacheMemoryConversion;
import io.a4s.api.ClusterSnapshot;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.PlatformCapabilities;
import io.a4s.api.PolicyConfiguration;
import io.a4s.api.PolicyState;
import io.a4s.api.RocksDbWriteBuffer;
import io.a4s.api.RocksDbWritePressure;
import io.a4s.api.RocksDbWritePressure.Queue;
import io.a4s.api.ScalingConstraints;
import io.a4s.api.ScalingPlan;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AnalyticalPlacementTest {
    private static final long MIB = 1L << 20;
    private static final CacheMemoryConversion ROCKSDB =
            new CacheMemoryConversion(new BigDecimal("2.5"), 3);

    @Test
    void identifiesForegroundAndCpuBounds() {
        var foreground = estimate(4, new WorkerDemand("worker-a", 4, 4, 0, 1, 0, 0));
        assertEquals(100_000.0, foreground.recordsPerSecond, 1e-6);
        assertEquals("FOREGROUND", foreground.limitingResource);

        var cpu = estimate(4, new WorkerDemand("worker-a", 4, 4, 0.00008, 1, 0, 0));
        assertEquals(50_000.0, cpu.recordsPerSecond, 1e-6);
        assertEquals("CPU:worker-a", cpu.limitingResource);
    }

    @Test
    void addingTasksOnTheSameSsdDoesNotIncreaseTheStorageBound() {
        var localFour = estimate(4, worker("worker-a", 4, 1.0));
        var localEight = estimate(8, worker("worker-a", 8, 1.0));
        var spread = estimate(8, worker("worker-a", 4, 0.5), worker("worker-b", 4, 0.5));
        assertEquals(25_000.0, localFour.recordsPerSecond, 1e-6);
        assertEquals(localFour.recordsPerSecond, localEight.recordsPerSecond);
        assertEquals("SSD:worker-a", localEight.limitingResource);
        assertEquals(50_000.0, spread.recordsPerSecond, 1e-6);
    }

    @Test
    void plannerChoosesTheFirstCandidateWhoseBottleneckCanMeetDemand() {
        var planner = new A4sPolicy();
        var request = request(
                40_000,
                List.of(
                        profile(4, worker("worker-a", 4, 1.0)),
                        profile(8, worker("worker-a", 4, 0.5), worker("worker-b", 4, 0.5))));
        var plan = planner.evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(A4sPolicy.ANALYTICAL_MODEL_VERSION, plan.modelVersion);
        var join = plan.operators.get("join");
        assertEquals(8, join.target.parallelism);
        assertEquals(160 * MIB, join.target.managedMemoryPerTaskBytes.longValue());
        assertEquals(50_000.0, join.predictedRecordsPerSecond, 1e-6);
        assertEquals("SSD:worker-a", join.limitingResource);
        assertTrue(planner.isApplicable(request, plan, 1000L));
    }

    @Test
    void rejectsAnIncompletePlacementAndHoldsWithMissingDemands() {
        assertThrows(IllegalArgumentException.class, () -> profile(8, worker("worker-a", 4, 1)));
        var plan = new A4sPolicy().evaluate(request(40_000, List.of()));
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, plan.action);
    }

    @Test
    void extraBackgroundWritesCanRuleOutAnOtherwiseFeasibleAllocation() {
        var quiet = profile(4, new WorkerDemand("worker-a", 4, 4, 0, 1, 10e-6, 10e-6));
        var busy = profile(4, new WorkerDemand("worker-a", 4, 4, 0, 1, 10e-6, 30e-6));
        var planner = new A4sPolicy();
        assertEquals(ScalingPlan.Action.RESCALE, planner.evaluate(request(40_000, List.of(quiet))).action);
        assertEquals(
                ScalingPlan.Action.INFEASIBLE_CONFIGURATION,
                planner.evaluate(request(40_000, List.of(quiet, busy))).action);
    }

    @Test
    void rejectsOverflowInTheForegroundEstimate() {
        var valid = profile(4, worker("worker-a", 4, 1));
        assertThrows(
                IllegalArgumentException.class,
                () -> new AnalyticalCostProfile(
                        valid.allocation, 0, Double.MAX_VALUE, 1, 2, 0, valid.workers));
    }

    @Test
    void predictsTheWriteBufferSizeAndCapsItAtTheConfiguredMemtable() {
        var buffer = new RocksDbWriteBuffer(192 * MIB, 64 * MIB, 1, 0.5);
        assertEquals(56 * MIB, buffer.effectiveFlushBytes(192 * MIB));
        assertEquals(14 * MIB, buffer.effectiveFlushBytes(48 * MIB));
        assertEquals(64 * MIB, buffer.effectiveFlushBytes(384 * MIB));
        assertEquals(4, buffer.flushFrequencyMultiplier(48 * MIB));
        assertEquals(1, buffer.flushFrequencyMultiplier(384 * MIB));

        var shared = new RocksDbWriteBuffer(192 * MIB, 64 * MIB, 0.5, 0.5);
        assertEquals(28 * MIB, shared.effectiveFlushBytes(192 * MIB));
    }

    @Test
    void projectsOnlyThePerEventPortionOfSsdDemand() {
        var worker = new WorkerDemand("worker-a", 4, 4, 0, 1, 8e-6, 12e-6,
                new RocksDbBackgroundDemand(0, 2e-6, 3e-6, 5e-6));
        assertEquals(50_000, AnalyticalThroughputModel.estimate(writeProfile(192, worker))
                .recordsPerSecond, 1e-6);
        var shrink = AnalyticalThroughputModel.estimate(writeProfile(48, worker));
        assertEquals(20_000, shrink.recordsPerSecond, 1e-6);
        assertEquals("SSD:worker-a", shrink.limitingResource);
    }

    @Test
    void canProjectCpuWorkEvenWithNoSsdSetupCost() {
        var worker = new WorkerDemand("worker-a", 4, 4, 40e-6, 1, 0, 0,
                new RocksDbBackgroundDemand(20e-6, 0, 0, 0));
        var shrink = AnalyticalThroughputModel.estimate(writeProfile(48, worker));
        assertEquals(40_000, shrink.recordsPerSecond, 1e-6);
        assertEquals("CPU:worker-a", shrink.limitingResource);
    }

    @Test
    void rejectsTheShrinkWhileTheReferenceProfileMeetsDemand() {
        var worker = new WorkerDemand("worker-a", 4, 4, 0, 1, 8e-6, 12e-6,
                new RocksDbBackgroundDemand(0, 2e-6, 3e-6, 5e-6));
        var planner = new A4sPolicy();
        var small = writeProfile(48, worker);
        var reference = writeProfile(192, worker);
        var shrinkOnly = planner.evaluate(request(30_000, List.of(small)));
        assertEquals(ScalingPlan.Action.INFEASIBLE_CONFIGURATION, shrinkOnly.action);
        assertEquals(A4sPolicy.ROCKSDB_WRITE_MODEL_VERSION, shrinkOnly.modelVersion);
        assertEquals(ScalingPlan.Action.NO_CHANGE,
                planner.evaluate(request(30_000, List.of(small, reference))).action);
    }

    @Test
    void rejectsMissingOrDoubleCountedBackgroundDemand() {
        assertThrows(IllegalArgumentException.class, () -> writeProfile(48, worker("worker-a", 4, 1)));
        assertThrows(IllegalArgumentException.class,
                () -> new WorkerDemand("worker-a", 4, 4, 0, 1, 8e-6, 12e-6,
                        new RocksDbBackgroundDemand(0, 10e-6, 3e-6, 5e-6)));
    }

    @Test
    void backlogOnlyCapsSustainedRateIfPressureReachesThreshold() {
        var queue = new Queue("join-0/L0", 0, 20, 36, 0.1, 2.5e-6, 2.5e-6, null);
        var shortHorizon = AnalyticalThroughputModel.estimate(pressureProfile(900, "generation", 20, queue));
        assertEquals(50_000, shortHorizon.recordsPerSecond, 1e-6);
        var longHorizon = AnalyticalThroughputModel.estimate(pressureProfile(900, "generation", 60, queue));
        assertEquals(50, longHorizon.firstWritePressureAfterSeconds, 1e-6);
        assertEquals(10_000, longHorizon.recordsPerSecond, 1e-6);
        assertEquals("COMPACTION_BACKLOG:join-0/L0", longHorizon.limitingResource);
    }

    @Test
    void chargesAConfiguredWriteDelayAndAHardStop() {
        var delay = new Queue("join-0/L0", 20, 20, 36, 0.2, 2.5e-6, 2.5e-6, 6_000.0);
        var throttled = AnalyticalThroughputModel.estimate(pressureProfile(900, "generation", 60, delay));
        assertEquals(6_000, throttled.recordsPerSecond, 1e-6);
        assertEquals("WRITE_DELAY:join-0/L0", throttled.limitingResource);

        var stop = new Queue("join-0/L0", 50, 20, 36, 0.2, 2.5e-6, 2.5e-6, null);
        var blocked = AnalyticalThroughputModel.estimate(pressureProfile(900, "generation", 60, stop));
        assertEquals(0, blocked.recordsPerSecond, 1e-6);
        assertEquals("WRITE_STOP:join-0/L0", blocked.limitingResource);
    }

    @Test
    void rejectsStaleFutureAndPreviousGenerationPressureInputs() {
        var queue = new Queue("join-0/L0", 0, 20, 36, 1, 2.5e-6, 2.5e-6, null);
        var planner = new A4sPolicy();
        var fresh = request(40_000, List.of(pressureProfile(900, "generation", 60, queue)));
        var plan = planner.evaluate(fresh);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(A4sPolicy.ROCKSDB_PRESSURE_MODEL_VERSION, plan.modelVersion);
        assertEquals(1900, plan.expiresAtMillis);
        assertTrue(planner.isApplicable(fresh, plan, 1900));
        assertFalse(planner.isApplicable(fresh, plan, 1901));
        var stale = request(40_000, List.of(pressureProfile(400, "generation", 60, queue)));
        var later = new EvaluationRequest(stale.schemaVersion, stale.snapshot, stale.constraints,
                stale.policy, stale.previousState, 1500, null, stale.analyticalCostProfiles);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, planner.evaluate(later).action);
        var future = request(40_000, List.of(pressureProfile(1001, "generation", 60, queue)));
        var retired = request(40_000, List.of(pressureProfile(900, "retired", 60, queue)));
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, planner.evaluate(future).action);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, planner.evaluate(retired).action);
    }

    private static AnalyticalCostProfile pressureProfile(
            long observedThroughMillis, String generation, double horizonSeconds, Queue queue) {
        var worker = new WorkerDemand("worker-a", 4, 4, 0, 1, 8e-6, 12e-6,
                new RocksDbBackgroundDemand(0, 0, 0, 0));
        var profile = writeProfile(48, worker);
        var pressure = new RocksDbWritePressure("q8", generation, observedThroughMillis,
                horizonSeconds, List.of(queue));
        return new AnalyticalCostProfile(profile.allocation, 20e-6, 2, 0.5, 20e-6, 0,
                profile.workers, profile.rocksDbWriteBuffer, pressure);
    }

    private static AnalyticalCostProfile writeProfile(long managedMib, WorkerDemand worker) {
        long managed = managedMib * MIB;
        var allocation = new OperatorConfiguration(4, ROCKSDB.cacheBytesForManaged(managed), managed, 1.0);
        var buffer = new RocksDbWriteBuffer(192 * MIB, 64 * MIB, 1, 0.5);
        return new AnalyticalCostProfile(allocation, 20e-6, 2, 0.5, 20e-6, 0,
                List.of(worker), buffer);
    }

    private static AnalyticalThroughputModel.Estimate estimate(
            int parallelism, WorkerDemand... workers) {
        return AnalyticalThroughputModel.estimate(profile(parallelism, workers));
    }

    private static WorkerDemand worker(String id, int tasks, double inputShare) {
        return new WorkerDemand(id, tasks, tasks, 0.00002 * inputShare,
                1, 0.00001 * inputShare, 0.00003 * inputShare);
    }

    private static AnalyticalCostProfile profile(int parallelism, WorkerDemand... workers) {
        long managed = 160 * MIB;
        var allocation = new OperatorConfiguration(
                parallelism, ROCKSDB.cacheBytesForManaged(managed), managed, 1.0);
        return new AnalyticalCostProfile(
                allocation, 0.00002, 2.0, 0.5, 0.00002, 0, List.of(workers));
    }

    private static EvaluationRequest request(double target, List<AnalyticalCostProfile> profiles) {
        var running =
                new OperatorConfiguration(4, 160 * MIB, 192 * MIB, 1.0);
        var join =
                new OperatorMetrics("join", "vertex", true, running, 4, 8, List.of(4, 6, 8),
                        4, true, target, List.of(), null, List.of(), null, null);
        var support = PlatformCapabilities.Support.WITH_RESTART;
        var snapshot =
                new ClusterSnapshot(
                        "q8", "analytical", "generation", 1000L, 999L, 1000L, true,
                        List.of(join), List.of(), null, null, false,
                        new PlatformCapabilities(Map.of(
                                PlatformCapabilities.Action.PARALLELISM, support,
                                PlatformCapabilities.Action.CACHE_PER_TASK, support,
                                PlatformCapabilities.Action.MANAGED_MEMORY_PER_TASK, support,
                                PlatformCapabilities.Action.STATEFUL_RECOVERY, support)));
        var constraints =
                new ScalingConstraints(0, Long.MAX_VALUE, null, 600 * MIB, 8.0, 0, 1000,
                        null, null, null, false);
        var policy =
                new PolicyConfiguration(PolicyConfiguration.Mode.CACHE, 4, 21.66254e-6,
                        69.62373e-6, 32 * MIB, null, ROCKSDB);
        return new EvaluationRequest(
                EvaluationRequest.SCHEMA_VERSION, snapshot, constraints, policy,
                new PolicyState(1, null), 1000L, null, Map.of("join", profiles));
    }
}
