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

package org.apache.flink.autoscaler.a4s;

import org.apache.flink.api.common.resources.CPUResource;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.SubtaskExecutionAttemptDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.metrics.IOMetricsInfo;

import io.a4s.api.CacheMemoryConversion;
import io.a4s.api.CachePoint;
import io.a4s.api.ClusterSnapshot;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.PlatformCapabilities;
import io.a4s.api.PolicyConfiguration;
import io.a4s.api.PolicyState;
import io.a4s.api.ScalingConstraints;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FlinkThroughputWindowsTest {
    private static final JobVertexID SOURCE = new JobVertexID();
    private static final JobVertexID JOIN = new JobVertexID();
    private static final Duration WINDOW = Duration.ofSeconds(20);
    private static final long MEMORY = 192L << 20;
    private static final CacheMemoryConversion ROCKSDB = new CacheMemoryConversion(new BigDecimal("2.5"), 3);
    private final FlinkThroughputWindows windows = new FlinkThroughputWindows();

    @Test
    void producesFreshBackloggedCounterDeltaWithoutConsumingIt() {
        sample(1_000, 0, 10, 100, MEMORY, 20);
        sample(11_000, 0, 10_010, 20_100, MEMORY, 20);
        assertTrue(attach(11_000, 0, MEMORY).throughputCalibrations.isEmpty());
        sample(21_500, 0, 30_010, 40_100, MEMORY, 20);
        var reference = attach(21_500, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(70_000, reference.records);
        assertEquals(1_000, reference.windowStartMillis);
        assertEquals(21_500, reference.windowEndMillis);
        assertEquals(.75, reference.observationWeight);
        assertEquals(reference.records, attach(22_000, 0, MEMORY)
                .throughputCalibrations.get(JOIN.toHexString()).records);
    }

    @Test
    void aNewAttemptAndThenAMemoryChangeEachRequireAnotherFullWindow() {
        sample(1_000, 0, 100, 200, MEMORY, 20);
        sample(21_000, 0, 300, 400, MEMORY, 20);
        assertTrue(attach(21_000, 1, MEMORY).throughputCalibrations.isEmpty());
        sample(22_000, 1, 1, 2, MEMORY, 20);
        assertTrue(attach(22_000, 1, MEMORY).throughputCalibrations.isEmpty());
        sample(42_000, 1, 200, 300, MEMORY, 20);
        assertEquals(497, attach(42_000, 1, MEMORY).throughputCalibrations.get(JOIN.toHexString()).records);
        sample(43_000, 1, 500, 600, MEMORY * 2, 20);
        assertTrue(attach(43_000, 1, MEMORY * 2).throughputCalibrations.isEmpty());
    }

    @Test
    void poolsConsecutiveWindowsAndPublishesTheObservedRateRange() {
        sample(1_000, 0, 0, 0, MEMORY, 20);
        sample(21_000, 0, 400_000, 400_000, MEMORY, 20);
        sample(41_000, 0, 1_000_000, 1_000_000, MEMORY, 20);
        sample(61_000, 0, 1_500_000, 1_500_000, MEMORY, 20);
        var reference = attach(61_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(1_000, reference.windowStartMillis);
        assertEquals(3_000_000, reference.records);
        assertEquals(50_000.0, reference.observedRecordsPerSecond());
        assertEquals(40_000.0, reference.localRateRange.minimumRecordsPerSecond);
        assertEquals(60_000.0, reference.localRateRange.maximumRecordsPerSecond);
    }

    @Test
    void olderUnbackloggedSamplesDoNotSetTheRangeForAFreshWindow() {
        sample(1_000, 0, 0, 0, MEMORY, 20);
        sample(21_000, 0, 900_000, 900_000, MEMORY, 0);
        sample(41_000, 0, 1_000_000, 1_000_000, MEMORY, 20);
        sample(61_000, 0, 1_400_000, 1_400_000, MEMORY, 20);
        var reference = attach(61_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(41_000, reference.windowStartMillis);
        assertEquals(40_000.0, reference.localRateRange.minimumRecordsPerSecond);
        assertEquals(40_000.0, reference.localRateRange.maximumRecordsPerSecond);
    }

    @Test
    void anInteriorCounterResetOrUnknownBacklogInvalidatesTheOldWindow() {
        sample(1_000, 0, 1, 100, MEMORY, 20);
        sample(11_000, 0, 10, 200, MEMORY, 20);
        sample(21_000, 0, 20, 199, MEMORY, 20);
        assertTrue(attach(21_000, 0, MEMORY).throughputCalibrations.isEmpty());
        sample(31_000, 0, 50, 400, MEMORY, -1);
        sample(41_000, 0, 100, 600, MEMORY, 20);
        assertTrue(attach(41_000, 0, MEMORY).throughputCalibrations.isEmpty());
        sample(61_000, 0, 200, 800, MEMORY, 20);
        assertEquals(300, attach(61_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString()).records);
    }

    @Test
    void rejectsStaleFutureAndMismatchedAppliedProfiles() {
        sample(1_000, 0, 0, 0, MEMORY, 20);
        sample(21_000, 0, 100, 100, MEMORY, 20);
        assertTrue(attach(42_000, 0, MEMORY).throughputCalibrations.isEmpty());
        assertTrue(attach(20_999, 0, MEMORY).throughputCalibrations.isEmpty());
        assertTrue(attach(21_000, 0, MEMORY * 2).throughputCalibrations.isEmpty());
    }

    @Test
    void missingJoinCountersHoldEvenIfTheSourceHasAFreshWindow() {
        var source = Map.of(SOURCE, vertices(0, 0, 0).get(SOURCE));
        var onlySource = FlinkThroughputWindows.counters(source);
        windows.observe("job", 1_000, onlySource, profiles(MEMORY), Map.of(SOURCE, 20L), WINDOW);
        windows.observe("job", 21_000, onlySource, profiles(MEMORY), Map.of(SOURCE, 20L), WINDOW);
        var request = windows.attach(request(21_000, MEMORY), profiles(MEMORY),
                Map.of(SOURCE, Map.of(0, FlinkThroughputWindows.attemptIdentity(task(0, 0, 0)))),
                WINDOW, .75);
        assertTrue(request.throughputCalibrations.isEmpty());
    }

    @Test
    void aLongObservationGapCannotBridgeTwoEndpoints() {
        sample(1_000, 0, 0, 0, MEMORY, 20);
        sample(31_000, 0, 10, 20, MEMORY, 20);
        assertTrue(attach(31_000, 0, MEMORY).throughputCalibrations.isEmpty());
        sample(51_000, 0, 110, 120, MEMORY, 20);
        assertEquals(200, attach(51_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString()).records);
    }

    private void sample(long now, int attempt, long first, long second, long memory, long backlog) {
        windows.observe("job", now, FlinkThroughputWindows.counters(vertices(attempt, first, second)),
                profiles(memory), backlog < 0 ? Map.of() : Map.of(SOURCE, backlog), WINDOW);
    }

    private EvaluationRequest attach(long now, int attempt, long memory) {
        var requests = request(now, memory);
        var live = vertices(attempt, 0, 0).entrySet().stream().collect(Collectors.toMap(
                Map.Entry::getKey,
                e -> e.getValue().getSubtasks().stream().collect(Collectors.toMap(
                        SubtaskExecutionAttemptDetailsInfo::getSubtaskIndex,
                        FlinkThroughputWindows::attemptIdentity))));
        return windows.attach(requests, profiles(memory), live, WINDOW, .75);
    }

    private static EvaluationRequest request(long now, long memory) {
        var current = new OperatorConfiguration(2, ROCKSDB.cacheBytesForManaged(memory), memory, 1.0);
        var source = new OperatorMetrics(SOURCE.toHexString(), "source", null,
                new OperatorConfiguration(1, null, MEMORY, 1.0), 1, 1, List.of(), 1, false, null,
                List.of(), null, List.of(), null, null);
        var target = new OperatorMetrics(JOIN.toHexString(), "vertex", true, current,
                1, 4, List.of(), 2, true, 80000.0, List.of(SOURCE.toHexString()),
                OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES,
                List.of(new CachePoint(0, 1), new CachePoint(2048L << 20, .1)), null, null);
        var snapshot = new ClusterSnapshot("job", "snapshot", "generation", now, 0, now, true,
                List.of(source, target), List.of(), "rocksdb", null, false, new PlatformCapabilities(Map.of()));
        var policy = new PolicyConfiguration(PolicyConfiguration.Mode.CACHE, 4, 2e-5, 7e-5,
                0, null, ROCKSDB);
        var constraints = new ScalingConstraints(0, Long.MAX_VALUE, null, null, 12.0, 0, 60_000,
                null, null, null, false);
        return new EvaluationRequest(1, snapshot, constraints, policy, new PolicyState(1, null), now);
    }

    private static Map<JobVertexID, ResourceProfile> profiles(long memory) {
        return Map.of(SOURCE, profile(MEMORY), JOIN, profile(memory));
    }

    private static ResourceProfile profile(long memory) {
        return ResourceProfile.newBuilder().setCpuCores(new CPUResource(1))
                .setManagedMemory(new MemorySize(memory)).build();
    }

    private static Map<JobVertexID, JobVertexDetailsInfo> vertices(int attempt, long first, long second) {
        return Map.of(SOURCE, new JobVertexDetailsInfo(SOURCE, "source", 1, 4, 1000,
                        List.of(task(0, 0, 0))),
                JOIN, new JobVertexDetailsInfo(JOIN, "join", 2, 4, 1000,
                        List.of(task(0, attempt, first), task(1, attempt, second))));
    }

    private static SubtaskExecutionAttemptDetailsInfo task(int subtask, int attempt, long read) {
        var durations = new EnumMap<ExecutionState, Long>(ExecutionState.class);
        for (var state : ExecutionState.values()) {
            durations.put(state, state == ExecutionState.RUNNING ? 1_000L : 0L);
        }
        return new SubtaskExecutionAttemptDetailsInfo(subtask, ExecutionState.RUNNING, attempt,
                "worker", 1, -1, 1000, new IOMetricsInfo(0, true, 0, true, read, true,
                0, true, 0L, 0L, 1000.0), "tm", durations, List.of());
    }
}
