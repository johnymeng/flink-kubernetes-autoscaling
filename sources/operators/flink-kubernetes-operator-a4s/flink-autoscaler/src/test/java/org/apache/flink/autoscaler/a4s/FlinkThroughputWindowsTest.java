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
import org.apache.flink.runtime.metrics.TaskCounterSample;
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
import io.a4s.api.ThroughputCalibration.Kind;
import io.a4s.core.A4sPolicy;
import io.a4s.core.CalibratedLatencyModel;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FlinkThroughputWindowsTest {
    private static final JobVertexID SOURCE = new JobVertexID();
    private static final JobVertexID JOIN = new JobVertexID();
    private static final Duration WINDOW = Duration.ofSeconds(20);
    private static final long MEMORY = 192L << 20;
    private static final CacheMemoryConversion ROCKSDB =
            new CacheMemoryConversion(new BigDecimal("2.5"), 3);
    private FlinkThroughputWindows windows = new FlinkThroughputWindows();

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
        assertEquals(Kind.REALIZED_FLOW, reference.kind);
        assertTrue(reference.backlogged);
        assertEquals(
                reference.records,
                attach(22_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString()).records);
    }

    @Test
    void aNewAttemptAndThenAMemoryChangeEachRequireAnotherFullWindow() {
        sample(1_000, 0, 100, 200, MEMORY, 20);
        sample(21_000, 0, 300, 400, MEMORY, 20);
        assertTrue(attach(21_000, 1, MEMORY).throughputCalibrations.isEmpty());
        sample(22_000, 1, 1, 2, MEMORY, 20);
        assertTrue(attach(22_000, 1, MEMORY).throughputCalibrations.isEmpty());
        sample(42_000, 1, 200, 300, MEMORY, 20);
        assertEquals(
                497,
                attach(42_000, 1, MEMORY).throughputCalibrations.get(JOIN.toHexString()).records);
        sample(43_000, 1, 500, 600, MEMORY * 2, 20);
        assertTrue(attach(43_000, 1, MEMORY * 2).throughputCalibrations.isEmpty());
    }

    @Test
    void poolsConsecutiveWindowsOnlyWithinTheLatestRegime() {
        sample(1_000, 0, 0, 0, MEMORY, 20);
        sample(21_000, 0, 400_000, 400_000, MEMORY, 20);
        sample(41_000, 0, 1_000_000, 1_000_000, MEMORY, 20);
        sample(61_000, 0, 1_500_000, 1_500_000, MEMORY, 20);
        var reference = attach(61_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(21_000, reference.windowStartMillis);
        assertEquals(2_200_000, reference.records);
        assertEquals(55_000.0, reference.observedRecordsPerSecond());
        assertEquals(50_000.0, reference.localRateRange.minimumRecordsPerSecond);
        assertEquals(60_000.0, reference.localRateRange.maximumRecordsPerSecond);
        assertEquals(2, reference.referenceRegime.windowCount);
    }

    @Test
    void realizedFlowCanIncludeUnbackloggedSamples() {
        sample(1_000, 0, 0, 0, MEMORY, 20);
        sample(21_000, 0, 400_000, 400_000, MEMORY, 0);
        sample(41_000, 0, 800_000, 800_000, MEMORY, 20);
        sample(61_000, 0, 1_200_000, 1_200_000, MEMORY, 20);
        var reference = attach(61_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(1_000, reference.windowStartMillis);
        assertEquals(40_000.0, reference.localRateRange.minimumRecordsPerSecond);
        assertEquals(40_000.0, reference.localRateRange.maximumRecordsPerSecond);
        assertEquals(Kind.REALIZED_FLOW, reference.kind);
        assertFalse(reference.backlogged);
    }

    @Test
    void anInteriorCounterResetInvalidatesTheOldWindowAndUnknownBacklogStillYieldsFlow() {
        sample(1_000, 0, 1, 100, MEMORY, 20);
        sample(11_000, 0, 10, 200, MEMORY, 20);
        sample(21_000, 0, 20, 199, MEMORY, 20);
        assertTrue(attach(21_000, 0, MEMORY).throughputCalibrations.isEmpty());
        sample(31_000, 0, 50, 400, MEMORY, -1);
        sample(41_000, 0, 100, 600, MEMORY, 20);
        var reference = attach(41_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(481, reference.records);
        assertEquals(Kind.REALIZED_FLOW, reference.kind);
        assertFalse(reference.backlogged);
        sample(61_000, 0, 200, 800, MEMORY, 20);
        assertEquals(
                300,
                attach(61_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString()).records);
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
        var source = Map.of(SOURCE, vertices(1_000, 0, 0, 0).get(SOURCE));
        var onlySource = FlinkThroughputWindows.counters(source, true);
        windows.observe(
                "job", 1_000, onlySource, profiles(MEMORY), Map.of(SOURCE, 20L), WINDOW, true);
        var later = Map.of(SOURCE, vertices(21_000, 0, 0, 0).get(SOURCE));
        windows.observe(
                "job",
                21_000,
                FlinkThroughputWindows.counters(later, true),
                profiles(MEMORY),
                Map.of(SOURCE, 20L),
                WINDOW,
                true);
        var request =
                windows.attach(
                        request(21_000, MEMORY),
                        profiles(MEMORY),
                        Map.of(
                                SOURCE,
                                Map.of(
                                        0,
                                        FlinkThroughputWindows.attemptIdentity(
                                                task(1_000, 0, 0, 0)))),
                        WINDOW,
                        .75);
        assertTrue(request.throughputCalibrations.isEmpty());
    }

    @Test
    void aLongObservationGapCannotBridgeTwoEndpoints() {
        sample(1_000, 0, 0, 0, MEMORY, 20);
        sample(31_000, 0, 10, 20, MEMORY, 20);
        assertTrue(attach(31_000, 0, MEMORY).throughputCalibrations.isEmpty());
        sample(51_000, 0, 110, 120, MEMORY, 20);
        assertEquals(
                200,
                attach(51_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString()).records);
    }

    @Test
    void upstreamPressureAndBalancedActiveJoinEstablishCapacityWithoutSourceBacklog() {
        measured(1_000, 0, 0, 0, 0, 0, 0, 0, Map.of());
        measured(21_000, 200_000, 200_000, 400_000, 3_000, 19_600, 300, 100, Map.of());
        var reference = attach(21_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.CAPACITY, reference.kind);
        assertFalse(reference.backlogged);
        assertEquals(20_000.0, reference.observedRecordsPerSecond());
        assertEquals(.98, reference.capacityEvidence.minTaskBusyFraction);
        assertEquals(.15, reference.capacityEvidence.minUpstreamBackpressuredFraction);
    }

    @Test
    void transportsTheNewestTwoIndependentCapacityWindows() {
        var backlog = Map.of(SOURCE, 200L);
        measured(1_000, 0, 0, 0, 0, 0, 0, 0, backlog);
        measured(21_000, 410_000, 410_000, 820_000, 3_000, 19_600, 300, 100, backlog);
        measured(31_000, 595_000, 595_000, 1_190_000, 4_500, 29_400, 450, 150, backlog);
        var partial = attach(31_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.CAPACITY, partial.kind);
        assertEquals(1, partial.referenceRegime.windowCount);
        assertNull(partial.referenceRegime.previousWindow);

        measured(41_000, 780_000, 780_000, 1_560_000, 6_000, 39_200, 600, 200, backlog);
        measured(61_000, 1_150_000, 1_150_000, 2_300_000, 9_000, 58_800, 900, 300, backlog);
        var calibration = attach(61_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.CAPACITY, calibration.kind);
        assertEquals(3, calibration.referenceRegime.windowCount);
        assertEquals(41_000.0, calibration.localRateRange.maximumRecordsPerSecond);
        assertEquals(37_000.0, calibration.referenceRegime.latestRecordsPerSecond);
        var previous = calibration.referenceRegime.previousWindow;
        assertNotNull(previous);
        assertEquals(37_000.0, previous.recordsPerSecond);
        assertEquals(21_000, previous.startMillis);
        assertEquals(41_000, previous.endMillis);
        assertEquals(previous.endMillis, calibration.referenceRegime.latestWindowStartMillis);

        // A cached packet cannot add another observation or extend its freshness.
        windows.observe(
                "job",
                70_000,
                FlinkThroughputWindows.counters(
                        measuredVertices(
                                61_000, 1_150_000, 1_150_000, 2_300_000, 9_000, 58_800, 900, 300),
                        true),
                profiles(MEMORY),
                backlog,
                WINDOW,
                true);
        assertTrue(attach(77_000, 0, MEMORY).throughputCalibrations.isEmpty());
        // A replacement attempt must build its own windows.
        sample(78_000, 1, 1, 1, MEMORY, 200);
        assertTrue(attach(78_000, 1, MEMORY).throughputCalibrations.isEmpty());
    }

    @Test
    void olderRestPayloadsRemainFlowOnly() {
        for (int n = 0; n < 3; n++) {
            var vertices =
                    Map.of(
                            SOURCE,
                                    new JobVertexDetailsInfo(
                                            SOURCE,
                                            "source",
                                            1,
                                            4,
                                            1000,
                                            List.of(legacyTask(0, n * 400_000))),
                            JOIN,
                                    new JobVertexDetailsInfo(
                                            JOIN,
                                            "join",
                                            2,
                                            4,
                                            1000,
                                            List.of(
                                                    legacyTask(0, n * 200_000),
                                                    legacyTask(1, n * 200_000))));
            observeAt(1_000 + 20_000 * n, vertices);
        }
        var calibration = attach(41_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.REALIZED_FLOW, calibration.kind);
        assertEquals(20_000.0, calibration.observedRecordsPerSecond());
        assertNull(calibration.referenceRegime);
    }

    @Test
    void legacyModeIgnoresPackedCountersAndUsesRestTime() {
        var first = vertices(1_000, 0, 0, 0);
        var last = vertices(21_000, 0, 200_000, 200_000);
        var profiles = profiles(MEMORY);
        var backlog = Map.of(SOURCE, 20L);
        windows.observe(
                "job",
                2_000,
                FlinkThroughputWindows.counters(first, false),
                profiles,
                backlog,
                WINDOW,
                false);
        windows.observe(
                "job",
                23_000,
                FlinkThroughputWindows.counters(last, false),
                profiles,
                backlog,
                Duration.ofSeconds(21),
                false);

        var old =
                windows.attach(
                                request(23_000, MEMORY, false),
                                profiles,
                                attempts(last),
                                Duration.ofSeconds(21),
                                .75)
                        .throughputCalibrations
                        .get(JOIN.toHexString());
        assertEquals(Kind.REALIZED_FLOW, old.kind);
        assertNull(old.observedTiming);
        assertEquals(400_000.0 / 21, old.observedRecordsPerSecond());

        assertTrue(
                windows.attach(request(23_000, MEMORY), profiles, attempts(last), WINDOW, .75)
                        .throughputCalibrations
                        .isEmpty());
    }

    @Test
    void missingNativeInputStillPreservesTheJoinNativeRate() {
        var source =
                new JobVertexDetailsInfo(SOURCE, "source", 1, 4, 1000, List.of(legacyTask(0, 0)));
        observeAt(11_000, Map.of(SOURCE, source, JOIN, vertices(1_000, 0, 0, 0).get(JOIN)));
        observeAt(
                19_000,
                Map.of(SOURCE, source, JOIN, vertices(16_000, 0, 300_000, 300_000).get(JOIN)));
        observeAt(
                31_000,
                Map.of(SOURCE, source, JOIN, vertices(31_000, 0, 600_000, 600_000).get(JOIN)));
        var calibration = attach(31_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.REALIZED_FLOW, calibration.kind);
        assertNotNull(calibration.observedTiming);
        assertEquals(1_000L, calibration.windowStartMillis);
        assertEquals(40_000.0, calibration.observedRecordsPerSecond());
    }

    @Test
    void unrelatedMissingAndLegacyMetricsDoNotResetIndependentCapacityWindows() {
        var other = new JobVertexID();
        var profiles =
                Map.of(SOURCE, profile(MEMORY), JOIN, profile(MEMORY), other, profile(MEMORY));
        var extra =
                new JobVertexDetailsInfo(other, "unrelated", 1, 4, 1000, List.of(legacyTask(0, 0)));
        Map<JobVertexID, JobVertexDetailsInfo> vertices = Map.of();
        for (int n = 0; n < 3; n++) {
            long time = 1_000L + 20_000L * n;
            vertices =
                    new HashMap<>(
                            measuredVertices(
                                    time,
                                    n * 400_000L,
                                    n * 400_000L,
                                    n * 800_000L,
                                    n * 3_000L,
                                    n * 19_600.0,
                                    n * 300L,
                                    n * 100L));
            if (n != 1) {
                vertices.put(other, extra);
            }
            windows.observe(
                    "job",
                    time,
                    FlinkThroughputWindows.counters(vertices, true),
                    profiles,
                    Map.of(SOURCE, 200L),
                    WINDOW,
                    true);
        }
        var original = request(41_000, MEMORY);
        var source = original.snapshot.operators.get(0);
        var unrelated =
                new OperatorMetrics(
                        other.toHexString(),
                        "unrelated",
                        null,
                        source.current,
                        1,
                        1,
                        List.of(),
                        1,
                        false,
                        null,
                        List.of(),
                        null,
                        List.of(),
                        null,
                        null);
        var snapshot =
                new ClusterSnapshot(
                        "job",
                        "snapshot",
                        "generation",
                        41_000,
                        0,
                        41_000,
                        true,
                        List.of(source, original.snapshot.operators.get(1), unrelated),
                        List.of(),
                        "rocksdb",
                        null,
                        false,
                        original.snapshot.capabilities);
        var request =
                new EvaluationRequest(
                        1,
                        snapshot,
                        original.constraints,
                        original.policy,
                        original.previousState,
                        original.evaluatedAtMillis);
        var calibration =
                windows.attach(request, profiles, attempts(vertices), WINDOW, .75)
                        .throughputCalibrations
                        .get(JOIN.toHexString());
        assertEquals(Kind.CAPACITY, calibration.kind);
        assertEquals(40_000.0, calibration.observedRecordsPerSecond());
        assertEquals(2, calibration.referenceRegime.windowCount);
        assertNotNull(calibration.referenceRegime.previousWindow);
    }

    @Test
    void partialNativeJoinCoverageBreaksOnlyThatVertexWindow() {
        observeAt(1_000, vertices(1_000, 0, 0, 0));
        observeAt(
                11_000,
                Map.of(
                        SOURCE,
                        vertices(11_000, 0, 0, 0).get(SOURCE),
                        JOIN,
                        new JobVertexDetailsInfo(
                                JOIN,
                                "join",
                                2,
                                4,
                                1000,
                                List.of(task(11_000, 0, 0, 200_000), legacyTask(1, 200_000)))));
        observeAt(21_000, vertices(21_000, 0, 400_000, 400_000));
        assertTrue(attach(21_000, 0, MEMORY).throughputCalibrations.isEmpty());
        observeAt(41_000, vertices(41_000, 0, 800_000, 800_000));
        var calibration = attach(41_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(21_000L, calibration.windowStartMillis);
        assertEquals(40_000.0, calibration.observedRecordsPerSecond());
    }

    private static SubtaskExecutionAttemptDetailsInfo legacyTask(int subtask, long read) {
        var durations = new EnumMap<ExecutionState, Long>(ExecutionState.class);
        for (var state : ExecutionState.values()) {
            durations.put(state, 0L);
        }
        return new SubtaskExecutionAttemptDetailsInfo(
                subtask,
                ExecutionState.RUNNING,
                0,
                "worker",
                1,
                -1,
                1000,
                new IOMetricsInfo(0, true, 0, true, read, true, 0, true, 0, 0, 1000.0),
                "tm",
                durations,
                List.of());
    }

    @Test
    void backlogCannotQualifyIdleOrBackpressuredOrSkewedJoinTasks() {
        var backlog = Map.of(SOURCE, 200L);
        assertOnlyFlow(200_000, 200_000, 400_000, 3_000, 4_000, 16_000, 0, backlog);
        assertOnlyFlow(200_000, 200_000, 400_000, 3_000, 16_000, 0, 4_000, backlog);
        assertOnlyFlow(40_000, 360_000, 400_000, 3_000, 19_600, 300, 100, backlog);
    }

    @Test
    void activeJoinRequiresVerifiedInputSupplyAndCompatibleActivityTimers() {
        var backlog = Map.of(SOURCE, 200L);
        assertOnlyFlow(200_000, 200_000, 400_000, 0, 19_600, 300, 100, backlog);
        assertOnlyFlow(200_000, 200_000, 0, 3_000, 19_600, 300, 100, backlog);
        assertOnlyFlow(200_000, 200_000, 400_000, 3_000, Double.NaN, 0, 0, backlog);
        assertOnlyFlow(200_000, 200_000, 400_000, 3_000, 18_000, 0, 0, backlog);
    }

    @Test
    void doesNotPoolEarlierFlowWithCapacityAndRejectsIdleInteriorSegment() {
        var backlog = Map.of(SOURCE, 200L);
        measured(1_000, 0, 0, 0, 0, 0, 0, 0, backlog);
        measured(21_000, 200_000, 200_000, 400_000, 3_000, 4_000, 16_000, 0, backlog);
        measured(41_000, 400_000, 400_000, 800_000, 6_000, 23_600, 16_300, 100, backlog);
        var fresh = attach(41_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.CAPACITY, fresh.kind);
        assertEquals(21_000, fresh.windowStartMillis);

        measured(42_000, 410_000, 410_000, 820_000, 6_150, 23_600, 17_300, 100, backlog);
        measured(61_000, 600_000, 600_000, 1_200_000, 9_000, 42_600, 17_300, 100, backlog);
        var withIdle = attach(61_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.REALIZED_FLOW, withIdle.kind);
        assertEquals(41_000, withIdle.windowStartMillis);
    }

    @Test
    void fanOutBackpressureCannotQualifyCapacityForOneConsumer() {
        var backlog = Map.of(SOURCE, 200L);
        measured(1_000, 0, 0, 0, 0, 0, 0, 0, backlog);
        measured(21_000, 200_000, 200_000, 400_000, 3_000, 19_600, 300, 100, backlog);
        var original = request(21_000, MEMORY);
        var source = original.snapshot.operators.get(0);
        var otherConsumer =
                new OperatorMetrics(
                        new JobVertexID().toHexString(),
                        "another consumer",
                        null,
                        source.current,
                        1,
                        1,
                        List.of(),
                        1,
                        false,
                        null,
                        List.of(source.operatorId),
                        null,
                        List.of(),
                        null,
                        null);
        var snapshot =
                new ClusterSnapshot(
                        "job",
                        "snapshot",
                        "generation",
                        21_000,
                        0,
                        21_000,
                        true,
                        List.of(source, original.snapshot.operators.get(1), otherConsumer),
                        List.of(),
                        "rocksdb",
                        null,
                        false,
                        original.snapshot.capabilities);
        var request =
                new EvaluationRequest(
                        1,
                        snapshot,
                        original.constraints,
                        original.policy,
                        original.previousState,
                        21_000);
        var reference = attach(request, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.REALIZED_FLOW, reference.kind);
        assertEquals(20_000.0, reference.observedRecordsPerSecond());
    }

    @Test
    void changingRestDelayCannotChangeTheProducerRate() {
        observeAt(2_000, vertices(1_000, 0, 0, 0));
        observeAt(21_000, vertices(21_000, 0, 200_000, 200_000));
        var measured = attach(21_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(20_000.0, measured.observedRecordsPerSecond());
        assertEquals(1_000, measured.windowStartMillis);
        assertEquals(21_000, measured.windowEndMillis);
        assertEquals(20_000_000_000L, measured.observedTiming.minTaskElapsedNanos);
    }

    @Test
    void ratesUseEachTasksOwnElapsedTimeAndReportEndpointSkew() {
        observeAt(3_000, skewed(1_000, 1_500, 0, 0));
        observeAt(23_000, skewed(21_000, 21_900, 400_000, 408_000));
        var measured = attach(23_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(40_000.0, measured.observedRecordsPerSecond());
        assertEquals(808_000L, measured.records);
        assertEquals(900L, measured.observedTiming.maxEndpointSkewMillis);
        assertEquals(20_400_000_000L, measured.observedTiming.maxTaskElapsedNanos);
        assertEquals(21_000L, measured.oldestEndMillis());
    }

    @Test
    void repeatedPacketCannotCreateAZeroWindowAndCannotRenewAFreshOne() {
        var cached = vertices(1_000, 0, 100, 100);
        observeAt(1_000, cached);
        observeAt(21_000, cached);
        assertTrue(attach(21_000, 0, MEMORY).throughputCalibrations.isEmpty());

        var fresh = vertices(21_000, 0, 100, 100);
        observeAt(21_100, fresh);
        var measured = attach(21_100, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(0.0, measured.observedRecordsPerSecond());
        assertEquals(Kind.REALIZED_FLOW, measured.kind);
        assertEquals(21_000, measured.windowEndMillis);

        observeAt(42_000, fresh);
        assertTrue(attach(42_000, 0, MEMORY).throughputCalibrations.isEmpty());
    }

    @Test
    void excessivelySkewedTaskEndpointsAreUnavailable() {
        observeAt(3_000, skewed(1_000, 2_100, 0, 0));
        observeAt(24_000, skewed(21_000, 22_100, 400_000, 400_000));
        assertTrue(attach(24_000, 0, MEMORY).throughputCalibrations.isEmpty());
    }

    private void observeAt(long received, Map<JobVertexID, JobVertexDetailsInfo> vertices) {
        windows.observe(
                "job",
                received,
                FlinkThroughputWindows.counters(vertices, true),
                profiles(MEMORY),
                Map.of(SOURCE, 20L),
                WINDOW,
                true);
    }

    private static Map<JobVertexID, JobVertexDetailsInfo> skewed(
            long first, long second, long firstCount, long secondCount) {
        return Map.of(
                SOURCE,
                vertices(first, 0, 0, 0).get(SOURCE),
                JOIN,
                new JobVertexDetailsInfo(
                        JOIN,
                        "join",
                        2,
                        4,
                        1000,
                        List.of(task(first, 0, 0, firstCount), task(second, 1, 0, secondCount))));
    }

    @Test
    void risingAndFallingStepsUseTheNewestQualifiedCapacityWindow() {
        for (long[] rates :
                List.of(new long[] {40_000, 40_000, 80_000}, new long[] {80_000, 80_000, 40_000})) {
            windows = new FlinkThroughputWindows();
            var backlog = Map.of(SOURCE, 20L);
            measured(1_000, 0, 0, 0, 0, 0, 0, 0, backlog);
            long records = 0;
            for (int i = 0; i < rates.length; i++) {
                records += rates[i] * 20;
                int n = i + 1;
                measured(
                        1_000 + 20_000 * n,
                        records / 2,
                        records / 2,
                        records,
                        3_000 * n,
                        19_600 * n,
                        300 * n,
                        100 * n,
                        backlog);
            }
            var request = attach(61_000, 0, MEMORY);
            var reference = request.throughputCalibrations.get(JOIN.toHexString());
            assertEquals(Kind.CAPACITY, reference.kind);
            assertEquals(1, reference.referenceRegime.windowCount);
            assertEquals(41_000, reference.referenceRegime.latestWindowStartMillis);
            assertEquals(15_000, reference.referenceRegime.forecastHorizonMillis);
            assertEquals(76_000, A4sPolicy.expiry(request));
            var join = request.snapshot.operators.get(1);
            var modeled =
                    new CalibratedLatencyModel(request.policy, reference)
                            .predict(join, join.current)
                            .orElseThrow();
            assertEquals(rates[2], modeled, 1e-6);
        }
    }

    @Test
    void aRateChangeInsideTheLatestWindowLeavesRealizedFlowOnly() {
        var backlog = Map.of(SOURCE, 20L);
        measured(1_000, 0, 0, 0, 0, 0, 0, 0, backlog);
        measured(11_000, 200_000, 200_000, 400_000, 1_500, 9_800, 150, 50, backlog);
        measured(21_000, 600_000, 600_000, 1_200_000, 3_000, 19_600, 300, 100, backlog);
        var calibration = attach(21_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(60_000.0, calibration.observedRecordsPerSecond());
        assertEquals(Kind.REALIZED_FLOW, calibration.kind);
    }

    private void assertOnlyFlow(
            long first,
            long second,
            long written,
            long upstreamBackpressure,
            double busy,
            long idle,
            long backpressured,
            Map<JobVertexID, Long> backlog) {
        windows = new FlinkThroughputWindows();
        measured(1_000, 0, 0, 0, 0, 0, 0, 0, backlog);
        measured(
                21_000,
                first,
                second,
                written,
                upstreamBackpressure,
                busy,
                idle,
                backpressured,
                backlog);
        var reference = attach(21_000, 0, MEMORY).throughputCalibrations.get(JOIN.toHexString());
        assertEquals(Kind.REALIZED_FLOW, reference.kind);
        assertEquals(20_000.0, reference.observedRecordsPerSecond());
    }

    private void measured(
            long now,
            long first,
            long second,
            long written,
            long upstreamBackpressure,
            double busy,
            long idle,
            long backpressured,
            Map<JobVertexID, Long> backlog) {
        windows.observe(
                "job",
                now,
                FlinkThroughputWindows.counters(
                        measuredVertices(
                                now,
                                first,
                                second,
                                written,
                                upstreamBackpressure,
                                busy,
                                idle,
                                backpressured),
                        true),
                profiles(MEMORY),
                backlog,
                WINDOW,
                true);
    }

    private static Map<JobVertexID, JobVertexDetailsInfo> measuredVertices(
            long now,
            long first,
            long second,
            long written,
            long upstreamBackpressure,
            double busy,
            long idle,
            long backpressured) {
        return Map.of(
                SOURCE,
                new JobVertexDetailsInfo(
                        SOURCE,
                        "source",
                        1,
                        4,
                        1000,
                        List.of(task(now, 0, 0, 0, written, Double.NaN, 0, upstreamBackpressure))),
                JOIN,
                new JobVertexDetailsInfo(
                        JOIN,
                        "join",
                        2,
                        4,
                        1000,
                        List.of(
                                task(now, 0, 0, first, 0, busy, idle, backpressured),
                                task(now, 1, 0, second, 0, busy, idle, backpressured))));
    }

    private void sample(long now, int attempt, long first, long second, long memory, long backlog) {
        windows.observe(
                "job",
                now,
                FlinkThroughputWindows.counters(vertices(now, attempt, first, second), true),
                profiles(memory),
                backlog < 0 ? Map.of() : Map.of(SOURCE, backlog),
                WINDOW,
                true);
    }

    private EvaluationRequest attach(long now, int attempt, long memory) {
        return attach(request(now, memory), attempt, memory);
    }

    private EvaluationRequest attach(EvaluationRequest request, int attempt, long memory) {
        return windows.attach(
                request, profiles(memory), attempts(vertices(1_000, attempt, 0, 0)), WINDOW, .75);
    }

    private static Map<JobVertexID, Map<Integer, String>> attempts(
            Map<JobVertexID, JobVertexDetailsInfo> vertices) {
        return vertices.entrySet().stream()
                .collect(
                        Collectors.toMap(
                                Map.Entry::getKey,
                                entry ->
                                        entry.getValue().getSubtasks().stream()
                                                .collect(
                                                        Collectors.toMap(
                                                                SubtaskExecutionAttemptDetailsInfo
                                                                        ::getSubtaskIndex,
                                                                FlinkThroughputWindows
                                                                        ::attemptIdentity))));
    }

    private static EvaluationRequest request(long now, long memory) {
        return request(now, memory, true);
    }

    private static EvaluationRequest request(long now, long memory, boolean singleRescale) {
        var current =
                new OperatorConfiguration(2, ROCKSDB.cacheBytesForManaged(memory), memory, 1.0);
        var source =
                new OperatorMetrics(
                        SOURCE.toHexString(),
                        "source",
                        null,
                        new OperatorConfiguration(1, null, MEMORY, 1.0),
                        1,
                        1,
                        List.of(),
                        1,
                        false,
                        null,
                        List.of(),
                        null,
                        List.of(),
                        null,
                        null);
        var target =
                new OperatorMetrics(
                        JOIN.toHexString(),
                        "vertex",
                        true,
                        current,
                        1,
                        4,
                        List.of(),
                        2,
                        true,
                        80000.0,
                        List.of(SOURCE.toHexString()),
                        OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES,
                        List.of(new CachePoint(0, 1), new CachePoint(2048L << 20, .1)),
                        null,
                        null);
        var snapshot =
                new ClusterSnapshot(
                        "job",
                        "snapshot",
                        "generation",
                        now,
                        0,
                        now,
                        true,
                        List.of(source, target),
                        List.of(),
                        "rocksdb",
                        null,
                        false,
                        new PlatformCapabilities(Map.of()));
        var policy =
                new PolicyConfiguration(
                        PolicyConfiguration.Mode.CACHE,
                        4,
                        2e-5,
                        7e-5,
                        0,
                        null,
                        ROCKSDB,
                        singleRescale);
        var constraints =
                new ScalingConstraints(
                        0, Long.MAX_VALUE, null, null, 12.0, 0, 60_000, null, null, null, false);
        return new EvaluationRequest(
                1, snapshot, constraints, policy, new PolicyState(1, null), now);
    }

    private static Map<JobVertexID, ResourceProfile> profiles(long memory) {
        return Map.of(SOURCE, profile(MEMORY), JOIN, profile(memory));
    }

    private static ResourceProfile profile(long memory) {
        return ResourceProfile.newBuilder()
                .setCpuCores(new CPUResource(1))
                .setManagedMemory(new MemorySize(memory))
                .build();
    }

    private static Map<JobVertexID, JobVertexDetailsInfo> vertices(
            long sampled, int attempt, long first, long second) {
        return Map.of(
                SOURCE,
                new JobVertexDetailsInfo(
                        SOURCE, "source", 1, 4, 1000, List.of(task(sampled, 0, 0, 0))),
                JOIN,
                new JobVertexDetailsInfo(
                        JOIN,
                        "join",
                        2,
                        4,
                        1000,
                        List.of(
                                task(sampled, 0, attempt, first),
                                task(sampled, 1, attempt, second))));
    }

    private static SubtaskExecutionAttemptDetailsInfo task(
            long sampled, int subtask, int attempt, long read) {
        return task(sampled, subtask, attempt, read, 0, 1000.0, 0, 0);
    }

    private static SubtaskExecutionAttemptDetailsInfo task(
            long sampled,
            int subtask,
            int attempt,
            long read,
            long written,
            double busy,
            long idle,
            long backpressured) {
        var sample =
                new TaskCounterSample(
                        "attempt-" + attempt + "-" + subtask,
                        sampled,
                        sampled,
                        sampled * 1_000_000L,
                        read,
                        written,
                        Double.isNaN(busy) ? -1 : (long) busy,
                        idle,
                        backpressured);
        var durations = new EnumMap<ExecutionState, Long>(ExecutionState.class);
        for (var state : ExecutionState.values()) {
            durations.put(state, state == ExecutionState.RUNNING ? 1_000L : 0L);
        }
        return new SubtaskExecutionAttemptDetailsInfo(
                subtask,
                ExecutionState.RUNNING,
                attempt,
                "worker",
                1,
                -1,
                1000,
                new IOMetricsInfo(
                        0,
                        true,
                        0,
                        true,
                        read,
                        true,
                        written,
                        true,
                        backpressured,
                        idle,
                        busy,
                        sample.encode()),
                "tm",
                durations,
                List.of());
    }
}
