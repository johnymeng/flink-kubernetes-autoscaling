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
import io.a4s.api.OperatorDecision;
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
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JointResourcePlannerTest {
    private static final long MIB = 1L << 20;
    private static final long NOW = 100_000;
    private static final CacheMemoryConversion CONVERSION =
            new CacheMemoryConversion(new BigDecimal("2.5"), 3);
    private static final List<Worker> TWO_WORKERS = List.of(worker("one"), worker("two"));

    @Test
    void sizesBothResourcesFromQualifiedCapacityAndBalancesWorkerDemand() {
        var twoWorkers = plan(request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB), null);
        assertEquals(3, twoWorkers.target.parallelism);
        assertEquals(128 * MIB, twoWorkers.target.managedMemoryPerTaskBytes);
        assertTrue(twoWorkers.predictedRecordsPerSecond >= 50_000);
        assertFalse(A4sPolicy.isBacklogScaleUpTrial(
                twoWorkers.limitingResource, twoWorkers.predictedRecordsPerSecond));

        var threeWorkers = plan(request(List.of(worker("one"), worker("two"), worker("three")),
                true, NOW - 1_000, 192 * MIB), null);
        assertEquals(3, threeWorkers.target.parallelism);
        assertEquals(64 * MIB, threeWorkers.target.managedMemoryPerTaskBytes);
    }

    @Test
    void flowCanOnlySizeMemoryForAnAlreadyAuthorizedParallelismTrial() {
        var request = request(TWO_WORKERS, false, NOW - 1_000, 192 * MIB);
        assertNull(plan(request, null));
        var target = allocation(3, 64 * MIB);
        var backlogTrial = new OperatorDecision(target, target.totalCacheBytes(), null,
                null, null, A4sPolicy.BACKLOG_SCALE_UP_TRIAL);
        var decision = plan(request, List.of(backlogTrial));
        assertEquals(3, decision.target.parallelism);
        assertEquals(128 * MIB, decision.target.managedMemoryPerTaskBytes);
        assertNull(decision.predictedRecordsPerSecond);
        assertTrue(A4sPolicy.isBacklogScaleUpTrial(
                decision.limitingResource, decision.predictedRecordsPerSecond));
    }

    @Test
    void rejectsStaleWriteEvidenceUnmeasuredWorkerSpreadAndInsufficientMemory() {
        assertNull(plan(request(TWO_WORKERS, true, NOW - 12_001, 192 * MIB), null));
        assertNull(plan(request(TWO_WORKERS, true, NOW - 1_000, 70 * MIB), null));
        var mixed = List.of(worker("one"), new Worker("two", 1_200 * MIB, 2.0));
        assertNull(plan(request(mixed, true, NOW - 1_000, 192 * MIB), null));
    }

    @Test
    void usesMeasuredDemandAboveOneBufferStepWhenItFitsTheReservationCap() {
        var target = allocation(3, 64 * MIB);
        var backlogTrial = List.of(new OperatorDecision(target, target.totalCacheBytes(), null,
                null, null, A4sPolicy.BACKLOG_SCALE_UP_TRIAL));
        var request = request(TWO_WORKERS, false, NOW - 1_000, 192 * MIB, 11_000_000);
        var decision = plan(request, backlogTrial);
        assertEquals(146 * MIB, decision.target.managedMemoryPerTaskBytes);
        assertNull(decision.predictedRecordsPerSecond);

        var tooSmall = request(TWO_WORKERS, false, NOW - 1_000, 145 * MIB, 11_000_000);
        assertNull(plan(tooSmall, backlogTrial));
    }

    @Test
    void reservesForPersistentCompactionWithoutCreditingItAsProcessingCapacity() {
        var clear = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB);
        var debt = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 14_400_000, 240 * MIB);
        var baseline = plan(clear, null);
        var pressured = plan(debt, null);
        assertEquals(baseline.target.parallelism, pressured.target.parallelism);
        assertEquals(192 * MIB, pressured.target.managedMemoryPerTaskBytes);
        assertEquals(baseline.predictedRecordsPerSecond, pressured.predictedRecordsPerSecond);
    }

    @Test
    void probesTheLargestPermittedShapeWhenThereIsWriteHeadroomWithoutAQualifiedCapacity() {
        var request = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 5_600_000, null, 6_000);
        var policy = new A4sPolicy();
        var plan = policy.evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        var decision = plan.operators.get("stateful");
        assertEquals(JointResourcePlanner.PROBE, decision.limitingResource);
        assertEquals(4, decision.target.parallelism);
        assertEquals(192 * MIB, decision.target.managedMemoryPerTaskBytes);
        assertNull(decision.predictedRecordsPerSecond);
        assertTrue(A4sPolicy.isBacklogScaleUpTrial(decision.limitingResource, null));
        assertTrue(policy.isApplicable(request, plan, NOW));
    }

    @Test
    void doesNotProbeWhenTheCapCannotCoverWritesEvenWithoutHeadroom() {
        var request = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 4_500_000, null, 6_000);
        assertNull(plan(request, null));
    }

    @Test
    void budgetsWritesInTheFirstProbeWhenMeasuredCachePressureJustifiesGrowth() {
        var request = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 4_500_000, null, 6_000);
        var decision = plan(withMeasuredCachePressure(request, false), null);
        assertEquals(JointResourcePlanner.PROBE, decision.limitingResource);
        assertEquals(4, decision.target.parallelism);
        assertEquals(192 * MIB, decision.target.managedMemoryPerTaskBytes);
        assertNull(decision.predictedRecordsPerSecond);
    }

    @Test
    void fallsBackToMeasuredCacheSizeWhenTheFullWriteReservationDoesNotFit() {
        var workers = List.of(new Worker("one", 580 * MIB, 3.0), new Worker("two", 580 * MIB, 3.0));
        var request = request(workers, true, NOW - 1_000, 192 * MIB, 4_500_000, null, 6_000);
        var decision = plan(withMeasuredCachePressure(request, false), null);
        assertEquals(4, decision.target.parallelism);
        assertEquals(128 * MIB, decision.target.managedMemoryPerTaskBytes);
        assertNull(decision.predictedRecordsPerSecond);
    }

    @Test
    void aSmallShortfallNeedsTwoIndependentBelowTargetCapacityWindows() {
        var policy = new A4sPolicy();
        var brief = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 14_400_000, null, 49_000, 1, 49_000);
        assertNull(plan(brief, null));
        assertTrue(policy.evaluate(brief).action != ScalingPlan.Action.RESCALE);
        var alternating = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 14_400_000, null, 49_000, 2, 50_200);
        assertNull(plan(alternating, null));
        var persistent = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 14_400_000, null, 49_000, 2, 49_500);
        assertEquals(JointResourcePlanner.TRIAL, plan(persistent, null).limitingResource);
        var severe = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 14_400_000, null, 24_000, 1, 24_000);
        assertEquals(JointResourcePlanner.TRIAL, plan(severe, null).limitingResource);
    }

    @Test
    void defaultPolicyRetainsPrePrProbeAndShortfallBehavior() {
        var brief = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB,
                14_400_000, null, 49_000, 1, 49_000);
        var policy = new A4sPolicy();
        var legacy = legacyPolicy(brief);
        assertEquals(ScalingPlan.Action.RESCALE, policy.evaluate(legacy).action);
        assertTrue(policy.evaluate(brief).action != ScalingPlan.Action.RESCALE);

        var measured = withMeasuredCachePressure(
                request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 4_500_000, null, 6_000), false);
        var oldProbe = plan(legacyPolicy(measured), null);
        assertEquals(JointResourcePlanner.PROBE, oldProbe.limitingResource);
        assertEquals(128 * MIB, oldProbe.target.managedMemoryPerTaskBytes);
        assertEquals(192 * MIB, plan(measured, null).target.managedMemoryPerTaskBytes);
    }

    private static EvaluationRequest legacyPolicy(EvaluationRequest request) {
        var current = request.policy;
        var legacy = new PolicyConfiguration(current.mode, current.maxAttempts,
                current.hitSeconds, current.missSeconds, current.managedMemoryBaseBytes,
                current.managedMemoryOverrideBytes, current.cacheMemoryConversion);
        return new EvaluationRequest(request.schemaVersion, request.snapshot, request.constraints,
                legacy, request.previousState, request.evaluatedAtMillis,
                request.serviceTimeObservations, request.analyticalCostProfiles,
                request.throughputCalibrations, request.analyticalEvidence,
                request.compactionBacklogs, request.jointWriteDemands, request.cacheTimingWindows);
    }

    @Test
    void triesSmallerProbeThroughTheFullBudgetCheck() {
        var policy = new A4sPolicy();
        var fixture = withMeasuredCachePressure(
                request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB, 4_500_000, null, 6_000), false);

        var unrestricted = policy.evaluate(fixture).operators.get("stateful");
        assertEquals(JointResourcePlanner.PROBE, unrestricted.limitingResource);
        assertEquals(4, unrestricted.target.parallelism);
        assertEquals(192 * MIB, unrestricted.target.managedMemoryPerTaskBytes);

        for (var limited : List.of(withCacheBudget(fixture, 500 * MIB, Long.MAX_VALUE),
                withCacheBudget(fixture, null, 120 * MIB))) {
            var plan = policy.evaluate(limited);
            var decision = plan.operators.get("stateful");
            assertEquals(ScalingPlan.Action.RESCALE, plan.action);
            assertEquals(JointResourcePlanner.PROBE, decision.limitingResource);
            assertEquals(4, decision.target.parallelism);
            assertEquals(128 * MIB, decision.target.managedMemoryPerTaskBytes);
            assertTrue(policy.isApplicable(limited, plan, NOW));
        }

        var neither = withCacheBudget(fixture, 400 * MIB, 100 * MIB);
        var placement = policy.evaluate(neither);
        assertEquals(ScalingPlan.Action.RESCALE, placement.action);
        assertEquals("UNMEASURED_PLACEMENT", placement.operators.get("stateful").limitingResource);
        assertTrue(policy.isApplicable(neither, placement, NOW));
    }

    @Test
    void recentIndependentCapacityWindowsCanOutweighAnOlderPeak() {
        var policy = new A4sPolicy();
        // Each cycle confirms the deficit on the second low window. A recovery in
        // the latest or immediately preceding window interrupts confirmation.
        var afterTwoLows = orderedCapacity(41_000, 37_000, 37_000);
        var plan = policy.evaluate(afterTwoLows);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action, plan.rationale);
        assertEquals(JointResourcePlanner.TRIAL, plan.operators.get("stateful").limitingResource);
        assertTrue(policy.isApplicable(afterTwoLows, plan, NOW));

        var firstLow = policy.evaluate(orderedCapacity(37_000, 41_000, 37_000));
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, firstLow.action);
        assertTrue(firstLow.rationale.contains("Awaiting a second consecutive"));
        assertTrue(policy.evaluate(orderedCapacity(37_000, 37_000, 41_000)).action
                != ScalingPlan.Action.RESCALE);
        // The older high window can put the pooled estimate above target as well.
        assertEquals(ScalingPlan.Action.RESCALE, policy.evaluate(orderedCapacity(45_000, 39_000, 39_000)).action);
    }

    @Test
    void placementProbeRequiresTheSameOrderedConfirmation() {
        var policy = new A4sPolicy();
        var confirmed = withoutJointDemand(orderedCapacity(41_000, 37_000, 37_000));
        var plan = policy.evaluate(confirmed);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals("UNMEASURED_PLACEMENT", plan.operators.get("stateful").limitingResource);
        assertTrue(policy.isApplicable(confirmed, plan, NOW));
        var waiting = withoutJointDemand(orderedCapacity(37_000, 41_000, 37_000));
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, policy.evaluate(waiting).action);
    }

    private static EvaluationRequest withoutJointDemand(EvaluationRequest fixture) {
        return new EvaluationRequest(fixture.schemaVersion, fixture.snapshot, fixture.constraints, fixture.policy,
                fixture.previousState, NOW, null, null, fixture.throughputCalibrations);
    }

    @Test
    void severeExceptionUsesTheNewestQualifiedCapacityWindow() {
        var policy = new A4sPolicy();
        assertEquals(ScalingPlan.Action.RESCALE, policy.evaluate(orderedCapacity(35_999)).action);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, policy.evaluate(orderedCapacity(36_000)).action);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, policy.evaluate(orderedCapacity(36_001)).action);
        assertEquals(ScalingPlan.Action.RESCALE, policy.evaluate(orderedCapacity(41_000, 36_001, 35_999)).action);
    }

    @Test
    void previousCapacityWindowCannotOverlapOrDuplicateTheLatest() {
        var overlapping = new ThroughputCalibration.CapacityWindow(40_000, 80_000, 37_000);
        var duplicate = new ThroughputCalibration.CapacityWindow(79_000, 99_000, 37_000);
        assertThrows(IllegalArgumentException.class,
                () -> new ThroughputCalibration.ReferenceRegime(79_000, 37_000, 2, 15_000, overlapping));
        assertThrows(IllegalArgumentException.class,
                () -> new ThroughputCalibration.ReferenceRegime(79_000, 37_000, 2, 15_000, duplicate));
    }

    private static EvaluationRequest withCacheBudget(EvaluationRequest fixture, Long total, long perTask) {
        var old = fixture.constraints;
        var constraints = new ScalingConstraints(old.minCachePerTaskBytes, perTask, total,
                old.maxManagedMemoryPerTaskBytes, old.cpuBudgetCores, old.cooldownMillis,
                old.maxSnapshotAgeMillis, old.maxDowntimeMillis, old.latencyObjectiveMillis,
                old.backlogRecoveryMillis, old.requiresPlacement, old.allowUnmeasuredScaleUp);
        return new EvaluationRequest(fixture.schemaVersion, fixture.snapshot, constraints, fixture.policy,
                fixture.previousState, NOW, null, null, fixture.throughputCalibrations,
                null, null, fixture.jointWriteDemands);
    }

    private static EvaluationRequest orderedCapacity(long... rates) {
        var fixture = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB);
        var original = fixture.snapshot.operators.get(0);
        var operator = new OperatorMetrics(original.operatorId, original.operatorType, original.stateful,
                original.current, original.minParallelism, original.maxParallelism, original.permittedParallelisms,
                original.startingParallelism, original.cacheSensitive, 40_000.0, original.upstreamOperators,
                original.capacityAxis, original.missRateCurve, original.histogram, original.telemetry);
        long end = NOW - 1_000;
        long size = 20_000;
        long start = end - size * rates.length;
        var snapshot = new ClusterSnapshot("job", "snapshot", "generation", NOW, start, NOW, true,
                List.of(operator), fixture.snapshot.workers, null, null, false, fixture.snapshot.capabilities);
        var ratesSummary = Arrays.stream(rates).summaryStatistics();
        var previous = rates.length < 2 ? null
                : new ThroughputCalibration.CapacityWindow(end - 2 * size, end - size, rates[rates.length - 2]);
        var regime = new ThroughputCalibration.ReferenceRegime(
                end - size, rates[rates.length - 1], rates.length, 15_000, previous);
        var timing = new ThroughputCalibration.ObservedTiming(ratesSummary.getAverage(), end,
                (end - start) * 1_000_000, (end - start) * 1_000_000, 0);
        var calibration = new ThroughputCalibration("job", "generation", operator.current, start, end,
                ratesSummary.getSum() * 20, true, .75,
                new ThroughputCalibration.ObservedRateRange(ratesSummary.getMin(), ratesSummary.getMax()),
                ThroughputCalibration.Kind.CAPACITY, fixture.throughputCalibrations.get("stateful").capacityEvidence,
                timing, regime);
        return new EvaluationRequest(fixture.schemaVersion, snapshot, fixture.constraints, fixture.policy,
                fixture.previousState, NOW, null, null, Map.of("stateful", calibration),
                null, null, fixture.jointWriteDemands);
    }

    @Test
    void sizesTheBacklogProbeForAFeasibleUnevenPlacement() {
        var request = request(TWO_WORKERS, false, NOW - 1_000, 192 * MIB, 5_600_000, null, 6_000);
        request = withMeasuredCachePressure(request, true);
        var target = allocation(3, 64 * MIB);
        var fallback = new OperatorDecision(target, target.totalCacheBytes(), null,
                null, null, A4sPolicy.BACKLOG_SCALE_UP_TRIAL);
        var decisions = JointResourcePlanner.scaleUp(request, List.of(fallback), op -> true, choices -> true);
        assertEquals(JointResourcePlanner.PROBE, decisions.get(0).limitingResource);
        assertEquals(4, decisions.get(0).target.parallelism);
        assertEquals(192 * MIB, decisions.get(0).target.managedMemoryPerTaskBytes);
        assertNull(decisions.get(0).predictedRecordsPerSecond);
    }

    private static EvaluationRequest withMeasuredCachePressure(EvaluationRequest request, boolean skew) {
        var original = request.snapshot.operators.get(0);
        long cache = original.current.totalCacheBytes();
        var old = original.telemetry;
        var pressure = new OperatorTelemetry(6_000.0, null, null, .99, .01, 0.0,
                null, 180 * MIB, 180 * MIB, cache, null, 60L, 40L,
                null, null, null, old.taskPlacement, cache);
        var stateful = new OperatorMetrics("stateful", "vertex", true, original.current,
                1, 4, List.of(1, 2, 3, 4), 2, true, 50_000.0, List.of(),
                OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES,
                List.of(new CachePoint(cache, .5), new CachePoint(cache * 2 + 1, .2)), null, pressure);
        var sourceTelemetry = new OperatorTelemetry(null, null, null, null, null, null,
                null, 360 * MIB, 180 * MIB, null, null, null, null,
                null, null, null, Map.of("0", "one", "1", "one"), null);
        var source = new OperatorMetrics("source", "source", false,
                new OperatorConfiguration(2, null, 64 * MIB, 1.0), 2, 2, List.of(2), 2, false,
                null, List.of(), null, List.of(), null, sourceTelemetry);
        var snapshot = new ClusterSnapshot("job", "snapshot", "generation", NOW, 60_000, NOW,
                true, skew ? List.of(stateful, source) : List.of(stateful), request.snapshot.workers,
                null, null, false, request.snapshot.capabilities);
        return new EvaluationRequest(EvaluationRequest.SCHEMA_VERSION, snapshot, request.constraints,
                request.policy, request.previousState, NOW, null, null, request.throughputCalibrations,
                null, null, request.jointWriteDemands);
    }

    @Test
    void policyChecksCapacityCalibrationGenerationBeforeRecommendingACombinedChange() {
        var planner = new A4sPolicy();
        var request = request(TWO_WORKERS, true, NOW - 1_000, 192 * MIB);
        var plan = planner.evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        assertEquals(JointResourcePlanner.TRIAL, plan.operators.get("stateful").limitingResource);
        assertTrue(planner.isApplicable(request, plan, NOW));

        var valid = request.throughputCalibrations.get("stateful");
        var wrongAttempt = new ThroughputCalibration(valid.jobId, "previous", valid.allocation,
                valid.windowStartMillis, valid.windowEndMillis, valid.records, valid.backlogged,
                valid.observationWeight, valid.localRateRange, valid.kind, valid.capacityEvidence,
                valid.observedTiming, valid.referenceRegime);
        var mismatched = new EvaluationRequest(EvaluationRequest.SCHEMA_VERSION, request.snapshot,
                request.constraints, request.policy, request.previousState, NOW, null, null,
                Map.of("stateful", wrongAttempt), null, null, request.jointWriteDemands);
        assertEquals(ScalingPlan.Action.INSUFFICIENT_METRICS, planner.evaluate(mismatched).action);
        assertFalse(planner.isApplicable(mismatched, plan, NOW));
    }

    private static OperatorDecision plan(EvaluationRequest request, List<OperatorDecision> backlogTrial) {
        var decisions = JointResourcePlanner.scaleUp(request, backlogTrial, operator -> true, choices -> true);
        return decisions == null ? null : decisions.get(0);
    }

    private static Worker worker(String id) {
        return new Worker(id, 1_200 * MIB, 3.0);
    }

    private static OperatorConfiguration allocation(int parallelism, long managed) {
        return new OperatorConfiguration(parallelism, CONVERSION.cacheBytesForManaged(managed), managed, 1.0);
    }

    private static EvaluationRequest request(List<Worker> workers, boolean capacity, long writeEnd, long cap) {
        return request(workers, capacity, writeEnd, cap, 14_400_000);
    }

    private static EvaluationRequest request(List<Worker> workers, boolean capacity, long writeEnd, long cap,
            double peakWrites) {
        return request(workers, capacity, writeEnd, cap, peakWrites, null);
    }

    private static EvaluationRequest request(List<Worker> workers, boolean capacity, long writeEnd, long cap,
            double peakWrites, Long pressureDebt) {
        return request(workers, capacity, writeEnd, cap, peakWrites, pressureDebt, 24_000);
    }

    private static EvaluationRequest request(List<Worker> workers, boolean capacity, long writeEnd, long cap,
            double peakWrites, Long pressureDebt, long observedRate) {
        return request(workers, capacity, writeEnd, cap, peakWrites, pressureDebt, observedRate, 2, observedRate);
    }

    private static EvaluationRequest request(List<Worker> workers, boolean capacity, long writeEnd, long cap,
            double peakWrites, Long pressureDebt, long observedRate, int windows, long highestRate) {
        var allocation = allocation(1, 64 * MIB);
        var telemetry = new OperatorTelemetry(
                null, null, null, null, null, null, null, 180 * MIB, 180 * MIB,
                null, null, null, null, null, null, null,
                Map.of("0", "one"), allocation.totalCacheBytes());
        var operator = new OperatorMetrics("stateful", "vertex", true, allocation,
                1, 4, List.of(1, 2, 3, 4), 2, true, 50_000.0, List.of(),
                OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES, List.of(new CachePoint(0, .5)),
                null, telemetry);
        var support = PlatformCapabilities.Support.WITH_RESTART;
        var capabilities = new PlatformCapabilities(Map.of(
                PlatformCapabilities.Action.PARALLELISM, support,
                PlatformCapabilities.Action.CACHE_PER_TASK, support,
                PlatformCapabilities.Action.MANAGED_MEMORY_PER_TASK, support,
                PlatformCapabilities.Action.STATEFUL_RECOVERY, support));
        var snapshot = new ClusterSnapshot("job", "snapshot", "generation", NOW, 60_000, NOW,
                true, List.of(operator), workers, null, null, false, capabilities);
        var constraints = new ScalingConstraints(0, Long.MAX_VALUE, null, 192 * MIB, 9.0,
                0, 60_000, null, null, null, false, true);
        var policy = new PolicyConfiguration(PolicyConfiguration.Mode.CACHE, 4, .00001, .00005,
                0, null, CONVERSION, true);
        var timing = new ThroughputCalibration.ObservedTiming(observedRate, 99_000, 20_000_000_000L,
                20_000_000_000L, 0);
        var regime = new ThroughputCalibration.ReferenceRegime(windows == 1 ? 79_000 : 89_000, observedRate, windows, 15_000);
        var calibrated = new ThroughputCalibration("job", "generation", allocation, 79_000, 99_000,
                observedRate * 20, capacity, .75, new ThroughputCalibration.ObservedRateRange(observedRate, highestRate),
                capacity ? ThroughputCalibration.Kind.CAPACITY : ThroughputCalibration.Kind.REALIZED_FLOW,
                capacity ? new ThroughputCalibration.CapacityEvidence(.98, .02, .01, .95, .2) : null,
                timing, regime);
        var writes = new JointWriteDemand("generation", allocation, writeEnd - 20_000, writeEnd, 600,
                peakWrites, .8, cap, pressureDebt);
        return new EvaluationRequest(EvaluationRequest.SCHEMA_VERSION, snapshot, constraints, policy,
                new PolicyState(1, null), NOW, null, null, Map.of("stateful", calibrated),
                null, null, Map.of("stateful", writes));
    }
}
