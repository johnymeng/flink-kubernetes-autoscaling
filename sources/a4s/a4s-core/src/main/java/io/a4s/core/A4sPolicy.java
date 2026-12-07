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
import io.a4s.api.EvaluationRequest;
import io.a4s.api.MigrationEstimate;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorDecision;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.PlatformCapabilities;
import io.a4s.api.PolicyConfiguration;
import io.a4s.api.RocksDbWritePressure;
import io.a4s.api.PolicyConfiguration.Mode;
import io.a4s.api.ScalingPlan;
import io.a4s.api.ScalingPlan.Action;
import io.a4s.api.ServiceTimeObservation;
import io.a4s.api.ThroughputCalibration;
import io.a4s.api.Worker;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.Function;
import java.util.stream.Collectors;

public final class A4sPolicy implements ScalingPolicy {
    public static final String MODEL_VERSION = "fixed-latency-v1";
    public static final String CALIBRATED_MODEL_VERSION = "calibrated-fixed-latency-v1";
    public static final String LOCAL_CALIBRATED_MODEL_VERSION = "calibrated-local-rate-v2";
    public static final String MEASURED_MODEL_VERSION = "measured-wall-time-v1";
    public static final String ANALYTICAL_MODEL_VERSION = "analytical-service-demand-v1";
    public static final String ROCKSDB_WRITE_MODEL_VERSION = "analytical-rocksdb-write-demand-v1";
    public static final String ROCKSDB_PRESSURE_MODEL_VERSION = "analytical-rocksdb-write-pressure-v1";
    private static final long BYTES_PER_MIB = 1024L * 1024L;
    private final MigrationCostModel migrationModel;
    private final String modelVersion;
    private final Function<PolicyConfiguration, PerformanceModel> performanceModels;

    public A4sPolicy() {
        this((current, candidate) -> Optional.empty());
    }

    public A4sPolicy(MigrationCostModel migrationModel) {
        this(migrationModel, MODEL_VERSION, FixedLatencyModel::new);
    }

    public A4sPolicy(
            MigrationCostModel migrationModel,
            String modelVersion,
            Function<PolicyConfiguration, PerformanceModel> performanceModels) {
        this.migrationModel = Objects.requireNonNull(migrationModel);
        this.modelVersion = Objects.requireNonNull(modelVersion);
        this.performanceModels = Objects.requireNonNull(performanceModels);
    }

    @Override
    public ScalingPlan evaluate(EvaluationRequest request) {
        var snapshot = request.snapshot;
        var hold = snapshotHold(request);
        if (hold != null) {
            return hold;
        }

        var model = performanceModels.apply(request.policy);
        var frontiers = new ArrayList<Frontier>(snapshot.operators.size());
        var selected = new ArrayList<OperatorDecision>(snapshot.operators.size());
        for (var operator : snapshot.operators) {
            String issue = operatorMetricsIssue(request, operator);
            if (issue != null) {
                return hold(request, Action.INSUFFICIENT_METRICS, issue, 0);
            }
            var frontier = new Frontier(request, operator, modelFor(request, operator, model));
            if (frontier.curve != null && !frontier.curve.hasMeasurements()) {
                return hold(
                        request,
                        Action.INSUFFICIENT_METRICS,
                        "Missing MRC for " + operator.operatorId,
                        0);
            }
            var first = frontier.atOrAbove(operator.startingParallelism);
            if (first == null) {
                return hold(
                        request,
                        Action.INFEASIBLE_CONFIGURATION,
                        "No supported configuration for " + operator.operatorId,
                        0);
            }
            frontiers.add(frontier);
            selected.add(first);
        }

        for (int attempt = 1; attempt <= request.policy.maxAttempts; attempt++) {
            if (withinBudgets(request, selected)) {
                return recommend(request, selected, attempt);
            }
            if (attempt == request.policy.maxAttempts || !advance(frontiers, selected)) {
                return hold(
                        request,
                        Action.INFEASIBLE_CONFIGURATION,
                        "Could not verify a placement within resource budgets",
                        attempt);
            }
        }
        throw new IllegalStateException("Invalid attempt limit");
    }

    private ScalingPlan snapshotHold(EvaluationRequest request) {
        var snapshot = request.snapshot;
        var constraints = request.constraints;
        long expiry = expiry(request);
        if (writePressure(request).anyMatch(pressure ->
                !pressure.jobId.equals(snapshot.jobId)
                        || !pressure.executionGeneration.equals(snapshot.executionGeneration)
                        || pressure.observedThroughMillis > request.evaluatedAtMillis)) {
            return hold(request, Action.INSUFFICIENT_METRICS,
                    "Write-pressure telemetry has an incompatible identity or timestamp", 0);
        }
        if (!snapshot.metricsComplete || request.evaluatedAtMillis > expiry) {
            return hold(
                    request,
                    Action.INSUFFICIENT_METRICS,
                    "Incomplete or expired measurement window",
                    0);
        }
        if (snapshot.reconfigurationInProgress || request.previousState.pendingDecisionId != null) {
            return hold(request, Action.NO_CHANGE, "Previous reconfiguration is unresolved", 0);
        }
        if (snapshot.lastReconfigurationMillis != null
                && request.evaluatedAtMillis - snapshot.lastReconfigurationMillis
                        < constraints.cooldownMillis) {
            return hold(request, Action.NO_CHANGE, "Reconfiguration cooldown", 0);
        }
        if (constraints.requiresPlacement
                || constraints.latencyObjectiveMillis != null
                || constraints.backlogRecoveryMillis != null) {
            return hold(
                    request, Action.UNSUPPORTED_ACTION, "Requested objective has no v1 model", 0);
        }
        return null;
    }

    private static String operatorMetricsIssue(
            EvaluationRequest request, OperatorMetrics operator) {
        if (operator.cacheSensitive && operator.targetRecordsPerSecond == null) {
            return "Missing demand for " + operator.operatorId;
        }
        if (operator.cacheSensitive && request.serviceTimeObservations != null) {
            return request.serviceTimeObservations.getOrDefault(operator.operatorId, List.of()).isEmpty()
                    ? "Missing measured service times for " + operator.operatorId
                    : null;
        }
        if (operator.cacheSensitive && request.analyticalCostProfiles != null) {
            return request.analyticalCostProfiles.getOrDefault(operator.operatorId, List.of()).isEmpty()
                    ? "Missing analytical demands for " + operator.operatorId
                    : null;
        }
        if (!hasUsableCapacityAxis(request, operator)) {
            return "Actual cache capacity is unavailable for " + operator.operatorId;
        }
        if (request.throughputCalibrations != null && operator.cacheSensitive) {
            var calibration = request.throughputCalibrations.get(operator.operatorId);
            if (calibration == null || !calibration.backlogged
                    || !calibration.jobId.equals(request.snapshot.jobId)
                    || !calibration.executionGeneration.equals(request.snapshot.executionGeneration)
                    || !sameAllocation(operator.current, calibration.allocation)
                    || calibration.windowEndMillis > request.snapshot.measuredAtMillis
                    || (request.snapshot.lastReconfigurationMillis != null
                            && calibration.windowStartMillis < request.snapshot.lastReconfigurationMillis)) {
                return "Missing or incompatible throughput calibration for " + operator.operatorId;
            }
        }
        var histogram = operator.histogram;
        if (histogram != null
                && (histogram.startMillis < request.snapshot.windowStartMillis
                        || histogram.endMillis != request.snapshot.windowEndMillis)) {
            return "Histogram does not cover the current measurement end for "
                    + operator.operatorId;
        }
        return null;
    }

    private static boolean hasUsableCapacityAxis(
            EvaluationRequest request, OperatorMetrics operator) {
        return !operator.cacheSensitive
                || request.policy.mode == Mode.LEGACY_SLOT_RESERVATION
                || operator.missRateCurve.isEmpty()
                || operator.capacityAxis == OperatorMetrics.CapacityAxis.MEASURED_CACHE_BYTES;
    }

    private ScalingPlan recommend(
            EvaluationRequest request, List<OperatorDecision> selected, int attempts) {
        var capabilities = request.snapshot.capabilities;
        var decisions = new LinkedHashMap<String, OperatorDecision>();
        boolean changes = false;
        boolean preserveState = false;
        for (int i = 0; i < request.snapshot.operators.size(); i++) {
            var operator = request.snapshot.operators.get(i);
            var decision = selected.get(i);
            decisions.put(operator.operatorId, decision);
            var current = operator.current;
            var target = decision.target;
            boolean horizontal = current.parallelism != target.parallelism;
            boolean cache = !Objects.equals(current.cachePerTaskBytes, target.cachePerTaskBytes);
            boolean managed =
                    !Objects.equals(
                            current.managedMemoryPerTaskBytes, target.managedMemoryPerTaskBytes);
            if (horizontal && !capabilities.supports(PlatformCapabilities.Action.PARALLELISM)
                    || cache && !capabilities.supports(PlatformCapabilities.Action.CACHE_PER_TASK)
                    || managed
                            && !capabilities.supports(
                                    PlatformCapabilities.Action.MANAGED_MEMORY_PER_TASK)) {
                return hold(
                        request,
                        Action.UNSUPPORTED_ACTION,
                        "Required scaling action is unsupported",
                        attempts);
            }
            if (horizontal || cache || managed) {
                changes = true;
                preserveState |= !Boolean.FALSE.equals(operator.stateful);
            }
        }
        if (!changes) {
            return hold(
                    request,
                    Action.NO_CHANGE,
                    "Current allocation matches the recommendation",
                    attempts);
        }
        if (preserveState
                && !capabilities.supports(PlatformCapabilities.Action.STATEFUL_RECOVERY)) {
            return hold(
                    request,
                    Action.UNSUPPORTED_ACTION,
                    "State-preserving execution is unsupported",
                    attempts);
        }
        MigrationEstimate migration =
                migrationModel.predict(request.snapshot, Map.copyOf(decisions)).orElse(null);
        Long limit = request.constraints.maxDowntimeMillis;
        if (limit != null
                && (migration == null
                        || migration.downtimeMillis == null
                        || migration.downtimeMillis > limit)) {
            return hold(
                    request,
                    Action.INFEASIBLE_CONFIGURATION,
                    "Downtime objective cannot be verified",
                    attempts);
        }
        String rationale = "Measured support and configured resource bounds";
        if (request.analyticalCostProfiles != null) {
            rationale = "Analytical service demands and configured resource bounds";
        } else if (LOCAL_CALIBRATED_MODEL_VERSION.equals(modelVersion(request))) {
            rationale = "Projection from the running allocation's local throughput and measured cache curve";
        }
        return plan(
                request,
                Action.RESCALE,
                decisions,
                migration,
                preserveState,
                attempts,
                rationale);
    }

    private static boolean withinBudgets(
            EvaluationRequest request, List<OperatorDecision> selected) {
        long remainingCache =
                request.constraints.totalCacheBudgetBytes == null
                        ? Long.MAX_VALUE
                        : request.constraints.totalCacheBudgetBytes;
        boolean limitCache = request.constraints.totalCacheBudgetBytes != null;
        var cpuBudget = request.constraints.cpuBudgetCores;
        BigDecimal remainingCpu = cpuBudget == null ? null : BigDecimal.valueOf(cpuBudget);
        for (var decision : selected) {
            var target = decision.target;
            if (!withinManagedBudget(request, decision)) {
                return false;
            }
            if (target.cachePerTaskBytes != null
                    && (target.cachePerTaskBytes < request.constraints.minCachePerTaskBytes
                            || target.cachePerTaskBytes
                                    > request.constraints.maxCachePerTaskBytes)) {
                return false;
            }
            if (limitCache) {
                if (decision.targetTotalCacheBytes == null
                        || decision.targetTotalCacheBytes > remainingCache) {
                    return false;
                }
                remainingCache -= decision.targetTotalCacheBytes;
            }
            if (remainingCpu != null) {
                if (target.cpuCoresPerTask == null) {
                    return false;
                }
                remainingCpu =
                        remainingCpu.subtract(
                                BigDecimal.valueOf(target.cpuCoresPerTask)
                                        .multiply(BigDecimal.valueOf(target.parallelism)));
                if (remainingCpu.signum() < 0) {
                    return false;
                }
            }
        }
        return withinWorkerCapacity(request, selected);
    }

    private static boolean withinManagedBudget(
            EvaluationRequest request, OperatorDecision decision) {
        var max = request.constraints.maxManagedMemoryPerTaskBytes;
        if (max == null) {
            return true;
        }
        boolean legacy = request.policy.mode == Mode.LEGACY_SLOT_RESERVATION;
        var minimum = decision.modeledMinimumTotalCacheBytes;
        if ((legacy || request.policy.cacheMemoryConversion != null) && minimum == null) {
            return true; // Flink's limit governs modeled managed reservations only.
        }
        var managed = decision.target.managedMemoryPerTaskBytes;
        return managed != null
                && managed <= max
                && (!legacy || minimum <= max - request.policy.managedMemoryBaseBytes);
    }

    private static boolean withinWorkerCapacity(
            EvaluationRequest request, List<OperatorDecision> selected) {
        var workers = request.snapshot.workers;
        if (workers.isEmpty()) {
            return true;
        }
        var tasks = new ArrayList<TaskDemand>(selected.size());
        for (int i = 0; i < selected.size(); i++) {
            var operator = request.snapshot.operators.get(i);
            var target = selected.get(i).target;
            if (operator.telemetry == null
                    || operator.telemetry.allocatedMemoryPerTaskBytes == null
                    || target.cpuCoresPerTask == null) {
                return false;
            }
            long perTaskBytes = operator.telemetry.allocatedMemoryPerTaskBytes;
            // Credit no reductions, and reserve for both increases if the platform has not
            // declared whether its managed and cache allocations overlap.
            long managedGrowth =
                    growth(
                            operator.current.managedMemoryPerTaskBytes,
                            target.managedMemoryPerTaskBytes);
            long cacheGrowth =
                    request.policy.cacheMemoryConversion != null && operator.cacheSensitive
                            ? 0L // Converted cache is part of the managed reservation.
                            : growth(operator.current.cachePerTaskBytes, target.cachePerTaskBytes);
            if (managedGrowth > Long.MAX_VALUE - perTaskBytes
                    || cacheGrowth > Long.MAX_VALUE - perTaskBytes - managedGrowth) {
                return false;
            }
            tasks.add(
                    new TaskDemand(
                            perTaskBytes + managedGrowth + cacheGrowth,
                            BigDecimal.valueOf(target.cpuCoresPerTask),
                            target.parallelism));
        }
        tasks.sort(
                Comparator.comparingLong((TaskDemand task) -> task.bytes)
                        .thenComparing(task -> task.cpuCores)
                        .reversed());
        var balances =
                workers.stream()
                        .sorted(Comparator.comparing(worker -> worker.workerId))
                        .map(WorkerBalance::new)
                        .collect(Collectors.toList());
        // Produce a placement witness. A greedy packing can decline a feasible plan,
        // but it cannot approve a plan whose tasks do not fit together.
        for (var task : tasks) {
            if (Thread.currentThread().isInterrupted()) {
                throw new CancellationException("A4S evaluation interrupted");
            }
            int remaining = task.count;
            for (var worker : balances) {
                remaining -= worker.reserve(task, remaining);
                if (remaining == 0) {
                    break;
                }
            }
            if (remaining > 0) {
                return false;
            }
        }
        return true;
    }

    private static final class TaskDemand {
        private final long bytes;
        private final BigDecimal cpuCores;
        private final int count;

        private TaskDemand(long bytes, BigDecimal cpuCores, int count) {
            this.bytes = bytes;
            this.cpuCores = cpuCores;
            this.count = count;
        }
    }

    private static final class WorkerBalance {
        private long bytesLeft;
        private BigDecimal cpuLeft;

        private WorkerBalance(Worker worker) {
            bytesLeft = worker.allocatableBytes;
            cpuLeft = BigDecimal.valueOf(worker.allocatableCpuCores);
        }

        private int reserve(TaskDemand task, int count) {
            // Pack identical subtasks in bulk even for high parallelism.
            int fit = task.bytes == 0 ? count : (int) Math.min(count, bytesLeft / task.bytes);
            if (fit == 0) {
                return 0;
            }
            var cpu = task.cpuCores.multiply(BigDecimal.valueOf(fit));
            if (cpu.compareTo(cpuLeft) > 0) {
                fit = cpuLeft.divideToIntegralValue(task.cpuCores).intValueExact();
                cpu = task.cpuCores.multiply(BigDecimal.valueOf(fit));
            }
            bytesLeft -= task.bytes * fit;
            cpuLeft = cpuLeft.subtract(cpu);
            return fit;
        }
    }

    private static long growth(Long current, Long target) {
        return target == null ? 0 : Math.max(0, target - (current == null ? 0 : current));
    }

    private static boolean advance(List<Frontier> frontiers, List<OperatorDecision> selected) {
        int bestIndex = -1;
        OperatorDecision best = null;
        long bestDelta = Long.MAX_VALUE;
        for (int i = 0; i < selected.size(); i++) {
            var current = selected.get(i);
            if (!frontiers.get(i).modelsCost()) {
                continue;
            }
            var next = frontiers.get(i).atOrAbove(current.target.parallelism + 1);
            if (next == null) {
                continue;
            }
            long delta = next.modeledMinimumTotalCacheBytes - current.modeledMinimumTotalCacheBytes;
            if (best == null || delta < bestDelta) {
                bestIndex = i;
                best = next;
                bestDelta = delta;
            }
        }
        if (bestIndex < 0) {
            return false;
        }
        selected.set(bestIndex, best);
        return true;
    }

    /**
     * Validate an actionable response against the original request before platform revalidation.
     */
    public boolean isApplicable(EvaluationRequest request, ScalingPlan plan, long nowMillis) {
        var snapshot = request.snapshot;
        if (plan.action != Action.RESCALE
                || plan.schemaVersion != request.schemaVersion
                || !plan.snapshotId.equals(snapshot.snapshotId)
                || !plan.jobId.equals(snapshot.jobId)
                || !plan.executionGeneration.equals(snapshot.executionGeneration)
                || !plan.decisionId.equals(decisionId(request))
                || !modelVersion(request).equals(plan.modelVersion)
                || plan.expiresAtMillis != expiry(request)
                || nowMillis > plan.expiresAtMillis
                || plan.attempts < 1
                || plan.attempts > request.policy.maxAttempts
                || plan.policyState.version != request.previousState.version
                || !Objects.equals(
                        plan.policyState.pendingDecisionId, request.previousState.pendingDecisionId)
                || snapshotHold(request) != null
                || plan.operators.size() != snapshot.operators.size()) {
            return false;
        }

        var selected = new ArrayList<OperatorDecision>(snapshot.operators.size());
        var model = performanceModels.apply(request.policy);
        for (var operator : snapshot.operators) {
            var decision = plan.operators.get(operator.operatorId);
            var current = plan.currentConfiguration.get(operator.operatorId);
            if (decision == null
                    || current == null
                    || !sameAllocation(operator.current, current)
                    || operatorMetricsIssue(request, operator) != null) {
                return false;
            }
            int parallelism = decision.target.parallelism;
            if (parallelism < Math.max(operator.startingParallelism, operator.minParallelism)
                    || parallelism > operator.maxParallelism
                    || !operator.permittedParallelisms.isEmpty()
                            && java.util.Collections.binarySearch(
                                            operator.permittedParallelisms, parallelism)
                                    < 0) {
                return false;
            }
            var frontier = new Frontier(request, operator, modelFor(request, operator, model));
            var expected =
                    frontier.modelsCost()
                            ? frontier.candidate(parallelism)
                            : frontier.atOrAbove(operator.startingParallelism);
            if (expected == null
                    || !sameAllocation(expected.target, decision.target)
                    || !Objects.equals(
                            expected.modeledMinimumTotalCacheBytes,
                            decision.modeledMinimumTotalCacheBytes)
                    || !Objects.equals(
                            expected.predictedRecordsPerSecond,
                            decision.predictedRecordsPerSecond)
                    || !Objects.equals(expected.limitingResource, decision.limitingResource)
                    || !Objects.equals(
                            expected.predictionUncertainty, decision.predictionUncertainty)) {
                return false;
            }
            selected.add(expected);
        }
        if (!withinBudgets(request, selected)) {
            return false;
        }
        var checked = recommend(request, selected, plan.attempts);
        return checked.action == Action.RESCALE
                && plan.requiresStatePreservation == checked.requiresStatePreservation
                && Objects.equals(plan.migration, checked.migration);
    }

    private static boolean sameAllocation(
            OperatorConfiguration first, OperatorConfiguration second) {
        return first.parallelism == second.parallelism
                && Objects.equals(first.cachePerTaskBytes, second.cachePerTaskBytes)
                && Objects.equals(first.managedMemoryPerTaskBytes, second.managedMemoryPerTaskBytes)
                && Objects.equals(first.cpuCoresPerTask, second.cpuCoresPerTask);
    }

    public static long expiry(EvaluationRequest request) {
        long end = writePressure(request)
                .mapToLong(pressure -> pressure.observedThroughMillis)
                .min()
                .orElse(request.snapshot.windowEndMillis);
        end = Math.min(end, request.snapshot.windowEndMillis);
        if (request.throughputCalibrations != null) {
            for (var calibration : request.throughputCalibrations.values()) {
                end = Math.min(end, calibration.windowEndMillis);
            }
        }
        long lifetime = request.constraints.maxSnapshotAgeMillis;
        return lifetime > Long.MAX_VALUE - end ? Long.MAX_VALUE : end + lifetime;
    }

    public static String decisionId(EvaluationRequest request) {
        var snapshot = request.snapshot;
        String key =
                snapshot.jobId.length()
                        + ":"
                        + snapshot.jobId
                        + snapshot.executionGeneration.length()
                        + ":"
                        + snapshot.executionGeneration
                        + snapshot.snapshotId;
        return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private ScalingPlan hold(
            EvaluationRequest request, Action action, String rationale, int attempts) {
        return plan(request, action, Map.of(), null, false, attempts, rationale);
    }

    private ScalingPlan plan(
            EvaluationRequest request,
            Action action,
            Map<String, OperatorDecision> decisions,
            MigrationEstimate migration,
            boolean preserveState,
            int attempts,
            String rationale) {
        var snapshot = request.snapshot;
        var current = new LinkedHashMap<String, OperatorConfiguration>();
        snapshot.operators.forEach(operator -> current.put(operator.operatorId, operator.current));
        return new ScalingPlan(
                request.schemaVersion,
                decisionId(request),
                snapshot.snapshotId,
                snapshot.jobId,
                snapshot.executionGeneration,
                action,
                current,
                decisions,
                migration,
                rationale,
                modelVersion(request),
                expiry(request),
                preserveState,
                attempts,
                request.previousState);
    }

    private String modelVersion(EvaluationRequest request) {
        if (request.throughputCalibrations != null) {
            return request.throughputCalibrations.values().stream()
                            .anyMatch(calibration -> calibration.localRateRange != null)
                    ? LOCAL_CALIBRATED_MODEL_VERSION
                    : CALIBRATED_MODEL_VERSION;
        }
        if (request.analyticalCostProfiles != null) {
            if (writePressure(request).findAny().isPresent()) {
                return ROCKSDB_PRESSURE_MODEL_VERSION;
            }
            boolean projectsWriteDemand = request.analyticalCostProfiles.values().stream()
                    .flatMap(List::stream)
                    .anyMatch(profile -> profile.rocksDbWriteBuffer != null);
            return projectsWriteDemand ? ROCKSDB_WRITE_MODEL_VERSION : ANALYTICAL_MODEL_VERSION;
        }
        return request.serviceTimeObservations == null ? modelVersion : MEASURED_MODEL_VERSION;
    }

    private static java.util.stream.Stream<RocksDbWritePressure> writePressure(
            EvaluationRequest request) {
        if (request.analyticalCostProfiles == null) {
            return java.util.stream.Stream.empty();
        }
        return request.analyticalCostProfiles.values().stream()
                .flatMap(List::stream)
                .map(profile -> profile.rocksDbWritePressure)
                .filter(Objects::nonNull);
    }

    private static PerformanceModel modelFor(
            EvaluationRequest request, OperatorMetrics operator, PerformanceModel defaultModel) {
        if (request.throughputCalibrations == null || !operator.cacheSensitive) {
            return defaultModel;
        }
        ThroughputCalibration calibration = request.throughputCalibrations.get(operator.operatorId);
        return new CalibratedLatencyModel(request.policy, calibration);
    }

    private static final class Frontier {
        private final EvaluationRequest request;
        private final OperatorMetrics operator;
        private final MemoryParallelismCurve curve;
        private final List<ServiceTimeObservation> serviceTimes;
        private final List<AnalyticalCostProfile> analyticalProfiles;

        private Frontier(
                EvaluationRequest request, OperatorMetrics operator, PerformanceModel model) {
            this.request = request;
            this.operator = operator;
            this.serviceTimes =
                    operator.cacheSensitive && request.serviceTimeObservations != null
                            ? request.serviceTimeObservations.getOrDefault(operator.operatorId, List.of())
                            : null;
            this.analyticalProfiles =
                    operator.cacheSensitive && request.analyticalCostProfiles != null
                            ? request.analyticalCostProfiles.getOrDefault(operator.operatorId, List.of())
                            : null;
            this.curve =
                    operator.cacheSensitive && serviceTimes == null && analyticalProfiles == null
                            ? new MemoryParallelismCurve(operator, model)
                            : null;
        }

        private boolean modelsCost() {
            return curve != null || serviceTimes != null || analyticalProfiles != null;
        }

        private OperatorDecision atOrAbove(int startingParallelism) {
            int start = Math.max(startingParallelism, operator.minParallelism);
            if (!operator.permittedParallelisms.isEmpty()) {
                int index =
                        java.util.Collections.binarySearch(operator.permittedParallelisms, start);
                for (int i = index >= 0 ? index : -index - 1;
                        i < operator.permittedParallelisms.size();
                        i++) {
                    var candidate = candidate(operator.permittedParallelisms.get(i));
                    if (candidate != null) {
                        return candidate;
                    }
                }
            } else if (serviceTimes != null || analyticalProfiles != null) {
                var observedParallelisms =
                        serviceTimes != null
                                ? serviceTimes.stream().mapToInt(sample -> sample.allocation.parallelism)
                                : analyticalProfiles.stream().mapToInt(sample -> sample.allocation.parallelism);
                return observedParallelisms
                        .filter(p -> p >= start && p <= operator.maxParallelism)
                        .distinct()
                        .sorted()
                        .mapToObj(this::candidate)
                        .filter(Objects::nonNull)
                        .findFirst()
                        .orElse(null);
            } else {
                for (int parallelism = start;
                        parallelism <= operator.maxParallelism;
                        parallelism++) {
                    var candidate = candidate(parallelism);
                    if (candidate != null) {
                        return candidate;
                    }
                }
            }
            return null;
        }

        private OperatorDecision candidate(int parallelism) {
            if (Thread.currentThread().isInterrupted()) {
                throw new CancellationException("A4S evaluation interrupted");
            }
            if (serviceTimes != null) {
                return measuredCandidate(parallelism);
            }
            if (analyticalProfiles != null) {
                return analyticalCandidate(parallelism);
            }
            var current = operator.current;
            Long minimum = null;
            Double throughput = null;
            Long cache = current.cachePerTaskBytes;
            Long managed = current.managedMemoryPerTaskBytes;
            if (curve != null) {
                var required = curve.minimumCacheBytes(parallelism);
                if (required.isEmpty() || required.getAsLong() < 0) {
                    return null;
                }
                minimum = required.getAsLong();
                if (request.policy.mode == Mode.LEGACY_SLOT_RESERVATION) {
                    cache = null;
                    managed = legacyManagedMemoryBytes(request, minimum);
                    if (managed == null) {
                        return null;
                    }
                    // This reservation convention supplies no physical cache capacity guarantee.
                } else {
                    long perTask = minimum / parallelism + (minimum % parallelism == 0 ? 0 : 1);
                    cache = Math.max(perTask, request.constraints.minCachePerTaskBytes);
                    var conversion = request.policy.cacheMemoryConversion;
                    if (conversion != null) {
                        try {
                            managed =
                                    request.policy.managedMemoryOverrideBytes != null
                                            ? request.policy.managedMemoryOverrideBytes
                                            : Math.addExact(
                                                    conversion.managedBytesForCache(cache),
                                                    request.policy.managedMemoryBaseBytes);
                        } catch (ArithmeticException e) {
                            return null;
                        }
                        long provisionedCache = conversion.cacheBytesForManaged(managed);
                        if (managed == 0 || provisionedCache < cache) {
                            return null;
                        }
                        if (request.policy.managedMemoryOverrideBytes == null
                                && (parallelism >= current.parallelism || request.throughputCalibrations != null)
                                && (current.managedMemoryPerTaskBytes == null
                                        || managed <= current.managedMemoryPerTaskBytes)) {
                            return retainAppliedCache(parallelism, minimum);
                        }
                        cache = provisionedCache;
                    }
                }
            }
            if (cache != null && cache > Long.MAX_VALUE / parallelism) {
                return null;
            }
            var target =
                    new OperatorConfiguration(parallelism, cache, managed, current.cpuCoresPerTask);
            if (curve != null && request.policy.mode == Mode.CACHE) {
                var prediction = curve.predict(target);
                if (prediction.isEmpty()) {
                    return null;
                }
                double rate = prediction.getAsDouble();
                if (!Double.isFinite(rate) || rate < operator.targetRecordsPerSecond) {
                    return null;
                }
                throughput = rate;
            }
            return new OperatorDecision(
                    target, target.totalCacheBytes(), minimum, throughput, null);
        }

        private OperatorDecision measuredCandidate(int parallelism) {
            var conversion = request.policy.cacheMemoryConversion;
            var worstCostByManagedBytes = new TreeMap<Long, Double>();
            for (var sample : serviceTimes) {
                if (!matchesProfile(sample.allocation, parallelism)) {
                    continue;
                }
                // Match the exact applied allocation and use the slowest comparable window.
                worstCostByManagedBytes.merge(
                        sample.allocation.managedMemoryPerTaskBytes,
                        sample.taskSecondsPerRecord(), Math::max);
            }
            for (var entry : worstCostByManagedBytes.entrySet()) {
                double rate = parallelism / entry.getValue();
                if (rate >= operator.targetRecordsPerSecond) {
                    long managed = entry.getKey();
                    var target = new OperatorConfiguration(
                            parallelism, conversion.cacheBytesForManaged(managed), managed,
                            operator.current.cpuCoresPerTask);
                    return new OperatorDecision(
                            target, target.totalCacheBytes(), target.totalCacheBytes(), rate, null);
                }
            }
            return null;
        }

        private boolean matchesProfile(OperatorConfiguration allocation, int parallelism) {
            long managed = allocation.managedMemoryPerTaskBytes;
            long cache = allocation.cachePerTaskBytes;
            var override = request.policy.managedMemoryOverrideBytes;
            return allocation.parallelism == parallelism
                    && Objects.equals(allocation.cpuCoresPerTask, operator.current.cpuCoresPerTask)
                    && (override == null || managed == override)
                    && cache >= request.constraints.minCachePerTaskBytes
                    && cache <= request.constraints.maxCachePerTaskBytes
                    && cache == request.policy.cacheMemoryConversion.cacheBytesForManaged(managed);
        }

        private OperatorDecision analyticalCandidate(int parallelism) {
            var bounds = new TreeMap<Long, OperatorDecision>();
            for (var profile : analyticalProfiles) {
                var target = profile.allocation;
                if (!matchesProfile(target, parallelism)) {
                    continue;
                }
                var estimate = AnalyticalThroughputModel.estimate(profile);
                var decision = new OperatorDecision(
                        target, target.totalCacheBytes(), target.totalCacheBytes(),
                        estimate.recordsPerSecond, null, estimate.limitingResource);
                // Multiple demand scenarios at one allocation supply a conservative bound.
                bounds.merge(target.managedMemoryPerTaskBytes, decision,
                        (a, b) -> a.predictedRecordsPerSecond <= b.predictedRecordsPerSecond ? a : b);
            }
            return bounds.values().stream()
                    .filter(decision -> decision.predictedRecordsPerSecond >= operator.targetRecordsPerSecond)
                    .findFirst()
                    .orElse(null);
        }

        private OperatorDecision retainAppliedCache(int parallelism, long minimum) {
            var current = operator.current;
            var telemetry = operator.telemetry;
            if (current.managedMemoryPerTaskBytes == null
                    || current.managedMemoryPerTaskBytes <= 0
                    || current.cachePerTaskBytes == null
                    || current.cachePerTaskBytes <= 0
                    || current.cachePerTaskBytes > Long.MAX_VALUE / parallelism
                    || telemetry == null
                    || (request.throughputCalibrations == null
                            && (telemetry.processingCapacityRecordsPerSecond == null
                                    || telemetry.processingCapacityRecordsPerSecond <= 0))
                    || telemetry.observedBlockCacheCapacityBytes == null) {
                return null;
            }

            long observedBytes = telemetry.observedBlockCacheCapacityBytes;
            if (observedBytes <= 0 || observedBytes % current.parallelism != 0) {
                return null;
            }
            long observedPerTask = observedBytes / current.parallelism;
            if (Math.abs(observedPerTask - current.cachePerTaskBytes) > 1
                    || request.policy.cacheMemoryConversion.cacheBytesForManaged(
                                    current.managedMemoryPerTaskBytes)
                            != current.cachePerTaskBytes) {
                return null;
            }

            // Estimate the rate at the observed per-task cache and assume comparable work per
            // task after repartitioning. Placement budgets charge the new aggregate allocation.
            var observed =
                    new OperatorConfiguration(
                            current.parallelism,
                            observedPerTask,
                            current.managedMemoryPerTaskBytes,
                            current.cpuCoresPerTask);
            var predicted = curve.predict(observed);
            if (predicted.isEmpty()) {
                return null;
            }
            double referenceRate = predicted.getAsDouble();
            if (request.throughputCalibrations == null) {
                referenceRate = Math.min(referenceRate, telemetry.processingCapacityRecordsPerSecond);
            }
            double rate = referenceRate * (parallelism / (double) current.parallelism);
            if (!Double.isFinite(rate) || rate < operator.targetRecordsPerSecond) {
                return null;
            }

            var target =
                    new OperatorConfiguration(
                            parallelism,
                            current.cachePerTaskBytes,
                            current.managedMemoryPerTaskBytes,
                            current.cpuCoresPerTask);
            return new OperatorDecision(target, target.totalCacheBytes(), minimum, rate, null);
        }
    }

    private static Long legacyManagedMemoryBytes(EvaluationRequest request, long requiredBytes) {
        long base = request.policy.managedMemoryBaseBytes;
        Long override = request.policy.managedMemoryOverrideBytes;
        if (override != null) {
            return override;
        }
        if (requiredBytes > Long.MAX_VALUE - base) {
            return null;
        }
        long raw = requiredBytes + base;
        if (raw == 0) {
            return null;
        }
        long mib = raw / BYTES_PER_MIB + (raw % BYTES_PER_MIB != 0 ? 1 : 0);
        return mib > Long.MAX_VALUE / BYTES_PER_MIB ? null : mib * BYTES_PER_MIB;
    }
}
