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

import io.a4s.api.EvaluationRequest;
import io.a4s.api.JointWriteDemand;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorDecision;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.PolicyConfiguration.Mode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

/** Pairs scale-up with a bounded buffer increase when projected worker flush demand needs it. */
final class JointResourcePlanner {
    static final String TRIAL = "JOINT_RESOURCE_TRIAL";
    static final String PROBE = "JOINT_RESOURCE_PROBE";
    static final long EVIDENCE_TTL_MILLIS = 12_000;
    private static final long BYTES_PER_MIB = 1L << 20;

    private JointResourcePlanner() {}

    static List<OperatorDecision> scaleUp(
            EvaluationRequest request, List<OperatorDecision> backlogTrial,
            Predicate<OperatorMetrics> validCalibration,
            Predicate<List<OperatorDecision>> withinBudgets) {
        if (request.jointWriteDemands == null || request.throughputCalibrations == null
                || !request.constraints.allowUnmeasuredScaleUp
                || request.policy.mode != Mode.CACHE || request.policy.cacheMemoryConversion == null
                || request.policy.managedMemoryOverrideBytes != null || request.constraints.requiresPlacement
                || !comparableWorkers(request)) {
            return null;
        }
        var operators = request.snapshot.operators;
        for (int index = 0; index < operators.size(); index++) {
            var operator = operators.get(index);
            var demand = request.jointWriteDemands.get(operator.operatorId);
            var calibration = request.throughputCalibrations.get(operator.operatorId);
            var current = operator.current;
            if (demand == null || calibration == null || calibration.referenceRegime == null
                    || calibration.observedTiming == null
                    || !validCalibration.test(operator) || !fresh(request, operator, demand)) {
                continue;
            }

            var fallback = backlogTrial == null ? null : backlogTrial.get(index).target;
            double referenceRate = Math.min(calibration.observedRecordsPerSecond(),
                    calibration.referenceRegime.latestRecordsPerSecond);
            if (!Double.isFinite(referenceRate) || referenceRate <= 0) {
                continue;
            }
            boolean capacity = calibration.supportsCapacityProjection();
            // A flow trial already qualified a particular growing upstream backlog.
            // The broad source-backlog flag remains part of the stricter capacity path.
            boolean shortfall = capacity && request.policy.singleRescaleEnabled
                    ? A4sPolicy.hasCapacityShortfall(calibration, operator.targetRecordsPerSecond)
                    : calibration.observedRecordsPerSecond() < operator.targetRecordsPerSecond;
            if (!shortfall
                    || (capacity ? !calibration.backlogged
                            : fallback == null || fallback.parallelism <= current.parallelism)) {
                continue;
            }
            double ratePerTask = referenceRate * demand.targetUtilization / current.parallelism;
            int upper = capacity ? operator.maxParallelism : fallback.parallelism;
            int lower = capacity ? Math.max(
                    Math.max(current.parallelism + 1, operator.startingParallelism),
                    (int) Math.ceil(operator.targetRecordsPerSecond / ratePerTask)) : upper;
            var candidates = operator.permittedParallelisms.isEmpty()
                    ? IntStream.rangeClosed(lower, upper)
                    : operator.permittedParallelisms.stream().mapToInt(Integer::intValue)
                            .filter(parallelism -> parallelism >= lower && parallelism <= upper);
            final int operatorIndex = index;
            var selected = candidates.mapToObj(parallelism -> allocations(
                            request, operatorIndex, demand, parallelism, capacity ? ratePerTask : null, false,
                            balancedShare(parallelism, request.snapshot.workers.size())))
                    .flatMap(choices -> choices)
                    .filter(withinBudgets)
                    .findFirst().orElse(null);
            if (selected != null) {
                return selected;
            }
            // A growing-backlog trial may explore a larger shape when current cache
            // measurements also support adding memory. It makes no capacity claim.
            if (request.snapshot.workers.size() > 1 && (capacity
                    || ReadCachePlanner.boundedGrowthWithMeasuredBenefit(request, operator, demand) != null)) {
                int parallelism = operator.permittedParallelisms.isEmpty() ? operator.maxParallelism
                        : operator.permittedParallelisms.stream().mapToInt(Integer::intValue)
                                .filter(value -> value <= operator.maxParallelism).max().orElse(current.parallelism);
                if ((!capacity || parallelism < lower) && parallelism > current.parallelism
                        && parallelism >= operator.startingParallelism) {
                    int workers = request.snapshot.workers.size();
                    for (int largestShare = balancedShare(parallelism, workers);
                            largestShare <= parallelism; largestShare++) {
                        var probe = allocations(request, index, demand, parallelism, null, true, largestShare)
                                .filter(withinBudgets).findFirst().orElse(null);
                        if (probe != null) {
                            return probe;
                        }
                    }
                }
            }
        }
        return null;
    }

    private static boolean comparableWorkers(EvaluationRequest request) {
        var workers = request.snapshot.workers;
        return !workers.isEmpty() && workers.stream().allMatch(worker ->
                worker.allocatableBytes == workers.get(0).allocatableBytes
                        && Double.compare(worker.allocatableCpuCores,
                                workers.get(0).allocatableCpuCores) == 0);
    }

    static boolean fresh(EvaluationRequest request, OperatorMetrics operator, JointWriteDemand demand) {
        var current = operator.current;
        var previous = demand.allocation;
        var telemetry = operator.telemetry;
        return operator.cacheSensitive && telemetry != null
                && current.managedMemoryPerTaskBytes != null && current.managedMemoryPerTaskBytes > 0
                && current.cachePerTaskBytes != null && current.cpuCoresPerTask != null && current.cpuCoresPerTask > 0
                && telemetry.taskPlacement.size() == current.parallelism
                && Objects.equals(telemetry.observedBlockCacheCapacityBytes, current.totalCacheBytes())
                && request.policy.cacheMemoryConversion.cacheBytesForManaged(current.managedMemoryPerTaskBytes)
                        == current.cachePerTaskBytes
                && request.snapshot.executionGeneration.equals(demand.executionGeneration)
                && current.parallelism == previous.parallelism
                && Objects.equals(current.managedMemoryPerTaskBytes, previous.managedMemoryPerTaskBytes)
                && Objects.equals(current.cachePerTaskBytes, previous.cachePerTaskBytes)
                && Objects.equals(current.cpuCoresPerTask, previous.cpuCoresPerTask)
                && demand.endMillis <= request.evaluatedAtMillis
                && request.evaluatedAtMillis - demand.endMillis <= EVIDENCE_TTL_MILLIS
                && (request.snapshot.lastReconfigurationMillis == null
                        || demand.startMillis >= request.snapshot.lastReconfigurationMillis);
    }

    private static Stream<List<OperatorDecision>> allocations(
            EvaluationRequest request, int operatorIndex, JointWriteDemand demand,
            int parallelism, Double ratePerTask, boolean probe, int maxTasksPerWorker) {
        var operator = request.snapshot.operators.get(operatorIndex);
        var current = operator.current;
        double workerShare = maxTasksPerWorker / (double) parallelism;

        // More logical bytes produce more flushes at a fixed buffer size. Size the buffer
        // against the busiest worker and preserve headroom against the observed flush rate.
        // This does not establish disk byte bandwidth at the proposed placement.
        double desiredPeak = operator.targetRecordsPerSecond * demand.logicalBytesPerRecord * workerShare;
        double budget = demand.peakWorkerLogicalBytesPerSecond * demand.targetUtilization;
        double multiplier = desiredPeak / budget;
        long original = current.managedMemoryPerTaskBytes;
        long cap = demand.maxManagedMemoryPerTaskBytes;
        if (request.constraints.maxManagedMemoryPerTaskBytes != null) {
            cap = Math.min(cap, request.constraints.maxManagedMemoryPerTaskBytes);
        }
        double limit = cap / (double) original;
        if (cap < original || !Double.isFinite(multiplier) || (!probe && multiplier > limit)) {
            return Stream.empty();
        }
        long required = Math.min(cap, Math.max(original, (long) Math.ceil(original * multiplier)));
        long managedForRate = original;
        if (multiplier > 1) {
            // Preserve the existing minimum growth step when incoming writes call for more buffer.
            managedForRate = Math.max(original + Math.min(original, cap - original), roundedMiB(required, cap));
        }
        long managed = managedForRate;
        Long readMemory = null;
        if (probe && multiplier * demand.targetUtilization > limit) {
            readMemory = ReadCachePlanner.boundedGrowthWithMeasuredBenefit(request, operator, demand);
            if (readMemory == null) {
                return Stream.empty();
            }
            if (!request.policy.singleRescaleEnabled
                    && multiplier * demand.targetUtilization
                            * balancedShare(parallelism, request.snapshot.workers.size())
                            / maxTasksPerWorker > limit) {
                managed = readMemory;
            }
        } else {
            Long outstanding = demand.sustainedPendingCompactionBytes;
            if (outstanding != null && outstanding / current.parallelism > original) {
                long outstandingPerTask = 1 + (outstanding - 1) / parallelism;
                managed = Math.max(managed, roundedMiB(required + Math.min(outstandingPerTask, cap - required), cap));
            }
        }
        Double projected = ratePerTask == null ? null : Math.min(ratePerTask * parallelism,
                budget * (managedForRate / (double) original) / (demand.logicalBytesPerRecord * workerShare));
        if (projected != null && projected < operator.targetRecordsPerSecond) {
            return Stream.empty();
        }
        // Try both reservations through the same placement and policy budget checks.
        var sizes = !request.policy.singleRescaleEnabled || readMemory == null || readMemory == managed
                ? LongStream.of(managed) : LongStream.of(managed, readMemory);
        return sizes.filter(bytes -> (!probe || bytes > original)
                        && fitsSpread(request, operatorIndex, parallelism, bytes, maxTasksPerWorker))
                .mapToObj(bytes -> decisionsForAllocation(request, operatorIndex, parallelism, bytes, projected, probe))
                .filter(Objects::nonNull);
    }

    private static List<OperatorDecision> decisionsForAllocation(EvaluationRequest request, int operatorIndex,
            int parallelism, long managed, Double projected, boolean probe) {
        var decisions = new ArrayList<OperatorDecision>();
        for (int index = 0; index < request.snapshot.operators.size(); index++) {
            var other = request.snapshot.operators.get(index);
            if (index != operatorIndex) {
                decisions.add(new OperatorDecision(other.current, other.current.totalCacheBytes(),
                        null, null, null, null));
                continue;
            }
            long cache = request.policy.cacheMemoryConversion.cacheBytesForManaged(managed);
            if (cache > Long.MAX_VALUE / parallelism) {
                return null;
            }
            var target = new OperatorConfiguration(parallelism, cache, managed, other.current.cpuCoresPerTask);
            decisions.add(new OperatorDecision(target, target.totalCacheBytes(), null,
                    projected, null, probe ? PROBE : TRIAL));
        }
        return decisions;
    }

    private static int balancedShare(int parallelism, int workers) {
        return 1 + (parallelism - 1) / workers;
    }

    private static long roundedMiB(long required, long cap) {
        long alignment = (BYTES_PER_MIB - required % BYTES_PER_MIB) % BYTES_PER_MIB;
        return required + Math.min(alignment, cap - required);
    }

    private static boolean fitsSpread(EvaluationRequest request, int operatorIndex, int parallelism,
            long managedMemory, int maxTasksPerWorker) {
        var remainingBytes = new HashMap<String, Long>();
        var remainingCpu = new HashMap<String, Double>();
        for (var worker : request.snapshot.workers) {
            remainingBytes.put(worker.workerId, worker.allocatableBytes);
            remainingCpu.put(worker.workerId, worker.allocatableCpuCores);
        }
        var operators = request.snapshot.operators;
        for (int index = 0; index < operators.size(); index++) {
            var operator = operators.get(index);
            var telemetry = operator.telemetry;
            if (telemetry == null || telemetry.allocatedMemoryPerTaskBytes == null
                    || telemetry.taskPlacement.size() != operator.current.parallelism
                    || operator.current.cpuCoresPerTask == null
                    || !remainingBytes.keySet().containsAll(telemetry.taskPlacement.values())) {
                return false;
            }
            if (index == operatorIndex) {
                continue;
            }
            for (var worker : telemetry.taskPlacement.values()) {
                long remaining = remainingBytes.get(worker) - telemetry.allocatedMemoryPerTaskBytes;
                double cpu = remainingCpu.get(worker) - operator.current.cpuCoresPerTask;
                if (remaining < 0 || cpu < -1e-9) {
                    return false;
                }
                remainingBytes.put(worker, remaining);
                remainingCpu.put(worker, cpu);
            }
        }
        var join = operators.get(operatorIndex);
        long growth = managedMemory - join.current.managedMemoryPerTaskBytes;
        if (growth > Long.MAX_VALUE - join.telemetry.allocatedMemoryPerTaskBytes) {
            return false;
        }
        long taskBytes = join.telemetry.allocatedMemoryPerTaskBytes + growth;
        for (var worker : request.snapshot.workers) {
            int memoryFit = taskBytes > 0
                    ? (int) Math.min(maxTasksPerWorker, remainingBytes.get(worker.workerId) / taskBytes)
                    : maxTasksPerWorker;
            int cpuFit = (int) Math.floor((remainingCpu.get(worker.workerId) + 1e-9)
                    / join.current.cpuCoresPerTask);
            parallelism -= Math.min(memoryFit, Math.max(0, cpuFit));
            if (parallelism <= 0) {
                return true;
            }
        }
        return false;
    }
}
