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

import io.a4s.api.CachePoint;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.JointWriteDemand;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorDecision;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.PolicyConfiguration.Mode;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

/** Tries a larger cache at the same parallelism when read misses can fall within measured support. */
final class ReadCachePlanner {
    static final String TRIAL = "READ_CACHE_TRIAL";
    private static final long MIB = 1L << 20;
    private static final double MIN_BUSY = .90;
    private static final double MIN_OCCUPANCY = .90;
    private static final double MIN_MEASURED_MISS_RATE = .25;
    private static final double MIN_RELATIVE_MISS_REDUCTION = .20;
    private static final double MIN_ABSOLUTE_MISS_REDUCTION = .10;

    private ReadCachePlanner() {}

    static List<OperatorDecision> grow(EvaluationRequest request,
            Predicate<OperatorMetrics> validCalibration,
            Predicate<List<OperatorDecision>> withinBudgets) {
        var conversion = request.policy.cacheMemoryConversion;
        if (!request.constraints.allowUnmeasuredScaleUp || request.policy.mode != Mode.CACHE
                || conversion == null || request.policy.managedMemoryOverrideBytes != null
                || request.throughputCalibrations == null || request.jointWriteDemands == null
                || request.snapshot.workers.isEmpty()) {
            return null;
        }
        for (var operator : request.snapshot.operators) {
            var demand = request.jointWriteDemands.get(operator.operatorId);
            var calibration = request.throughputCalibrations.get(operator.operatorId);
            var current = operator.current;
            int maximum = operator.permittedParallelisms.isEmpty() ? operator.maxParallelism
                    : operator.permittedParallelisms.get(operator.permittedParallelisms.size() - 1);
            Double targetRate = operator.targetRecordsPerSecond;
            if (current.parallelism < maximum || targetRate == null || demand == null || calibration == null
                    || calibration.observedTiming == null || calibration.referenceRegime == null
                    || !calibration.backlogged || !validCalibration.test(operator)
                    || request.evaluatedAtMillis - calibration.windowEndMillis > JointResourcePlanner.EVIDENCE_TTL_MILLIS
                    || !JointResourcePlanner.fresh(request, operator, demand)
                    // The collector builds a regime from adjacent, non-overlapping windows.
                    // A single low observation can supply both the pooled and latest rate.
                    || calibration.referenceRegime.windowCount < 2
                    || calibration.localRateRange.maximumRecordsPerSecond >= .90 * targetRate
                    || !hasCachePressure(operator)) {
                continue;
            }

            var bound = measuredGrowth(request, operator, demand);
            if (bound == null) {
                continue;
            }
            long original = current.managedMemoryPerTaskBytes;
            for (long managed = bound.upper; managed > original; managed -= MIB) {
                long cache = conversion.cacheBytesForManaged(managed);
                var after = MissRateCurves.interpolate(bound.points, cache * current.parallelism);
                if (after.isEmpty()) {
                    continue;
                }
                if (after.getAsDouble() > bound.maximumMissRate) {
                    break;
                }
                var target = new OperatorConfiguration(current.parallelism, cache, managed, current.cpuCoresPerTask);
                var decisions = new ArrayList<OperatorDecision>(request.snapshot.operators.size());
                for (var vertex : request.snapshot.operators) {
                    var allocation = vertex == operator ? target : vertex.current;
                    decisions.add(new OperatorDecision(allocation, allocation.totalCacheBytes(), null,
                            null, null, vertex == operator ? TRIAL : null));
                }
                if (withinBudgets.test(decisions)) {
                    return decisions;
                }
            }
        }
        return null;
    }

    static Long boundedGrowthWithMeasuredBenefit(EvaluationRequest request,
            OperatorMetrics operator, JointWriteDemand demand) {
        if (!hasCachePressure(operator)) {
            return null;
        }
        var bound = measuredGrowth(request, operator, demand);
        if (bound == null) {
            return null;
        }
        long cache = request.policy.cacheMemoryConversion.cacheBytesForManaged(bound.upper);
        var missRate = MissRateCurves.interpolate(bound.points, cache * operator.current.parallelism);
        return missRate.isPresent() && missRate.getAsDouble() <= bound.maximumMissRate ? bound.upper : null;
    }

    private static GrowthBound measuredGrowth(EvaluationRequest request,
            OperatorMetrics operator, JointWriteDemand demand) {
        var points = operator.histogram == null ? operator.missRateCurve
                : MissRateCurves.fromHistogram(operator.histogram);
        var current = operator.current;
        var before = MissRateCurves.interpolate(points, current.totalCacheBytes());
        if (before.isEmpty()) {
            return null;
        }
        double baseline = before.getAsDouble();
        double maximumMissRate = Math.min(baseline * (1 - MIN_RELATIVE_MISS_REDUCTION),
                baseline - MIN_ABSOLUTE_MISS_REDUCTION);
        long cap = demand.maxManagedMemoryPerTaskBytes;
        if (request.constraints.maxManagedMemoryPerTaskBytes != null) {
            cap = Math.min(cap, request.constraints.maxManagedMemoryPerTaskBytes);
        }
        long original = current.managedMemoryPerTaskBytes;
        if (cap <= original) {
            return null;
        }
        // One trial can at most double memory and must stay inside the measured curve.
        long upper = original + Math.min(original, cap - original);
        long supported = points.get(points.size() - 1).capacityBytes / current.parallelism;
        var conversion = request.policy.cacheMemoryConversion;
        if (conversion.cacheBytesForManaged(upper) > supported) {
            upper = conversion.managedBytesForCache(supported);
            // Inverting the byte conversion rounds up. Keep the actual cache on the measured axis.
            if (conversion.cacheBytesForManaged(upper) > supported) {
                upper--;
            }
        }
        return upper > original ? new GrowthBound(points, maximumMissRate, upper) : null;
    }

    private static final class GrowthBound {
        final List<CachePoint> points;
        final double maximumMissRate;
        final long upper;

        GrowthBound(List<CachePoint> points, double maximumMissRate, long upper) {
            this.points = points;
            this.maximumMissRate = maximumMissRate;
            this.upper = upper;
        }
    }

    private static boolean hasCachePressure(OperatorMetrics operator) {
        var telemetry = operator.telemetry;
        if (telemetry.busyFraction == null || telemetry.busyFraction < MIN_BUSY
                || telemetry.backpressuredFraction == null || telemetry.backpressuredFraction > 1 - MIN_BUSY
                || telemetry.cacheUsedBytes == null || telemetry.cacheHits == null || telemetry.cacheMisses == null) {
            return false;
        }
        double blocks = (double) telemetry.cacheHits + telemetry.cacheMisses;
        return telemetry.cacheUsedBytes >= MIN_OCCUPANCY * telemetry.observedBlockCacheCapacityBytes
                && blocks > 0 && telemetry.cacheMisses / blocks >= MIN_MEASURED_MISS_RATE;
    }
}
