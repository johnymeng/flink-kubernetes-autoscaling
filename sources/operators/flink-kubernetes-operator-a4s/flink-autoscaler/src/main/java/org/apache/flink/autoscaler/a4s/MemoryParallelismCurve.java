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

import lombok.Getter;
import lombok.Value;

import org.apache.flink.a4s.core.MissRateCurve;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;

public class MemoryParallelismCurve {

    private static final Logger LOG = LoggerFactory.getLogger(MemoryParallelismCurve.class);

    /** Target throughput (records/sec) this curve is generated for. */
    @Getter
    private final double targetThroughput;

    /** List of (parallelism, memory) points on the curve, sorted by parallelism ascending. */
    @Getter
    private final List<Point> points;

    @Getter
    private final int minParallelism;

    @Getter
    private final int maxParallelism;

    /**
     * Represents a single point on the memory-parallelism curve.
     * 
     * x-axis: parallelism
     * y-axis: memory in MB
     */
    public static class Point implements Comparable<Point> {
        @Getter
        private final int parallelism;
        
        /** Memory in MB. */
        @Getter
        private final double memoryMB;
        private final boolean supportedCacheSize;

        public Point(int parallelism, double memoryMB) {
            this(parallelism, memoryMB, true);
        }

        private Point(int parallelism, double memoryMB, boolean supportedCacheSize) {
            this.parallelism = parallelism;
            this.memoryMB = memoryMB;
            this.supportedCacheSize = supportedCacheSize;
        }

        @Override
        public int compareTo(Point other) {
            return Integer.compare(this.parallelism, other.parallelism);
        }

        @Override
        public String toString() {
            return String.format("(p=%d, mem=%.2fMB)", parallelism, memoryMB);
        }
    }

    public MemoryParallelismCurve(double targetThroughput, List<Point> points) {
        this.targetThroughput = targetThroughput;
        this.points = new ArrayList<>(points);
        Collections.sort(this.points);
        
        if (this.points.isEmpty()) {
            this.minParallelism = 1;
            this.maxParallelism = 1;
        } else {
            this.minParallelism = this.points.get(0).getParallelism();
            this.maxParallelism = this.points.get(this.points.size() - 1).getParallelism();
        }
    }

    /**
     * @return The memory in MB for the associated parallelism level, or empty if no point exists for the given parallelism
     */
    public Optional<Double> getMemoryMbForParallelism(int parallelism) {
        return points.stream()
            .filter(point -> point.getParallelism() == parallelism)
            .map(Point::getMemoryMB)
            .findFirst();
    }

    /**
     * Convert a curve in whole-vertex native cache MiB to per-slot managed MiB.
     * The merged MRC scales the capacity axis by the number of source partitions.
     * At a candidate parallelism, A4S assumes an even split of that working set.
     * Flink's RocksDBMemoryControllerUtils allocates (3 - writeBufferRatio) / 3
     * of the RocksDB managed budget as native cache capacity.
     */
    MemoryParallelismCurve forManagedMemoryPerSlot(double writeBufferRatio) {
        double nativeFraction = nativeCacheFraction(writeBufferRatio);
        Builder slots = builder().targetThroughput(targetThroughput);
        for (Point point : points) {
            double nativeMiBPerSlot = point.memoryMB / point.parallelism;
            double managedMiBPerSlot = nativeMiBPerSlot / nativeFraction;
            slots.addPoint(point.parallelism, managedMiBPerSlot, point.supportedCacheSize);
        }
        return slots.build();
    }

    public static double nativeCacheFraction(double writeBufferRatio) {
        if (!(writeBufferRatio > 0 && writeBufferRatio < 1)) {
            throw new IllegalArgumentException("Invalid RocksDB write-buffer ratio: " + writeBufferRatio);
        }
        return (3.0 - writeBufferRatio) / 3.0;
    }

    /** A target below 100% that a point on the measured miss-rate curve can meet. */
    public boolean hasSupportedCacheSize(int parallelism) {
        return points.stream()
                .anyMatch(point -> point.parallelism == parallelism && point.supportedCacheSize);
    }

    @Override
    public String toString() {
        return String.format("MPC[target=%.2f, minParallelism=%d, maxParallelism=%d, points=%s]", targetThroughput, minParallelism, maxParallelism, points);
    }

    /**
     * Builder for creating MemoryParallelismCurve instances.
     */
    public static class Builder {
        private double targetThroughput;
        private final List<Point> points = new ArrayList<>();

        public Builder targetThroughput(double throughput) {
            this.targetThroughput = throughput;
            return this;
        }

        public Builder addPoint(int parallelism, double memoryMB) {
            points.add(new Point(parallelism, memoryMB));
            return this;
        }

        private Builder addPoint(int parallelism, double memoryMB, boolean supportedCacheSize) {
            points.add(new Point(parallelism, memoryMB, supportedCacheSize));
            return this;
        }

        public MemoryParallelismCurve build() {
            return new MemoryParallelismCurve(targetThroughput, points);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Create a MemoryParallelismCurve from a MissRateCurve.
     *
     * <p>The algorithm calculates, for each parallelism level from 1 to 24, the minimum
     * memory required to achieve the target throughput. The required miss rate for a given
     * parallelism is:
     * <pre>
     * miss_rate = ((parallelism / targetThroughput) - hitLatencyMs) / (missLatencyMs - hitLatencyMs)
     * </pre>
     *
     * <p>The memory is then derived from the MissRateCurve by finding the cache size
     * that achieves this miss rate.
     *
     * @param targetThroughputPerSec the target throughput in records/sec
     * @param missLatencySec the latency (in sec) for a cache miss operation
     * @param hitLatencySec the latency (in sec) for a cache hit operation
     * @param minParallelism the minimum parallelism level
     * @param maxParallelism the maximum parallelism level
     * @param mrc the MissRateCurve to derive memory requirements from
     * @return a MemoryParallelismCurve
     */
    public static MemoryParallelismCurve fromMissRateCurve(
            double targetThroughputPerSec,
            double missLatencySec,
            double hitLatencySec,
            int minParallelism,
            int maxParallelism,
            MissRateCurve mrc) {
        double latencyDiff = missLatencySec - hitLatencySec;

        if (latencyDiff <= 0) {
            throw new IllegalArgumentException("missLatencySec (" + missLatencySec + ") should be greater than hitLatencySec (" + hitLatencySec + ")");
        }

        return buildFromMissRateCurve(
                targetThroughputPerSec,
                hitLatencySec,
                latencyDiff,
                minParallelism,
                maxParallelism,
                mrc,
                false, false, Double.NaN, 0);
    }

    /** Invert the measured per-record cost, omitting parallelisms below the zero-miss budget. */
    public static MemoryParallelismCurve fromCalibratedMissRateCurve(
            double targetThroughputPerSec,
            double zeroMissSecPerRecord,
            double missPenaltySecPerRecord,
            int minParallelism,
            int maxParallelism,
            MissRateCurve mrc) {
        return calibratedCurve(targetThroughputPerSec, zeroMissSecPerRecord, missPenaltySecPerRecord,
                minParallelism, maxParallelism, mrc, false, Double.NaN, 0);
    }

    /** Retain feasible points; a finite native-cache MiB budget further restricts each slot. */
    public static MemoryParallelismCurve fromOnlineMissRateCurve(
            double targetThroughputPerSec, double zeroMissSecPerRecord, double missPenaltySecPerRecord,
            int minParallelism, int maxParallelism, MissRateCurve mrc, double fixedCacheMiBPerSlot) {
        return calibratedCurve(targetThroughputPerSec, zeroMissSecPerRecord, missPenaltySecPerRecord,
                minParallelism, maxParallelism, mrc, true, fixedCacheMiBPerSlot, 0);
    }

    /**
     * Keep the measured busy cost at the current whole-vertex native allocation. Only changes in
     * the short MRC are transferred to the longer cost window. The two windows can see very
     * different compaction traffic. A resident point outside the observed cache domain cannot
     * anchor a relative curve.
     */
    public static MemoryParallelismCurve fromAnchoredMissRateCurve(
            double target, double zeroMiss, double penalty, int minP, int maxP,
            MissRateCurve mrc, double fixedCacheMiB, long residentBytes, double residentMiss) {
        double shortMiss = supportedShortMissAt(mrc, residentBytes);
        if (!Double.isFinite(shortMiss) || !Double.isFinite(residentMiss)
                || residentMiss < 0 || residentMiss > 1) {
            return builder().targetThroughput(target).build();
        }
        return calibratedCurve(target, zeroMiss, penalty, minP, maxP, mrc, true, fixedCacheMiB,
                shortMiss - residentMiss);
    }

    public enum CapacityStatus {
        FITTED_BASELINE,
        FIXED_BASELINE,
        NO_QUALIFIED_COST,
        INVALID_COST,
        INVALID_ALLOCATION,
        RESIDENT_MRC_UNSUPPORTED,
        CANDIDATE_MRC_UNSUPPORTED
    }

    @Value
    public static class CapacityEstimate {
        CapacityStatus status;
        Optional<CapacityPoint> point;
    }

    @Value
    public static class CapacityPoint {
        double baselineSecondsPerRecord;
        double missPenaltySecondsPerRecord;
        double residentMissFraction;
        double residentBusySecondsPerRecord;
        double candidateMissFraction;
        double candidateBusySecondsPerRecord;
        double candidateRecordsPerSecond;
        double residentMissControlRecordsPerSecond;
    }

    /**
     * Estimate full-busy input capacity under the MPC's homogeneous service and routing
     * assumptions. The caller supplies the whole-vertex resident native capacity and the
     * byte-exact native capacity per candidate slot after resolving the proposed profile.
     * A fixed baseline can replace the fitted intercept while retaining the fitted slope and
     * resident miss fraction. The control holds resident service cost constant at the same target
     * parallelism. An unavailable fit or curve produces an explicit abstention.
     */
    public static CapacityEstimate estimateHomogeneousCapacity(
            Optional<OnlineCacheCost> fittedCost,
            OptionalDouble fixedBaselineSecondsPerRecord,
            MissRateCurve mrc,
            long residentNativeBytes,
            int candidateParallelism,
            long candidateNativeBytesPerSlot) {
        if (residentNativeBytes <= 0 || candidateParallelism <= 0 || candidateNativeBytesPerSlot <= 0
                || candidateNativeBytesPerSlot > Long.MAX_VALUE / candidateParallelism) {
            return new CapacityEstimate(CapacityStatus.INVALID_ALLOCATION, Optional.empty());
        }
        if (fittedCost.isEmpty()) {
            return new CapacityEstimate(CapacityStatus.NO_QUALIFIED_COST, Optional.empty());
        }
        var cost = fittedCost.orElseThrow();
        double intercept = fixedBaselineSecondsPerRecord.orElse(cost.getZeroMissSecondsPerRecord());
        double penalty = cost.getMissPenaltySecondsPerRecord();
        double residentMiss = cost.getResidentMissFraction();
        if (!Double.isFinite(intercept) || intercept <= 0 || !Double.isFinite(penalty)
                || penalty <= 0 || !Double.isFinite(residentMiss) || residentMiss < 0 || residentMiss > 1) {
            return new CapacityEstimate(CapacityStatus.INVALID_COST, Optional.empty());
        }
        double shortResidentMiss = mrc == null ? Double.NaN : supportedShortMissAt(mrc, residentNativeBytes);
        if (!Double.isFinite(shortResidentMiss)) {
            return new CapacityEstimate(CapacityStatus.RESIDENT_MRC_UNSUPPORTED, Optional.empty());
        }
        long candidateNativeBytes = candidateParallelism * candidateNativeBytesPerSlot;
        double shortCandidateMiss = supportedShortMissAt(mrc, candidateNativeBytes);
        if (!Double.isFinite(shortCandidateMiss)) {
            return new CapacityEstimate(CapacityStatus.CANDIDATE_MRC_UNSUPPORTED, Optional.empty());
        }
        double candidateMiss = Math.max(0, Math.min(1, residentMiss + (shortCandidateMiss - shortResidentMiss)));
        double residentService = intercept + penalty * residentMiss;
        double candidateService = intercept + penalty * candidateMiss;
        double capacity = candidateParallelism / candidateService;
        double control = candidateParallelism / residentService;
        if (!Double.isFinite(residentService) || !Double.isFinite(candidateService)
                || !Double.isFinite(capacity) || !Double.isFinite(control) || capacity <= 0 || control <= 0) {
            return new CapacityEstimate(CapacityStatus.INVALID_COST, Optional.empty());
        }
        CapacityStatus status = fixedBaselineSecondsPerRecord.isPresent()
                ? CapacityStatus.FIXED_BASELINE : CapacityStatus.FITTED_BASELINE;
        return new CapacityEstimate(status,
                Optional.of(new CapacityPoint(intercept, penalty, residentMiss, residentService,
                        candidateMiss, candidateService, capacity, control)));
    }

    /** Use the last knot at or below the allocation, within the observed curve domain. */
    private static double supportedShortMissAt(MissRateCurve mrc, long nativeBytes) {
        double shortMiss = Double.NaN;
        boolean covered = false;
        long previousBytes = -1;
        double previousMiss = 1;
        for (var point : mrc.getPoints()) {
            long bytes = point.getCacheSizeBytes();
            double miss = point.getMissRate();
            if (bytes < previousBytes || !Double.isFinite(miss) || miss < 0 || miss > previousMiss) {
                return Double.NaN;
            }
            previousBytes = bytes;
            previousMiss = miss;
            if (bytes <= nativeBytes) {
                shortMiss = miss;
            }
            covered |= bytes >= nativeBytes;
        }
        return covered ? shortMiss : Double.NaN;
    }

    private static MemoryParallelismCurve calibratedCurve(
            double targetThroughputPerSec, double zeroMissSecPerRecord, double missPenaltySecPerRecord,
            int minParallelism, int maxParallelism, MissRateCurve mrc, boolean online,
            double fixedCacheMiBPerSlot, double missOffset) {
        if (!Double.isFinite(zeroMissSecPerRecord)
                || zeroMissSecPerRecord <= 0
                || !Double.isFinite(missPenaltySecPerRecord)
                || missPenaltySecPerRecord <= 0) {
            throw new IllegalArgumentException("Calibrated cache costs must be positive and finite");
        }
        if (!Double.isFinite(targetThroughputPerSec)
                || targetThroughputPerSec < 0
                || mrc.getPoints().isEmpty()) {
            return builder().targetThroughput(targetThroughputPerSec).build();
        }
        return buildFromMissRateCurve(
                targetThroughputPerSec,
                zeroMissSecPerRecord,
                missPenaltySecPerRecord,
                minParallelism,
                maxParallelism,
                mrc,
                true, online, fixedCacheMiBPerSlot, missOffset);
    }

    private static MemoryParallelismCurve buildFromMissRateCurve(
            double targetThroughputPerSec,
            double zeroMissSecPerRecord,
            double missPenaltySecPerRecord,
            int minParallelism,
            int maxParallelism,
            MissRateCurve mrc,
            boolean calibrated, boolean online,
            double fixedCacheMiBPerSlot, double missOffset) {
        Builder builder = builder().targetThroughput(targetThroughputPerSec);
        double minimumMissRate =
                mrc.getPoints().stream()
                        .mapToDouble(MissRateCurve.Point::getMissRate)
                        .min()
                        .orElse(Double.POSITIVE_INFINITY);
        for (int parallelism = minParallelism; parallelism <= maxParallelism; parallelism++) {
            // This is the maximum acceptable miss rate. We need a cache size
            // that achieves this miss rate or lower
            double maximumMissRate =
                    ((parallelism / targetThroughputPerSec) - zeroMissSecPerRecord)
                            / missPenaltySecPerRecord;

            if (calibrated && maximumMissRate < 0) {
                continue;
            }
            if (!calibrated && maximumMissRate <= 0) {
                throw new IllegalStateException(
                        String.format(
                                "Maximum miss-rate <= 0. parallelism=%d targetThroughput=%f hitLatencySec=%f missLatencySec=%f",
                                parallelism, targetThroughputPerSec, zeroMissSecPerRecord,
                                zeroMissSecPerRecord + missPenaltySecPerRecord));
            }

            // Invert clamp(residentMiss + shortMissAtCandidate - shortMissAtResident, 0, 1).
            // A physically unconstrained allowance is still uninformative under either axis.
            if (online && maximumMissRate < 1) {
                maximumMissRate += missOffset;
                // A representable equality on the resident point can lose a few ulps in
                // reciprocal-rate inversion and subtraction of the measured intercept.
                maximumMissRate += 8 * Math.ulp(1.0);
            }
            // Perhaps any level miss rate is acceptable, so we clamp to 1.0
            if (maximumMissRate > 1.0) {
                LOG.warn("Parallelism {} has maximum miss rate {}, clamping to 1.0", parallelism, maximumMissRate);
                maximumMissRate = 1.0;
            }

            if (online && maximumMissRate < minimumMissRate) {
                continue;
            }
            double memoryMB = mrc.leastMemoryBytesForMissRate(maximumMissRate) / (1024.0 * 1024.0);
            if (Double.isFinite(fixedCacheMiBPerSlot)) {
                if (maximumMissRate < 1 && memoryMB > fixedCacheMiBPerSlot * parallelism) {
                    continue;
                }
                // The executor applies this fixed reservation after placement.
                memoryMB = fixedCacheMiBPerSlot * parallelism;
            }
            // A plateau fallback or an unconstrained budget supplies no evidence for downsizing.
            builder.addPoint(
                    parallelism, memoryMB, maximumMissRate < 1 && maximumMissRate >= minimumMissRate);
        }
        return builder.build();
    }
}
