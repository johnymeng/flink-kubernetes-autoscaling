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

import org.apache.flink.a4s.core.MissRateCurve;

import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/** Per-task cache sizes for a target throughput at different parallelism levels. */
public class MemoryParallelismCurve {

    private static final Logger LOG = LoggerFactory.getLogger(MemoryParallelismCurve.class);

    /** Target throughput (records/sec) this curve is generated for. */
    @Getter private final double targetThroughput;

    /** Candidate parallelisms and their cache allowance per task in MiB, ordered by parallelism. */
    @Getter private final List<Point> points;

    @Getter private final int minParallelism;

    @Getter private final int maxParallelism;

    /**
     * Represents a single point on the memory-parallelism curve.
     *
     * <p>x-axis: parallelism y-axis: memory in MB
     */
    public static class Point implements Comparable<Point> {
        @Getter private final int parallelism;

        /** Cache allowance per task in MiB, before the executor adds base managed memory. */
        @Getter private final double memoryMB;

        public Point(int parallelism, double memoryMB) {
            this.parallelism = parallelism;
            this.memoryMB = memoryMB;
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
     * @return The memory in MB for the associated parallelism level, or empty if no point exists
     *     for the given parallelism
     */
    public Optional<Double> getMemoryMbForParallelism(int parallelism) {
        return points.stream()
                .filter(point -> point.getParallelism() == parallelism)
                .map(Point::getMemoryMB)
                .findFirst();
    }

    @Override
    public String toString() {
        return String.format(
                "MPC[target=%.2f, minParallelism=%d, maxParallelism=%d, points=%s]",
                targetThroughput, minParallelism, maxParallelism, points);
    }

    /** Builder for creating MemoryParallelismCurve instances. */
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

        public MemoryParallelismCurve build() {
            return new MemoryParallelismCurve(targetThroughput, points);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Solve the cache requirement per task, retaining only candidates supported by the curve. */
    // AGENT NOTE: MUST FIX: Missing observedParallelism <= 0 validation (produces
    // Infinity/negative MB), and divides operator-wide `point.getCacheSizeBytes()` by
    // `observedParallelism` instead of candidate `parallelism` (over-allocates on scale-out
    // and under-allocates on scale-in; diverges from A4sPolicy Mode.CACHE and
    // Mode.LEGACY_SLOT_RESERVATION).
    public static MemoryParallelismCurve forBlockAccessCost(
            double targetRecordsPerSecond,
            BlockAccessCost cost,
            int minParallelism,
            int maxParallelism,
            int observedParallelism,
            MissRateCurve mrc) {
        var builder = builder().targetThroughput(targetRecordsPerSecond);
        if (!(targetRecordsPerSecond > 0) || !Double.isFinite(targetRecordsPerSecond)) {
            return builder.build();
        }
        for (int parallelism = minParallelism; parallelism <= maxParallelism; parallelism++) {
            double missBudget = cost.missBudget(parallelism, targetRecordsPerSecond);
            for (var point : mrc.getPoints()) {
                if (point.getMissRate() <= missBudget) {
                    builder.addPoint(
                            parallelism,
                            point.getCacheSizeBytes() / (observedParallelism * 1048576.0));
                    break;
                }
            }
        }
        return builder.build();
    }

    /** Builds a curve from cache capacities measured on a single task. */
    public static MemoryParallelismCurve fromMissRateCurve(
            double targetThroughputPerSec,
            double missLatencySec,
            double hitLatencySec,
            int minParallelism,
            int maxParallelism,
            MissRateCurve mrc) {
        return fromMissRateCurve(
                targetThroughputPerSec,
                missLatencySec,
                hitLatencySec,
                minParallelism,
                maxParallelism,
                1,
                mrc);
    }

    /**
     * The runtime pools misses at equal per-task cache sizes and scales each capacity by the
     * observed parallelism. Undo that scaling to recover the measured per-task cache allowance.
     * Candidate parallelism changes demand per task. Until the new tasks report, their cache
     * locality is estimated from the observed layout.
     */
    public static MemoryParallelismCurve fromMissRateCurve(
            double targetThroughputPerSec,
            double missLatencySec,
            double hitLatencySec,
            int minParallelism,
            int maxParallelism,
            int observedParallelism,
            MissRateCurve mrc) {
        if (observedParallelism <= 0) {
            throw new IllegalArgumentException("Observed parallelism must be positive");
        }
        Builder builder = builder().targetThroughput(targetThroughputPerSec);
        double latencyDiff = missLatencySec - hitLatencySec;

        if (latencyDiff <= 0) {
            throw new IllegalArgumentException(
                    "missLatencySec ("
                            + missLatencySec
                            + ") should be greater than hitLatencySec ("
                            + hitLatencySec
                            + ")");
        }

        for (int parallelism = minParallelism; parallelism <= maxParallelism; parallelism++) {
            // This is the maximum acceptable miss rate. We need a cache size
            // that achieves this miss rate or lower
            double maximumMissRate =
                    ((parallelism / targetThroughputPerSec) - hitLatencySec) / latencyDiff;

            // It's impossible to achieve the desired throughput with the given parallelism and hit
            // latency
            // AGENT NOTE: MUST FIX: Dead in production (superseded by forBlockAccessCost, kept
            // only for scripts/a4s/CompareLegacyA4s.java and tests). Still throws on first
            // infeasible low p (e.g. p=1 at >= 200k rec/s), crashing even when higher p are
            // feasible; also unvalidated NaN/negative throughput and min > max.
            if (maximumMissRate <= 0) {
                throw new IllegalStateException(
                        String.format(
                                "Maximum miss-rate <= 0. parallelism=%d targetThroughput=%f"
                                        + " hitLatencySec=%f missLatencySec=%f",
                                parallelism,
                                targetThroughputPerSec,
                                hitLatencySec,
                                missLatencySec));
            }

            // Perhaps any level miss rate is acceptable, so we clamp to 1.0
            if (maximumMissRate > 1.0) {
                LOG.warn(
                        "Parallelism {} has maximum miss rate {}, clamping to 1.0",
                        parallelism,
                        maximumMissRate);
                maximumMissRate = 1.0;
            }

            // AGENT NOTE: MUST FIX: Dead in production (superseded by forBlockAccessCost, which
            // repeats this `/ observedParallelism` divisor instead of candidate `parallelism`).
            double cacheBytesPerTask =
                    mrc.leastMemoryBytesForMissRate(maximumMissRate) / observedParallelism;
            builder.addPoint(parallelism, cacheBytesPerTask / (1024.0 * 1024.0));
        }
        return builder.build();
    }
}
