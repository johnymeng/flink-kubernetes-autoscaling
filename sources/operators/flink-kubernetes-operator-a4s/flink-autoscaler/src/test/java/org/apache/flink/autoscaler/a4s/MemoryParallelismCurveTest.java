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

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;

import org.apache.flink.a4s.core.MissRateCurve;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Tests for {@link MemoryParallelismCurve#fromMissRateCurve}. */
public class MemoryParallelismCurveTest {
    @Test
    void testFromMissRateCurve_invalidLatencies_throwsException() {
        MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100L, 0.5)
        ));

        // missLatencyMs <= hitLatencyMs should throw
        assertThrows(IllegalArgumentException.class, () ->
                MemoryParallelismCurve.fromMissRateCurve(1000.0, 10.0, 10.0, 1, 24, mrc));

        assertThrows(IllegalArgumentException.class, () ->
                MemoryParallelismCurve.fromMissRateCurve(1000.0, 5.0, 10.0, 1, 24, mrc));
    }

    @Test
    void testFromMissRateCurve_basicCurveGeneration() {
        // Create MRC with decreasing miss rates as memory increases
        MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(50L, 0.9),
                new MissRateCurve.Point(100L, 0.7),
                new MissRateCurve.Point(200L, 0.5),
                new MissRateCurve.Point(400L, 0.3),
                new MissRateCurve.Point(800L, 0.1)
            ));

        // targetThroughput = 100 rec/s, missLatency = 20ms, hitLatency = 5ms
        // Formula: maxMissRate = ((parallelism / throughput) - hitLatency) / (missLatency - hitLatency)
        // For parallelism 1: maxMissRate = ((1/100) - 0.005) / (0.020 - 0.005) = (0.01 - 0.005) / 0.015 = 0.333
        // For parallelism 2: maxMissRate = ((2/100) - 0.005) / 0.015 = 0.015 / 0.015 = 1.0
        MemoryParallelismCurve mpc = MemoryParallelismCurve.fromMissRateCurve(
                100.0,  // targetThroughputPerSec
                0.02,   // missLatencySec
                0.005,    // hitLatencySec
                1, 24, mrc);

        assertThat(mpc.getTargetThroughput()).isEqualTo(100.0);
        assertThat(mpc.getPoints()).isNotEmpty();
    }

    @Test
    void testFromMissRateCurve_respectsParallelismBounds() {
        MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100L , 0.01)  // Low miss rate, all parallelisms should find this
            ));

        MemoryParallelismCurve mpc = MemoryParallelismCurve.fromMissRateCurve(
                10000.0, 5e-3, 5e-6, 5, 10, mrc);

        List<MemoryParallelismCurve.Point> points = mpc.getPoints();

        // All points should be within [5, 10]
        for (MemoryParallelismCurve.Point point : points) {
            assertThat(point.getParallelism()).isBetween(5, 10);
        }
    }

    @Test
    void testFromMissRateCurve_negativeMissRateThrowsException() {
        MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100L, 0.5)
            ));

        assertThrows(IllegalStateException.class, () -> MemoryParallelismCurve.fromMissRateCurve(
                1000.0,  // targetThroughput
                5e-2,    // missLatencySec
                5e-3,    // hitLatencySec
                1, 24, mrc));
    }

    @Test
    void testFromMissRateCurve_clampsMissRateToOne() {
        // When maxMissRate > 1.0, it should be clamped to 1.0
        MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(50L, 1.0),
                new MissRateCurve.Point(100L, 0.5)
            ));

        // High parallelism relative to throughput will give maxMissRate > 1.0
        MemoryParallelismCurve mpc = MemoryParallelismCurve.fromMissRateCurve(
                10.0,    // Low throughput
                0.02,    // missLatencySec
                0.005,     // hitLatencySec
                1, 24, mrc);

        // Should still produce valid points (miss rate clamped to 1.0)
        assertThat(mpc.getPoints()).isNotEmpty();
    }

    @Test
    void testFromMissRateCurve_plateauRegion() {
        // MRC with only high miss rates
        MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100 * 1024 * 1024, 0.9),
                new MissRateCurve.Point(200 * 1024 * 1024, 0.8)
            ));

        // With very high throughput, required miss rate will be very low
        MemoryParallelismCurve mpc = MemoryParallelismCurve.fromMissRateCurve(
                10000.0,  // targetThroughputPerSec
                5e-3,     // missLatencySec
                5e-6,      // hitLatencySec
                1, 24, mrc);

        assertThat(mpc.getPoints().size()).isEqualTo(24);
    }

    @Test
    void testFromMissRateCurve_memoryDecreaseWithParallelism() {
        // Higher parallelism allows higher miss rate, which requires less memory
                MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100 * 1024 * 1024, 0.9),
                new MissRateCurve.Point(200 * 1024 * 1024, 0.7),
                new MissRateCurve.Point(400 * 1024 * 1024, 0.5),
                new MissRateCurve.Point(800 * 1024 * 1024, 0.3),
                new MissRateCurve.Point(1600 * 1024 * 1024, 0.1)
            ));

        // With reasonable params, higher parallelism should map to lower memory
        MemoryParallelismCurve mpc = MemoryParallelismCurve.fromMissRateCurve(
                10000.0,
                5e-3,
                5e-6,
                1, 10, mrc);

        List<MemoryParallelismCurve.Point> points = mpc.getPoints();

        // Verify the curve has the expected inverse relationship
        // (higher parallelism generally means lower or equal memory)
        if (points.size() >= 2) {
            for (int i = 1; i < points.size(); i++) {
                MemoryParallelismCurve.Point prev = points.get(i - 1);
                MemoryParallelismCurve.Point curr = points.get(i);
                // Higher parallelism should have same or lower memory requirement
                assertThat(curr.getMemoryMB()).isLessThanOrEqualTo(prev.getMemoryMB());
            }
        }
    }

    @Test
    void testFromMissRateCurve_singleParallelism() {
        MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100L, 0.5)
            ));

        MemoryParallelismCurve mpc = MemoryParallelismCurve.fromMissRateCurve(
                100.0, 0.02, 0.005, 5, 5, mrc);

        List<MemoryParallelismCurve.Point> points = mpc.getPoints();

        // Should have at most 1 point
        assertThat(points.size()).isLessThanOrEqualTo(1);
        if (!points.isEmpty()) {
            assertThat(points.get(0).getParallelism()).isEqualTo(5);
        }
    }

    @Test
    void testFromMissRateCurve_formulaVerification() {
        // Manually verify the formula for a specific case
        // maxMissRate = ((parallelism / throughput) - hitLatencySec) / (missLatencySec - hitLatencySec)

        // Set up MRC with known miss rates
        MissRateCurve mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100 * 1024 * 1024, 0.5),   // 100MB gives 0.5 miss rate
                new MissRateCurve.Point(200 * 1024 * 1024, 0.25)  // 200MB gives 0.25 miss rate
            ));

        // throughput = 100, missLatency = 0.02s (20ms), hitLatency = 0.01s (10ms)
        // For parallelism 2:
        //   maxMissRate = ((2/100) - 0.01) / (0.02 - 0.01) = (0.02 - 0.01) / 0.01 = 1.0
        // For parallelism 1:
        //   maxMissRate = ((1/100) - 0.01) / 0.01 = (0.01 - 0.01) / 0.01 = 0.0
        MemoryParallelismCurve mpc = MemoryParallelismCurve.fromMissRateCurve(
                100.0,   // throughput (records/sec)
                0.02,    // missLatencySec
                0.005,    // hitLatencySec
                1, 3, mrc);

        // With maxMissRate = 0 for parallelism 1, no MRC point satisfies (both have > 0 miss rate)
        // With maxMissRate = 1.0 for parallelism 2, MRC returns 100.0 (smallest that satisfies <= 1.0)
        List<MemoryParallelismCurve.Point> points = mpc.getPoints();

        // Parallelism 2 should have memory 100.0 (first point that satisfies maxMissRate = 1.0)
        boolean hasParallelism2 = points.stream()
                .anyMatch(p -> p.getParallelism() == 2 && p.getMemoryMB() == 100.0);
        assertThat(hasParallelism2).isTrue();
    }

    @Test
    void fixedCacheBudgetMustFitAtTheCandidateParallelism() {
        var mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(10L << 20, 0.8),
                new MissRateCurve.Point(40L << 20, 0.5)));
        var curve = MemoryParallelismCurve.fromOnlineMissRateCurve(
                1000, .001, .002, 1, 4, mrc, 12);
        // P2 allows 50% misses but its 24 MiB cannot fit the 40 MiB bin.
        assertThat(curve.getMemoryMbForParallelism(2)).isEmpty();
        // P3 can meet the target even if everything misses.
        assertThat(curve.getMemoryMbForParallelism(3)).contains(36.0);
    }

    @Test
    void testRyanQ8FirstPlacementFlagsBothFourKiBChoicesAsUnsupported() {
        // At the original Q8 decision, the leading bins were flat and even the
        // largest observed cache missed far more often than the fixed costs allowed.
        MissRateCurve mrc =
                new MissRateCurve(
                        List.of(
                                new MissRateCurve.Point(4_096L, 1.0),
                                new MissRateCurve.Point(8_192L, 1.0),
                                new MissRateCurve.Point(171_175_936L, 0.5766)));

        MemoryParallelismCurve fixed =
                MemoryParallelismCurve.fromMissRateCurve(25_582.33, 5e-3, 5e-6, 3, 3, mrc);
        MemoryParallelismCurve online =
                MemoryParallelismCurve.fromCalibratedMissRateCurve(
                        25_420.42, 36.10573687775547e-6, 10.517286531559289e-6, 3, 3, mrc);

        assertThat(fixed.getMemoryMbForParallelism(3)).contains(0.00390625);
        assertThat(online.getMemoryMbForParallelism(3)).contains(0.00390625);
        assertThat(fixed.hasSupportedCacheSize(3)).isFalse();
        assertThat(online.hasSupportedCacheSize(3)).isFalse();
    }

    @Test
    void testMeasuredCachePointSupportsAnInRangeMissBudget() {
        MissRateCurve mrc =
                new MissRateCurve(
                        List.of(
                                new MissRateCurve.Point(4_096L, 1.0),
                                new MissRateCurve.Point(64L << 20, 0.25)));

        MemoryParallelismCurve fixed =
                MemoryParallelismCurve.fromMissRateCurve(4, 0.3125, 0.0625, 1, 2, mrc);

        assertThat(fixed.getMemoryMbForParallelism(1)).contains(64.0);
        assertThat(fixed.hasSupportedCacheSize(1)).isTrue();
        assertThat(fixed.hasSupportedCacheSize(3)).isFalse();
    }

    @Test
    void testCacheSupportIncludesZeroMissesAndExcludesSaturatedBudgets() {
        MissRateCurve mrc =
                new MissRateCurve(
                        List.of(
                                new MissRateCurve.Point(4_096L, 1.0),
                                new MissRateCurve.Point(64L << 20, 0.0)));

        MemoryParallelismCurve online =
                MemoryParallelismCurve.fromCalibratedMissRateCurve(4, 0.25, 0.25, 1, 3, mrc);

        assertThat(online.getMemoryMbForParallelism(1)).contains(64.0);
        assertThat(online.hasSupportedCacheSize(1)).isTrue();
        assertThat(online.hasSupportedCacheSize(2)).isFalse();
        assertThat(online.hasSupportedCacheSize(3)).isFalse();
    }

    @Test
    void forwardCapacityUsesTheRoundedSlotBytesAndThePlannerKnot() {
        long nativeBytesPerSlot = (2L << 20) * 5 / 6;
        var mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(1L << 20, 0.8),
                new MissRateCurve.Point(2L << 20, 0.6),
                new MissRateCurve.Point(2 * nativeBytesPerSlot + 1, 0.3),
                new MissRateCurve.Point(4L << 20, 0.2)));
        var cost = new OnlineCacheCost(0.001, 0.002, 0.5);
        var estimate = MemoryParallelismCurve.estimateHomogeneousCapacity(
                Optional.of(cost), OptionalDouble.empty(), mrc, 1L << 20, 2, nativeBytesPerSlot);

        assertThat(estimate.getStatus()).isEqualTo(MemoryParallelismCurve.CapacityStatus.FITTED_BASELINE);
        var point = estimate.getPoint().orElseThrow();
        assertThat(point.getCandidateMissFraction()).isCloseTo(0.3, within(1e-12));
        assertThat(point.getCandidateBusySecondsPerRecord()).isCloseTo(0.0016, within(1e-12));
        assertThat(point.getCandidateRecordsPerSecond()).isCloseTo(1_250, within(1e-9));
        assertThat(point.getResidentMissControlRecordsPerSecond()).isCloseTo(1_000, within(1e-9));

        var inverse = MemoryParallelismCurve.fromAnchoredMissRateCurve(
                point.getCandidateRecordsPerSecond(),
                cost.getZeroMissSecondsPerRecord(), cost.getMissPenaltySecondsPerRecord(),
                2, 2, mrc, Double.NaN, 1L << 20, cost.getResidentMissFraction());
        assertThat(inverse.getMemoryMbForParallelism(2)).contains(2.0);
    }

    @Test
    void forwardCapacityClampsTheTransferredMissFractionAndLabelsAFixedIntercept() {
        var mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100, 0.9),
                new MissRateCurve.Point(200, 0.5),
                new MissRateCurve.Point(300, 0.1)));

        var fixed = MemoryParallelismCurve.estimateHomogeneousCapacity(
                Optional.of(new OnlineCacheCost(0.002, 0.004, 0.1)),
                OptionalDouble.of(0.001), mrc, 200, 1, 300);
        var point = fixed.getPoint().orElseThrow();
        assertThat(fixed.getStatus()).isEqualTo(MemoryParallelismCurve.CapacityStatus.FIXED_BASELINE);
        assertThat(point.getResidentBusySecondsPerRecord()).isCloseTo(0.0014, within(1e-12));
        assertThat(point.getCandidateMissFraction()).isZero();
        assertThat(point.getCandidateRecordsPerSecond()).isCloseTo(1_000, within(1e-9));
        assertThat(point.getBaselineSecondsPerRecord()).isEqualTo(0.001);
        assertThat(point.getMissPenaltySecondsPerRecord()).isEqualTo(0.004);
        assertThat(point.getResidentMissFraction()).isEqualTo(0.1);
        assertThat(point.getResidentMissControlRecordsPerSecond()).isCloseTo(1 / 0.0014, within(1e-9));

        var contraction = MemoryParallelismCurve.estimateHomogeneousCapacity(
                Optional.of(new OnlineCacheCost(0.002, 0.004, 0.95)),
                OptionalDouble.empty(), mrc, 200, 1, 100);
        assertThat(contraction.getPoint().orElseThrow().getCandidateMissFraction()).isEqualTo(1);
    }

    @Test
    void forwardCapacityReportsWhichInputIsUnsupported() {
        var mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(100, 0.7),
                new MissRateCurve.Point(200, 0.5)));
        var malformed = new MissRateCurve(List.of(
                new MissRateCurve.Point(100, 0.5),
                new MissRateCurve.Point(200, 0.7)));
        var cost = Optional.of(new OnlineCacheCost(0.002, 0.004, 0.6));
        var noFixedBaseline = OptionalDouble.empty();

        assertThat(MemoryParallelismCurve.estimateHomogeneousCapacity(
                Optional.empty(), OptionalDouble.of(0.001), mrc, 100, 1, 100))
                .isEqualTo(new MemoryParallelismCurve.CapacityEstimate(
                        MemoryParallelismCurve.CapacityStatus.NO_QUALIFIED_COST, Optional.empty()));
        assertThat(MemoryParallelismCurve.estimateHomogeneousCapacity(
                cost, noFixedBaseline, mrc, 90, 1, 100).getStatus())
                .isEqualTo(MemoryParallelismCurve.CapacityStatus.RESIDENT_MRC_UNSUPPORTED);
        assertThat(MemoryParallelismCurve.estimateHomogeneousCapacity(
                cost, noFixedBaseline, malformed, 100, 1, 100).getStatus())
                .isEqualTo(MemoryParallelismCurve.CapacityStatus.RESIDENT_MRC_UNSUPPORTED);
        assertThat(MemoryParallelismCurve.estimateHomogeneousCapacity(
                cost, noFixedBaseline, mrc, 100, 2, 101))
                .isEqualTo(new MemoryParallelismCurve.CapacityEstimate(
                        MemoryParallelismCurve.CapacityStatus.CANDIDATE_MRC_UNSUPPORTED, Optional.empty()));
        assertThat(MemoryParallelismCurve.estimateHomogeneousCapacity(
                cost, noFixedBaseline, mrc, 100, 2, Long.MAX_VALUE).getStatus())
                .isEqualTo(MemoryParallelismCurve.CapacityStatus.INVALID_ALLOCATION);
        assertThat(MemoryParallelismCurve.estimateHomogeneousCapacity(
                cost, OptionalDouble.of(Double.NaN), mrc, 100, 1, 100).getStatus())
                .isEqualTo(MemoryParallelismCurve.CapacityStatus.INVALID_COST);
    }
}
