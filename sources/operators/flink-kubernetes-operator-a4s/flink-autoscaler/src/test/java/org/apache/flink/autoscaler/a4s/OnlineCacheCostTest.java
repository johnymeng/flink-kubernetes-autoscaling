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

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OnlineCacheCostTest {

    @Test
    void convertsDifferenceInHitAndMissTimesToIncrementalCostPerRecord() {
        var costs = OnlineCacheCost.from(List.of(start()), List.of(end())).orElseThrow();

        assertEquals(0.000100, costs.getZeroMissSecondsPerRecord(), 1e-12);
        assertEquals(0.000040, costs.getMissPenaltySecondsPerRecord(), 1e-12);
    }

    @Test
    void residentForwardCapacityReconstructsTheMeasuredBusyCost() {
        var before = start();
        var after = end();
        var fitted = OnlineCacheCost.from(List.of(before), List.of(after));
        long residentBytes = after.getCapacityBytes();
        // The short MRC sees a different miss fraction from the fit window.
        var mrc = new MissRateCurve(List.of(
                new MissRateCurve.Point(residentBytes / 2, 0.8),
                new MissRateCurve.Point(residentBytes * 2, 0.3)));
        var result = MemoryParallelismCurve.estimateHomogeneousCapacity(
                fitted, OptionalDouble.empty(), mrc, residentBytes, 1, residentBytes);
        var point = result.getPoint().orElseThrow();

        double measuredBusyCost = (after.getBusyMillis() - before.getBusyMillis())
                / 1_000 / (after.getRecordsIn() - before.getRecordsIn());
        assertEquals(measuredBusyCost, point.getResidentBusySecondsPerRecord(), 1e-12);
        assertEquals(measuredBusyCost, point.getCandidateBusySecondsPerRecord(), 1e-12);
        assertEquals(1 / measuredBusyCost, point.getCandidateRecordsPerSecond(), 1e-9);
        assertEquals(fitted.orElseThrow().getResidentMissFraction(), point.getCandidateMissFraction());
    }

    @Test
    void pooledMissFractionReconstructsBusyCostWithHeterogeneousSubtasks() {
        var a = start();
        var b = start();
        b.setSubtask(1);
        var endA = end();
        var endB = end();
        endB.setSubtask(1);
        // Keep the lookup count equal, but move 4000 misses to hits on task 1
        // and double its foreground miss penalty.
        endB.setMisses(1100);
        endB.setCoveredHits(9100);
        endB.setCoveredMisses(1100);
        endB.setMissNanos(4_200_000);
        var cost = OnlineCacheCost.from(List.of(a, b), List.of(endA, endB)).orElseThrow();
        double pooledMissFraction = (5000.0 + 1000.0) / 20_000;
        assertEquals(1.2 / 10_000, cost.getZeroMissSecondsPerRecord()
                + pooledMissFraction * cost.getMissPenaltySecondsPerRecord(), 1e-12);
    }

    @Test
    void accountsForCompactionWithoutChargingItsTimeToTaskRecords() {
        var previous = start();
        previous.setTimingAbi(3);
        var current = end();
        current.setTimingAbi(3);
        current.setCompactionHits(1_000);
        current.setCompactionMisses(3_000);
        current.setCoveredHits(4_100);
        current.setCoveredMisses(2_100);

        var cost = OnlineCacheCost.from(List.of(previous), List.of(current)).orElseThrow();

        // Foreground costs an extra 20 us, but only 2,000 of 5,000 misses were
        // foreground. QuickMRC models all lookups, including compaction.
        assertEquals(0.000112, cost.getZeroMissSecondsPerRecord(), 1e-12);
        assertEquals(0.000016, cost.getMissPenaltySecondsPerRecord(), 1e-12);

        current.setCompactionMisses(5_001);
        assertTrue(OnlineCacheCost.from(List.of(previous), List.of(current)).isEmpty());
        current.setCompactionMisses(1_000);
        assertTrue(OnlineCacheCost.from(List.of(previous), List.of(current)).isEmpty());
        current.setCompactionMisses(3_000);
        current.setTimingAbi(2);
        assertTrue(OnlineCacheCost.from(List.of(previous), List.of(current)).isEmpty());
    }

    @Test
    void rejectsIncompatibleGenerationsAndUncoveredMisses() {
        var previous = List.of(start());
        var current = end();
        current.setAttempt("restarted");
        assertTrue(OnlineCacheCost.from(previous, List.of(current)).isEmpty());
        current.setAttempt("original");
        current.setCacheEpoch(2);
        assertTrue(OnlineCacheCost.from(previous, List.of(current)).isEmpty());
        current.setCacheEpoch(1);
        current.setCoveredMisses(700);
        assertTrue(OnlineCacheCost.from(previous, List.of(current)).isEmpty());
    }

    @Test
    void requiresEnoughNewMissTimingsAfterTheWindowStarts() {
        var current = end();
        current.setSampledMisses(50);
        assertTrue(OnlineCacheCost.from(List.of(start()), List.of(current)).isEmpty());
        assertTrue(OnlineCacheCost.assess(List.of(start()), List.of(current)).isTimingSampleShortfall());

        var otherStart = start();
        otherStart.setSubtask(1);
        var otherEnd = end();
        otherEnd.setSubtask(1);
        otherEnd.setAttempt("restarted");
        assertFalse(OnlineCacheCost.assess(List.of(start(), otherStart), List.of(current, otherEnd))
                .isTimingSampleShortfall());
    }

    @Test
    void usesTaskManagerObservationTimeToRejectStaleAndTooShortWindows() {
        var current = end();
        current.setObservedAtMillis(60_999);
        assertTrue(OnlineCacheCost.from(List.of(start()), List.of(current)).isEmpty());
        current.setObservedAtMillis(121_001);
        assertTrue(OnlineCacheCost.from(List.of(start()), List.of(current)).isEmpty());
    }

    private static CacheCostSample start() {
        return new CacheCostSample(
                0, "original", 987, 524288, 1, 200, 100, 100, 100,
                10, 10, 50_000, 100_000, 500, 10, 1_000, 2, 0, 0);
    }

    private static CacheCostSample end() {
        return new CacheCostSample(
                0, "original", 987, 524288, 1, 10_200, 5_100, 5_100, 5_100,
                110, 110, 150_000, 2_200_000, 5_500, 610, 61_000, 2, 0, 0);
    }
}
