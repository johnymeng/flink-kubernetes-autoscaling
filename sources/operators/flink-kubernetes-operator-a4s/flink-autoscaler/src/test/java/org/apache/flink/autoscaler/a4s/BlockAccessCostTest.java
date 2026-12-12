/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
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

import org.apache.flink.a4s.core.CacheAccessSample;
import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.a4s.core.StackDistanceHistogram;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies cache reference windows and per-record cost projections. */
class BlockAccessCostTest {
    @Test
    void accountsForMultipleBlockAccessesForEveryRecord() {
        var cost = new BlockAccessCost(0.000005, 0.0001, 4);
        assertEquals(1.0 / 0.000045, cost.capacity(1, 0.1), 1e-6);
        assertEquals(0.1, cost.missBudget(1, 1.0 / 0.000045), 1e-9);
        var curve =
                new MissRateCurve(
                        List.of(
                                new MissRateCurve.Point(0, 0.4),
                                new MissRateCurve.Point(1048576, 0.08)));
        var placement = MemoryParallelismCurve.forBlockAccessCost(25000, cost, 1, 2, 1, curve);
        assertEquals(1.0, placement.getMemoryMbForParallelism(1).orElseThrow());
        assertTrue(
                MemoryParallelismCurve.forBlockAccessCost(100000, cost, 1, 2, 1, curve)
                        .getPoints()
                        .isEmpty());
        assertTrue(BlockAccessCost.missFractionAt(curve, 2 * 1048576).isEmpty());
    }

    @Test
    void keepsWindowMassSeparateFromLifetimeReferencesOnTheWire() {
        var first =
                new StackDistanceHistogram(new long[] {100}, 1, 1, 1, 4096L)
                        .withReferenceCounter(1001L, "same-cache");
        var second =
                new StackDistanceHistogram(new long[] {5}, 1, 1, 1, 4096L)
                        .withReferenceCounter(1007L, "same-cache");
        var wire = StackDistanceHistogram.fromMetricString(second.toMetricString());
        assertEquals("same-cache", wire.getReferenceEpoch());
        assertEquals(6L, wire.getTotalFrequency());
        assertEquals(1007L, wire.getCumulativeReferences());
        assertTrue(first.getTotalFrequency() > wire.getTotalFrequency());
        assertTrue(first.getCumulativeReferences() < wire.getCumulativeReferences());
    }

    @Test
    void keepsMeasuredZeroAndStopsAtMissingChangedOrResetCounters() {
        var now = new CacheAccessSample("new", 420, 110, 1024L);
        var before = new CacheAccessSample("new", 20, 10, 1024L);
        var reset = new CacheAccessSample("new", 2100, 1000, 1024L);
        var differentAttempt = new CacheAccessSample("old", 10, 10, 1024L);
        assertEquals(
                4, BlockAccessCost.accessesPerRecord(List.of(now, before, reset)).orElseThrow());
        assertTrue(BlockAccessCost.accessesPerRecord(List.of(now, differentAttempt)).isEmpty());
        assertTrue(BlockAccessCost.accessesPerRecord(Arrays.asList(now, null, before)).isEmpty());
        assertTrue(
                BlockAccessCost.accessesPerRecord(
                                List.of(now, new CacheAccessSample("new", 20, 10, 2048L)))
                        .isEmpty());
        assertEquals(
                0,
                BlockAccessCost.accessesPerRecord(
                                List.of(now, new CacheAccessSample("new", 420, 10, 1024L)))
                        .orElseThrow());
    }
}
