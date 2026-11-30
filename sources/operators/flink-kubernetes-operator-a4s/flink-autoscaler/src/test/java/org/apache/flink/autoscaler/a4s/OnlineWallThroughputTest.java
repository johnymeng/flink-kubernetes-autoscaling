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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OnlineWallThroughputTest {

    @Test
    void steadyWorkUsesElapsedTimeAcrossAllTasks() {
        var estimate =
                OnlineWallThroughput.from(
                                List.of(
                                        List.of(task(0, 0, 30, 0), task(1, 0, 20, 0)),
                                        List.of(task(0, 20, 12_030, 7), task(1, 20, 8_020, 7)),
                                        List.of(task(0, 40, 24_030, 14), task(1, 40, 16_020, 14)),
                                        List.of(task(0, 60, 36_030, 21), task(1, 60, 24_020, 21))))
                        .orElseThrow();
        assertEquals(1000, estimate.getObservedRecordsPerSecond(), 1e-9);
        assertEquals(1000, estimate.getForecastRecordsPerSecond(), 1e-9);
    }

    @Test
    void forecastsGrowingWorkPerRecordUsingOnlyPastCounters() {
        // The first three 20 s intervals process progressively fewer records. The next
        // independently measured minute at this synthetic cost curve processes 36,067.
        var estimate =
                OnlineWallThroughput.from(
                                List.of(
                                        List.of(task(0, 0, 100, 0)),
                                        List.of(task(0, 20, 18_422, 12)),
                                        List.of(task(0, 40, 34_264, 24)),
                                        List.of(task(0, 60, 48_424, 36))))
                        .orElseThrow();
        assertEquals((48_424 - 100) / 60.0, estimate.getObservedRecordsPerSecond(), 1e-9);
        assertEquals(36_067 / 60.0, estimate.getForecastRecordsPerSecond(), 36_067 / 60.0 * .05);
    }

    @Test
    void ignoresTransientDipWhenFullWindowHasNoClearTrend() {
        var estimate =
                OnlineWallThroughput.from(
                                List.of(
                                        List.of(task(0, 0, 0, 0)),
                                        List.of(task(0, 20, 20_000, 12)),
                                        List.of(task(0, 40, 36_000, 24)),
                                        List.of(task(0, 60, 56_000, 36))))
                        .orElseThrow();
        assertEquals(estimate.getObservedRecordsPerSecond(), estimate.getForecastRecordsPerSecond());
    }

    @Test
    void rejectsRosterOrCounterDiscontinuityInsideTheWindow() {
        var start = task(0, 0, 5_000, 0);
        var first = task(0, 20, 20_000, 12);
        var second = task(0, 40, 35_000, 24);
        var end = task(0, 60, 50_000, 36);
        second.setCacheEpoch(2);
        assertTrue(
                OnlineWallThroughput.from(
                                List.of(List.of(start), List.of(first), List.of(second), List.of(end)))
                        .isEmpty());
        second.setCacheEpoch(1);
        second.setRecordsIn(10_000);
        assertTrue(
                OnlineWallThroughput.from(
                                List.of(List.of(start), List.of(first), List.of(second), List.of(end)))
                        .isEmpty());
    }

    @Test
    void sparseObservationsUsePerTaskElapsedTimeAndAllowZeroProgress() {
        var a = task(0, 0, 100, 0);
        var b = task(1, 0, 100, 0);
        var endA = task(0, 60, 60_100, 0);
        var endB = task(1, 90, 45_100, 0);
        var pair = List.of(List.of(a, b), List.of(endA, endB));
        assertEquals(1500, OnlineWallThroughput.from(pair).orElseThrow()
                .getForecastRecordsPerSecond());
        endA.setRecordsIn(100);
        endB.setRecordsIn(100);
        assertEquals(0, OnlineWallThroughput.from(pair).orElseThrow().getForecastRecordsPerSecond());
        endA.setObservedAtMillis(59_000);
        assertTrue(OnlineWallThroughput.from(pair).isEmpty());
        endA.setObservedAtMillis(61_000);
        endB.setCapacityBytes(4096);
        assertTrue(OnlineWallThroughput.from(pair).isEmpty());
    }

    private static CacheCostSample task(
            int subtask, int elapsedSeconds, long records, long busySeconds) {
        return new CacheCostSample(
                subtask, "attempt", subtask + 1, 1024, 1,
                0, 0, 0, 0, 0, 0, 0, 0, records, busySeconds * 1000,
                (elapsedSeconds + 1) * 1000, 3, 0, 0);
    }
}
