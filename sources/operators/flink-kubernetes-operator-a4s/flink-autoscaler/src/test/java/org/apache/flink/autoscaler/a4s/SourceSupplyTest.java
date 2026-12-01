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

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SourceSupplyTest {
    @Test
    void accountsForArrivalsPendingAndInFlightWorkOnOneAttemptRoster() {
        var observations = trajectory();
        var estimate = SourceSupply.estimate(observations, 122_000L).orElseThrow();
        assertEquals(12_000, estimate.getArrivalRate());
        assertEquals(0, estimate.getPendingRecords());
        assertEquals(10_000, estimate.getInFlightRecords());
        assertEquals(12_000 + 34_000.0 / 60, estimate.getAvailableRate(), 0.001);
    }

    @Test
    void rejectsMissingStaleFutureAndIncomparableSourceCounters() {
        assertEquals(SourceSupply.Status.MISSING_SAMPLE,
                SourceSupply.assess(List.of(), 122_000L).getStatus());
        assertEquals(SourceSupply.Status.STALE_SAMPLE,
                SourceSupply.assess(trajectory(), 129_000L).getStatus());
        assertEquals(SourceSupply.Status.SAMPLE_AFTER_ISSUE,
                SourceSupply.assess(trajectory(), 119_999L).getStatus());

        var partial = trajectory();
        partial.get(4).setSourceRecords(new long[0]);
        assertEquals(SourceSupply.Status.INVALID_SAMPLE,
                SourceSupply.assess(partial, 122_000L).getStatus());

        var restarted = trajectory();
        restarted.get(2).getRoster()[0] = "other-attempt";
        assertEquals(SourceSupply.Status.ROSTER_CHANGED,
                SourceSupply.assess(restarted, 122_000L).getStatus());

        var gap = trajectory();
        gap.get(4).setSampledMillis(136_000L);
        gap.get(4).setAvailableMillis(136_000L);
        assertEquals(SourceSupply.Status.SAMPLE_CLOCK_GAP,
                SourceSupply.assess(gap, 136_500L).getStatus());

        var expanded = trajectory();
        expanded.get(4).getEmittedRecords()[0] += 6;
        assertEquals(SourceSupply.Status.EDGE_RECORD_EXPANSION,
                SourceSupply.assess(expanded, 122_000L).getStatus());

        var counterReset = trajectory();
        counterReset.get(4).getReceivedRecords()[0] = 0;
        assertEquals(SourceSupply.Status.COUNTER_RESET,
                SourceSupply.assess(counterReset, 122_000L).getStatus());

        var missing = trajectory();
        missing.set(3, null);
        assertEquals(SourceSupply.Status.MISSING_SAMPLE,
                SourceSupply.assess(missing, 122_000L).getStatus());
    }

    @Test
    void estimatesFromFreshEndpointsDespiteAnUnevenReconcileCadence() {
        var slow = new ArrayList<SourceSupply.Snapshot>();
        for (long elapsed : new long[]{0, 11, 24}) {
            long sampled = 100_000 + elapsed * 1_000;
            long emitted = 10_000 + elapsed * 30_000;
            slow.add(new SourceSupply.Snapshot("job", 95_000, sampled, sampled + 30,
                    new String[]{"source-attempt", "receiver-attempt"}, new long[]{emitted + (elapsed == 24 ? 0 : 1)},
                    new long[]{emitted}, new long[]{emitted - 10_000}, (24 - elapsed) * 18_000));
        }
        var estimate = SourceSupply.estimate(slow, 125_000L).orElseThrow();
        assertEquals(12_000, estimate.getArrivalRate());
        assertEquals(12_000 + 22_001.0 / 60, estimate.getAvailableRate(), 0.001);
    }

    @Test
    void usesUnevenIntervalsOnlyWithSufficientOverallAndPerIntervalSupport() {
        var enough = trajectoryAt(0, 14_000, 23_000);
        var estimate = SourceSupply.estimate(enough, 124_000L).orElseThrow();
        assertEquals(14_000, estimate.getPreviousWindowMillis());
        assertEquals(9_000, estimate.getRecentWindowMillis());
        assertEquals(12_000, estimate.getArrivalRate());

        assertEquals(SourceSupply.Status.INSUFFICIENT_ACCOUNTING_WINDOWS,
                SourceSupply.assess(trajectoryAt(0, 11_000, 19_000), 120_000L).getStatus());
        assertEquals(SourceSupply.Status.INSUFFICIENT_ACCOUNTING_WINDOWS,
                SourceSupply.assess(trajectoryAt(0, 18_000, 22_000), 123_000L).getStatus());

        var balanced = SourceSupply.estimate(trajectoryAt(0, 8_000, 13_000, 20_000, 24_000), 125_000L)
                .orElseThrow();
        assertEquals(13_000, balanced.getPreviousWindowMillis());
        assertEquals(11_000, balanced.getRecentWindowMillis());
    }

    @Test
    void accountsForSourceChainInventoryWhenTheEdgeDeliversEarlierProduction() {
        var observations = trajectoryAt(0, 12_000, 22_000);
        observations.get(0).getSourceRecords()[0] += 5;
        observations.get(1).getSourceRecords()[0] += 3;
        observations.get(2).getSourceRecords()[0] += 1;

        var estimate = SourceSupply.estimate(observations, 123_000L).orElseThrow();
        assertEquals(1, estimate.getSourceChainInventoryRecords());
        assertEquals(12_005, estimate.getInFlightRecords());
        assertEquals(11_999.83333333, estimate.getArrivalRate(), 1e-6);

        observations.get(1).getEmittedRecords()[0] += 4;
        assertEquals(SourceSupply.Status.EDGE_RECORD_EXPANSION,
                SourceSupply.assess(observations, 123_000L).getStatus());
    }

    @Test
    void carriesOnlyTheOldArrivalRateOntoAConservedReplacementInterval() {
        var before = trajectoryAt(0, 12_000, 22_000);
        before.forEach(s -> s.getRoster()[0] = "source:0:old-attempt");
        var anchor = SourceSupply.arrivalAnchor(before, 123_000).orElseThrow();

        var later = trajectoryAt(0, 10_000);
        for (var sample : later) {
            sample.setSampledMillis(sample.getSampledMillis() + 40_000);
            sample.setAvailableMillis(sample.getAvailableMillis() + 40_000);
            sample.setRunningGenerationMillis(139_000);
            sample.getRoster()[0] = "source:0:new-attempt";
        }
        var first = later.get(0);
        var latest = later.get(1);
        first.setSourceRecords(new long[]{1_100});
        first.setEmittedRecords(new long[]{1_000});
        first.setReceivedRecords(new long[]{500});
        first.setPendingRecords(0);
        latest.setSourceRecords(new long[]{16_100});
        latest.setEmittedRecords(new long[]{16_000});
        latest.setReceivedRecords(new long[]{15_500});
        latest.setPendingRecords(100);
        var status = SourceSupply.assessRecovery(later, 151_000, anchor);
        assertEquals(SourceSupply.Status.ELIGIBLE_WITH_OLD_ARRIVAL, status.getStatus());
        var estimate = status.getEstimate().orElseThrow();
        assertEquals(estimate.getAvailableRate(), status.getExpectedWork().orElseThrow().getAvailableRate(), 1e-6);
        assertEquals(12_000, estimate.getArrivalRate());
        assertEquals(600, estimate.getInFlightRecords());
        assertEquals(12_000 + 12_700.0 / 60, estimate.getAvailableRate(), 1e-6);

        latest.setPendingRecords(180_000);
        assertEquals(19_500, SourceSupply.assessRecovery(later, 151_000, anchor)
                .getEstimate().orElseThrow().getArrivalRate());

        latest.getRoster()[0] = "anotherSource:0:new-attempt";
        assertEquals(SourceSupply.Status.ROSTER_CHANGED,
                SourceSupply.assessRecovery(later, 151_000, anchor).getStatus());
        latest.getRoster()[0] = "source:0:new-attempt";

        anchor.setSampledMillis(80_000);
        assertEquals(SourceSupply.Status.INSUFFICIENT_ACCOUNTING_WINDOWS,
                SourceSupply.assessRecovery(later, 151_000, anchor).getStatus());
    }

    @Test
    void usesFreshArrivalsAndCurrentInventoryForThePointAndRetainsTheUpperWitness() {
        var old = trajectoryAt(0, 12_000, 22_000);
        old.forEach(s -> s.getRoster()[0] = "source:0:old-attempt");
        var anchor = SourceSupply.arrivalAnchor(old, 123_000).orElseThrow();
        var first = bridgeSnapshot(140_000, 100_000, 99_700, 60_000);
        var previous = bridgeSnapshot(149_000, 298_000, 297_900, 288_500);
        var newest = bridgeSnapshot(155_000, 328_000, 327_900, 325_000);
        var samples = List.of(first, previous, newest);
        var fall = SourceSupply.assessRecovery(samples, 156_000, anchor);
        var upper = fall.getEstimate().orElseThrow();
        var point = fall.getExpectedWork().orElseThrow();
        assertEquals(SourceSupply.Status.ELIGIBLE_WITH_OLD_ARRIVAL, fall.getStatus());
        assertEquals(15_200, upper.getArrivalRate());
        assertEquals(40_000, upper.getInFlightRecords());
        assertEquals(12_000, point.getArrivalRate());
        assertEquals(3_000, point.getLatestInFlightRecords());
        assertEquals(6_000, point.getObservationIntervalMillis());
        assertEquals(12_250, point.getAvailableRate(), 1e-9);
        assertTrue(upper.getAvailableRate() > point.getAvailableRate());

        var newIngress = bridgeSnapshot(155_000, 418_000, 417_900, 325_000);
        var rising = SourceSupply.assessRecovery(List.of(first, previous, newIngress), 156_000, anchor);
        assertEquals(20_000, rising.getExpectedWork().orElseThrow().getArrivalRate());
        assertTrue(rising.getExpectedWork().orElseThrow().getAvailableRate() > point.getAvailableRate());

        var normal = trajectoryAt(0, 12_000, 23_000);
        assertTrue(SourceSupply.assessRecovery(normal, 124_000, anchor).getExpectedWork().isEmpty());
        var missing = new ArrayList<>(samples);
        missing.set(1, null);
        assertTrue(SourceSupply.assessRecovery(missing, 156_000, anchor).getExpectedWork().isEmpty());
        var restarted = bridgeSnapshot(155_000, 328_000, 327_900, 325_000);
        restarted.setRunningGenerationMillis(151_000);
        assertTrue(SourceSupply.assessRecovery(List.of(first, previous, restarted), 156_000, anchor)
                .getExpectedWork().isEmpty());
        var regressed = bridgeSnapshot(155_000, 50, 50, 5);
        assertTrue(SourceSupply.assessRecovery(List.of(first, previous, regressed), 156_000, anchor)
                .getExpectedWork().isEmpty());
        var expansion = bridgeSnapshot(155_000, 328_000, 328_001, 325_000);
        assertEquals(SourceSupply.Status.EDGE_RECORD_EXPANSION,
                SourceSupply.assessRecovery(List.of(first, previous, expansion), 156_000, anchor).getStatus());
    }

    private static SourceSupply.Snapshot bridgeSnapshot(long at, long source, long edge, long received) {
        return new SourceSupply.Snapshot("job", 139_000, at, at + 50,
                new String[]{"source:0:new-attempt", "receiver:new-attempt"},
                new long[]{source}, new long[]{edge}, new long[]{received}, 0);
    }

    private static List<SourceSupply.Snapshot> trajectoryAt(long... offsets) {
        var observations = new ArrayList<SourceSupply.Snapshot>();
        for (long offset : offsets) {
            long sampled = 100_000 + offset;
            long emitted = 15_000 + offset * 12;
            observations.add(new SourceSupply.Snapshot("job", 95_000, sampled, sampled + 30,
                    new String[]{"source-attempt", "receiver-attempt"}, new long[]{emitted},
                    new long[]{emitted}, new long[]{emitted - 12_000}, 0));
        }
        return observations;
    }

    private static List<SourceSupply.Snapshot> trajectory() {
        var observations = new ArrayList<SourceSupply.Snapshot>();
        for (long elapsed = 0; elapsed <= 20; elapsed += 5) {
            long sampled = 100_000 + elapsed * 1000;
            long emitted = 10_000 + elapsed * 30_000;
            observations.add(new SourceSupply.Snapshot("job", 95_000, sampled, sampled + 30,
                    new String[]{"source-attempt", "receiver-attempt"}, new long[]{emitted},
                    new long[]{emitted}, new long[]{emitted - 10_000}, 360_000 - elapsed * 18_000));
        }
        return observations;
    }
}
