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
        assertTrue(SourceSupply.estimate(List.of(), 122_000L).isEmpty());
        assertTrue(SourceSupply.estimate(trajectory(), 129_000L).isEmpty());
        assertTrue(SourceSupply.estimate(trajectory(), 119_999L).isEmpty());

        var partial = trajectory();
        partial.get(4).setSourceRecords(new long[0]);
        assertTrue(SourceSupply.estimate(partial, 122_000L).isEmpty());

        var restarted = trajectory();
        restarted.get(2).getRoster()[0] = "other-attempt";
        assertTrue(SourceSupply.estimate(restarted, 122_000L).isEmpty());

        var gap = trajectory();
        gap.remove(3);
        assertTrue(SourceSupply.estimate(gap, 122_000L).isEmpty());

        var expanded = trajectory();
        expanded.get(4).getEmittedRecords()[0] += 1;
        assertTrue(SourceSupply.estimate(expanded, 122_000L).isEmpty());

        var counterReset = trajectory();
        counterReset.get(4).getReceivedRecords()[0] = 0;
        assertTrue(SourceSupply.estimate(counterReset, 122_000L).isEmpty());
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
