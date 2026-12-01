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

class CompactionPressureTest {
    @Test
    void retainsOnlyCurrentContiguousDatabaseDeltas() {
        var snapshots = samples();
        var observed = CompactionPressure.observe(snapshots, "job", 40_000, 103_000).orElseThrow();
        assertEquals(5.0, observed.amplification());
        assertEquals(600_000, observed.getLogicalWriteBytes());
        assertEquals(3_000_000, observed.getCompactBytes());
        assertEquals(6_000, observed.getRecords());
        assertEquals(100, observed.getMinWriteBytesPerRecord());
        assertEquals(100_100, observed.getAvailableMillis());

        snapshots.get(4).setAvailableMillis(103_001);
        assertTrue(CompactionPressure.observe(snapshots, "job", 40_000, 103_000).isEmpty());
        assertTrue(CompactionPressure.observe(samples(), "other-job", 40_000, 103_000).isEmpty());
        assertTrue(CompactionPressure.observe(samples(), "job", 40_001, 103_000).isEmpty());
        assertTrue(CompactionPressure.observe(samples(), "job", 40_000, 108_001).isEmpty());
    }

    @Test
    void rejectsCountersThatResetOrChangeBackend() {
        var reset = samples();
        reset.get(3).getCompactReadBytes()[0] = 0;
        assertTrue(CompactionPressure.observe(reset, "job", 40_000, 103_000).isEmpty());

        var backend = samples();
        backend.get(3).getAttemptsAndBackends()[0] = "rank0:other";
        assertTrue(CompactionPressure.observe(backend, "job", 40_000, 103_000).isEmpty());

        var written = samples();
        written.get(4).getLogicalWriteBytes()[0] = written.get(3).getLogicalWriteBytes()[0];
        assertTrue(CompactionPressure.observe(written, "job", 40_000, 103_000).isEmpty());
    }

    private static List<CompactionPressure.Snapshot> samples() {
        var snapshots = new ArrayList<CompactionPressure.Snapshot>();
        for (int i = 0; i < 5; i++) {
            long at = 52_000 + i * 12_000;
            snapshots.add(new CompactionPressure.Snapshot("job", 40_000, at, at + 100,
                    new String[]{"rank0:backend"}, new long[]{1_500L * i}, new long[]{150_000L * i},
                    new long[]{500_000L * i}, new long[]{250_000L * i}));
        }
        return snapshots;
    }
}
