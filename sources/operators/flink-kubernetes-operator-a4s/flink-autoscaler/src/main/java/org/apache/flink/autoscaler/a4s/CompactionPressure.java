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

import org.apache.flink.autoscaler.metrics.CollectedMetrics;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.SortedMap;

/** Decision-visible RocksDB engine byte counters from the verified old task attempts. */
public final class CompactionPressure {
    private static final long WINDOW_MILLIS = 1_000L * OnlineWallThroughput.FORECAST_SECONDS;
    private static final long MIN_COVERAGE_MILLIS = 3 * WINDOW_MILLIS / 4;
    private static final long MAX_GAP_MILLIS = 20_000;
    private static final long MAX_AGE_MILLIS = 8_000;

    private CompactionPressure() {}

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Snapshot {
        private String jobId;
        private long runningGenerationMillis;
        private long sampledMillis;
        private long availableMillis;
        private String[] attemptsAndBackends;
        private long[] records;
        private long[] logicalWriteBytes;
        private long[] compactReadBytes;
        private long[] compactWriteBytes;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Observation {
        private long startMillis;
        private long endMillis;
        private long availableMillis;
        private double records;
        private double logicalWriteBytes;
        private double compactBytes;
        private double minWriteBytesPerRecord;
        private double maxWriteBytesPerRecord;

        public double amplification() {
            return compactBytes / logicalWriteBytes;
        }

        double writeBytesPerRecord() {
            return logicalWriteBytes / records;
        }

        boolean hasComparableWrites(Observation other, long minimumWrites) {
            return logicalWriteBytes >= minimumWrites && other.logicalWriteBytes >= minimumWrites
                    && minWriteBytesPerRecord <= other.writeBytesPerRecord()
                    && other.writeBytesPerRecord() <= maxWriteBytesPerRecord
                    && other.minWriteBytesPerRecord <= writeBytesPerRecord()
                    && writeBytesPerRecord() <= other.maxWriteBytesPerRecord;
        }
    }

    public static Optional<Observation> observe(SortedMap<Instant, CollectedMetrics> history,
            JobVertexID vertex, String job, long running, Instant issue) {
        var samples = new ArrayList<Snapshot>();
        history.tailMap(issue.minusMillis(WINDOW_MILLIS)).values().forEach(row -> {
            var map = row.getCompactionPressure();
            samples.add(map == null ? null : map.get(vertex));
        });
        return observe(samples, job, running, issue.toEpochMilli());
    }

    static Optional<Observation> observe(List<Snapshot> samples, String job, long running, long issue) {
        if (samples.isEmpty()) {
            return Optional.empty();
        }
        var latest = samples.get(samples.size() - 1);
        if (!valid(latest, job, running, issue) || issue - latest.sampledMillis > MAX_AGE_MILLIS) {
            return Optional.empty();
        }
        double minimum = Double.POSITIVE_INFINITY;
        double maximum = 0;
        double written = 0;
        double compacted = 0;
        double records = 0;
        int legs = 0;
        var after = latest;
        for (int i = samples.size() - 2; i >= 0; --i) {
            var before = samples.get(i);
            if (!valid(before, job, running, issue) || !Arrays.equals(before.attemptsAndBackends, after.attemptsAndBackends)
                    || before.sampledMillis >= after.sampledMillis || after.sampledMillis - before.sampledMillis > MAX_GAP_MILLIS) {
                break;
            }
            double recordDelta = difference(before.records, after.records);
            double writeDelta = difference(before.logicalWriteBytes, after.logicalWriteBytes);
            double compactDelta = difference(before.compactReadBytes, after.compactReadBytes)
                    + difference(before.compactWriteBytes, after.compactWriteBytes);
            if (!(recordDelta > 0 && writeDelta > 0 && compactDelta >= 0)) {
                break;
            }
            double ratio = writeDelta / recordDelta;
            minimum = Math.min(minimum, ratio);
            maximum = Math.max(maximum, ratio);
            records += recordDelta;
            written += writeDelta;
            compacted += compactDelta;
            after = before;
            ++legs;
        }
        return legs >= 3 && latest.sampledMillis - after.sampledMillis >= MIN_COVERAGE_MILLIS && compacted > 0
                ? Optional.of(new Observation(after.sampledMillis, latest.sampledMillis, latest.availableMillis,
                        records, written, compacted, minimum, maximum))
                : Optional.empty();
    }

    private static boolean valid(Snapshot sample, String job, long running, long issue) {
        if (sample == null || !job.equals(sample.jobId) || running != sample.runningGenerationMillis
                || sample.sampledMillis < Math.max(running, issue - WINDOW_MILLIS)
                || sample.sampledMillis > sample.availableMillis || sample.availableMillis > issue
                || sample.attemptsAndBackends == null || sample.attemptsAndBackends.length == 0) {
            return false;
        }
        int ranks = sample.attemptsAndBackends.length;
        return validCounter(sample.records, ranks) && validCounter(sample.logicalWriteBytes, ranks)
                && validCounter(sample.compactReadBytes, ranks) && validCounter(sample.compactWriteBytes, ranks);
    }

    private static boolean validCounter(long[] counter, int ranks) {
        return counter != null && counter.length == ranks && Arrays.stream(counter).allMatch(n -> n >= 0);
    }

    private static double difference(long[] before, long[] after) {
        double delta = 0;
        for (int i = 0; i < before.length; i++) {
            if (after[i] < before[i]) {
                return Double.NaN;
            }
            delta += after[i] - before[i];
        }
        return delta;
    }
}
