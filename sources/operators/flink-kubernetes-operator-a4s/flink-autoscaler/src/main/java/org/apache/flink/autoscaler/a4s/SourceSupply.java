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
import lombok.Value;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.SortedMap;
import java.util.stream.Collectors;

/** Estimates how many records can reach a vertex from directly connected sources. */
public final class SourceSupply {
    private static final long MAX_SAMPLE_AGE_MILLIS = 8_000;
    private static final long MIN_INTERVAL_MILLIS = 10_000;
    private static final long MAX_INTERVAL_MILLIS = 20_000;

    private SourceSupply() {}

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Snapshot {
        private String jobId;
        private long runningGenerationMillis;
        private long sampledMillis;
        private long availableMillis;
        private String[] roster;
        private long[] sourceRecords;
        private long[] emittedRecords;
        private long[] receivedRecords;
        private double pendingRecords;
    }

    @Value
    public static class Estimate {
        double availableRate;
        double arrivalRate;
        double pendingRecords;
        double inFlightRecords;
        long sampledMillis;
        long dataAgeMillis;
    }

    /** Each retained input must have been fully available at issuance. */
    public static Optional<Estimate> estimate(List<Snapshot> observations, long issueMillis) {
        if (observations.isEmpty()) {
            return Optional.empty();
        }
        var newest = observations.get(observations.size() - 1);
        if (!valid(newest, issueMillis) || issueMillis - newest.sampledMillis > MAX_SAMPLE_AGE_MILLIS) {
            return Optional.empty();
        }
        var stable = new ArrayList<Snapshot>();
        stable.add(newest);
        for (int i = observations.size() - 2; i >= 0; i--) {
            var sample = observations.get(i);
            if (!continues(sample, stable.get(stable.size() - 1), issueMillis)
                    || newest.sampledMillis - sample.sampledMillis > 2 * MAX_INTERVAL_MILLIS) {
                break;
            }
            stable.add(sample);
        }
        for (int n = 1; n < stable.size(); n++) {
            var middle = stable.get(n);
            if (!validInterval(middle, newest)) {
                continue;
            }
            for (int m = n + 1; m < stable.size(); m++) {
                var oldest = stable.get(m);
                if (!validInterval(oldest, middle)) {
                    continue;
                }
                double arrival = Math.max(arrivalRate(oldest, middle), arrivalRate(middle, newest));
                double inFlight = 0;
                for (int i = 0; i <= m; i++) {
                    var sample = stable.get(i);
                    inFlight = Math.max(inFlight, sum(sample.emittedRecords) - sum(sample.receivedRecords));
                }
                long age = issueMillis - newest.sampledMillis;
                double limit = arrival + (newest.pendingRecords + inFlight + arrival * age / 1000)
                        / OnlineWallThroughput.FORECAST_SECONDS;
                if (Double.isFinite(limit)) {
                    return Optional.of(new Estimate(limit, arrival, newest.pendingRecords, inFlight,
                            newest.sampledMillis, age));
                }
            }
        }
        return Optional.empty();
    }

    public static Optional<Estimate> estimate(SortedMap<Instant, CollectedMetrics> history,
            JobVertexID vertex, Instant issue) {
        if (issue == null) {
            return Optional.empty();
        }
        var observations = history.tailMap(issue.minusMillis(2 * MAX_INTERVAL_MILLIS + MAX_SAMPLE_AGE_MILLIS))
                .values().stream().map(CollectedMetrics::getSourceSupply)
                .map(supply -> supply == null ? null : supply.get(vertex)).collect(Collectors.toList());
        return estimate(observations, issue.toEpochMilli());
    }

    private static boolean valid(Snapshot sample, long issueMillis) {
        return sample != null && sample.jobId != null && sample.sampledMillis >= sample.runningGenerationMillis
                && sample.sampledMillis <= sample.availableMillis && sample.availableMillis <= issueMillis
                && sample.roster != null && sample.sourceRecords != null && sample.emittedRecords != null
                && sample.receivedRecords != null && sample.sourceRecords.length == sample.emittedRecords.length
                && sample.sourceRecords.length > 0 && sample.receivedRecords.length > 0
                && sample.roster.length == sample.sourceRecords.length + sample.receivedRecords.length
                && Arrays.stream(sample.sourceRecords).allMatch(n -> n >= 0)
                && Arrays.stream(sample.emittedRecords).allMatch(n -> n >= 0)
                && Arrays.stream(sample.receivedRecords).allMatch(n -> n >= 0)
                && Double.isFinite(sample.pendingRecords) && sample.pendingRecords >= 0;
    }

    private static boolean continues(Snapshot before, Snapshot after, long issueMillis) {
        return valid(before, issueMillis) && before.jobId.equals(after.jobId)
                && before.runningGenerationMillis == after.runningGenerationMillis
                && Arrays.equals(before.roster, after.roster)
                && after.sampledMillis - before.sampledMillis > 0
                && after.sampledMillis - before.sampledMillis <= MAX_SAMPLE_AGE_MILLIS
                && monotone(before.sourceRecords, after.sourceRecords)
                && monotone(before.emittedRecords, after.emittedRecords)
                && monotone(before.receivedRecords, after.receivedRecords);
    }

    private static boolean monotone(long[] before, long[] after) {
        if (before.length != after.length) {
            return false;
        }
        for (int i = 0; i < before.length; i++) {
            if (before[i] > after[i]) {
                return false;
            }
        }
        return true;
    }

    private static boolean validInterval(Snapshot before, Snapshot after) {
        long elapsed = after.sampledMillis - before.sampledMillis;
        if (elapsed < MIN_INTERVAL_MILLIS || elapsed > MAX_INTERVAL_MILLIS || arrivalRate(before, after) < 0) {
            return false;
        }
        // The source operator that reports pending work must account for all records emitted
        // onto the edge. A chained mapping that expands the stream invalidates the bound.
        for (int i = 0; i < before.emittedRecords.length; i++) {
            long emitted = after.emittedRecords[i] - before.emittedRecords[i];
            long source = after.sourceRecords[i] - before.sourceRecords[i];
            if (emitted > source) {
                return false;
            }
        }
        return true;
    }

    private static double arrivalRate(Snapshot before, Snapshot after) {
        return (sum(after.sourceRecords) - sum(before.sourceRecords)
                        + after.pendingRecords - before.pendingRecords)
                * 1000 / (after.sampledMillis - before.sampledMillis);
    }

    private static double sum(long[] values) {
        return Arrays.stream(values).asDoubleStream().sum();
    }
}
