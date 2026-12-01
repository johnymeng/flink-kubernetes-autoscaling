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
    private static final long MIN_OBSERVED_SPAN_MILLIS = 20_000;
    private static final long MIN_INTERVAL_MILLIS = 5_000;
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

    /** Causal old arrival-rate witness. Cumulative counts never cross an attempt reset. */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ArrivalAnchor {
        private String jobId;
        private long runningGenerationMillis;
        private String[] sourceRanks;
        private long sampledMillis;
        private double arrivalRate;
    }

    @Value
    public static class Estimate {
        double availableRate;
        double arrivalRate;
        double pendingRecords;
        double inFlightRecords;
        double sourceChainInventoryRecords;
        long sampledMillis;
        long dataAgeMillis;
        long previousWindowMillis;
        long recentWindowMillis;
    }

    public enum Status {
        ELIGIBLE,
        ELIGIBLE_WITH_OLD_ARRIVAL,
        MISSING_SAMPLE,
        SAMPLE_AFTER_ISSUE,
        INVALID_SAMPLE,
        STALE_SAMPLE,
        ROSTER_CHANGED,
        SAMPLE_CLOCK_GAP,
        COUNTER_RESET,
        INSUFFICIENT_ACCOUNTING_WINDOWS,
        NEGATIVE_ARRIVALS,
        EDGE_RECORD_EXPANSION
    }

    @Value
    public static class ExpectedWork {
        double availableRate;
        double arrivalRate;
        double latestInFlightRecords;
        long observationIntervalMillis;
    }

    @Value
    @AllArgsConstructor
    public static class Assessment {
        Status status;
        Optional<Estimate> estimate;
        Optional<ExpectedWork> expectedWork;

        public Assessment(Status status, Optional<Estimate> estimate) {
            this(status, estimate, Optional.empty());
        }
    }

    public static Optional<Estimate> estimate(List<Snapshot> observations, long issueMillis) {
        return assess(observations, issueMillis).getEstimate();
    }

    /** Each retained input must have been fully available at issuance. */
    public static Assessment assess(List<Snapshot> observations, long issueMillis) {
        if (observations.isEmpty()) {
            return unavailable(Status.MISSING_SAMPLE);
        }
        var newest = observations.get(observations.size() - 1);
        var latestStatus = validity(newest, issueMillis);
        if (latestStatus != Status.ELIGIBLE) {
            return unavailable(latestStatus);
        }
        if (issueMillis - newest.sampledMillis > MAX_SAMPLE_AGE_MILLIS) {
            return unavailable(Status.STALE_SAMPLE);
        }
        if (!conservesSourceOutput(newest)) {
            return unavailable(Status.EDGE_RECORD_EXPANSION);
        }
        var stable = new ArrayList<Snapshot>();
        stable.add(newest);
        var boundary = Status.INSUFFICIENT_ACCOUNTING_WINDOWS;
        for (int i = observations.size() - 2; i >= 0; i--) {
            var sample = observations.get(i);
            var continuity = continuity(sample, stable.get(stable.size() - 1), issueMillis);
            if (continuity != Status.ELIGIBLE) {
                boundary = continuity;
                break;
            }
            if (newest.sampledMillis - sample.sampledMillis > 2 * MAX_INTERVAL_MILLIS) {
                break;
            }
            if (!conservesSourceOutput(sample)) {
                return unavailable(Status.EDGE_RECORD_EXPANSION);
            }
            stable.add(sample);
        }
        Estimate unevenCadence = null;
        for (int n = 1; n < stable.size(); n++) {
            var middle = stable.get(n);
            var recent = accounting(middle, newest);
            if (recent != Status.ELIGIBLE) {
                boundary = accountingFailure(boundary, recent);
                continue;
            }
            for (int m = n + 1; m < stable.size(); m++) {
                var oldest = stable.get(m);
                if (newest.sampledMillis - oldest.sampledMillis < MIN_OBSERVED_SPAN_MILLIS) {
                    continue;
                }
                var earlier = accounting(oldest, middle);
                if (earlier != Status.ELIGIBLE) {
                    boundary = accountingFailure(boundary, earlier);
                    continue;
                }
                double arrival = Math.max(arrivalRate(oldest, middle), arrivalRate(middle, newest));
                double inFlight = 0;
                for (int i = 0; i <= m; i++) {
                    var sample = stable.get(i);
                    double taskEdgeInventory = Math.max(0, sum(sample.emittedRecords) - sum(sample.receivedRecords));
                    inFlight = Math.max(inFlight, sourceChainInventory(sample) + taskEdgeInventory);
                }
                long age = issueMillis - newest.sampledMillis;
                double limit = arrival + (newest.pendingRecords + inFlight + arrival * age / 1000)
                        / OnlineWallThroughput.FORECAST_SECONDS;
                if (Double.isFinite(limit)) {
                    long previousWindow = middle.sampledMillis - oldest.sampledMillis;
                    long recentWindow = newest.sampledMillis - middle.sampledMillis;
                    var estimate = new Estimate(limit, arrival, newest.pendingRecords, inFlight,
                            sourceChainInventory(newest), newest.sampledMillis, age, previousWindow, recentWindow);
                    // Prefer two independently supported half-spans. Keep an uneven pair when
                    // it covers the full span and both legs can observe a fresh counter change.
                    if (Math.min(previousWindow, recentWindow) >= MIN_OBSERVED_SPAN_MILLIS / 2) {
                        return new Assessment(Status.ELIGIBLE, Optional.of(estimate));
                    }
                    if (unevenCadence == null || Math.min(previousWindow, recentWindow)
                            > Math.min(unevenCadence.previousWindowMillis, unevenCadence.recentWindowMillis)) {
                        unevenCadence = estimate;
                    }
                }
            }
        }
        return unevenCadence == null ? unavailable(boundary)
                : new Assessment(Status.ELIGIBLE, Optional.of(unevenCadence));
    }

    public static Optional<Estimate> estimate(SortedMap<Instant, CollectedMetrics> history,
            JobVertexID vertex, Instant issue) {
        return assess(history, vertex, issue).getEstimate();
    }

    public static Assessment assess(SortedMap<Instant, CollectedMetrics> history,
            JobVertexID vertex, Instant issue) {
        if (issue == null) {
            return unavailable(Status.MISSING_SAMPLE);
        }
        return assess(recentObservations(history, vertex, issue), issue.toEpochMilli());
    }

    public static Optional<ArrivalAnchor> arrivalAnchor(SortedMap<Instant, CollectedMetrics> history,
            JobVertexID vertex, Instant issue) {
        return arrivalAnchor(recentObservations(history, vertex, issue), issue.toEpochMilli());
    }

    static Optional<ArrivalAnchor> arrivalAnchor(List<Snapshot> observations, long issueMillis) {
        return assess(observations, issueMillis).getEstimate().flatMap(estimate -> {
            var sample = observations.get(observations.size() - 1);
            var sources = sourceRanks(sample);
            return sources.length == 0 ? Optional.empty() : Optional.of(new ArrivalAnchor(
                    sample.jobId, sample.runningGenerationMillis, sources, sample.sampledMillis, estimate.arrivalRate));
        });
    }

    /** Use an old rate only with a fresh, internally conserved interval on the replacement. */
    public static Assessment assessRecovery(SortedMap<Instant, CollectedMetrics> history,
            JobVertexID vertex, Instant issue, ArrivalAnchor anchor) {
        if (issue == null) {
            return unavailable(Status.MISSING_SAMPLE);
        }
        return assessRecovery(recentObservations(history, vertex, issue), issue.toEpochMilli(), anchor);
    }

    static Assessment assessRecovery(List<Snapshot> observations, long issueMillis, ArrivalAnchor anchor) {
        var ordinary = assess(observations, issueMillis);
        if (anchor == null || ordinary.getEstimate().isPresent()
                || (ordinary.status != Status.INSUFFICIENT_ACCOUNTING_WINDOWS && ordinary.status != Status.ROSTER_CHANGED
                    && ordinary.status != Status.MISSING_SAMPLE)
                || issueMillis - anchor.sampledMillis > 1_000L * OnlineWallThroughput.FORECAST_SECONDS
                || !Double.isFinite(anchor.arrivalRate) || anchor.arrivalRate < 0) {
            return ordinary;
        }
        if (observations.isEmpty()) {
            return ordinary;
        }
        var latest = observations.get(observations.size() - 1);
        if (validity(latest, issueMillis) != Status.ELIGIBLE || !conservesSourceOutput(latest)
                || issueMillis - latest.sampledMillis > MAX_SAMPLE_AGE_MILLIS
                || !latest.jobId.equals(anchor.jobId) || latest.runningGenerationMillis <= anchor.runningGenerationMillis
                || latest.runningGenerationMillis <= anchor.sampledMillis
                || anchor.sourceRanks == null || anchor.sourceRanks.length == 0
                || !Arrays.equals(anchor.sourceRanks, sourceRanks(latest))) {
            return ordinary;
        }
        double arrival = anchor.arrivalRate;
        double inFlight = inFlight(latest);
        long matchedDuration = 0;
        double expectedArrival = Double.NaN;
        long expectedInterval = 0;
        var after = latest;
        for (int i = observations.size() - 2; i >= 0; i--) {
            var before = observations.get(i);
            if (continuity(before, after, issueMillis) != Status.ELIGIBLE
                    || !conservesSourceOutput(before)
                    || latest.sampledMillis - before.sampledMillis > MAX_INTERVAL_MILLIS) {
                break;
            }
            after = before;
            if (accounting(before, latest) == Status.ELIGIBLE) {
                double observedArrival = arrivalRate(before, latest);
                if (matchedDuration == 0) {
                    // The freshest complete interval supplies the expected arrival rate.
                    // Earlier peaks still contribute to the separately reported ceiling.
                    expectedArrival = Math.max(anchor.arrivalRate, observedArrival);
                    expectedInterval = latest.sampledMillis - before.sampledMillis;
                }
                arrival = Math.max(arrival, observedArrival);
                inFlight = Math.max(inFlight, inFlight(before));
                matchedDuration = latest.sampledMillis - before.sampledMillis;
            }
        }
        if (matchedDuration == 0) {
            return ordinary;
        }
        long age = issueMillis - latest.sampledMillis;
        double available = arrival + (latest.pendingRecords + inFlight + arrival * age / 1000)
                / OnlineWallThroughput.FORECAST_SECONDS;
        double latestInFlight = inFlight(latest);
        double expected = expectedArrival + (latest.pendingRecords + latestInFlight + expectedArrival * age / 1000)
                / OnlineWallThroughput.FORECAST_SECONDS;
        return Double.isFinite(available)
                ? new Assessment(Status.ELIGIBLE_WITH_OLD_ARRIVAL, Optional.of(new Estimate(available, arrival,
                        latest.pendingRecords, inFlight, sourceChainInventory(latest), latest.sampledMillis,
                        age, 0, matchedDuration)), Optional.of(new ExpectedWork(Math.min(available, expected),
                        expectedArrival, latestInFlight, expectedInterval)))
                : ordinary;
    }

    private static List<Snapshot> recentObservations(SortedMap<Instant, CollectedMetrics> history,
            JobVertexID vertex, Instant issue) {
        return history.tailMap(issue.minusMillis(2 * MAX_INTERVAL_MILLIS + MAX_SAMPLE_AGE_MILLIS))
                .values().stream().map(CollectedMetrics::getSourceSupply)
                .map(supply -> supply == null ? null : supply.get(vertex)).collect(Collectors.toList());
    }

    /** Longest directly observed interval with a positive conservative external queue bound. */
    public static long observedBacklogMillis(SortedMap<Instant, CollectedMetrics> history,
            JobVertexID vertex, String job, long generation, long from, long to, Instant issue) {
        var frames = history.tailMap(Instant.ofEpochMilli(from - MAX_SAMPLE_AGE_MILLIS));
        long longest = 0;
        long covered = 0;
        Snapshot previous = null;
        for (var frame : frames.values()) {
            var map = frame.getSourceSupply();
            var current = map == null ? null : map.get(vertex);
            if (validity(current, issue.toEpochMilli()) != Status.ELIGIBLE || !job.equals(current.jobId)
                    || generation != current.runningGenerationMillis || !conservesSourceOutput(current)) {
                previous = null;
                covered = 0;
                continue;
            }
            if (previous != null && continuity(previous, current, issue.toEpochMilli()) == Status.ELIGIBLE
                    && previous.pendingRecords > producedRecords(previous, current)) {
                covered += Math.max(0, Math.min(to, current.sampledMillis) - Math.max(from, previous.sampledMillis));
                longest = Math.max(longest, covered);
            } else {
                covered = 0;
            }
            previous = current;
        }
        return longest;
    }

    private static String[] sourceRanks(Snapshot sample) {
        var ranks = new String[sample.sourceRecords.length];
        for (int i = 0; i < ranks.length; i++) {
            String[] attempt = sample.roster[i].split(":", 3);
            if (attempt.length != 3 || attempt[0].isEmpty() || attempt[1].isEmpty()) {
                return new String[0];
            }
            ranks[i] = attempt[0] + ":" + attempt[1];
        }
        return ranks;
    }

    private static Assessment unavailable(Status status) {
        return new Assessment(status, Optional.empty());
    }

    private static Status accountingFailure(Status boundary, Status interval) {
        return interval == Status.INSUFFICIENT_ACCOUNTING_WINDOWS ? boundary : interval;
    }

    private static Status validity(Snapshot sample, long issueMillis) {
        if (sample == null) {
            return Status.MISSING_SAMPLE;
        }
        if (sample.availableMillis > issueMillis) {
            return Status.SAMPLE_AFTER_ISSUE;
        }
        boolean valid = sample.jobId != null && sample.sampledMillis >= sample.runningGenerationMillis
                && sample.sampledMillis <= sample.availableMillis
                && sample.roster != null && sample.sourceRecords != null && sample.emittedRecords != null
                && sample.receivedRecords != null && sample.sourceRecords.length == sample.emittedRecords.length
                && sample.sourceRecords.length > 0 && sample.receivedRecords.length > 0
                && sample.roster.length == sample.sourceRecords.length + sample.receivedRecords.length
                && Arrays.stream(sample.sourceRecords).allMatch(n -> n >= 0)
                && Arrays.stream(sample.emittedRecords).allMatch(n -> n >= 0)
                && Arrays.stream(sample.receivedRecords).allMatch(n -> n >= 0)
                && Double.isFinite(sample.pendingRecords) && sample.pendingRecords >= 0;
        return valid ? Status.ELIGIBLE : Status.INVALID_SAMPLE;
    }

    private static Status continuity(Snapshot before, Snapshot after, long issueMillis) {
        var valid = validity(before, issueMillis);
        if (valid != Status.ELIGIBLE) {
            return valid;
        }
        if (!before.jobId.equals(after.jobId) || before.runningGenerationMillis != after.runningGenerationMillis
                || !Arrays.equals(before.roster, after.roster)) {
            return Status.ROSTER_CHANGED;
        }
        // Reconciliation may take longer than latest-sample freshness. A pair can still
        // account for the whole interval as long as its length fits an accounting window.
        long elapsed = after.sampledMillis - before.sampledMillis;
        if (elapsed <= 0 || elapsed > MAX_INTERVAL_MILLIS) {
            return Status.SAMPLE_CLOCK_GAP;
        }
        if (!monotone(before.sourceRecords, after.sourceRecords)
                || !monotone(before.emittedRecords, after.emittedRecords)
                || !monotone(before.receivedRecords, after.receivedRecords)) {
            return Status.COUNTER_RESET;
        }
        return Status.ELIGIBLE;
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

    private static Status accounting(Snapshot before, Snapshot after) {
        long elapsed = after.sampledMillis - before.sampledMillis;
        if (elapsed < MIN_INTERVAL_MILLIS || elapsed > MAX_INTERVAL_MILLIS) {
            return Status.INSUFFICIENT_ACCOUNTING_WINDOWS;
        }
        if (arrivalRate(before, after) < 0) {
            return Status.NEGATIVE_ARRIVALS;
        }
        return Status.ELIGIBLE;
    }

    // Both counters start at zero on the same verified source attempt. An interval can
    // deliver previously produced records, but cumulative edge output cannot exceed
    // production without expansion or an unverified observation order.
    private static boolean conservesSourceOutput(Snapshot sample) {
        for (int i = 0; i < sample.sourceRecords.length; i++) {
            if (sample.emittedRecords[i] > sample.sourceRecords[i]) {
                return false;
            }
        }
        return true;
    }

    private static double sourceChainInventory(Snapshot sample) {
        double inventory = 0;
        for (int i = 0; i < sample.sourceRecords.length; i++) {
            inventory += sample.sourceRecords[i] - sample.emittedRecords[i];
        }
        return inventory;
    }

    private static double inFlight(Snapshot sample) {
        return sourceChainInventory(sample) + Math.max(0, sum(sample.emittedRecords) - sum(sample.receivedRecords));
    }

    private static double arrivalRate(Snapshot before, Snapshot after) {
        return (producedRecords(before, after) + after.pendingRecords - before.pendingRecords)
                * 1000 / (after.sampledMillis - before.sampledMillis);
    }

    private static double producedRecords(Snapshot before, Snapshot after) {
        double produced = 0;
        for (int i = 0; i < before.sourceRecords.length; i++) {
            produced += after.sourceRecords[i] - before.sourceRecords[i];
        }
        return produced;
    }

    private static double sum(long[] values) {
        return Arrays.stream(values).asDoubleStream().sum();
    }
}
