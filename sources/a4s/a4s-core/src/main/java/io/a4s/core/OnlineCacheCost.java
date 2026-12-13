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

package io.a4s.core;

import io.a4s.api.CacheTimingSample;
import io.a4s.api.CacheTimingWindow;

import java.util.List;
import java.util.Optional;

/** Fits a per-record cache cost from a completed observation window. */
public final class OnlineCacheCost {
    public static final long MIN_WINDOW_SECONDS = 60;
    public static final long MAX_WINDOW_SECONDS = 120;
    private static final int COMPACTION_TIMING_ABI = 3;
    private static final long MIN_TIMED_LOOKUPS_PER_CLASS = 64;
    private static final double MIN_COVERAGE = 0.90;
    // The histogram/ticker and resident-cache snapshots are separate native reads.
    private static final double MAX_COVERAGE = 1.02;

    public static final long MAX_AGE_MILLIS = 12_000;
    private static final long MAX_ENDPOINT_SKEW_MILLIS = 1_000;

    public final double baselineSecondsPerRecord;
    public final double missPenaltySecondsPerRecord;

    private OnlineCacheCost(double baselineSecondsPerRecord, double missPenaltySecondsPerRecord) {
        this.baselineSecondsPerRecord = baselineSecondsPerRecord;
        this.missPenaltySecondsPerRecord = missPenaltySecondsPerRecord;
    }

    public static Optional<OnlineCacheCost> fit(CacheTimingWindow window, long nowMillis) {
        if (window.start.size() != window.allocation.parallelism
                || window.end.size() != window.allocation.parallelism
                || window.allocation.cachePerTaskBytes == null
                || window.start.stream().anyMatch(sample ->
                        sample.capacityBytes != window.allocation.cachePerTaskBytes)) {
            return Optional.empty();
        }
        var startTimes = window.start.stream().mapToLong(sample -> sample.observedAtMillis).summaryStatistics();
        var endTimes = window.end.stream().mapToLong(sample -> sample.observedAtMillis).summaryStatistics();
        if (startTimes.getMin() <= 0 || endTimes.getMin() <= 0
                || endTimes.getMax() > nowMillis
                || nowMillis - endTimes.getMin() > MAX_AGE_MILLIS
                || startTimes.getMax() - startTimes.getMin() > MAX_ENDPOINT_SKEW_MILLIS
                || endTimes.getMax() - endTimes.getMin() > MAX_ENDPOINT_SKEW_MILLIS) {
            return Optional.empty();
        }
        return from(window.start, window.end);
    }

    /**
     * Both lists are ordered by subtask and contain all subtasks of one vertex. A single
     * unqualified subtask invalidates the estimate, since the MRC models the entire vertex.
     */
    private static Optional<OnlineCacheCost> from(
            List<CacheTimingSample> start, List<CacheTimingSample> end) {
        if (start.isEmpty() || start.size() != end.size()) {
            return Optional.empty();
        }

        double records = 0;
        double busySecondsAtZeroMisses = 0;
        double secondsAtFullMissRate = 0;
        for (int subtask = 0; subtask < end.size(); subtask++) {
            CacheTimingSample before = start.get(subtask);
            CacheTimingSample after = end.get(subtask);
            if (!sameCache(before, after, subtask) || !measuredWindow(before, after)) {
                return Optional.empty();
            }

            long recordsIn = after.recordsIn - before.recordsIn;
            double busySeconds = (after.busyMillis - before.busyMillis) / 1000;
            long lookups = after.lookups - before.lookups;
            long misses = after.misses - before.misses;
            if (misses <= 0 || misses >= lookups) {
                return Optional.empty();
            }
            long hits = lookups - misses;
            long compactionHits = after.compactionHits - before.compactionHits;
            long compactionMisses = after.compactionMisses - before.compactionMisses;
            if (compactionHits < 0
                    || compactionMisses < 0
                    || compactionHits > hits
                    || compactionMisses > misses) {
                return Optional.empty();
            }
            long foregroundHits = hits - compactionHits;
            long foregroundMisses = misses - compactionMisses;
            long coveredHits = after.coveredHits - before.coveredHits;
            long coveredMisses = after.coveredMisses - before.coveredMisses;
            long sampledHits = after.sampledHits - before.sampledHits;
            long sampledMisses = after.sampledMisses - before.sampledMisses;
            long hitNanos = after.hitNanos - before.hitNanos;
            long missNanos = after.missNanos - before.missNanos;

            if (recordsIn <= 0
                    || !positiveFinite(busySeconds)
                    || busySeconds > (after.observedAtMillis - before.observedAtMillis) / 1000.0 + 1
                    || !usableCoverage(coveredHits, foregroundHits)
                    || !usableCoverage(coveredMisses, foregroundMisses)
                    || sampledHits < MIN_TIMED_LOOKUPS_PER_CLASS
                    || sampledMisses < MIN_TIMED_LOOKUPS_PER_CLASS
                    || sampledHits > coveredHits
                    || sampledMisses > coveredMisses
                    || hitNanos <= 0
                    || missNanos <= 0) {
                return Optional.empty();
            }

            double extraSecondsPerMiss =
                    (missNanos / (double) sampledMisses - hitNanos / (double) sampledHits) / 1e9;
            if (!positiveFinite(extraSecondsPerMiss)) {
                return Optional.empty();
            }

            double baseline = busySeconds - extraSecondsPerMiss * foregroundMisses;
            if (!positiveFinite(baseline)) {
                return Optional.empty();
            }
            records += recordsIn;
            busySecondsAtZeroMisses += baseline;

            // QuickMRC predicts the fraction over all cache lookups. Estimate the cost
            // of that fraction using the observed foreground share of exact misses.
            double foregroundShare = foregroundMisses / (double) misses;
            secondsAtFullMissRate += extraSecondsPerMiss * foregroundShare * lookups;
        }

        double intercept = busySecondsAtZeroMisses / records;
        double slope = secondsAtFullMissRate / records;
        return positiveFinite(intercept) && positiveFinite(slope)
                ? Optional.of(new OnlineCacheCost(intercept, slope))
                : Optional.empty();
    }

    private static boolean sameCache(CacheTimingSample before, CacheTimingSample after, int subtask) {
        return before != null
                && after != null
                && before.subtask == subtask
                && after.subtask == subtask
                && before.attempt != null
                && !before.attempt.isEmpty()
                && before.attempt.equals(after.attempt)
                && before.cacheId > 0
                && before.cacheId == after.cacheId
                && before.capacityBytes > 0
                && before.capacityBytes == after.capacityBytes
                && before.cacheEpoch == after.cacheEpoch
                && before.timingAbi == after.timingAbi
                && validCounters(before)
                && validCounters(after);
    }

    private static boolean measuredWindow(CacheTimingSample before, CacheTimingSample after) {
        long elapsedMillis = after.observedAtMillis - before.observedAtMillis;
        return before.observedAtMillis > 0
                && after.observedAtMillis >= before.observedAtMillis
                && elapsedMillis >= MIN_WINDOW_SECONDS * 1000
                && elapsedMillis <= MAX_WINDOW_SECONDS * 1000;
    }

    private static boolean validCounters(CacheTimingSample sample) {
        int abi = sample.timingAbi;
        boolean validCompactionCounts =
                abi == COMPACTION_TIMING_ABI && sample.compactionHits >= 0 && sample.compactionMisses >= 0;
        return validCompactionCounts
                && sample.cacheEpoch >= 0
                && sample.lookups >= sample.misses
                && sample.misses >= 0
                && sample.coveredHits >= 0
                && sample.coveredMisses >= 0
                && sample.sampledHits >= 0
                && sample.sampledMisses >= 0
                && sample.hitNanos >= 0
                && sample.missNanos >= 0
                && sample.recordsIn >= 0
                && Double.isFinite(sample.busyMillis)
                && sample.busyMillis >= 0;
    }

    private static boolean usableCoverage(long covered, long total) {
        return total > 0
                && covered >= MIN_COVERAGE * total
                && covered <= MAX_COVERAGE * total;
    }

    private static boolean positiveFinite(double value) {
        return Double.isFinite(value) && value > 0;
    }
}
