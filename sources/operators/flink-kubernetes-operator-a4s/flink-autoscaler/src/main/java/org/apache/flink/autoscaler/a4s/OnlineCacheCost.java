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

import lombok.Value;
import lombok.AllArgsConstructor;

import java.util.List;
import java.util.Optional;

/** Fits a per-record cache cost from a completed observation window. */
@Value
@AllArgsConstructor
public class OnlineCacheCost {
    public static final long MIN_WINDOW_SECONDS = 60;
    public static final long MAX_WINDOW_SECONDS = 120;
    private static final int COMPACTION_TIMING_ABI = 3;
    private static final long MIN_TIMED_LOOKUPS_PER_CLASS = 64;
    private static final double MIN_COVERAGE = 0.90;
    // The histogram/ticker and resident-cache snapshots are separate native reads.
    private static final double MAX_COVERAGE = 1.02;

    double zeroMissSecondsPerRecord;
    double missPenaltySecondsPerRecord;
    double residentMissFraction;

    public OnlineCacheCost(double zeroMissSecondsPerRecord, double missPenaltySecondsPerRecord) {
        this(zeroMissSecondsPerRecord, missPenaltySecondsPerRecord, Double.NaN);
    }

    /**
     * Both lists are ordered by subtask and contain all subtasks of one vertex. A single
     * unqualified subtask invalidates the estimate, since the MRC models the entire vertex.
     */
    public static Optional<OnlineCacheCost> from(
            List<CacheCostSample> start, List<CacheCostSample> end) {
        return assess(start, end).getCost();
    }

    /** Reports a timing shortfall only after checking the entire cache roster and window. */
    public static Assessment assess(List<CacheCostSample> start, List<CacheCostSample> end) {
        if (start.isEmpty() || start.size() != end.size()) {
            return Assessment.UNAVAILABLE;
        }

        boolean timingSampleShortfall = false;
        double records = 0;
        double busy = 0;
        double foregroundMissSeconds = 0;
        double totalMisses = 0;
        double totalLookups = 0;
        for (int subtask = 0; subtask < end.size(); subtask++) {
            CacheCostSample before = start.get(subtask);
            CacheCostSample after = end.get(subtask);
            if (!sameCache(before, after, subtask) || !measuredWindow(before, after)) {
                return Assessment.UNAVAILABLE;
            }

            long recordsIn = after.getRecordsIn() - before.getRecordsIn();
            double busySeconds = (after.getBusyMillis() - before.getBusyMillis()) / 1000;
            long lookups = after.getLookups() - before.getLookups();
            long misses = after.getMisses() - before.getMisses();
            if (misses <= 0 || misses >= lookups) {
                return Assessment.UNAVAILABLE;
            }
            long hits = lookups - misses;
            long compactionHits = after.getCompactionHits() - before.getCompactionHits();
            long compactionMisses = after.getCompactionMisses() - before.getCompactionMisses();
            if (compactionHits < 0
                    || compactionMisses < 0
                    || compactionHits > hits
                    || compactionMisses > misses) {
                return Assessment.UNAVAILABLE;
            }
            long foregroundHits = hits - compactionHits;
            long foregroundMisses = misses - compactionMisses;
            long coveredHits = after.getCoveredHits() - before.getCoveredHits();
            long coveredMisses = after.getCoveredMisses() - before.getCoveredMisses();
            long sampledHits = after.getSampledHits() - before.getSampledHits();
            long sampledMisses = after.getSampledMisses() - before.getSampledMisses();
            long hitNanos = after.getHitNanos() - before.getHitNanos();
            long missNanos = after.getMissNanos() - before.getMissNanos();

            if (recordsIn <= 0
                    || !positiveFinite(busySeconds)
                    || !usableCoverage(coveredHits, foregroundHits)
                    || !usableCoverage(coveredMisses, foregroundMisses)
                    || !validTimingDeltas(sampledHits, coveredHits, hitNanos)
                    || !validTimingDeltas(sampledMisses, coveredMisses, missNanos)) {
                return Assessment.UNAVAILABLE;
            }
            if (sampledHits < MIN_TIMED_LOOKUPS_PER_CLASS
                    || sampledMisses < MIN_TIMED_LOOKUPS_PER_CLASS) {
                timingSampleShortfall = true;
                continue;
            }

            double extraSecondsPerMiss =
                    (missNanos / (double) sampledMisses - hitNanos / (double) sampledHits) / 1e9;
            if (!positiveFinite(extraSecondsPerMiss)) {
                return Assessment.UNAVAILABLE;
            }

            records += recordsIn;
            busy += busySeconds;
            foregroundMissSeconds += extraSecondsPerMiss * foregroundMisses;
            totalMisses += misses;
            totalLookups += lookups;
        }

        if (timingSampleShortfall) {
            return Assessment.INSUFFICIENT_TIMING_SAMPLES;
        }

        // QuickMRC uses the pooled lookup miss fraction. Preserve the measured busy
        // cost at that fraction even when subtasks have different miss costs and mixes.
        double intercept = (busy - foregroundMissSeconds) / records;
        double slope = (foregroundMissSeconds / records) / (totalMisses / totalLookups);
        return positiveFinite(intercept) && positiveFinite(slope)
                ? new Assessment(
                        Optional.of(new OnlineCacheCost(intercept, slope, totalMisses / totalLookups)),
                        false)
                : Assessment.UNAVAILABLE;
    }

    @Value
    public static class Assessment {
        public static final Assessment UNAVAILABLE = new Assessment(Optional.empty(), false);
        private static final Assessment INSUFFICIENT_TIMING_SAMPLES =
                new Assessment(Optional.empty(), true);

        Optional<OnlineCacheCost> cost;
        boolean timingSampleShortfall;
    }

    private static boolean validTimingDeltas(long sampled, long covered, long nanos) {
        return sampled >= 0 && sampled <= covered && (sampled == 0 ? nanos == 0 : nanos > 0);
    }

    private static boolean sameCache(CacheCostSample before, CacheCostSample after, int subtask) {
        return sameAllocation(before, after, subtask)
                && before.getTimingAbi() == after.getTimingAbi()
                && validCounters(before)
                && validCounters(after);
    }

    static boolean sameAllocation(CacheCostSample before, CacheCostSample after, int subtask) {
        return before != null
                && after != null
                && before.getSubtask() == subtask
                && after.getSubtask() == subtask
                && before.getAttempt() != null
                && !before.getAttempt().isEmpty()
                && before.getAttempt().equals(after.getAttempt())
                && before.getCacheId() > 0
                && before.getCacheId() == after.getCacheId()
                && before.getCapacityBytes() > 0
                && before.getCapacityBytes() == after.getCapacityBytes()
                && before.getCacheEpoch() >= 0
                && before.getCacheEpoch() == after.getCacheEpoch();
    }

    private static boolean measuredWindow(CacheCostSample before, CacheCostSample after) {
        long elapsedMillis = after.getObservedAtMillis() - before.getObservedAtMillis();
        return before.getObservedAtMillis() > 0
                && after.getObservedAtMillis() >= before.getObservedAtMillis()
                && elapsedMillis >= MIN_WINDOW_SECONDS * 1000
                && elapsedMillis <= MAX_WINDOW_SECONDS * 1000;
    }

    private static boolean validCounters(CacheCostSample sample) {
        int abi = sample.getTimingAbi();
        boolean validCompactionCounts =
                abi == COMPACTION_TIMING_ABI
                        ? sample.getCompactionHits() >= 0 && sample.getCompactionMisses() >= 0
                        : (abi == 0 || abi == 2)
                                && sample.getCompactionHits() == 0
                                && sample.getCompactionMisses() == 0;
        return validCompactionCounts
                && sample.getCacheEpoch() >= 0
                && sample.getLookups() >= sample.getMisses()
                && sample.getMisses() >= 0
                && sample.getCoveredHits() >= 0
                && sample.getCoveredMisses() >= 0
                && sample.getSampledHits() >= 0
                && sample.getSampledMisses() >= 0
                && sample.getHitNanos() >= 0
                && sample.getMissNanos() >= 0
                && sample.getRecordsIn() >= 0
                && Double.isFinite(sample.getBusyMillis())
                && sample.getBusyMillis() >= 0;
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
