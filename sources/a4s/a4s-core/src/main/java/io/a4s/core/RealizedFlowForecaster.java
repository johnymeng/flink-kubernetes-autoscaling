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

import java.util.ArrayDeque;
import java.util.Map;
import java.util.Optional;

/** Short-horizon delivered throughput at the observed allocation, for monitoring. */
public final class RealizedFlowForecaster {
    public static final String MODEL_VERSION = "a4s-realized-flow-v2";
    public static final String CHECKPOINT_MODEL_VERSION = "a4s-realized-flow-v3";
    public static final long CHECKPOINT_IDLE = -1;
    public static final long CHECKPOINT_UNKNOWN = -2;

    // A short horizon limits carryover from a restore catch-up burst into steady traffic.
    // Require several seconds of actual coverage to suppress single-sample jitter.
    private static final long HISTORY_MILLIS = 6_000;
    private static final long MIN_HISTORY_MILLIS = 5_000;
    private static final long MIN_PHASE_HISTORY_MILLIS = 2_000;
    private static final long MAX_SAMPLE_AGE_MILLIS = 4_000;
    private static final long MAX_SKEW_MILLIS = 1_000;
    private static final long MAX_DELTA_NANOS = 20_000_000_000L;
    private static final long OUTCOME_MILLIS = 1_000;
    private static final long MIN_OUTCOME_COVERAGE_MILLIS = 800;
    private static final long COMPARISON_HISTORY_MILLIS = 180_000;
    private static final int MIN_COMPARISONS = 4;
    private final ArrayDeque<Interval> intervals = new ArrayDeque<>();
    private final ArrayDeque<Comparison> pending = new ArrayDeque<>();
    private final ArrayDeque<Loss> losses = new ArrayDeque<>();
    private long lastComparedIssue = Long.MIN_VALUE;
    private String identity;
    private Map<Integer, Counter> previous = Map.of();
    private long previousCheckpoint = CHECKPOINT_UNKNOWN;
    private long lastReceiptMillis = Long.MIN_VALUE;

    public static final class Counter {
        public final long sequence;
        public final long wallMillis;
        public final long relativeNanos;
        public final long records;

        public Counter(long sequence, long wallMillis, long relativeNanos, long records) {
            if (sequence <= 0 || wallMillis <= 0 || records < 0) {
                throw new IllegalArgumentException("Invalid producer counter");
            }
            this.sequence = sequence;
            this.wallMillis = wallMillis;
            this.relativeNanos = relativeNanos;
            this.records = records;
        }
    }

    public static final class Estimate {
        public final double recordsPerSecond;
        public final double ordinaryRecordsPerSecond;
        public final long historyStartMillis;
        public final long historyEndMillis;
        public final long historyCoverageMillis;
        public final long inputReceivedMillis;

        private Estimate(double rate, double ordinary, long start, long end, long coverage, long received) {
            recordsPerSecond = rate;
            ordinaryRecordsPerSecond = ordinary;
            historyStartMillis = start;
            historyEndMillis = end;
            historyCoverageMillis = coverage;
            inputReceivedMillis = received;
        }
    }

    private static final class Interval {
        final long start;
        final long end;
        final double rate;
        final long checkpoint;

        Interval(long start, long end, double rate, long checkpoint) {
            this.start = start;
            this.end = end;
            this.rate = rate;
            this.checkpoint = checkpoint;
        }
    }

    private static final class Comparison {
        final long start;
        final long end;
        final double ordinary;
        final double candidate;
        long covered;
        double measured;

        Comparison(long issued, double ordinary, double candidate) {
            start = issued;
            end = issued + OUTCOME_MILLIS;
            this.ordinary = ordinary;
            this.candidate = candidate;
        }
    }

    private static final class Loss {
        final long measuredThrough;
        final double candidateMinusOrdinary;

        Loss(long measuredThrough, double candidateMinusOrdinary) {
            this.measuredThrough = measuredThrough;
            this.candidateMinusOrdinary = candidateMinusOrdinary;
        }
    }

    private void score(Interval interval) {
        while (!losses.isEmpty()
                && interval.end - losses.peekFirst().measuredThrough > COMPARISON_HISTORY_MILLIS) {
            losses.removeFirst();
        }
        var completed = pending.iterator();
        while (completed.hasNext()) {
            var comparison = completed.next();
            long overlap = Math.min(comparison.end, interval.end) - Math.max(comparison.start, interval.start);
            if (overlap > 0) {
                comparison.measured += interval.rate * overlap;
                comparison.covered += overlap;
            }
            if (comparison.end <= interval.end) {
                if (comparison.covered >= MIN_OUTCOME_COVERAGE_MILLIS) {
                    double observed = comparison.measured / comparison.covered;
                    losses.addLast(new Loss(comparison.end, Math.abs(observed - comparison.candidate)
                            - Math.abs(observed - comparison.ordinary)));
                }
                completed.remove();
            }
        }
    }

    public void reset() {
        identity = null;
        previous = Map.of();
        previousCheckpoint = CHECKPOINT_UNKNOWN;
        intervals.clear();
        pending.clear();
        losses.clear();
        lastComparedIssue = Long.MIN_VALUE;
        lastReceiptMillis = Long.MIN_VALUE;
    }

    /**
     * Observe one complete, confirmed allocation. Include task attempts and placement in
     * allocationIdentity. Timers are sampled by the producers and receipt is the observer's clock.
     */
    public void observe(
            String allocationIdentity, long receivedMillis, Map<Integer, Counter> counters) {
        observe(allocationIdentity, receivedMillis, counters, CHECKPOINT_UNKNOWN);
    }

    /** Observe counters together with the active checkpoint ID or an explicit idle/unknown state. */
    public void observe(String allocationIdentity, long receivedMillis, Map<Integer, Counter> counters,
            long checkpoint) {
        if (counters.isEmpty() || allocationIdentity == null) {
            reset();
            return;
        }
        if (!allocationIdentity.equals(identity) || !previous.keySet().equals(counters.keySet())) {
            reset();
            identity = allocationIdentity;
        }
        long earliest = Long.MAX_VALUE;
        long latest = Long.MIN_VALUE;
        for (var counter : counters.values()) {
            earliest = Math.min(earliest, counter.wallMillis);
            latest = Math.max(latest, counter.wallMillis);
        }
        if (latest > receivedMillis || latest - earliest > MAX_SKEW_MILLIS) {
            return;
        }
        if (previous.isEmpty()) {
            previous = Map.copyOf(counters);
            previousCheckpoint = checkpoint;
            return;
        }

        long start = Long.MIN_VALUE;
        double rate = 0;
        boolean invalid = false;
        for (var entry : counters.entrySet()) {
            var current = entry.getValue();
            var older = previous.get(entry.getKey());
            if (current.sequence <= older.sequence) {
                return; // Cached or partially refreshed gauges do not renew the estimate.
            }
            start = Math.max(start, older.wallMillis);
            long elapsed = current.relativeNanos - older.relativeNanos;
            long progress = current.records - older.records;
            if (elapsed <= 0 || elapsed > MAX_DELTA_NANOS || progress < 0) {
                invalid = true;
            } else {
                rate += 1_000_000_000.0 * progress / elapsed;
            }
        }
        if (invalid || start >= earliest) {
            reset();
            identity = allocationIdentity;
        } else {
            long cutoff = earliest - HISTORY_MILLIS;
            while (!intervals.isEmpty() && intervals.peekFirst().end <= cutoff) {
                intervals.removeFirst();
            }
            long stableCheckpoint = checkpoint == previousCheckpoint ? checkpoint : CHECKPOINT_UNKNOWN;
            var interval = new Interval(start, earliest, rate, stableCheckpoint);
            score(interval);
            intervals.addLast(interval);
            lastReceiptMillis = receivedMillis;
        }
        previous = Map.copyOf(counters);
        previousCheckpoint = checkpoint;
    }

    /** A phase change is informative only when the measured rate ranges separate. */
    private boolean distinctPriorPhase(long start, long phaseStart, double minimum, double maximum) {
        long coverage = 0;
        boolean below = true;
        boolean above = true;
        for (var interval : intervals) {
            if (interval.checkpoint == CHECKPOINT_UNKNOWN || interval.checkpoint == previousCheckpoint) {
                continue;
            }
            long duration = Math.min(phaseStart, interval.end) - Math.max(start, interval.start);
            if (duration > 0) {
                coverage += duration;
                below &= interval.rate < minimum;
                above &= interval.rate > maximum;
            }
        }
        return coverage >= MIN_PHASE_HISTORY_MILLIS && (below || above);
    }

    /** Estimate delivered records per second for the second immediately after issuance. */
    public Optional<Estimate> predict(long issuedMillis) {
        if (intervals.isEmpty() || issuedMillis < lastReceiptMillis
                || issuedMillis - intervals.peekLast().end > MAX_SAMPLE_AGE_MILLIS) {
            return Optional.empty();
        }
        long end = intervals.peekLast().end;
        long start = Math.max(intervals.peekFirst().start, end - HISTORY_MILLIS);
        long covered = 0;
        double weightedRate = 0;
        for (var interval : intervals) {
            long duration = interval.end - Math.max(start, interval.start);
            if (duration > 0) {
                covered += duration;
                weightedRate += duration * interval.rate;
            }
        }
        if (covered < MIN_HISTORY_MILLIS) {
            return Optional.empty();
        }
        double ordinary = weightedRate / covered;
        if (previousCheckpoint != CHECKPOINT_UNKNOWN) {
            long phaseStart = end;
            long phaseCoverage = 0;
            double phaseWeightedRate = 0;
            double phaseMinimum = Double.POSITIVE_INFINITY;
            double phaseMaximum = Double.NEGATIVE_INFINITY;
            var newestFirst = intervals.descendingIterator();
            while (newestFirst.hasNext()) {
                var interval = newestFirst.next();
                if (interval.checkpoint != previousCheckpoint
                        || phaseStart - interval.end > MAX_SKEW_MILLIS) {
                    break;
                }
                phaseStart = Math.max(start, interval.start);
                long duration = interval.end - phaseStart;
                phaseCoverage += duration;
                phaseWeightedRate += duration * interval.rate;
                phaseMinimum = Math.min(phaseMinimum, interval.rate);
                phaseMaximum = Math.max(phaseMaximum, interval.rate);
            }
            if (phaseCoverage >= MIN_PHASE_HISTORY_MILLIS && phaseCoverage < covered
                    && distinctPriorPhase(start, phaseStart, phaseMinimum, phaseMaximum)) {
                double candidate = phaseWeightedRate / phaseCoverage;
                if (issuedMillis > lastComparedIssue) {
                    pending.addLast(new Comparison(issuedMillis, ordinary, candidate));
                    lastComparedIssue = issuedMillis;
                }
                // Compare only already observed next-second outcomes from this allocation.
                if (losses.size() >= MIN_COMPARISONS
                        && losses.stream().mapToDouble(loss -> loss.candidateMinusOrdinary).sum() < 0) {
                    return Optional.of(new Estimate(candidate, ordinary, phaseStart, end, phaseCoverage, lastReceiptMillis));
                }
            }
        }
        return Optional.of(new Estimate(ordinary, ordinary, start, end, covered, lastReceiptMillis));
    }
}
