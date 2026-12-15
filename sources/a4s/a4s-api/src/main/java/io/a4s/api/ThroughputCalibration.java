/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.a4s.api;

import java.beans.ConstructorProperties;
import java.util.Objects;

/** A wall-time input count from an unchanged running allocation. */
public final class ThroughputCalibration {
    public enum Kind {
        REALIZED_FLOW,
        CAPACITY
    }

    public final String jobId;
    public final String executionGeneration;
    public final OperatorConfiguration allocation;
    public final long windowStartMillis;
    public final long windowEndMillis;
    public final long records;
    /** Whether source backlog was observed throughout the window. This is demand evidence. */
    public final boolean backlogged;
    public final Kind kind;
    /** Optional evidence from this observation's constituent intervals. */
    public final CapacityEvidence capacityEvidence;
    public final double observationWeight;
    /**
     * Range of recent, non-overlapping throughput measurements from this allocation.
     * A missing range leaves the observed rate as the only supported reference.
     */
    public final ObservedRateRange localRateRange;
    /** Native time and skew of a combined set of task counter deltas. */
    public final ObservedTiming observedTiming;
    /** Newest interval and validity horizon of a qualified reference regime. */
    public final ReferenceRegime referenceRegime;
    /** Two consecutive same-attempt windows with growing backlog on an exclusive input. */
    public final BacklogTrend backlogTrend;

    public ThroughputCalibration(
            String jobId,
            String executionGeneration,
            OperatorConfiguration allocation,
            long windowStartMillis,
            long windowEndMillis,
            long records,
            boolean backlogged,
            double observationWeight) {
        this(jobId, executionGeneration, allocation, windowStartMillis, windowEndMillis,
                records, backlogged, observationWeight, null);
    }

    public ThroughputCalibration(
            String jobId,
            String executionGeneration,
            OperatorConfiguration allocation,
            long windowStartMillis,
            long windowEndMillis,
            long records,
            boolean backlogged,
            double observationWeight,
            ObservedRateRange localRateRange) {
        this(jobId, executionGeneration, allocation, windowStartMillis, windowEndMillis,
                records, backlogged, observationWeight, localRateRange, Kind.REALIZED_FLOW, null);
    }

    public ThroughputCalibration(
            String jobId, String executionGeneration, OperatorConfiguration allocation,
            long windowStartMillis, long windowEndMillis, long records, boolean backlogged,
            double observationWeight, ObservedRateRange localRateRange, Kind kind,
            CapacityEvidence capacityEvidence) {
        this(jobId, executionGeneration, allocation, windowStartMillis, windowEndMillis, records,
                backlogged, observationWeight, localRateRange, kind, capacityEvidence, null);
    }

    public ThroughputCalibration(
            String jobId, String executionGeneration, OperatorConfiguration allocation,
            long windowStartMillis, long windowEndMillis, long records, boolean backlogged,
            double observationWeight, ObservedRateRange localRateRange, Kind kind,
            CapacityEvidence capacityEvidence, ObservedTiming observedTiming) {
        this(jobId, executionGeneration, allocation, windowStartMillis, windowEndMillis, records,
                backlogged, observationWeight, localRateRange, kind, capacityEvidence, observedTiming, null);
    }

    public ThroughputCalibration(
            String jobId,
            String executionGeneration,
            OperatorConfiguration allocation,
            long windowStartMillis,
            long windowEndMillis,
            long records,
            boolean backlogged,
            double observationWeight,
            ObservedRateRange localRateRange,
            Kind kind,
            CapacityEvidence capacityEvidence,
            ObservedTiming observedTiming,
            ReferenceRegime referenceRegime) {
        this(jobId, executionGeneration, allocation, windowStartMillis, windowEndMillis,
                records, backlogged, observationWeight, localRateRange, kind, capacityEvidence,
                observedTiming, referenceRegime, null);
    }

    @ConstructorProperties({
        "jobId", "executionGeneration", "allocation", "windowStartMillis",
        "windowEndMillis", "records", "backlogged", "observationWeight", "localRateRange",
        "kind", "capacityEvidence", "observedTiming", "referenceRegime", "backlogTrend"
    })
    public ThroughputCalibration(
            String jobId,
            String executionGeneration,
            OperatorConfiguration allocation,
            long windowStartMillis,
            long windowEndMillis,
            long records,
            boolean backlogged,
            double observationWeight,
            ObservedRateRange localRateRange,
            Kind kind,
            CapacityEvidence capacityEvidence,
            ObservedTiming observedTiming,
            ReferenceRegime referenceRegime,
            BacklogTrend backlogTrend) {
        Checks.identity(jobId, "jobId");
        Checks.identity(executionGeneration, "executionGeneration");
        Checks.require(windowStartMillis >= 0 && windowEndMillis > windowStartMillis,
                "Invalid calibration window");
        Checks.require(records >= 0, "Invalid input counter delta");
        Checks.fraction(observationWeight, "observationWeight");
        this.jobId = jobId;
        this.executionGeneration = executionGeneration;
        this.allocation = Objects.requireNonNull(allocation, "allocation");
        this.windowStartMillis = windowStartMillis;
        this.windowEndMillis = windowEndMillis;
        this.records = records;
        this.backlogged = backlogged;
        // A recording that predates qualification only witnessed delivered flow.
        this.kind = kind == null ? Kind.REALIZED_FLOW : kind;
        this.capacityEvidence = capacityEvidence;
        Checks.require(this.kind != Kind.CAPACITY
                        || records > 0 && capacityEvidence != null && capacityEvidence.qualifies(),
                "Capacity calibration requires qualifying evidence from its window");
        this.observationWeight = observationWeight;
        this.localRateRange = localRateRange;
        this.observedTiming = observedTiming;
        this.referenceRegime = referenceRegime;
        this.backlogTrend = backlogTrend;
        Checks.require(backlogTrend == null || observedTiming != null && referenceRegime != null
                        && referenceRegime.windowCount >= 2 && this.kind == Kind.REALIZED_FLOW,
                "Backlog trial evidence requires two native flow windows");
        if (observedTiming != null) {
            Checks.require(observedTiming.oldestEndMillis > windowStartMillis
                            && observedTiming.oldestEndMillis <= windowEndMillis
                            && ((records == 0) == (observedTiming.recordsPerSecond == 0)),
                    "Invalid native timing for the calibration window");
        }
        if (localRateRange != null) {
            double rate = observedRecordsPerSecond();
            double rounding = 4 * Math.ulp(rate);
            Checks.require(
                    localRateRange.minimumRecordsPerSecond <= rate + rounding
                            && localRateRange.maximumRecordsPerSecond >= rate - rounding,
                    "Pooled throughput must be within the observed rate range");
        }
        if (referenceRegime != null) {
            Checks.require(localRateRange != null && hasCoherentRegime()
                            && referenceRegime.latestWindowStartMillis >= windowStartMillis
                            && referenceRegime.latestWindowStartMillis < oldestEndMillis()
                            && referenceRegime.latestRecordsPerSecond >= localRateRange.minimumRecordsPerSecond
                            && referenceRegime.latestRecordsPerSecond <= localRateRange.maximumRecordsPerSecond,
                    "Incompatible throughput reference regime");
            var previous = referenceRegime.previousWindow;
            Checks.require(previous == null
                            || this.kind == Kind.CAPACITY && observedTiming != null
                                    && previous.startMillis >= windowStartMillis
                                    && previous.recordsPerSecond >= localRateRange.minimumRecordsPerSecond
                                    && previous.recordsPerSecond <= localRateRange.maximumRecordsPerSecond,
                    "Incompatible previous capacity window");
        }
    }

    public double observedRecordsPerSecond() {
        return observedTiming == null
                ? 1000.0 * records / (windowEndMillis - windowStartMillis)
                : observedTiming.recordsPerSecond;

    }

    public boolean supportsCapacityProjection() {
        return kind == Kind.CAPACITY;
    }

    public long oldestEndMillis() {
        return observedTiming == null ? windowEndMillis : observedTiming.oldestEndMillis;
    }

    public boolean hasCoherentRegime() {
        return localRateRange == null || sameRegime(localRateRange.minimumRecordsPerSecond,
                localRateRange.maximumRecordsPerSecond);
    }

    /** A regime spans rates whose minimum is at least 80% of their maximum. */
    public static boolean sameRegime(double minimumRate, double maximumRate) {
        return minimumRate >= .8 * maximumRate;
    }

    public static final class BacklogTrend {
        public final String sourceOperatorId;
        public final long firstBacklog;
        public final long middleBacklog;
        public final long lastBacklog;
        public final double olderWindowRecordsPerSecond;
        public final double latestWindowRecordsPerSecond;

        @ConstructorProperties({"sourceOperatorId", "firstBacklog", "middleBacklog", "lastBacklog",
                                "olderWindowRecordsPerSecond", "latestWindowRecordsPerSecond"})
        public BacklogTrend(String sourceOperatorId, long firstBacklog, long middleBacklog,
                long lastBacklog, double olderWindowRecordsPerSecond,
                double latestWindowRecordsPerSecond) {
            Checks.identity(sourceOperatorId, "sourceOperatorId");
            Checks.require(firstBacklog >= 0 && firstBacklog < middleBacklog
                    && middleBacklog < lastBacklog, "Backlog must rise in both windows");
            Checks.nonnegative(olderWindowRecordsPerSecond, "olderWindowRecordsPerSecond");
            Checks.nonnegative(latestWindowRecordsPerSecond, "latestWindowRecordsPerSecond");
            this.sourceOperatorId = sourceOperatorId;
            this.firstBacklog = firstBacklog;
            this.middleBacklog = middleBacklog;
            this.lastBacklog = lastBacklog;
            this.olderWindowRecordsPerSecond = olderWindowRecordsPerSecond;
            this.latestWindowRecordsPerSecond = latestWindowRecordsPerSecond;
        }
    }

    public static final class ReferenceRegime {
        public final long latestWindowStartMillis;
        public final double latestRecordsPerSecond;
        public final int windowCount;
        /** Validity horizon of the steady rate estimate from the end of observation. */
        public final long forecastHorizonMillis;
        /** The qualified capacity window immediately preceding the latest one, when recorded. */
        public final CapacityWindow previousWindow;

        public ReferenceRegime(long latestWindowStartMillis, double latestRecordsPerSecond,
                int windowCount, long forecastHorizonMillis) {
            this(latestWindowStartMillis, latestRecordsPerSecond, windowCount, forecastHorizonMillis, null);
        }

        @ConstructorProperties({
            "latestWindowStartMillis", "latestRecordsPerSecond", "windowCount", "forecastHorizonMillis",
            "previousWindow"
        })
        public ReferenceRegime(long latestWindowStartMillis, double latestRecordsPerSecond,
                int windowCount, long forecastHorizonMillis, CapacityWindow previousWindow) {
            Checks.nonnegative(latestRecordsPerSecond, "latestRecordsPerSecond");
            Checks.require(latestWindowStartMillis >= 0 && windowCount > 0 && forecastHorizonMillis > 0,
                    "Invalid throughput reference regime");
            this.latestWindowStartMillis = latestWindowStartMillis;
            this.latestRecordsPerSecond = latestRecordsPerSecond;
            Checks.require(previousWindow == null
                            || windowCount >= 2 && previousWindow.endMillis == latestWindowStartMillis,
                    "Capacity windows must be consecutive and non-overlapping");
            this.windowCount = windowCount;
            this.forecastHorizonMillis = forecastHorizonMillis;
            this.previousWindow = previousWindow;
        }
    }

    /** One qualified interval from the same attempt and allocation as its containing calibration. */
    public static final class CapacityWindow {
        public final long startMillis;
        public final long endMillis;
        public final double recordsPerSecond;

        @ConstructorProperties({"startMillis", "endMillis", "recordsPerSecond"})
        public CapacityWindow(long startMillis, long endMillis, double recordsPerSecond) {
            Checks.require(startMillis >= 0 && endMillis > startMillis, "Invalid capacity window interval");
            Checks.nonnegative(recordsPerSecond, "recordsPerSecond");
            this.startMillis = startMillis;
            this.endMillis = endMillis;
            this.recordsPerSecond = recordsPerSecond;
        }
    }

    public static final class ObservedTiming {
        public final double recordsPerSecond;
        public final long oldestEndMillis;
        public final long minTaskElapsedNanos;
        public final long maxTaskElapsedNanos;
        public final long maxEndpointSkewMillis;

        @ConstructorProperties({
            "recordsPerSecond", "oldestEndMillis", "minTaskElapsedNanos",
            "maxTaskElapsedNanos", "maxEndpointSkewMillis"
        })
        public ObservedTiming(double recordsPerSecond, long oldestEndMillis, long minTaskElapsedNanos,
                long maxTaskElapsedNanos, long maxEndpointSkewMillis) {
            Checks.nonnegative(recordsPerSecond, "recordsPerSecond");
            Checks.require(oldestEndMillis > 0 && minTaskElapsedNanos > 0
                            && maxTaskElapsedNanos >= minTaskElapsedNanos && maxEndpointSkewMillis >= 0,
                    "Invalid task counter timing");
            this.recordsPerSecond = recordsPerSecond;
            this.oldestEndMillis = oldestEndMillis;
            this.minTaskElapsedNanos = minTaskElapsedNanos;
            this.maxTaskElapsedNanos = maxTaskElapsedNanos;
            this.maxEndpointSkewMillis = maxEndpointSkewMillis;
        }
    }

    /** Worst compatible per-task observations across a reference window. */
    public static final class CapacityEvidence {
        public final double minTaskBusyFraction;
        public final double maxTaskIdleFraction;
        public final double maxTaskBackpressuredFraction;
        /** The least-loaded task's input rate divided by the busiest task's input rate. */
        public final double minTaskInputRateRatio;
        /** Backpressure on direct upstream tasks that feed this operator exclusively. */
        public final double minUpstreamBackpressuredFraction;

        @ConstructorProperties({
            "minTaskBusyFraction", "maxTaskIdleFraction", "maxTaskBackpressuredFraction",
            "minTaskInputRateRatio", "minUpstreamBackpressuredFraction"
        })
        public CapacityEvidence(
                Double minTaskBusyFraction,
                Double maxTaskIdleFraction,
                Double maxTaskBackpressuredFraction,
                Double minTaskInputRateRatio,
                Double minUpstreamBackpressuredFraction) {
            this.minTaskBusyFraction = Objects.requireNonNull(minTaskBusyFraction);
            this.maxTaskIdleFraction = Objects.requireNonNull(maxTaskIdleFraction);
            this.maxTaskBackpressuredFraction = Objects.requireNonNull(maxTaskBackpressuredFraction);
            this.minTaskInputRateRatio = Objects.requireNonNull(minTaskInputRateRatio);
            this.minUpstreamBackpressuredFraction =
                    Objects.requireNonNull(minUpstreamBackpressuredFraction);
            Checks.fraction(minTaskBusyFraction, "minTaskBusyFraction");
            Checks.fraction(maxTaskIdleFraction, "maxTaskIdleFraction");
            Checks.fraction(maxTaskBackpressuredFraction, "maxTaskBackpressuredFraction");
            Checks.fraction(minTaskInputRateRatio, "minTaskInputRateRatio");
            Checks.fraction(minUpstreamBackpressuredFraction, "minUpstreamBackpressuredFraction");
        }

        public boolean qualifies() {
            return minTaskBusyFraction >= .90 && maxTaskIdleFraction <= .05
                    && maxTaskBackpressuredFraction <= .05 && minTaskInputRateRatio >= .80
                    && minUpstreamBackpressuredFraction >= .10;
        }

        public CapacityEvidence combine(CapacityEvidence other) {
            return new CapacityEvidence(
                    Math.min(minTaskBusyFraction, other.minTaskBusyFraction),
                    Math.max(maxTaskIdleFraction, other.maxTaskIdleFraction),
                    Math.max(maxTaskBackpressuredFraction, other.maxTaskBackpressuredFraction),
                    Math.min(minTaskInputRateRatio, other.minTaskInputRateRatio),
                    Math.min(minUpstreamBackpressuredFraction, other.minUpstreamBackpressuredFraction));
        }
    }

    public static final class ObservedRateRange {
        public final double minimumRecordsPerSecond;
        public final double maximumRecordsPerSecond;

        @ConstructorProperties({"minimumRecordsPerSecond", "maximumRecordsPerSecond"})
        public ObservedRateRange(double minimumRecordsPerSecond, double maximumRecordsPerSecond) {
            Checks.nonnegative(minimumRecordsPerSecond, "minimumRecordsPerSecond");
            Checks.nonnegative(maximumRecordsPerSecond, "maximumRecordsPerSecond");
            Checks.require(minimumRecordsPerSecond <= maximumRecordsPerSecond, "Inverted rate range");
            this.minimumRecordsPerSecond = minimumRecordsPerSecond;
            this.maximumRecordsPerSecond = maximumRecordsPerSecond;
        }
    }
}
