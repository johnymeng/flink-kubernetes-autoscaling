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

/** A wall-time input count from a backlogged, unchanged running allocation. */
public final class ThroughputCalibration {
    public final String jobId;
    public final String executionGeneration;
    public final OperatorConfiguration allocation;
    public final long windowStartMillis;
    public final long windowEndMillis;
    public final long records;
    public final boolean backlogged;
    public final double observationWeight;
    /**
     * Range of recent, non-overlapping throughput measurements from this allocation.
     * A missing range selects the original rate blend for existing requests and recordings.
     */
    public final ObservedRateRange localRateRange;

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

    @ConstructorProperties({
        "jobId", "executionGeneration", "allocation", "windowStartMillis",
        "windowEndMillis", "records", "backlogged", "observationWeight", "localRateRange"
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
            ObservedRateRange localRateRange) {
        Checks.identity(jobId, "jobId");
        Checks.identity(executionGeneration, "executionGeneration");
        Checks.require(windowStartMillis >= 0 && windowEndMillis > windowStartMillis,
                "Invalid calibration window");
        Checks.require(records > 0, "Calibration requires an advancing input counter");
        Checks.fraction(observationWeight, "observationWeight");
        this.jobId = jobId;
        this.executionGeneration = executionGeneration;
        this.allocation = Objects.requireNonNull(allocation, "allocation");
        this.windowStartMillis = windowStartMillis;
        this.windowEndMillis = windowEndMillis;
        this.records = records;
        this.backlogged = backlogged;
        this.observationWeight = observationWeight;
        this.localRateRange = localRateRange;
        if (localRateRange != null) {
            double rate = observedRecordsPerSecond();
            double rounding = 4 * Math.ulp(rate);
            Checks.require(
                    localRateRange.minimumRecordsPerSecond <= rate + rounding
                            && localRateRange.maximumRecordsPerSecond >= rate - rounding,
                    "Pooled throughput must be within the observed rate range");
        }
    }

    public double observedRecordsPerSecond() {
        return 1000.0 * records / (windowEndMillis - windowStartMillis);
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
