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
import java.util.HashSet;
import java.util.List;

/** Pre-decision queue observations and service estimates for a candidate RocksDB placement. */
public final class RocksDbWritePressure {
    public final String jobId;
    public final String executionGeneration;
    /** The oldest end timestamp among the telemetry used by this projection. */
    public final long observedThroughMillis;
    public final double horizonSeconds;
    public final List<Queue> queues;

    @ConstructorProperties({
        "jobId", "executionGeneration", "observedThroughMillis", "horizonSeconds", "queues"
    })
    public RocksDbWritePressure(
            String jobId,
            String executionGeneration,
            long observedThroughMillis,
            double horizonSeconds,
            List<Queue> queues) {
        Checks.identity(jobId, "jobId");
        Checks.identity(executionGeneration, "executionGeneration");
        Checks.require(observedThroughMillis >= 0, "Invalid pressure observation time");
        Checks.nonnegative(horizonSeconds, "horizonSeconds");
        Checks.require(horizonSeconds > 0, "Pressure horizon must be positive");
        this.jobId = jobId;
        this.executionGeneration = executionGeneration;
        this.observedThroughMillis = observedThroughMillis;
        this.horizonSeconds = horizonSeconds;
        this.queues = List.copyOf(queues);
        Checks.require(!this.queues.isEmpty(), "Write pressure requires at least one queue");
        var ids = new HashSet<String>();
        for (var queue : this.queues) {
            Checks.require(ids.add(queue.resourceId), "Duplicate write-pressure queue");
        }
    }

    /**
     * A queue uses one consistent unit, such as immutable memtables, level-zero files, or
     * pending compaction bytes. Enqueue rates are normalized by all input to the operator.
     */
    public static final class Queue {
        public final String resourceId;
        public final double initialUnits;
        public final double slowdownUnits;
        public final double stopUnits;
        public final double drainUnitsPerSecond;
        public final double referenceUnitsPerInput;
        /** The subset of enqueue work that grows with flush frequency. */
        public final double referenceFlushUnitsPerInput;
        /** Optional operator-wide equivalent of the configured delayed-write rate. */
        public final Double delayedRecordsPerSecond;

        @ConstructorProperties({
            "resourceId", "initialUnits", "slowdownUnits", "stopUnits", "drainUnitsPerSecond",
            "referenceUnitsPerInput", "referenceFlushUnitsPerInput", "delayedRecordsPerSecond"
        })
        public Queue(
                String resourceId,
                double initialUnits,
                double slowdownUnits,
                double stopUnits,
                double drainUnitsPerSecond,
                double referenceUnitsPerInput,
                double referenceFlushUnitsPerInput,
                Double delayedRecordsPerSecond) {
            Checks.identity(resourceId, "resourceId");
            Checks.nonnegative(initialUnits, "initialUnits");
            Checks.nonnegative(slowdownUnits, "slowdownUnits");
            Checks.nonnegative(stopUnits, "stopUnits");
            Checks.nonnegative(drainUnitsPerSecond, "drainUnitsPerSecond");
            Checks.nonnegative(referenceUnitsPerInput, "referenceUnitsPerInput");
            Checks.nonnegative(referenceFlushUnitsPerInput, "referenceFlushUnitsPerInput");
            Checks.nonnegative(delayedRecordsPerSecond, "delayedRecordsPerSecond");
            Checks.require(slowdownUnits > 0 && stopUnits >= slowdownUnits, "Invalid queue triggers");
            Checks.require(referenceUnitsPerInput > 0, "Queue requires enqueue work");
            Checks.require(
                    referenceFlushUnitsPerInput <= referenceUnitsPerInput,
                    "Flush-related demand must be included in total enqueue work");
            this.resourceId = resourceId;
            this.initialUnits = initialUnits;
            this.slowdownUnits = slowdownUnits;
            this.stopUnits = stopUnits;
            this.drainUnitsPerSecond = drainUnitsPerSecond;
            this.referenceUnitsPerInput = referenceUnitsPerInput;
            this.referenceFlushUnitsPerInput = referenceFlushUnitsPerInput;
            this.delayedRecordsPerSecond = delayedRecordsPerSecond;
        }
    }
}
