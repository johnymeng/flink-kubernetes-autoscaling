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

package io.a4s.api;

import java.beans.ConstructorProperties;
import java.util.Objects;

/** Attempt-bound logical RocksDB write demand measured before evaluating a resize. */
public final class JointWriteDemand {
    public final String executionGeneration;
    public final OperatorConfiguration allocation;
    public final long startMillis;
    public final long endMillis;
    public final double logicalBytesPerRecord;
    public final double peakWorkerLogicalBytesPerSecond;
    public final double targetUtilization;
    public final long maxManagedMemoryPerTaskBytes;
    /** Lowest observed outstanding compaction work in this write window, if sampled. */
    public final Long sustainedPendingCompactionBytes;

    public JointWriteDemand(
            String executionGeneration, OperatorConfiguration allocation, long startMillis, long endMillis,
            double logicalBytesPerRecord, double peakWorkerLogicalBytesPerSecond, double targetUtilization,
            long maxManagedMemoryPerTaskBytes) {
        this(executionGeneration, allocation, startMillis, endMillis, logicalBytesPerRecord,
                peakWorkerLogicalBytesPerSecond, targetUtilization, maxManagedMemoryPerTaskBytes, null);
    }

    @ConstructorProperties({
        "executionGeneration", "allocation", "startMillis", "endMillis", "logicalBytesPerRecord",
        "peakWorkerLogicalBytesPerSecond", "targetUtilization", "maxManagedMemoryPerTaskBytes",
        "sustainedPendingCompactionBytes"
    })
    public JointWriteDemand(
            String executionGeneration, OperatorConfiguration allocation, long startMillis, long endMillis,
            double logicalBytesPerRecord, double peakWorkerLogicalBytesPerSecond, double targetUtilization,
            long maxManagedMemoryPerTaskBytes, Long sustainedPendingCompactionBytes) {
        this.executionGeneration = Objects.requireNonNull(executionGeneration);
        this.allocation = Objects.requireNonNull(allocation);
        Checks.require(startMillis >= 0 && endMillis > startMillis, "Invalid write demand interval");
        Checks.require(Double.isFinite(logicalBytesPerRecord) && logicalBytesPerRecord > 0
                        && Double.isFinite(peakWorkerLogicalBytesPerSecond)
                        && peakWorkerLogicalBytesPerSecond > 0, "Write demand must be positive");
        Checks.require(Double.isFinite(targetUtilization)
                        && targetUtilization > 0 && targetUtilization <= 1,
                "Invalid resource target utilization");
        Checks.require(maxManagedMemoryPerTaskBytes > 0, "Joint scaling requires a memory cap");
        this.startMillis = startMillis;
        this.endMillis = endMillis;
        this.logicalBytesPerRecord = logicalBytesPerRecord;
        this.peakWorkerLogicalBytesPerSecond = peakWorkerLogicalBytesPerSecond;
        this.targetUtilization = targetUtilization;
        this.maxManagedMemoryPerTaskBytes = maxManagedMemoryPerTaskBytes;
        Checks.require(sustainedPendingCompactionBytes == null || sustainedPendingCompactionBytes >= 0,
                "Outstanding compaction work cannot be negative");
        this.sustainedPendingCompactionBytes = sustainedPendingCompactionBytes;
    }
}
