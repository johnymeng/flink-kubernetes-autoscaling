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

/** Two adjacent, same-attempt windows of native input counters and pending compaction bytes. */
public final class CompactionBacklog {
    public final String executionGeneration;
    public final OperatorConfiguration allocation;
    public final long startMillis;
    public final long middleMillis;
    public final long endMillis;
    public final long startPendingBytes;
    public final long middlePendingBytes;
    public final long endPendingBytes;
    public final double olderRecordsPerSecond;
    public final double latestRecordsPerSecond;
    public final long maxManagedMemoryPerTaskBytes;

    @ConstructorProperties({
        "executionGeneration", "allocation", "startMillis", "middleMillis", "endMillis",
        "startPendingBytes", "middlePendingBytes", "endPendingBytes", "olderRecordsPerSecond",
        "latestRecordsPerSecond", "maxManagedMemoryPerTaskBytes"
    })
    public CompactionBacklog(
            String executionGeneration,
            OperatorConfiguration allocation,
            long startMillis,
            long middleMillis,
            long endMillis,
            long startPendingBytes,
            long middlePendingBytes,
            long endPendingBytes,
            double olderRecordsPerSecond,
            double latestRecordsPerSecond,
            long maxManagedMemoryPerTaskBytes) {
        this.executionGeneration = Objects.requireNonNull(executionGeneration);
        this.allocation = Objects.requireNonNull(allocation);
        Checks.require(startMillis >= 0 && middleMillis > startMillis && endMillis > middleMillis,
                "Compaction observation must contain two ordered windows");
        Checks.require(startPendingBytes >= 0 && middlePendingBytes >= 0 && endPendingBytes >= 0,
                "Pending compaction bytes must be nonnegative");
        Checks.require(Double.isFinite(olderRecordsPerSecond) && olderRecordsPerSecond >= 0
                        && Double.isFinite(latestRecordsPerSecond) && latestRecordsPerSecond >= 0,
                "Observed rates must be finite and nonnegative");
        Checks.require(maxManagedMemoryPerTaskBytes > 0, "Growth requires a positive memory cap");
        this.startMillis = startMillis;
        this.middleMillis = middleMillis;
        this.endMillis = endMillis;
        this.startPendingBytes = startPendingBytes;
        this.middlePendingBytes = middlePendingBytes;
        this.endPendingBytes = endPendingBytes;
        this.olderRecordsPerSecond = olderRecordsPerSecond;
        this.latestRecordsPerSecond = latestRecordsPerSecond;
        this.maxManagedMemoryPerTaskBytes = maxManagedMemoryPerTaskBytes;
    }
}
