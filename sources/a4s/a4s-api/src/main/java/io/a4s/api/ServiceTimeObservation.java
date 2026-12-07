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

/** A complete input counter interval at a verified, applied operator allocation. */
public final class ServiceTimeObservation {
    public final OperatorConfiguration allocation;
    public final long inputRecords;
    public final long elapsedMillis;

    @ConstructorProperties({"allocation", "inputRecords", "elapsedMillis"})
    public ServiceTimeObservation(
            OperatorConfiguration allocation, long inputRecords, long elapsedMillis) {
        this.allocation = Objects.requireNonNull(allocation, "allocation");
        Checks.require(allocation.cachePerTaskBytes != null, "Observed cache capacity is required");
        Checks.require(
                allocation.managedMemoryPerTaskBytes != null
                        && allocation.managedMemoryPerTaskBytes > 0,
                "Observed managed memory is required");
        Checks.require(allocation.cpuCoresPerTask != null, "Observed task CPU is required");
        Checks.require(inputRecords > 0 && elapsedMillis > 0, "Invalid service time interval");
        this.inputRecords = inputRecords;
        this.elapsedMillis = elapsedMillis;
    }

    /** Task-seconds per input record, including idle time and storage waits. */
    public double taskSecondsPerRecord() {
        return allocation.parallelism * (elapsedMillis / 1000.0) / inputRecords;
    }
}
