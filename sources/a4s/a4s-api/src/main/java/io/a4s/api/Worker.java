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

/** Optional observed allocatable resources advertised by a worker. */
public final class Worker {
    public final String workerId;
    public final long allocatableBytes;
    public final double allocatableCpuCores;
    /** Optional upper memory bound when the platform reports truncated capacity. */
    public final Long placementUpperBytes;

    public Worker(String workerId, long allocatableBytes, double allocatableCpuCores) {
        this(workerId, allocatableBytes, allocatableCpuCores, null);
    }

    @ConstructorProperties({"workerId", "allocatableBytes", "allocatableCpuCores", "placementUpperBytes"})
    public Worker(String workerId, long allocatableBytes, double allocatableCpuCores, Long placementUpperBytes) {
        Checks.identity(workerId, "workerId");
        Checks.nonnegative(allocatableBytes, "allocatableBytes");
        Checks.nonnegative(allocatableCpuCores, "allocatableCpuCores");
        this.workerId = workerId;
        this.allocatableBytes = allocatableBytes;
        this.allocatableCpuCores = allocatableCpuCores;
        Checks.require(placementUpperBytes == null || placementUpperBytes >= allocatableBytes,
                "Invalid upper placement capacity");
        this.placementUpperBytes = placementUpperBytes;
    }
    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if (!(other instanceof Worker)) {
            return false;
        }
        var worker = (Worker) other;
        return workerId.equals(worker.workerId) && allocatableBytes == worker.allocatableBytes
                && Double.compare(allocatableCpuCores, worker.allocatableCpuCores) == 0
                && Objects.equals(placementUpperBytes, worker.placementUpperBytes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(workerId, allocatableBytes, allocatableCpuCores, placementUpperBytes);
    }
}
