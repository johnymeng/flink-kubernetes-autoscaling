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

/** Effective flush-size model for a RocksDB instance using Flink-managed memory. */
public final class RocksDbWriteBuffer {
    private static final double MUTABLE_FLUSH_FRACTION = 7.0 / 8.0;

    public final long referenceManagedMemoryPerTaskBytes;
    public final long configuredMemtableBytes;
    public final double managedMemoryShare;
    public final double writeBufferRatio;

    @ConstructorProperties({
        "referenceManagedMemoryPerTaskBytes",
        "configuredMemtableBytes",
        "managedMemoryShare",
        "writeBufferRatio"
    })
    public RocksDbWriteBuffer(
            long referenceManagedMemoryPerTaskBytes,
            long configuredMemtableBytes,
            double managedMemoryShare,
            double writeBufferRatio) {
        Checks.require(referenceManagedMemoryPerTaskBytes > 0, "Reference managed memory is required");
        Checks.require(configuredMemtableBytes > 0, "Configured memtable size is required");
        Checks.fraction(managedMemoryShare, "managedMemoryShare");
        Checks.fraction(writeBufferRatio, "writeBufferRatio");
        this.referenceManagedMemoryPerTaskBytes = referenceManagedMemoryPerTaskBytes;
        this.configuredMemtableBytes = configuredMemtableBytes;
        this.managedMemoryShare = managedMemoryShare;
        this.writeBufferRatio = writeBufferRatio;
        effectiveFlushBytes(referenceManagedMemoryPerTaskBytes);
    }

    /**
     * Estimated bytes of mutable state between flushes. This models the configured memtable
     * limit and the shared write-buffer manager's mutable-memory trigger.
     */
    public long effectiveFlushBytes(long managedMemoryPerTaskBytes) {
        long rocksDbBytes = (long) (managedMemoryPerTaskBytes * managedMemoryShare);
        long managerBytes = (long) (2.0 * rocksDbBytes * writeBufferRatio / 3.0);
        long flushBytes = Math.min(configuredMemtableBytes, (long) (managerBytes * MUTABLE_FLUSH_FRACTION));
        Checks.require(flushBytes > 0, "Effective RocksDB write buffer must contain at least one byte");
        return flushBytes;
    }

    /** Increase event frequency for smaller buffers without assuming savings for larger buffers. */
    public double flushFrequencyMultiplier(long candidateManagedMemoryPerTaskBytes) {
        double reference = effectiveFlushBytes(referenceManagedMemoryPerTaskBytes);
        long candidate = effectiveFlushBytes(candidateManagedMemoryPerTaskBytes);
        return Math.max(1.0, reference / candidate);
    }
}
