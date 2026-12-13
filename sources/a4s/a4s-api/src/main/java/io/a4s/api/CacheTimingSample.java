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

/** Cumulative measurements from one execution attempt and one exclusive physical cache. */
public final class CacheTimingSample {
    public final int subtask;
    public final String attempt;
    public final long cacheId;
    public final long capacityBytes;
    public final long cacheEpoch;
    public final long lookups;
    public final long misses;
    public final long coveredHits;
    public final long coveredMisses;
    public final long sampledHits;
    public final long sampledMisses;
    public final long hitNanos;
    public final long missNanos;
    public final long recordsIn;
    public final double busyMillis;
    public final long observedAtMillis;
    public final int timingAbi;
    public final long compactionHits;
    public final long compactionMisses;

    @ConstructorProperties({
        "subtask",
        "attempt",
        "cacheId",
        "capacityBytes",
        "cacheEpoch",
        "lookups",
        "misses",
        "coveredHits",
        "coveredMisses",
        "sampledHits",
        "sampledMisses",
        "hitNanos",
        "missNanos",
        "recordsIn",
        "busyMillis",
        "observedAtMillis",
        "timingAbi",
        "compactionHits",
        "compactionMisses"
    })
    public CacheTimingSample(
            int subtask,
            String attempt,
            long cacheId,
            long capacityBytes,
            long cacheEpoch,
            long lookups,
            long misses,
            long coveredHits,
            long coveredMisses,
            long sampledHits,
            long sampledMisses,
            long hitNanos,
            long missNanos,
            long recordsIn,
            double busyMillis,
            long observedAtMillis,
            int timingAbi,
            long compactionHits,
            long compactionMisses) {
        this.subtask = subtask;
        this.attempt = attempt;
        this.cacheId = cacheId;
        this.capacityBytes = capacityBytes;
        this.cacheEpoch = cacheEpoch;
        this.lookups = lookups;
        this.misses = misses;
        this.coveredHits = coveredHits;
        this.coveredMisses = coveredMisses;
        this.sampledHits = sampledHits;
        this.sampledMisses = sampledMisses;
        this.hitNanos = hitNanos;
        this.missNanos = missNanos;
        this.recordsIn = recordsIn;
        this.busyMillis = busyMillis;
        this.observedAtMillis = observedAtMillis;
        this.timingAbi = timingAbi;
        this.compactionHits = compactionHits;
        this.compactionMisses = compactionMisses;
    }
}
