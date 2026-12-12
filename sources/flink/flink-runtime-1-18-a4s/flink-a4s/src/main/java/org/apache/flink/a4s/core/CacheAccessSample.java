/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.a4s.core;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.util.Objects;

/** Cumulative read-cache references and input records from the same running task attempts. */
public final class CacheAccessSample {
    private final String attempts;
    private final long lookups;
    private final long records;
    @Nullable private final Long uniformCacheBytesPerTask;

    @JsonCreator
    public CacheAccessSample(
            @JsonProperty(value = "attempts", required = true) String attempts,
            @JsonProperty(value = "lookups", required = true) long lookups,
            @JsonProperty(value = "records", required = true) long records,
            @JsonProperty("uniformCacheBytesPerTask") @Nullable Long uniformCacheBytesPerTask) {
        if (lookups < 0
                || records < 0
                || Objects.requireNonNull(attempts).isEmpty()
                || (uniformCacheBytesPerTask != null && uniformCacheBytesPerTask <= 0)) {
            throw new IllegalArgumentException("Invalid cache access sample");
        }
        this.attempts = attempts;
        this.lookups = lookups;
        this.records = records;
        this.uniformCacheBytesPerTask = uniformCacheBytesPerTask;
    }

    public String getAttempts() {
        return attempts;
    }

    public long getLookups() {
        return lookups;
    }

    public long getRecords() {
        return records;
    }

    @Nullable
    public Long getUniformCacheBytesPerTask() {
        return uniformCacheBytesPerTask;
    }
}
