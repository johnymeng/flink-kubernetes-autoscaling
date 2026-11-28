/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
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

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Identity and parallelism observed on the JobManager thread while all subtasks are running. */
public final class RunningRescaleExecution implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String id;
    private final long runningSince;
    private final Map<String, Integer> parallelism;

    @JsonCreator
    public RunningRescaleExecution(
            @JsonProperty("id") String id,
            @JsonProperty("runningSince") long runningSince,
            @JsonProperty("parallelism") Map<String, Integer> parallelism) {
        this.id = Objects.requireNonNull(id);
        this.runningSince = runningSince;
        this.parallelism = Collections.unmodifiableMap(new HashMap<>(parallelism));
    }

    public String getId() {
        return id;
    }

    public long getRunningSince() {
        return runningSince;
    }

    public Map<String, Integer> getParallelism() {
        return parallelism;
    }
}
