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
import java.util.List;
import java.util.Objects;

/** Two native observations of every task at the applied allocation. */
public final class CacheTimingWindow {
    public final String jobId;
    public final String executionGeneration;
    public final OperatorConfiguration allocation;
    public final List<CacheTimingSample> start;
    public final List<CacheTimingSample> end;

    @ConstructorProperties({"jobId", "executionGeneration", "allocation", "start", "end"})
    public CacheTimingWindow(
            String jobId,
            String executionGeneration,
            OperatorConfiguration allocation,
            List<CacheTimingSample> start,
            List<CacheTimingSample> end) {
        this.jobId = Objects.requireNonNull(jobId);
        this.executionGeneration = Objects.requireNonNull(executionGeneration);
        this.allocation = Objects.requireNonNull(allocation);
        this.start = List.copyOf(start);
        this.end = List.copyOf(end);
    }
}
