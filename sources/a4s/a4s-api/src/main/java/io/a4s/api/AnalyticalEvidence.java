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
import java.util.Map;
import java.util.Set;

/** Scope and acquisition interval of deliberately selected analytical profiles. */
public final class AnalyticalEvidence {
    public final String jobId;
    public final String executionGeneration;
    public final long observedStartMillis;
    public final long observedEndMillis;
    public final long horizonMillis;
    public final Map<String, OperatorConfiguration> referenceAllocations;
    /** The worker pool whose membership is fixed for this candidate rollout. */
    public final Set<String> fixedWorkerIds;

    @ConstructorProperties({"jobId", "executionGeneration", "observedStartMillis",
            "observedEndMillis", "horizonMillis", "referenceAllocations", "fixedWorkerIds"})
    public AnalyticalEvidence(String jobId, String executionGeneration, long observedStartMillis,
            long observedEndMillis, long horizonMillis, Map<String, OperatorConfiguration> referenceAllocations,
            Set<String> fixedWorkerIds) {
        Checks.identity(jobId, "jobId");
        Checks.identity(executionGeneration, "executionGeneration");
        Checks.require(observedStartMillis >= 0 && observedEndMillis > observedStartMillis
                && horizonMillis > 0, "Invalid analytical evidence interval");
        this.jobId = jobId;
        this.executionGeneration = executionGeneration;
        this.observedStartMillis = observedStartMillis;
        this.observedEndMillis = observedEndMillis;
        this.horizonMillis = horizonMillis;
        this.referenceAllocations = Map.copyOf(referenceAllocations);
        this.fixedWorkerIds = Set.copyOf(fixedWorkerIds);
        Checks.require(!this.fixedWorkerIds.isEmpty(), "Expected a fixed worker pool");
    }
}
