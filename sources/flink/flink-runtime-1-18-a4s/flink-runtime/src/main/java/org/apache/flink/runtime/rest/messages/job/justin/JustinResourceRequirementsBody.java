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

package org.apache.flink.runtime.rest.messages.job.justin;

import org.apache.flink.a4s.core.RunningRescaleExecution;
import org.apache.flink.annotation.docs.FlinkJsonSchema;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.justin.JustinResourceRequirements;
import org.apache.flink.runtime.jobgraph.justin.JustinVertexResourceRequirements;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDKeyDeserializer;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDKeySerializer;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonAnyGetter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonAnySetter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Body for change job requests. */
@FlinkJsonSchema.AdditionalFields(type = JustinVertexResourceRequirements.class)
public class JustinResourceRequirementsBody implements RequestBody, ResponseBody {
    @Nullable
    @JsonProperty("executionToken")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String executionToken;

    @Nullable
    @JsonProperty("statefulRescaleAvailable")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean statefulRescaleAvailable;

    @Nullable
    @JsonProperty("runningExecution")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private RunningRescaleExecution runningExecution;

    @Nullable
    public RunningRescaleExecution getRunningExecution() {
        return runningExecution;
    }

    @JsonAnySetter
    @JsonAnyGetter
    @JsonSerialize(keyUsing = JobVertexIDKeySerializer.class)
    @JsonDeserialize(keyUsing = JobVertexIDKeyDeserializer.class)
    private final Map<JobVertexID, JustinVertexResourceRequirements> jobVertexResourceRequirements;

    public JustinResourceRequirementsBody() {
        this(null);
    }

    public JustinResourceRequirementsBody(
            @Nullable JustinResourceRequirements jobResourceRequirements) {
        if (jobResourceRequirements != null) {
            this.jobVertexResourceRequirements = jobResourceRequirements.getJobVertexParallelisms();
            this.executionToken = jobResourceRequirements.getExecutionToken().orElse(null);
            this.statefulRescaleAvailable =
                    jobResourceRequirements.getStatefulRescaleAvailable().orElse(null);
        } else {
            this.jobVertexResourceRequirements = new HashMap<>();
        }
    }

    public JustinResourceRequirementsBody(
            JustinResourceRequirements requirements,
            @Nullable RunningRescaleExecution runningExecution) {
        this(requirements);
        this.runningExecution = runningExecution;
    }

    @JsonIgnore
    public Optional<JustinResourceRequirements> asJobResourceRequirements() {
        if (jobVertexResourceRequirements.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(
                new JustinResourceRequirements(
                        jobVertexResourceRequirements, executionToken, statefulRescaleAvailable));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final JustinResourceRequirementsBody that = (JustinResourceRequirementsBody) o;
        return Objects.equals(jobVertexResourceRequirements, that.jobVertexResourceRequirements)
                && Objects.equals(executionToken, that.executionToken)
                && Objects.equals(statefulRescaleAvailable, that.statefulRescaleAvailable);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                jobVertexResourceRequirements, executionToken, statefulRescaleAvailable);
    }
}
