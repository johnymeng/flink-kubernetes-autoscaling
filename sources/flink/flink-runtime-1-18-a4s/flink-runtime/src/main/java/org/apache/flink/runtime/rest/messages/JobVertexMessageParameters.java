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

package org.apache.flink.runtime.rest.messages;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;

/** Message parameters for job vertex REST handlers. */
public class JobVertexMessageParameters extends JobMessageParameters {

    public final JobVertexIdPathParameter jobVertexIdPathParameter = new JobVertexIdPathParameter();

    public final TaskCounterSampleParameter taskCounterSampleParameter =
            new TaskCounterSampleParameter();

    private final boolean acceptsTaskCounterSamples;

    public JobVertexMessageParameters() {
        this(false);
    }

    JobVertexMessageParameters(boolean acceptsTaskCounterSamples) {
        this.acceptsTaskCounterSamples = acceptsTaskCounterSamples;
    }

    @Override
    public Collection<MessagePathParameter<?>> getPathParameters() {
        return Arrays.asList(jobPathParameter, jobVertexIdPathParameter);
    }

    @Override
    public Collection<MessageQueryParameter<?>> getQueryParameters() {
        return acceptsTaskCounterSamples
                ? Collections.singleton(taskCounterSampleParameter)
                : Collections.emptySet();
    }

    /** Opts in to producer-timed counters on the job vertex details endpoint. */
    public static final class TaskCounterSampleParameter extends MessageQueryParameter<Boolean> {
        public static final String KEY = "a4s-task-counter-sample";

        public TaskCounterSampleParameter() {
            super(KEY, MessageParameterRequisiteness.OPTIONAL);
        }

        @Override
        public Boolean convertStringToValue(String value) throws ConversionException {
            if ("true".equals(value) || "false".equals(value)) {
                return Boolean.valueOf(value);
            }
            throw new ConversionException(KEY + " must be true or false");
        }

        @Override
        public String convertValueToString(Boolean value) {
            return value.toString();
        }

        @Override
        public String getDescription() {
            return "Include the producer-timed task counter sample in vertex details.";
        }
    }
}
