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

package org.apache.flink.runtime.rest.messages.job.metrics;

import org.apache.flink.a4s.core.CacheAccessSample;
import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.a4s.core.MissRateCurveObservation;
import org.apache.flink.runtime.rest.messages.ResponseBody;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

/** REST response carrying a measured A4S curve or an availability status. */
public class A4SAggregatedMetricsResponseBody extends MissRateCurveObservation
        implements ResponseBody {

    public A4SAggregatedMetricsResponseBody(@Nullable MissRateCurve scaledMrc) {
        this(null, scaledMrc);
    }

    public A4SAggregatedMetricsResponseBody(
            @Nullable Status status, @Nullable MissRateCurve scaledMrc) {
        this(status, scaledMrc, null);
    }

    public A4SAggregatedMetricsResponseBody(
            @Nullable Status status,
            @Nullable MissRateCurve scaledMrc,
            @Nullable Integer observedParallelism) {
        this(status, scaledMrc, observedParallelism, null);
    }

    @JsonCreator
    public A4SAggregatedMetricsResponseBody(
            @JsonProperty(FIELD_NAME_STATUS) @Nullable Status status,
            @JsonProperty(FIELD_NAME_SCALED_MRC) @Nullable MissRateCurve scaledMrc,
            @JsonProperty(FIELD_NAME_OBSERVED_PARALLELISM) @Nullable Integer observedParallelism,
            @JsonProperty(FIELD_NAME_CACHE_ACCESSES) @Nullable CacheAccessSample cacheAccessSample) {
        super(status, scaledMrc, observedParallelism, cacheAccessSample);
    }
}
