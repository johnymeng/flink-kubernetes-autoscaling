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

package org.apache.flink.autoscaler.metrics;

import org.apache.flink.a4s.core.CacheAccessSample;
import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.autoscaler.utils.a4s.A4SAggregatedMetricsResponseBody.TaskTimeTotals;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonInclude;

import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.HashMap;
import java.util.Map;

/** Collected scaling metrics. */
@Data
@NoArgsConstructor
public class CollectedMetrics {
    private Map<JobVertexID, Map<ScalingMetric, Double>> vertexMetrics;
    private Map<ScalingMetric, Double> globalMetrics;
    private Map<JobVertexID, MissRateCurve> missRateCurves;

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<JobVertexID, CacheAccessSample> cacheAccessSamples = Map.of();

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    private Map<JobVertexID, TaskTimeTotals> taskTimeTotals = Map.of();

    public CollectedMetrics(
            Map<JobVertexID, Map<ScalingMetric, Double>> vertexMetrics,
            Map<ScalingMetric, Double> globalMetrics) {
        this(vertexMetrics, globalMetrics, null);
    }

    public CollectedMetrics(
            Map<JobVertexID, Map<ScalingMetric, Double>> vertexMetrics,
            Map<ScalingMetric, Double> globalMetrics,
            Map<JobVertexID, MissRateCurve> missRateCurves) {
        this.vertexMetrics = vertexMetrics;
        this.globalMetrics = globalMetrics;
        setMissRateCurves(missRateCurves);
    }

    // Older runtimes and stored histories encoded unavailable measurements as empty points.
    public void setMissRateCurves(Map<JobVertexID, MissRateCurve> curves) {
        if (curves == null) {
            missRateCurves = null;
            return;
        }
        Map<JobVertexID, MissRateCurve> observed = new HashMap<>();
        curves.forEach(
                (vertex, curve) -> {
                    if (curve != null && curve.isUsable()) {
                        observed.put(vertex, curve);
                    }
                });
        missRateCurves = observed;
    }
}
