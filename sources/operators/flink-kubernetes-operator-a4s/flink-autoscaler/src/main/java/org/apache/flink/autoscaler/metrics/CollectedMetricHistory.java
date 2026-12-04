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

import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.utils.a4s.A4SAggregatedMetricsResponseBody.CacheCounters;
import org.apache.flink.autoscaler.utils.a4s.A4SAggregatedMetricsResponseBody.StateAccessTiming;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import lombok.Data;
import lombok.Setter;

import java.time.Instant;
import java.util.Map;
import java.util.SortedMap;

/** Topology and collected metric history. */
@Data
public class CollectedMetricHistory {
    final JobTopology jobTopology;
    final SortedMap<Instant, CollectedMetrics> metricHistory;
    final Instant jobRunningTs;

    /** Latest verified source counters. These do not belong to the persisted rate history. */
    @Setter private Map<JobVertexID, Long> observedSourceBacklogs = Map.of();

    @Setter private Map<JobVertexID, Long> observedBlockCacheCapacities = Map.of();
    @Setter private Map<JobVertexID, Long> observedBlockCacheUsage = Map.of();
    @Setter private Map<JobVertexID, CacheCounters> observedBlockCacheCounters = Map.of();
    @Setter private Map<JobVertexID, StateAccessTiming> observedStateAccessTiming = Map.of();
    @Setter private Map<JobVertexID, Long> observedStateSizes = Map.of();
    @Setter private boolean fullyCollected;
}
