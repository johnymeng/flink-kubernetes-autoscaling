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

package org.apache.flink.autoscaler.a4s;

import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.autoscaler.JobAutoScalerContext;
import org.apache.flink.autoscaler.ScalingSummary;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.metrics.EvaluatedMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedScalingMetric;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.topology.VertexInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import io.a4s.api.PolicyConfiguration;
import io.a4s.api.ScalingPlan;
import io.a4s.core.A4sPolicy;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Flink118A4sAdapterTest {
    private static final long MIB = 1024 * 1024L;
    private final JobVertexID join = new JobVertexID();
    private final JobTopology topology = new JobTopology(new VertexInfo(join, Map.of(), 1, 4));
    private final Flink118A4sAdapter adapter = new Flink118A4sAdapter();
    private final Instant now = Instant.ofEpochSecond(10);

    @Test
    void convertsFromAggregateMrcToManagedBytesThroughTheFlinkRequest() {
        var request = request(new Configuration(), 40 * MIB);
        assertTrue(request.snapshot.operators.get(0).cacheSensitive);
        assertEquals(PolicyConfiguration.Mode.CACHE, request.policy.mode);
        assertEquals(40 * MIB, request.snapshot.operators.get(0).current.cachePerTaskBytes);
        var plan = new A4sPolicy().evaluate(request);
        assertEquals(ScalingPlan.Action.RESCALE, plan.action);
        var decision = plan.operators.get(join.toHexString());
        assertEquals(4, decision.target.parallelism);
        assertEquals(400 * MIB, decision.targetTotalCacheBytes);
        assertEquals(120 * MIB, decision.target.managedMemoryPerTaskBytes);
        assertTrue(adapter.accepts(request, plan, now));
    }

    @Test
    void retainsManagedBytesWhenRocksDbUsesFixedMemoryOrReportsAnotherCapacity() {
        var fixedPerWorker = new Configuration();
        fixedPerWorker.setString("state.backend.rocksdb.memory.fixed-per-tm", "64m");
        var disabled = new Configuration();
        disabled.setBoolean("state.backend.rocksdb.memory.managed", false);
        for (var request :
                List.of(
                        request(fixedPerWorker, 40 * MIB),
                        request(disabled, 40 * MIB),
                        request(new Configuration(), 39 * MIB))) {
            assertFalse(request.snapshot.operators.get(0).cacheSensitive);
            var plan = new A4sPolicy().evaluate(request);
            assertEquals(ScalingPlan.Action.RESCALE, plan.action);
            var target = plan.operators.get(join.toHexString()).target;
            assertEquals(4, target.parallelism);
            assertEquals(48 * MIB, target.managedMemoryPerTaskBytes);
            assertNull(target.cachePerTaskBytes);
        }
    }

    @Test
    void explicitlyOptsIntoSingleRescalePolicy() {
        var config = new Configuration();
        assertFalse(request(config, 40 * MIB).policy.singleRescaleEnabled);

        config.set(AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED, true);
        assertTrue(request(config, 40 * MIB).policy.singleRescaleEnabled);
    }

    @Test
    void productionSkipsRecordingEvenWhenAFileIsConfigured() {
        var config = new Configuration();
        config.set(AutoScalerOptions.A4S_SNAPSHOT_RECORD_FILE, "invalid/path.jsonl");
        var request = request(config, 40 * MIB);
        var plan = new A4sPolicy().evaluate(request);

        assertDoesNotThrow(() -> adapter.record(config, request, plan));

        config.set(AutoScalerOptions.A4S_DEBUG_ENABLED, true);
        assertThrows(IOException.class, () -> adapter.record(config, request, plan));
    }

    @Test
    void shadowForecastStartsRestCollectionOnlyInDebugMode() {
        var config = new Configuration();
        config.setString("job.autoscaler.a4s.write-pressure.shadow-metric", "rocksdb.test-metric");
        var clientRequests = new AtomicInteger();
        var context =
                new JobAutoScalerContext<>(
                        "test",
                        null,
                        null,
                        config,
                        null,
                        () -> {
                            clientRequests.incrementAndGet();
                            throw new IOException(
                                    "Test stops before opening a Flink REST connection");
                        });
        var request = request(config, 40 * MIB);
        var plan = new A4sPolicy().evaluate(request);
        var observer = new FlinkWritePressureObserver();

        observer.observe(context, request, plan);
        assertEquals(0, clientRequests.get());

        config.set(AutoScalerOptions.A4S_DEBUG_ENABLED, true);
        observer.observe(context, request, plan);
        assertEquals(1, clientRequests.get());
    }

    private io.a4s.api.EvaluationRequest request(Configuration conf, long observedCapacity) {
        var metrics = Map.of(ScalingMetric.TARGET_DATA_RATE, EvaluatedScalingMetric.avg(80_000));
        var evaluated =
                new EvaluatedMetrics(
                        Map.of(join, metrics),
                        Map.of(),
                        Map.of(
                                join,
                                new MissRateCurve(
                                        List.of(
                                                new MissRateCurve.Point(0, 0.9),
                                                new MissRateCurve.Point(400 * MIB, 0.005),
                                                new MissRateCurve.Point(800 * MIB, 0.001)))));
        evaluated.setObservedBlockCacheCapacities(Map.of(join, observedCapacity));
        evaluated.setWindowStart(now.minusSeconds(1));
        evaluated.setWindowEnd(now);
        return adapter.request(
                "job",
                "generation",
                now,
                topology,
                evaluated,
                Map.of(join, new ScalingSummary(1, 4, metrics)),
                Map.of(
                        join,
                        ResourceProfile.newBuilder()
                                .setCpuCores(1.0)
                                .setManagedMemoryMB(48)
                                .build()),
                conf,
                true,
                Map.of());
    }
}
