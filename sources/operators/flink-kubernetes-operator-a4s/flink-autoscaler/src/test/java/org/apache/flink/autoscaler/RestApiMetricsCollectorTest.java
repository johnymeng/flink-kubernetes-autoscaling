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

package org.apache.flink.autoscaler;

import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.a4s.core.MissRateCurveObservation.Status;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.metrics.FlinkMetric;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.topology.ShipStrategy;
import org.apache.flink.autoscaler.topology.VertexInfo;
import org.apache.flink.autoscaler.utils.a4s.A4SAggregatedMetricsResponseBody;
import org.apache.flink.autoscaler.utils.a4s.A4SAggregatedVertexMetricsHeaders;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.highavailability.nonha.standalone.StandaloneClientHAServices;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.rest.messages.EmptyResponseBody;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.MessageParameters;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregateTaskManagerMetricsParameters;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedMetric;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedMetricsResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsHeaders;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedTaskManagerMetricsHeaders;
import org.apache.flink.runtime.rest.messages.job.metrics.Metric;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricsFilterParameter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** Tests for {@link RestApiMetricsCollector}. */
class RestApiMetricsCollectorTest {

    private static final String GC_METRIC_NAME = "Status.JVM.GarbageCollector.All.TimeMsPerSecond";
    private static final String HEAP_MAX_NAME = "Status.JVM.Memory.Heap.Max";
    private static final String HEAP_USED_NAME = "Status.JVM.Memory.Heap.Used";
    private static final String MANAGED_MEMORY_NAME = "Status.Flink.Memory.Managed.Used";
    private static final String METASPACE_MEMORY_NAME = "Status.JVM.Memory.Metaspace.Used";

    @Test
    void testAggregateMultiplePendingRecordsMetricsPerSource() throws Exception {
        var collector = new RestApiMetricsCollector<JobID, JobAutoScalerContext<JobID>>();

        JobVertexID jobVertexID = new JobVertexID();
        var flinkMetrics =
                Map.of(
                        "a.pendingRecords", FlinkMetric.PENDING_RECORDS,
                        "b.pendingRecords", FlinkMetric.PENDING_RECORDS);
        var metrics = Map.of(jobVertexID, flinkMetrics);

        var aggregatedMetricsResponse =
                List.of(
                        new AggregatedMetric(
                                "a.pendingRecords",
                                Double.NaN,
                                Double.NaN,
                                Double.NaN,
                                100.,
                                Double.NaN),
                        new AggregatedMetric(
                                "b.pendingRecords",
                                Double.NaN,
                                Double.NaN,
                                Double.NaN,
                                100.,
                                Double.NaN),
                        new AggregatedMetric(
                                "c.unrelated",
                                Double.NaN,
                                Double.NaN,
                                Double.NaN,
                                100.,
                                Double.NaN));

        var conf = new Configuration();
        var restClusterClient =
                new RestClusterClient<>(
                        conf,
                        "test-cluster",
                        (c, e) -> new StandaloneClientHAServices("localhost")) {
                    @Override
                    public <
                                    M extends MessageHeaders<R, P, U>,
                                    U extends MessageParameters,
                                    R extends RequestBody,
                                    P extends ResponseBody>
                            CompletableFuture<P> sendRequest(
                                    M messageHeaders, U messageParameters, R request) {
                        if (messageHeaders instanceof AggregatedSubtaskMetricsHeaders) {
                            return (CompletableFuture<P>)
                                    CompletableFuture.completedFuture(
                                            new AggregatedMetricsResponseBody(
                                                    aggregatedMetricsResponse));
                        }
                        return (CompletableFuture<P>)
                                CompletableFuture.completedFuture(EmptyResponseBody.getInstance());
                    }
                };

        JobID jobID = new JobID();
        var context =
                new JobAutoScalerContext<>(
                        jobID,
                        jobID,
                        JobStatus.RUNNING,
                        conf,
                        new UnregisteredMetricsGroup(),
                        () -> restClusterClient);

        var jobVertexIDMapMap = collector.queryAllAggregatedMetrics(context, metrics);

        assertEquals(1, jobVertexIDMapMap.size());
        Map<FlinkMetric, AggregatedMetric> vertexMetrics = jobVertexIDMapMap.get(jobVertexID);
        Assertions.assertNotNull(vertexMetrics);
        AggregatedMetric pendingRecordsMetric = vertexMetrics.get(FlinkMetric.PENDING_RECORDS);
        Assertions.assertNotNull(pendingRecordsMetric);
        assertEquals(pendingRecordsMetric.getSum(), 200);
    }

    @Test
    @Timeout(60)
    void testJmMetricCollection() throws Exception {
        try (MiniCluster miniCluster =
                new MiniCluster(
                        new MiniClusterConfiguration.Builder()
                                .setNumTaskManagers(1)
                                .setNumSlotsPerTaskManager(3)
                                .build())) {
            miniCluster.start();
            var client =
                    new RestClusterClient<>(
                            new Configuration(),
                            "cluster",
                            (c, e) ->
                                    new StandaloneClientHAServices(
                                            miniCluster.getRestAddress().get().toString()));
            var collector = new RestApiMetricsCollector<>();
            Map<FlinkMetric, Metric> flinkMetricMetricMap = new HashMap<>();
            // Metrics might not be available yet so retry the query until it returns results or the
            // timeout reached.
            await().atMost(Duration.ofSeconds(60))
                    .until(
                            () -> {
                                final Map<FlinkMetric, Metric> results =
                                        collector.queryJmMetrics(
                                                client,
                                                Map.of(
                                                        "taskSlotsTotal",
                                                        FlinkMetric.NUM_TASK_SLOTS_TOTAL,
                                                        "taskSlotsAvailable",
                                                        FlinkMetric.NUM_TASK_SLOTS_AVAILABLE));
                                flinkMetricMetricMap.putAll(results);
                                return !results.isEmpty();
                            });

            assertThat(flinkMetricMetricMap)
                    .hasSize(2)
                    .hasEntrySatisfying(
                            FlinkMetric.NUM_TASK_SLOTS_TOTAL,
                            metricValue -> assertMetricValueIs(metricValue, 3))
                    .hasEntrySatisfying(
                            FlinkMetric.NUM_TASK_SLOTS_AVAILABLE,
                            metricValue -> assertMetricValueIs(metricValue, 3));
        }
    }

    @Test
    void testTmMetricCollection() throws Exception {

        var metricValues = new HashMap<String, AggregatedMetric>();

        var conf = new Configuration();
        var client =
                new RestClusterClient<>(
                        conf,
                        "test-cluster",
                        (c, e) -> new StandaloneClientHAServices("localhost")) {
                    @Override
                    public <
                                    M extends MessageHeaders<R, P, U>,
                                    U extends MessageParameters,
                                    R extends RequestBody,
                                    P extends ResponseBody>
                            CompletableFuture<P> sendRequest(M headers, U parameters, R request) {
                        if (headers instanceof AggregatedTaskManagerMetricsHeaders) {
                            var p = (AggregateTaskManagerMetricsParameters) parameters;
                            var filterParam =
                                    (MetricsFilterParameter)
                                            p.getQueryParameters().iterator().next();

                            if (filterParam.getValue() == null
                                    || filterParam.getValue().isEmpty()) {
                                fail("Metric names should not be queried");
                            } else {
                                var names = filterParam.getValue();
                                List<AggregatedMetric> out;
                                if (names.stream().allMatch(metricValues::containsKey)) {
                                    out =
                                            filterParam.getValue().stream()
                                                    .map(metricValues::get)
                                                    .collect(Collectors.toList());
                                } else {
                                    out = List.of();
                                }
                                return (CompletableFuture<P>)
                                        CompletableFuture.completedFuture(
                                                new AggregatedMetricsResponseBody(out));
                            }
                        }
                        throw new UnsupportedOperationException();
                    }
                };
        var jobID = new JobID();
        var context =
                new JobAutoScalerContext<>(
                        jobID,
                        jobID,
                        JobStatus.RUNNING,
                        conf,
                        new UnregisteredMetricsGroup(),
                        () -> client);
        var collector = new RestApiMetricsCollector<JobID, JobAutoScalerContext<JobID>>();

        assertThrows(RuntimeException.class, () -> collector.queryTmMetrics(context));

        // Test only heap metrics available
        var heapMax = new AggregatedMetric(HEAP_MAX_NAME, null, 100., null, null, Double.NaN);
        var heapUsed = new AggregatedMetric(HEAP_USED_NAME, null, 50., null, null, Double.NaN);
        var managedUsed =
                new AggregatedMetric(MANAGED_MEMORY_NAME, null, 42., null, null, Double.NaN);
        var metaspaceUsed =
                new AggregatedMetric(METASPACE_MEMORY_NAME, null, 11., null, null, Double.NaN);
        metricValues.put(HEAP_MAX_NAME, heapMax);
        metricValues.put(HEAP_USED_NAME, heapUsed);
        metricValues.put(MANAGED_MEMORY_NAME, managedUsed);
        metricValues.put(METASPACE_MEMORY_NAME, metaspaceUsed);

        assertMetricsEquals(
                Map.of(
                        FlinkMetric.HEAP_MEMORY_MAX,
                        heapMax,
                        FlinkMetric.HEAP_MEMORY_USED,
                        heapUsed,
                        FlinkMetric.MANAGED_MEMORY_USED,
                        managedUsed,
                        FlinkMetric.METASPACE_MEMORY_USED,
                        metaspaceUsed),
                collector.queryTmMetrics(context));
        collector.cleanup(context.getJobKey());

        // Test all metrics available
        var gcTime = new AggregatedMetric(GC_METRIC_NAME, null, 150., null, null, Double.NaN);
        metricValues.put(GC_METRIC_NAME, gcTime);

        assertMetricsEquals(
                Map.of(
                        FlinkMetric.HEAP_MEMORY_MAX,
                        heapMax,
                        FlinkMetric.HEAP_MEMORY_USED,
                        heapUsed,
                        FlinkMetric.MANAGED_MEMORY_USED,
                        managedUsed,
                        FlinkMetric.METASPACE_MEMORY_USED,
                        metaspaceUsed,
                        FlinkMetric.TOTAL_GC_TIME_PER_SEC,
                        gcTime),
                collector.queryTmMetrics(context));

        // Make sure we don't query the names again
        collector.queryTmMetrics(context);
        collector.queryTmMetrics(context);
    }

    @Test
    void testQueryVertexMissRateCurve() throws Exception {
        var conf = new Configuration();
        MissRateCurve mrc =
                new MissRateCurve(
                        List.of(
                                new MissRateCurve.Point(1048576L, 0.5),
                                new MissRateCurve.Point(2097152L, 0.25)));
        var responseBody =
                new java.util.concurrent.atomic.AtomicReference<>(
                        new A4SAggregatedMetricsResponseBody(mrc));
        var client =
                new RestClusterClient<>(
                        conf,
                        "test-cluster",
                        (c, e) -> new StandaloneClientHAServices("localhost")) {
                    @Override
                    public <
                                    M extends MessageHeaders<R, P, U>,
                                    U extends MessageParameters,
                                    R extends RequestBody,
                                    P extends ResponseBody>
                            CompletableFuture<P> sendRequest(M headers, U parameters, R request) {
                        if (headers instanceof A4SAggregatedVertexMetricsHeaders) {
                            var filter =
                                    (MetricsFilterParameter)
                                            parameters.getQueryParameters().iterator().next();
                            assertThat(filter.getValue())
                                    .contains("observedParallelism", "cacheAccessSample")
                                    .doesNotContain(
                                            "observedSourceBacklogRecords", "observedTaskTimes");
                            return (CompletableFuture<P>)
                                    CompletableFuture.completedFuture(responseBody.get());
                        }
                        return (CompletableFuture<P>)
                                CompletableFuture.completedFuture(EmptyResponseBody.getInstance());
                    }
                };

        JobID jobID = new JobID();
        var context =
                new JobAutoScalerContext<>(
                        jobID,
                        jobID,
                        JobStatus.RUNNING,
                        conf,
                        new UnregisteredMetricsGroup(),
                        () -> client);

        var collector = new RestApiMetricsCollector<JobID, JobAutoScalerContext<JobID>>();
        var curve =
                collector
                        .queryVertexMissRateCurve(context, jobID, new JobVertexID())
                        .getCurve()
                        .orElseThrow();

        assertThat(curve.getPoints()).hasSize(2);
        assertThat(curve.getPoints().get(0).getCacheSizeBytes()).isEqualTo(1048576L);
        assertThat(curve.getPoints().get(1).getMissRate()).isEqualTo(0.25);

        var vertex = new JobVertexID();
        var topology = new JobTopology(new VertexInfo(vertex, Map.of(), 2, 4));
        assertThat(
                        ScalingMetricCollector.qualifiedCurves(
                                topology,
                                collector.queryAllA4sMetrics(context, topology, List.of(vertex))))
                .isEmpty();
        responseBody.set(new A4SAggregatedMetricsResponseBody(null, mrc, 1));
        assertThat(
                        ScalingMetricCollector.qualifiedCurves(
                                topology,
                                collector.queryAllA4sMetrics(context, topology, List.of(vertex))))
                .isEmpty();
        responseBody.set(new A4SAggregatedMetricsResponseBody(null, mrc, 2));
        assertThat(
                        ScalingMetricCollector.qualifiedCurves(
                                topology,
                                collector.queryAllA4sMetrics(context, topology, List.of(vertex))))
                .containsOnlyKeys(vertex);
    }

    @Test
    void requestsObservedBacklogOnlyForA4sSources() throws Exception {
        var source = new JobVertexID();
        var sink = new JobVertexID();
        var topology =
                new JobTopology(
                        new VertexInfo(source, Map.of(), 2, 8),
                        new VertexInfo(sink, Map.of(source, ShipStrategy.REBALANCE), 2, 8));
        var jobId = new JobID();
        var conf = new Configuration();
        conf.set(AutoScalerOptions.A4S_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_ENGINE, AutoScalerOptions.A4sEngine.CORE_EMBEDDED);
        conf.set(AutoScalerOptions.JUSTIN_ENABLED, true);
        var context =
                new JobAutoScalerContext<>(
                        jobId,
                        jobId,
                        JobStatus.RUNNING,
                        conf,
                        new UnregisteredMetricsGroup(),
                        () ->
                                new RestClusterClient<String>(
                                        conf,
                                        "test-cluster",
                                        (c, e) -> new StandaloneClientHAServices("localhost")) {
                                    @Override
                                    public <
                                                    M extends MessageHeaders<R, P, U>,
                                                    U extends MessageParameters,
                                                    R extends RequestBody,
                                                    P extends ResponseBody>
                                            CompletableFuture<P> sendRequest(
                                                    M headers, U parameters, R request) {
                                        assertThat(headers)
                                                .isSameAs(
                                                        A4SAggregatedVertexMetricsHeaders
                                                                .getInstance());
                                        String url =
                                                MessageParameters.resolveUrl(
                                                        headers.getTargetRestEndpointURL(),
                                                        parameters);
                                        boolean isSource = url.contains(source.toHexString());
                                        assertEquals(
                                                isSource,
                                                url.contains("observedSourceBacklogRecords"));
                                        assertTrue(url.contains("observedTaskTimes"));
                                        assertThat(url).doesNotContain("cacheAccessSample");
                                        return CompletableFuture.completedFuture(
                                                headers.getResponseClass()
                                                        .cast(
                                                                new A4SAggregatedMetricsResponseBody(
                                                                        Status
                                                                                .HISTOGRAM_UNAVAILABLE,
                                                                        null,
                                                                        isSource ? 0L : null)));
                                    }
                                });
        var collector = new RestApiMetricsCollector<JobID, JobAutoScalerContext<JobID>>();
        var observations = collector.queryAllA4sMetrics(context, topology, List.of(source, sink));
        assertEquals(0L, observations.get(source).getObservedSourceBacklogRecords());
        assertThat(observations.get(sink).getObservedSourceBacklogRecords()).isNull();
    }

    private static void assertMetricsEquals(
            Map<FlinkMetric, AggregatedMetric> expected,
            Map<FlinkMetric, AggregatedMetric> actual) {
        assertEquals(expected.keySet(), actual.keySet());
        expected.forEach(
                (k, v) -> {
                    var a = actual.get(k);
                    assertEquals(v.getId(), a.getId(), k.name());
                    assertEquals(v.getMin(), a.getMin(), k.name());
                    assertEquals(v.getMax(), a.getMax(), k.name());
                    assertEquals(v.getAvg(), a.getAvg(), k.name());
                    assertEquals(v.getSum(), a.getSum(), k.name());
                });
    }

    private static void assertMetricValueIs(Metric metricValue, int expected) {
        assertThat(metricValue.getValue()).asInt().isEqualTo(expected);
    }
}
