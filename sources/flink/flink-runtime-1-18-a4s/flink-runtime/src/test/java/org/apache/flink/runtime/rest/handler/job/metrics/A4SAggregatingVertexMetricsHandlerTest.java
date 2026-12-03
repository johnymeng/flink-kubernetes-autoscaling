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

package org.apache.flink.runtime.rest.handler.job.metrics;

import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.a4s.core.MissRateCurveObservation.Status;
import org.apache.flink.a4s.core.StackDistanceHistogram;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.MetricOptions;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ArchivedExecution;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionVertex;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraphID;
import org.apache.flink.runtime.executiongraph.ExecutionHistory;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.metrics.dump.MetricDump;
import org.apache.flink.runtime.metrics.dump.QueryScopeInfo;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricFetcher;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricFetcherImpl;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricStore;
import org.apache.flink.runtime.rest.handler.legacy.utils.ArchivedExecutionGraphBuilder;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.JobVertexIdPathParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.A4SAggregatedMetricsResponseBody;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.TestingRestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.util.TestLogger;
import org.apache.flink.util.concurrent.Executors;

import org.junit.Before;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

/** Tests for {@link A4SAggregatingVertexMetricsHandler}. */
public class A4SAggregatingVertexMetricsHandlerTest extends TestLogger {

    private static final Time TIMEOUT = Time.milliseconds(50L);

    private RestfulGateway restfulGateway;

    private JobID jobId;
    private JobVertexID jobVertexId;
    private MetricFetcher metricFetcher;
    private MetricStore metricStore;
    private A4SAggregatingVertexMetricsHandler handler;

    @Before
    public void setUp() {
        jobId = JobID.generate();
        jobVertexId = new JobVertexID();
        restfulGateway = gatewayWithRunningTasks(jobId, jobVertexId, 0);
        metricFetcher =
                new MetricFetcherImpl<>(
                        () -> null,
                        ignoredRpcAddress -> null,
                        Executors.directExecutor(),
                        TestingUtils.TIMEOUT,
                        MetricOptions.METRIC_FETCHER_UPDATE_INTERVAL.defaultValue());
        metricStore = metricFetcher.getMetricStore();

        GatewayRetriever<RestfulGateway> leaderRetriever =
                new GatewayRetriever<RestfulGateway>() {
                    @Override
                    public CompletableFuture<RestfulGateway> getFuture() {
                        return CompletableFuture.completedFuture(restfulGateway);
                    }
                };

        handler =
                new A4SAggregatingVertexMetricsHandler(
                        leaderRetriever,
                        TIMEOUT,
                        Collections.emptyMap(),
                        Executors.directExecutor(),
                        metricFetcher);
    }

    private HandlerRequest<EmptyRequestBody> createRequest(String jobId, String jobVertexId)
            throws Exception {
        Map<String, String> pathParameters = new HashMap<>();
        pathParameters.put(JobIDPathParameter.KEY, jobId);
        pathParameters.put(JobVertexIdPathParameter.KEY, jobVertexId);

        return HandlerRequest.resolveParametersAndCreate(
                EmptyRequestBody.getInstance(),
                handler.getMessageHeaders().getUnresolvedMessageParameters(),
                pathParameters,
                Collections.emptyMap(),
                Collections.emptyList());
    }

    @Test
    public void testShardsRequiresTheCurrentAttemptAndClipsFinalCacheSize() throws Exception {
        restfulGateway = gatewayWithRunningTasks(jobId, jobVertexId, 1);

        String histogram =
                StackDistanceHistogram.fromShardsMrcArray(
                                new long[] {
                                    Double.doubleToRawLongBits(1.0),
                                    7,
                                    3,
                                    8,
                                    4,
                                    4,
                                    0,
                                    0,
                                    0,
                                    0,
                                    1,
                                    0,
                                    1,
                                    2
                                })
                        .toMetricString();
        putHistogram(0, 0, histogram);
        HandlerRequest<EmptyRequestBody> request =
                createRequest(jobId.toString(), jobVertexId.toString());
        assertThat(
                handler.handleRequest(request, restfulGateway).get().getMrcStatus(),
                equalTo(Status.INCOMPLETE_HISTOGRAMS));

        putHistogram(0, 1, histogram);
        A4SAggregatedMetricsResponseBody response =
                handler.handleRequest(request, restfulGateway).get();
        assertThat(response.getMrcStatus(), equalTo(Status.AVAILABLE));
        List<MissRateCurve.Point> points = response.getCurve().orElseThrow().getPoints();
        assertThat(points, hasSize(3));
        assertThat(points.get(2).getCacheSizeBytes(), equalTo(8L));
        assertThat(points.get(2).getMissRate(), closeTo(0.5, 1e-9));
    }

    static RestfulGateway gatewayWithRunningTasks(
            JobID jobId, JobVertexID vertexId, int... currentAttempts) {
        return gatewayWithRunningTasks(jobId, Collections.singletonMap(vertexId, currentAttempts));
    }

    private static RestfulGateway gatewayWithRunningTasks(
            JobID jobId, Map<JobVertexID, int[]> attemptsByVertex) {
        ExecutionGraphID graphId = new ExecutionGraphID();
        Map<JobVertexID, ArchivedExecutionJobVertex> vertices = new HashMap<>();
        attemptsByVertex.forEach(
                (vertexId, attempts) ->
                        vertices.put(vertexId, runningVertex(graphId, vertexId, attempts)));
        ArchivedExecutionGraph graph =
                new ArchivedExecutionGraphBuilder().setJobID(jobId).setTasks(vertices).build();
        return new TestingRestfulGateway.Builder()
                .setRequestJobFunction(
                        requestedJobId -> {
                            assertThat(requestedJobId, equalTo(jobId));
                            return CompletableFuture.completedFuture(graph);
                        })
                .build();
    }

    private static ArchivedExecutionJobVertex runningVertex(
            ExecutionGraphID graphId, JobVertexID vertexId, int[] currentAttempts) {
        ArchivedExecutionVertex[] tasks = new ArchivedExecutionVertex[currentAttempts.length];
        for (int subtask = 0; subtask < tasks.length; subtask++) {
            ExecutionAttemptID attemptId =
                    new ExecutionAttemptID(
                            graphId,
                            new ExecutionVertexID(vertexId, subtask),
                            currentAttempts[subtask]);
            long[] timestamps = new long[ExecutionState.values().length];
            ArchivedExecution attempt =
                    new ArchivedExecution(
                            null,
                            null,
                            attemptId,
                            ExecutionState.RUNNING,
                            null,
                            null,
                            null,
                            timestamps,
                            timestamps);
            tasks[subtask] =
                    new ArchivedExecutionVertex(
                            subtask, vertexId.toString(), attempt, new ExecutionHistory(1));
        }
        return new ArchivedExecutionJobVertex(
                tasks,
                vertexId,
                vertexId.toString(),
                tasks.length,
                tasks.length,
                ResourceProfile.UNKNOWN,
                null);
    }

    @Test
    public void quickMrcWaitsForEveryCurrentAttempt() throws Exception {
        restfulGateway = gatewayWithRunningTasks(jobId, jobVertexId, 1, 1);
        HandlerRequest<EmptyRequestBody> request =
                createRequest(jobId.toString(), jobVertexId.toString());
        String raw = new StackDistanceHistogram(new long[] {1}, 0, 1, 1, 4096).toMetricString();
        putHistogram(0, 0, "invalid old value");
        putHistogram(0, 1, raw);
        assertThat(
                handler.handleRequest(request, restfulGateway).get().getMrcStatus(),
                equalTo(Status.INCOMPLETE_HISTOGRAMS));
        putHistogram(1, 0, raw);
        assertThat(
                handler.handleRequest(request, restfulGateway).get().getMrcStatus(),
                equalTo(Status.INCOMPLETE_HISTOGRAMS));
        putHistogram(1, 1, raw);
        A4SAggregatedMetricsResponseBody response =
                handler.handleRequest(request, restfulGateway).get();
        assertThat(response.getMrcStatus(), equalTo(Status.AVAILABLE));
        assertThat(
                response.getCurve().orElseThrow().getPoints().get(0).getCacheSizeBytes(),
                equalTo(8192L));
        // Legacy strict REST clients must continue to receive their original response shape.
        assertNull(response.getObservedParallelism());
        putHistogram(
                1, 1, new StackDistanceHistogram(new long[] {1}, 0, 2, 1, 4096).toMetricString());
        assertThat(
                handler.handleRequest(request, restfulGateway).get().getMrcStatus(),
                equalTo(Status.INVALID_HISTOGRAM));
    }

    private void putHistogram(int subtask, int attempt, String histogram) {
        metricStore.add(
                new MetricDump.GaugeDump(
                        new QueryScopeInfo.TaskQueryScopeInfo(
                                jobId.toString(), jobVertexId.toString(), subtask, attempt, ""),
                        "rocksdb_stack-distance-histogram",
                        histogram));
    }

    @Test
    public void testHandleRequestComputesScaledMrcFromSubtaskHistograms() throws Exception {
        restfulGateway = gatewayWithRunningTasks(jobId, jobVertexId, 0, 0);
        metricStore.add(
                new MetricDump.GaugeDump(
                        new QueryScopeInfo.TaskQueryScopeInfo(
                                jobId.toString(), jobVertexId.toString(), 0, 0, ""),
                        "stack-distance-histogram",
                        new StackDistanceHistogram(new long[] {4L, 2L, 1L}, 0L, 1, 1L, 4096L)
                                .toMetricString()));
        metricStore.add(
                new MetricDump.GaugeDump(
                        new QueryScopeInfo.TaskQueryScopeInfo(
                                jobId.toString(), jobVertexId.toString(), 1, 0, ""),
                        "foo.stack-distance-histogram",
                        new StackDistanceHistogram(new long[] {1L, 1L, 1L}, 0L, 1, 1L, 4096L)
                                .toMetricString()));

        A4SAggregatedMetricsResponseBody response =
                handler.handleRequest(
                                createRequest(jobId.toString(), jobVertexId.toString()),
                                restfulGateway)
                        .get();

        MissRateCurve curve = response.getCurve().orElseThrow();
        assertThat(curve.getPoints(), hasSize(3));
        assertThat(curve.getPoints().get(0).getCacheSizeBytes(), equalTo(8192L));
        assertThat(curve.getPoints().get(0).getMissRate(), closeTo(0.5, 1.0e-9));
        assertThat(curve.getPoints().get(1).getCacheSizeBytes(), equalTo(16384L));
        assertThat(curve.getPoints().get(1).getMissRate(), closeTo(0.2, 1.0e-9));
        assertThat(curve.getPoints().get(2).getCacheSizeBytes(), equalTo(24576L));
        assertThat(curve.getPoints().get(2).getMissRate(), closeTo(0.0, 1.0e-9));
    }

    @Test
    public void testHandleRequest_taskIdIsolation() throws Exception {
        metricStore.add(
                new MetricDump.GaugeDump(
                        new QueryScopeInfo.TaskQueryScopeInfo(
                                jobId.toString(), jobVertexId.toString(), 0, 0, ""),
                        "stack-distance-histogram",
                        new StackDistanceHistogram(new long[] {4L, 2L, 2L}, 0L, 1, 1L, 4096L)
                                .toMetricString()));

        JobVertexID jobVertexId2 = new JobVertexID();
        Map<JobVertexID, int[]> attemptsByVertex = new HashMap<>();
        attemptsByVertex.put(jobVertexId, new int[] {0});
        attemptsByVertex.put(jobVertexId2, new int[] {0});
        restfulGateway = gatewayWithRunningTasks(jobId, attemptsByVertex);
        metricStore.add(
                new MetricDump.GaugeDump(
                        new QueryScopeInfo.TaskQueryScopeInfo(
                                jobId.toString(), jobVertexId2.toString(), 0, 0, ""),
                        "stack-distance-histogram",
                        new StackDistanceHistogram(new long[] {1L, 1L, 1L}, 0L, 1, 1L, 4096L)
                                .toMetricString()));

        A4SAggregatedMetricsResponseBody response1 =
                handler.handleRequest(
                                createRequest(jobId.toString(), jobVertexId.toString()),
                                restfulGateway)
                        .get();

        MissRateCurve curve1 = response1.getCurve().orElseThrow();
        assertThat(curve1.getPoints(), hasSize(3));
        assertThat(curve1.getPoints().get(0).getCacheSizeBytes(), equalTo(4096L));
        assertThat(curve1.getPoints().get(0).getMissRate(), closeTo(0.5, 1.0e-9));
        assertThat(curve1.getPoints().get(1).getCacheSizeBytes(), equalTo(4096L * 2));
        assertThat(curve1.getPoints().get(1).getMissRate(), closeTo(0.25, 1.0e-9));
        assertThat(curve1.getPoints().get(2).getCacheSizeBytes(), equalTo(4096L * 3));
        assertThat(curve1.getPoints().get(2).getMissRate(), closeTo(0.0, 1.0e-9));

        A4SAggregatedMetricsResponseBody response2 =
                handler.handleRequest(
                                createRequest(jobId.toString(), jobVertexId2.toString()),
                                restfulGateway)
                        .get();
        MissRateCurve curve2 = response2.getCurve().orElseThrow();
        assertThat(curve2.getPoints(), hasSize(3));
        assertThat(curve2.getPoints().get(0).getCacheSizeBytes(), equalTo(4096L));
        assertThat(curve2.getPoints().get(0).getMissRate(), closeTo(2.0 / 3.0, 1.0e-9));
        assertThat(curve2.getPoints().get(1).getCacheSizeBytes(), equalTo(4096L * 2));
        assertThat(curve2.getPoints().get(1).getMissRate(), closeTo(1.0 / 3.0, 1.0e-9));
        assertThat(curve2.getPoints().get(2).getCacheSizeBytes(), equalTo(4096L * 3));
        assertThat(curve2.getPoints().get(2).getMissRate(), closeTo(0, 1.0e-9));
    }

    @Test
    public void testHandleRequest_incorrectNameIgnored() throws Exception {
        metricStore.add(
                new MetricDump.GaugeDump(
                        new QueryScopeInfo.TaskQueryScopeInfo(
                                jobId.toString(), jobVertexId.toString(), 0, 0, ""),
                        "foo",
                        new StackDistanceHistogram(new long[] {4L, 2L, 1L}, 0L, 1, 1L, 4096L)
                                .toMetricString()));
        A4SAggregatedMetricsResponseBody response =
                handler.handleRequest(
                                createRequest(jobId.toString(), jobVertexId.toString()),
                                restfulGateway)
                        .get();

        assertThat(response.getMrcStatus(), equalTo(Status.HISTOGRAM_UNAVAILABLE));
        assertFalse(response.getCurve().isPresent());
    }

    @Test
    public void testHandleRequestReturnsAbsentCurveWhenTaskMetricStoreMissing() throws Exception {
        A4SAggregatedMetricsResponseBody response =
                handler.handleRequest(
                                createRequest(jobId.toString(), jobVertexId.toString()),
                                restfulGateway)
                        .get();

        assertThat(response.getMrcStatus(), equalTo(Status.TASK_METRICS_UNAVAILABLE));
        assertFalse(response.getCurve().isPresent());
    }

    @Test
    public void testHandleRequestReportsMalformedHistogram() throws Exception {
        metricStore.add(
                new MetricDump.GaugeDump(
                        new QueryScopeInfo.TaskQueryScopeInfo(
                                jobId.toString(), jobVertexId.toString(), 0, 0, ""),
                        "stack-distance-histogram",
                        "{\"bucketCounts\": [1, \"bad\", 3]}"));

        A4SAggregatedMetricsResponseBody response =
                handler.handleRequest(
                                createRequest(jobId.toString(), jobVertexId.toString()),
                                restfulGateway)
                        .get();
        assertThat(response.getMrcStatus(), equalTo(Status.INVALID_HISTOGRAM));
        assertFalse(response.getCurve().isPresent());
    }
}
