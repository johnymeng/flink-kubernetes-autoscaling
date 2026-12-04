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

import org.apache.flink.a4s.core.CacheAccessSample;
import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.a4s.core.MissRateCurveObservation.Status;
import org.apache.flink.a4s.core.StackDistanceHistogram;
import org.apache.flink.a4s.logging.A4SMetricsFlowStep;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.AccessExecutionVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricFetcher;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricStore;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.JobVertexIdPathParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.A4SAggregatedMetricsResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.A4SAggregatedVertexMetricsHeaders;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsParameters;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricsFilterParameter;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;

import static java.util.concurrent.CompletableFuture.completedFuture;

/** Request handler that returns A4S-specific aggregated metrics for a job vertex. */
public class A4SAggregatingVertexMetricsHandler
        extends AbstractRestHandler<
                RestfulGateway,
                EmptyRequestBody,
                A4SAggregatedMetricsResponseBody,
                AggregatedSubtaskMetricsParameters> {

    private static final String STACK_DISTANCE_HISTOGRAM_METRIC_NAME = "stack-distance-histogram";
    private static final String ROCKSDB_SANITIZED_HISTOGRAM_METRIC_NAME =
            "rocksdb_" + STACK_DISTANCE_HISTOGRAM_METRIC_NAME;

    private final Executor executor;
    private final MetricFetcher fetcher;

    public A4SAggregatingVertexMetricsHandler(
            GatewayRetriever<? extends RestfulGateway> leaderRetriever,
            Time timeout,
            Map<String, String> responseHeaders,
            Executor executor,
            MetricFetcher fetcher) {
        super(
                leaderRetriever,
                timeout,
                responseHeaders,
                A4SAggregatedVertexMetricsHeaders.getInstance());
        this.executor = executor;
        this.fetcher = fetcher;
    }

    @Override
    protected CompletableFuture<A4SAggregatedMetricsResponseBody> handleRequest(
            @Nonnull HandlerRequest<EmptyRequestBody> request, @Nonnull RestfulGateway gateway)
            throws RestHandlerException {
        JobID jobId = request.getPathParameter(JobIDPathParameter.class);
        JobVertexID vertexID = request.getPathParameter(JobVertexIdPathParameter.class);

        var fields = request.getQueryParameter(MetricsFilterParameter.class);
        boolean includeParallelism = fields.contains(A4SAggregatedMetricsResponseBody.FIELD_NAME_OBSERVED_PARALLELISM);
        boolean includeAccesses = fields.contains(A4SAggregatedMetricsResponseBody.FIELD_NAME_CACHE_ACCESSES);
        return CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return processRequest(jobId, vertexID, gateway, includeParallelism, includeAccesses);
                            } catch (Exception e) {
                                log.warn(
                                        "A4S [{}]: jobId={} vertexId={} message={}",
                                        A4SMetricsFlowStep.HANDLER_FAILED.name(),
                                        jobId,
                                        vertexID,
                                        e.getMessage(),
                                        e);
                                throw new CompletionException(
                                        new RestHandlerException(
                                                "Could not retrieve A4S metrics.",
                                                HttpResponseStatus.INTERNAL_SERVER_ERROR));
                            }
                        },
                        this.executor)
                .thenCompose(response -> response);
    }

    private CompletableFuture<A4SAggregatedMetricsResponseBody> processRequest(
            JobID jobId, JobVertexID vertexID, RestfulGateway gateway, boolean includeParallelism,
            boolean includeAccesses) {
        this.fetcher.update();
        MetricStore store = this.fetcher.getMetricStore();

        MetricStore.TaskMetricStore taskMetricStore =
                store.getTaskMetricStore(jobId.toString(), vertexID.toString());
        if (taskMetricStore == null || taskMetricStore.getAllSubtaskMetricStores().isEmpty()) {
            return completedFuture(
                    new A4SAggregatedMetricsResponseBody(Status.TASK_METRICS_UNAVAILABLE, null));
        }
        return gateway.requestJob(jobId, timeout)
                .thenApply(
                        graph ->
                                buildResponse(
                                        store,
                                        jobId,
                                        vertexID,
                                        graph.getJobVertex(vertexID),
                                        includeParallelism,
                                        includeAccesses));
    }

    private A4SAggregatedMetricsResponseBody buildResponse(
            MetricStore store,
            JobID jobId,
            JobVertexID vertexID,
            @Nullable AccessExecutionJobVertex vertex,
            boolean includeParallelism,
            boolean includeAccesses) {
        if (vertex == null
                || vertex.getParallelism() <= 0
                || vertex.getTaskVertices().length != vertex.getParallelism()) {
            return new A4SAggregatedMetricsResponseBody(Status.INCOMPLETE_HISTOGRAMS, null);
        }

        try {
            List<StackDistanceHistogram> histograms = new ArrayList<>();
            var roster = new StringJoiner(",");
            long records = 0;
            long cumulativeLookups = 0;
            Long uniformCapacity = null;
            boolean accessSampleComplete = includeAccesses;
            boolean uniformCapacityAvailable = includeAccesses;
            for (AccessExecutionVertex task : vertex.getTaskVertices()) {
                if (task.getExecutionState() != ExecutionState.RUNNING
                        || task.getCurrentExecutions().size() != 1) {
                    return new A4SAggregatedMetricsResponseBody(Status.INCOMPLETE_HISTOGRAMS, null);
                }
                MetricStore.ComponentMetricStore attempt =
                        store.getSubtaskAttemptMetricStore(
                                jobId.toString(),
                                vertexID.toString(),
                                task.getParallelSubtaskIndex(),
                                task.getCurrentExecutionAttempt().getAttemptNumber());
                if (attempt == null) {
                    return new A4SAggregatedMetricsResponseBody(Status.INCOMPLETE_HISTOGRAMS, null);
                }
                String raw = getStackDistanceHistogramRaw(attempt.metrics);
                if (raw != null && !raw.isEmpty()) {
                    StackDistanceHistogram histogram = StackDistanceHistogram.fromMetricString(raw);
                    if (histogram.getNumPartitions() != 1) {
                        throw new IllegalArgumentException(
                                "Expected a single-partition histogram per subtask");
                    }
                    histograms.add(histogram);
                    if (includeAccesses) {
                        Long taskRecords = nonnegativeCounter(attempt.getMetric(MetricNames.IO_NUM_RECORDS_IN));
                        Long lookups = histogram.getCumulativeReferences();
                        if (taskRecords == null || lookups == null || histogram.getReferenceEpoch() == null) {
                            accessSampleComplete = false;
                        } else {
                            roster.add(histogram.getReferenceEpoch() + "/" + task.getCurrentExecutionAttempt().getAttemptId());
                            records = Math.addExact(records, taskRecords);
                            cumulativeLookups = Math.addExact(cumulativeLookups, lookups);
                        }
                        Long capacity = taskCacheCapacity(attempt.metrics);
                        if (capacity == null || (uniformCapacity != null && !uniformCapacity.equals(capacity))) {
                            uniformCapacityAvailable = false;
                        }
                        uniformCapacity = capacity;
                    }
                }
            }
            if (histograms.isEmpty()) {
                return new A4SAggregatedMetricsResponseBody(Status.HISTOGRAM_UNAVAILABLE, null);
            }
            int parallelism = vertex.getParallelism();
            if (histograms.size() != parallelism) {
                return new A4SAggregatedMetricsResponseBody(Status.INCOMPLETE_HISTOGRAMS, null);
            }
            StackDistanceHistogram merged =
                    histograms.stream().anyMatch(histogram -> histogram.getShards() != null)
                            ? StackDistanceHistogram.mergeShards(histograms, parallelism)
                            : StackDistanceHistogram.merge(histograms);
            long totalFrequency = merged.getTotalFrequency();
            if (totalFrequency == 0) {
                return new A4SAggregatedMetricsResponseBody(Status.NO_SAMPLES, null);
            }
            if (histograms.stream().anyMatch(histogram -> histogram.getTotalFrequency() == 0)) {
                return new A4SAggregatedMetricsResponseBody(Status.INCOMPLETE_HISTOGRAMS, null);
            }
            if (totalFrequency == merged.getCompleteMisses()) {
                return new A4SAggregatedMetricsResponseBody(Status.NO_FINITE_BUCKETS, null);
            }
            var accessSample = accessSampleComplete
                    ? new CacheAccessSample(roster.toString(), cumulativeLookups, records,
                            uniformCapacityAvailable ? uniformCapacity : null)
                    : null;
            return new A4SAggregatedMetricsResponseBody(
                    Status.AVAILABLE,
                    MissRateCurve.fromStackDistanceHistogram(merged),
                    includeParallelism ? parallelism : null,
                    accessSample);
        } catch (IllegalArgumentException | ArithmeticException e) {
            return invalidHistogram(jobId, vertexID, e);
        }
    }

    @Nullable
    private static Long nonnegativeCounter(@Nullable String value) {
        if (value == null) {
            return null;
        }
        try {
            long count = Long.parseLong(value);
            return count >= 0 ? count : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    @Nullable
    private static Long taskCacheCapacity(Map<String, String> metrics) {
        Long capacity = null;
        for (var entry : metrics.entrySet()) {
            String name = entry.getKey();
            if (name.endsWith(".rocksdb_block-cache-capacity")
                    || name.endsWith(".rocksdb.block-cache-capacity")) {
                Long value = nonnegativeCounter(entry.getValue());
                if (value == null || value == 0 || (capacity != null && !capacity.equals(value))) {
                    return null;
                }
                capacity = value;
            }
        }
        return capacity;
    }

    private A4SAggregatedMetricsResponseBody invalidHistogram(
            JobID jobId, JobVertexID vertexID, RuntimeException e) {
        log.debug("Invalid RocksDB histogram for job {} vertex {}", jobId, vertexID, e);
        return new A4SAggregatedMetricsResponseBody(Status.INVALID_HISTOGRAM, null);
    }

    @Nullable
    private String getStackDistanceHistogramRaw(Map<String, String> metrics) {
        String histogram = null;
        for (Map.Entry<String, String> metricEntry : metrics.entrySet()) {
            String metricKey = metricEntry.getKey();
            String metricValue = metricEntry.getValue();
            if (metricKey == null || metricValue == null) {
                continue;
            }
            if (metricKey.equals(STACK_DISTANCE_HISTOGRAM_METRIC_NAME)
                    || metricKey.endsWith("." + STACK_DISTANCE_HISTOGRAM_METRIC_NAME)
                    || metricKey.equals(ROCKSDB_SANITIZED_HISTOGRAM_METRIC_NAME)
                    || metricKey.endsWith("." + ROCKSDB_SANITIZED_HISTOGRAM_METRIC_NAME)) {
                if (histogram != null) {
                    throw new IllegalArgumentException(
                            "Expected one RocksDB histogram per subtask");
                }
                histogram = metricValue;
            }
        }
        return histogram;
    }
}
