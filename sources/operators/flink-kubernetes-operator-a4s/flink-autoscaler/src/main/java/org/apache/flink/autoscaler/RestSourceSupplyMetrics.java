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

import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.a4s.CacheCostSample;
import org.apache.flink.autoscaler.a4s.SourceSupply;
import org.apache.flink.autoscaler.metrics.FlinkMetric;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.topology.ShipStrategy;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsHeaders;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsInfo;
import org.apache.flink.runtime.rest.messages.SubtaskIndexPathParameter;
import org.apache.flink.runtime.rest.messages.job.SubtaskExecutionAttemptDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.metrics.Metric;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricCollectionResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricsFilterParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.SubtaskMetricsHeaders;

import lombok.Value;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** Optional REST witness for finite source work. Failed or incomplete probes leave the point intact. */
final class RestSourceSupplyMetrics {
    private static final Logger LOG = LoggerFactory.getLogger(RestSourceSupplyMetrics.class);
    private static final long POLL_TIMEOUT_MILLIS = 1_500;
    private static final Set<ShipStrategy> SINGLE_DELIVERY = Set.of(ShipStrategy.HASH,
            ShipStrategy.REBALANCE, ShipStrategy.RESCALE, ShipStrategy.FORWARD, ShipStrategy.GLOBAL,
            ShipStrategy.SHUFFLE);

    private RestSourceSupplyMetrics() {}

    static Map<JobVertexID, SourceSupply.Snapshot> query(
            JobAutoScalerContext<?> ctx, JobTopology topology,
            Map<JobVertexID, Map<String, FlinkMetric>> metricNames,
            Map<JobVertexID, List<CacheCostSample>> nativeSamples, Instant running, Clock clock) {
        var plans = new HashMap<JobVertexID, List<SourceInput>>();
        for (var target : nativeSamples.keySet()) {
            var inputs = directSources(topology, target, metricNames);
            if (inputs.isEmpty()) {
                LOG.debug("A4S_SOURCE_SAMPLE_SKIP vertex={} reason=UNVERIFIED_DIRECT_SOURCE_MAPPING", target);
            } else if (nativeSamples.get(target).size() != topology.get(target).getParallelism()) {
                LOG.debug("A4S_SOURCE_SAMPLE_SKIP vertex={} reason=INCOMPLETE_NATIVE_ROSTER", target);
            } else {
                plans.put(target, inputs);
            }
        }
        if (plans.isEmpty()) {
            return Map.of();
        }
        try (var client = ctx.getRestClusterClient()) {
            long started = clock.millis();
            var details = new HashMap<JobVertexID, CompletableFuture<JobVertexDetailsInfo>>();
            var pending = new HashMap<JobVertexID, List<CompletableFuture<MetricCollectionResponseBody>>>();
            for (var plan : plans.entrySet()) {
                details.computeIfAbsent(plan.getKey(), v -> readDetails(client, ctx.getJobID(), v));
                for (var source : plan.getValue()) {
                    details.computeIfAbsent(source.id, v -> readDetails(client, ctx.getJobID(), v));
                    pending.computeIfAbsent(source.id, v -> readPending(client, ctx.getJobID(), source));
                }
            }
            var requests = new ArrayList<CompletableFuture<?>>();
            requests.addAll(details.values());
            pending.values().forEach(requests::addAll);
            CompletableFuture.allOf(requests.toArray(new CompletableFuture<?>[0]))
                    .get(POLL_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            long responded = clock.millis();
            if (responded < started || responded - started > 3_000) {
                LOG.debug("A4S_SOURCE_SAMPLE_SKIP reason=UNRELIABLE_QUERY_CLOCK");
                return Map.of();
            }
            var output = new HashMap<JobVertexID, SourceSupply.Snapshot>();
            plans.forEach((id, inputs) -> {
                var sample = sample(ctx.getJobID(), running, id, nativeSamples.get(id), inputs,
                        details, pending, started, responded);
                if (sample != null) {
                    output.put(id, sample);
                }
            });
            return output;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception unavailable) {
            LOG.debug("A4S_SOURCE_SAMPLE_SKIP reason=REST_QUERY_FAILED", unavailable);
        }
        return Map.of();
    }

    static List<SourceInput> directSources(JobTopology topology, JobVertexID target,
            Map<JobVertexID, Map<String, FlinkMetric>> names) {
        var inputs = new ArrayList<SourceInput>();
        for (var entry : topology.get(target).getInputs().entrySet()) {
            var source = topology.get(entry.getKey());
            if (!topology.isSource(source.getId()) || source.isFinished()
                    || source.getOutputs().size() != 1 || !SINGLE_DELIVERY.contains(entry.getValue())) {
                return List.of();
            }
            var gauges = names.getOrDefault(source.getId(), Map.of()).entrySet().stream()
                    .filter(metric -> metric.getValue() == FlinkMetric.PENDING_RECORDS)
                    .map(Map.Entry::getKey).collect(Collectors.toList());
            // A chain with more than one pending population needs its own explicit mapping.
            if (gauges.size() != 1 || !gauges.get(0).endsWith(".pendingRecords")) {
                return List.of();
            }
            String gauge = gauges.get(0);
            String emitted = gauge.substring(0, gauge.length() - ".pendingRecords".length()) + ".numRecordsOut";
            inputs.add(new SourceInput(source.getId(), source.getParallelism(), gauge, emitted));
        }
        inputs.sort(Comparator.comparing(input -> input.id.toHexString()));
        return inputs;
    }

    private static CompletableFuture<JobVertexDetailsInfo> readDetails(RestClusterClient<?> client, JobID job,
            JobVertexID vertex) {
        var headers = JobVertexDetailsHeaders.getInstance();
        var parameters = headers.getUnresolvedMessageParameters();
        parameters.jobPathParameter.resolve(job);
        parameters.jobVertexIdPathParameter.resolve(vertex);
        return client.sendRequest(headers, parameters, EmptyRequestBody.getInstance());
    }

    private static List<CompletableFuture<MetricCollectionResponseBody>> readPending(RestClusterClient<?> client,
            JobID job, SourceInput source) {
        var result = new ArrayList<CompletableFuture<MetricCollectionResponseBody>>();
        var headers = SubtaskMetricsHeaders.getInstance();
        for (int task = 0; task < source.parallelism; task++) {
            var parameters = headers.getUnresolvedMessageParameters();
            parameters.jobPathParameter.resolve(job);
            parameters.jobVertexIdPathParameter.resolve(source.id);
            var index = parameters.getPathParameters().stream().filter(SubtaskIndexPathParameter.class::isInstance)
                    .map(SubtaskIndexPathParameter.class::cast).findFirst().orElseThrow();
            index.resolve(task);
            ((MetricsFilterParameter) parameters.getQueryParameters().iterator().next())
                    .resolve(List.of(source.pendingMetric, source.emittedMetric));
            result.add(client.sendRequest(headers, parameters, EmptyRequestBody.getInstance()));
        }
        return result;
    }

    private static SourceSupply.Snapshot sample(JobID job, Instant running, JobVertexID vertex,
            List<CacheCostSample> nativeSamples, List<SourceInput> inputs,
            Map<JobVertexID, CompletableFuture<JobVertexDetailsInfo>> details,
            Map<JobVertexID, List<CompletableFuture<MetricCollectionResponseBody>>> pending,
            long started, long responded) {
        var targets = taskRoster(details.get(vertex).join(), nativeSamples.size(), started);
        if (targets.isEmpty()) {
            LOG.debug("A4S_SOURCE_SAMPLE_SKIP vertex={} reason=TARGET_ROSTER_UNAVAILABLE", vertex);
            return null;
        }
        int sourceTasks = inputs.stream().mapToInt(SourceInput::getParallelism).sum();
        var roster = new String[sourceTasks + targets.size()];
        var sourceCounters = new long[sourceTasks];
        var emitted = new long[sourceTasks];
        var received = new long[targets.size()];
        double totalPending = 0;
        int offset = 0;
        for (var input : inputs) {
            var tasks = taskRoster(details.get(input.id).join(), input.parallelism, started);
            if (tasks.isEmpty()) {
                LOG.debug("A4S_SOURCE_SAMPLE_SKIP vertex={} source={} reason=SOURCE_ROSTER_UNAVAILABLE",
                        vertex, input.id);
                return null;
            }
            for (var task : tasks) {
                var io = task.getIoMetricsInfo();
                var metrics = pending.get(input.id).get(task.getSubtaskIndex()).join().getMetrics();
                double backlog = number(metrics, input.pendingMetric);
                double sourceCounter = number(metrics, input.emittedMetric);
                if (!io.isRecordsWrittenComplete() || !Double.isFinite(backlog) || backlog < 0
                        || !Double.isFinite(sourceCounter) || sourceCounter < 0 || sourceCounter >= Long.MAX_VALUE
                        || sourceCounter != Math.floor(sourceCounter)) {
                    LOG.debug("A4S_SOURCE_SAMPLE_SKIP vertex={} source={} rank={} reason=SOURCE_COUNTER_UNAVAILABLE",
                            vertex, input.id, task.getSubtaskIndex());
                    return null;
                }
                roster[offset] = identity(input.id, task);
                sourceCounters[offset] = (long) sourceCounter;
                emitted[offset++] = io.getRecordsWritten();
                totalPending += backlog;
            }
        }
        for (int i = 0; i < targets.size(); i++) {
            var task = targets.get(i);
            var nativeSample = nativeSamples.get(i);
            var io = task.getIoMetricsInfo();
            // Cross-check the compact native execution-attempt identifier against the REST roster.
            String suffix = "_" + vertex.toHexString() + "_" + i + "_" + task.getAttempt();
            if (!io.isRecordsReadComplete() || nativeSample == null || nativeSample.getAttempt() == null
                    || !nativeSample.getAttempt().endsWith(suffix) || nativeSample.getObservedAtMillis() < task.getStartTime()) {
                LOG.debug("A4S_SOURCE_SAMPLE_SKIP vertex={} rank={} reason=TARGET_ATTEMPT_UNVERIFIED", vertex, i);
                return null;
            }
            roster[offset + i] = identity(vertex, task);
            received[i] = io.getRecordsRead();
        }
        return new SourceSupply.Snapshot(job.toString(), running.toEpochMilli(), started + (responded - started) / 2,
                responded, roster, sourceCounters, emitted, received, totalPending);
    }

    private static List<SubtaskExecutionAttemptDetailsInfo> taskRoster(JobVertexDetailsInfo details, int parallelism,
            long started) {
        var tasks = new ArrayList<>(details.getSubtasks());
        if (parallelism <= 0 || tasks.size() != parallelism) {
            return List.of();
        }
        tasks.sort(Comparator.comparingInt(SubtaskExecutionAttemptDetailsInfo::getSubtaskIndex));
        for (int i = 0; i < tasks.size(); i++) {
            var task = tasks.get(i);
            if (task.getSubtaskIndex() != i || task.getStatus() != ExecutionState.RUNNING
                    || task.getStartTime() <= 0 || task.getStartTime() > started || !task.getOtherConcurrentAttempts().isEmpty()) {
                return List.of();
            }
        }
        return tasks;
    }

    private static String identity(JobVertexID vertex, SubtaskExecutionAttemptDetailsInfo task) {
        return vertex.toHexString() + ":" + task.getSubtaskIndex() + ":" + task.getAttempt()
                + ":" + task.getStartTime() + ":" + task.getTaskmanagerId();
    }

    private static double number(Collection<Metric> metrics, String key) {
        return metrics.stream().filter(m -> m.getId().equals(key) && m.getValue() != null).findFirst()
                .map(Metric::getValue).map(Double::parseDouble).orElse(Double.NaN);
    }

    @Value
    static class SourceInput {
        JobVertexID id;
        int parallelism;
        String pendingMetric;
        String emittedMetric;
    }
}
