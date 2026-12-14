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

import org.apache.flink.autoscaler.JobAutoScalerContext;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsHeaders;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsInfo;
import org.apache.flink.runtime.rest.messages.SubtaskIndexPathParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricsFilterParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.SubtaskMetricsHeaders;

import io.a4s.api.AnalyticalCostProfile;
import io.a4s.api.AnalyticalCostProfile.RocksDbBackgroundDemand;
import io.a4s.api.AnalyticalCostProfile.WorkerDemand;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.RocksDbWriteBuffer;
import io.a4s.api.RocksDbWritePressure;
import io.a4s.api.ScalingPlan;
import io.a4s.core.A4sPolicy;
import io.a4s.core.AnalyticalThroughputModel;
import io.a4s.http.SnapshotRecorder;
import io.a4s.http.Wire;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/** Live pre-actuation shadow forecast for a same-parallelism RocksDB memory change. */
public final class FlinkWritePressureObserver {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkWritePressureObserver.class);
    private static final String METRIC = "job.autoscaler.a4s.write-pressure.shadow-metric";
    private static final String PREFIX = "job.autoscaler.a4s.write-pressure.";
    private final Map<String, ArrayDeque<WindowEnd>> history = new HashMap<>();
    private final A4sPolicy policy = new A4sPolicy();

    public void observe(
            JobAutoScalerContext<?> context, EvaluationRequest request, ScalingPlan selected) {
        var conf = context.getConfiguration();
        if (!conf.get(AutoScalerOptions.A4S_DEBUG_ENABLED)) {
            return;
        }
        String metric = conf.getString(METRIC, "");
        if (metric.isBlank()) {
            return;
        }
        collect(context, request, selected, metric);
    }

    private synchronized void collect(
            JobAutoScalerContext<?> context,
            EvaluationRequest request,
            ScalingPlan selected,
            String metric) {
        history.keySet().removeIf(key -> key.startsWith(request.snapshot.jobId + "/")
                && !key.startsWith(request.snapshot.jobId + "/" + request.snapshot.executionGeneration + "/"));
        try (var client = context.getRestClusterClient()) {
            for (var operator : request.snapshot.operators) {
                if (operator.cacheSensitive) {
                    observeVertex(context, client, request, selected, operator, metric);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.info("A4S write-pressure sample unavailable for {} at {}: {}",
                    request.snapshot.jobId, request.snapshot.snapshotId, e.toString());
        }
    }

    private void observeVertex(
            JobAutoScalerContext<?> context,
            RestClusterClient<?> client,
            EvaluationRequest request,
            ScalingPlan selected,
            OperatorMetrics operator,
            String metric) throws Exception {
        var vertex = JobVertexID.fromHexString(operator.operatorId);
        String key = request.snapshot.jobId + "/" + request.snapshot.executionGeneration
                + "/" + operator.operatorId;
        var before = roster(details(context, client, vertex));
        if (before.size() != operator.current.parallelism) {
            return;
        }
        var frames = new TreeMap<Integer, Frame>();
        for (int index : before.keySet()) {
            var header = SubtaskMetricsHeaders.getInstance();
            var params = header.getUnresolvedMessageParameters();
            params.jobPathParameter.resolve(context.getJobID());
            params.jobVertexIdPathParameter.resolve(vertex);
            for (var parameter : params.getPathParameters()) {
                if (parameter instanceof SubtaskIndexPathParameter) {
                    ((SubtaskIndexPathParameter) parameter).resolve(index);
                }
            }
            ((MetricsFilterParameter) params.getQueryParameters().iterator().next())
                    .resolve(List.of(metric));
            var reply = client.sendRequest(header, params, EmptyRequestBody.getInstance())
                    .get(2, TimeUnit.SECONDS);
            for (var entry : reply.getMetrics()) {
                if (metric.equals(entry.getId())) {
                    frames.put(index, new Frame(entry.getValue()));
                }
            }
        }
        var details = details(context, client, vertex);
        var after = roster(details);
        long now = System.currentTimeMillis();
        if (!before.equals(after) || frames.size() != after.size()) {
            return;
        }
        long records = 0;
        long observed = now;
        for (var task : details.getSubtasks()) {
            var frame = frames.get(task.getSubtaskIndex());
            if (frame.millis < task.getStartTime() || frame.millis > now
                    || now - frame.millis > 12_000
                    || operator.telemetry == null
                    || !task.getTaskmanagerId().equals(
                            operator.telemetry.taskPlacement.get(Integer.toString(task.getSubtaskIndex())))
                    || !task.getIoMetricsInfo().isRecordsReadComplete()) {
                return;
            }
            records += task.getIoMetricsInfo().getRecordsRead();
            observed = Math.min(observed, frame.millis);
        }
        var end = new WindowEnd(after, frames, records, observed);
        var samples = history.computeIfAbsent(key, unused -> new ArrayDeque<>());
        if (!samples.isEmpty() && !samples.getLast().roster.equals(end.roster)) {
            samples.clear();
        }
        while (!samples.isEmpty() && end.millis - samples.getFirst().millis > 60_000) {
            samples.removeFirst();
        }
        if (!samples.isEmpty() && end.millis <= samples.getLast().millis) {
            return;
        }
        samples.addLast(end);
        var start = samples.getFirst();
        if (end.millis - start.millis < 15_000 || end.records <= start.records) {
            return;
        }
        var target = selected.operators.get(operator.operatorId);
        if (target == null || target.target.parallelism != operator.current.parallelism
                || target.target.managedMemoryPerTaskBytes >= operator.current.managedMemoryPerTaskBytes
                || operator.telemetry.processingCapacityRecordsPerSecond == null
                || operator.telemetry.processingCapacityRecordsPerSecond <= 0) {
            return;
        }
        var conf = context.getConfiguration();
        var buffer = new RocksDbWriteBuffer(operator.current.managedMemoryPerTaskBytes,
                conf.getLong(PREFIX + "reference-memtable-bytes", 64L << 20), 1.0,
                conf.getDouble("state.backend.rocksdb.memory.write-buffer-ratio", 0.5));
        var byWorker = new TreeMap<String, Integer>();
        operator.telemetry.taskPlacement.values().forEach(w -> byWorker.merge(w, 1, Integer::sum));
        var workers = new ArrayList<WorkerDemand>();
        // The live shadow model uses the observed foreground processing capacity. Worker
        // service budgets remain unbound here. The benchmark's independent device collector
        // records CPU and SSD service for offline comparison.
        byWorker.forEach((worker, tasks) -> workers.add(new WorkerDemand(
                worker, tasks, 0, 0, 0, 0, 0, new RocksDbBackgroundDemand(0, 0, 0, 0))));
        var observations = new ArrayList<Map<String, Object>>();
        long deltaRecords = end.records - start.records;
        long refBytes = buffer.effectiveFlushBytes(operator.current.managedMemoryPerTaskBytes);
        for (int headroom : List.of(1, 2, 4)) {
            var queues = new ArrayList<RocksDbWritePressure.Queue>();
            for (int index : end.frames.keySet()) {
                var right = end.frames.get(index);
                var left = start.frames.get(index);
                long logicalWrites = right.writes - left.writes;
                double seconds = (right.millis - left.millis) / 1000.0;
                if (logicalWrites <= 0 || seconds <= 0 || right.stallMicros < left.stallMicros) {
                    return;
                }
                double files = (double) logicalWrites / refBytes;
                double retired = Math.max(0, files - (right.l0 - left.l0)) / seconds;
                double filesPerRecord = files / deltaRecords;
                double logicalBytesPerRecord = (double) logicalWrites / deltaRecords;
                Double delay = right.delayedBytesPerSecond > 0
                        ? right.delayedBytesPerSecond / logicalBytesPerRecord : null;
                queues.add(new RocksDbWritePressure.Queue("task-" + index + "/L0", right.l0,
                        conf.getInteger(PREFIX + "l0-slowdown", 20),
                        conf.getInteger(PREFIX + "l0-stop", 36), headroom * retired,
                        filesPerRecord, filesPerRecord, delay));
            }
            var pressure = new RocksDbWritePressure(request.snapshot.jobId,
                    request.snapshot.executionGeneration, end.millis, 60, queues);
            var profile = new AnalyticalCostProfile(target.target,
                    operator.current.parallelism / operator.telemetry.processingCapacityRecordsPerSecond,
                    0, 0, 0, 0, workers, buffer, pressure);
            // A new request time follows the timestamped native reads and precedes actuation.
            var evaluated = new EvaluationRequest(request.schemaVersion, request.snapshot,
                    request.constraints, request.policy, request.previousState, now,
                    null, Map.of(operator.operatorId, List.of(profile)));
            var plan = policy.evaluate(evaluated);
            var estimate = AnalyticalThroughputModel.estimate(profile);
            String directory = System.getenv("A4S_SNAPSHOT_DIR");
            if (directory != null) {
                SnapshotRecorder.append(Path.of(directory).resolve("q8-write-pressure.jsonl"),
                        evaluated, plan);
            }
            var evidence = new HashMap<String, Object>();
            evidence.put("drainHeadroom", headroom);
            evidence.put("planAction", plan.action);
            evidence.put("forecastRecordsPerSecond", estimate.recordsPerSecond);
            evidence.put("unthrottledRecordsPerSecond", estimate.unthrottledRecordsPerSecond);
            evidence.put("limitingResource", estimate.limitingResource);
            evidence.put("pressureOnsetSeconds", Double.isFinite(estimate.firstWritePressureAfterSeconds)
                    ? estimate.firstWritePressureAfterSeconds : null);
            observations.add(evidence);
        }
        LOG.info("A4S_WRITE_PRESSURE_FORECAST {}", new String(Wire.encode(Map.of(
                "decisionId", selected.decisionId, "jobId", request.snapshot.jobId,
                "generation", request.snapshot.executionGeneration, "operatorId", operator.operatorId,
                "issuedAtMillis", now, "observedThroughMillis", observed,
                "referenceManagedBytes", operator.current.managedMemoryPerTaskBytes,
                "targetManagedBytes", target.target.managedMemoryPerTaskBytes,
                "parallelism", target.target.parallelism, "scenarios", observations)),
                StandardCharsets.UTF_8));
    }

    private static JobVertexDetailsInfo details(JobAutoScalerContext<?> context,
            RestClusterClient<?> client, JobVertexID vertex) throws Exception {
        var header = JobVertexDetailsHeaders.getInstance();
        var params = header.getUnresolvedMessageParameters();
        params.jobPathParameter.resolve(context.getJobID());
        params.jobVertexIdPathParameter.resolve(vertex);
        return client.sendRequest(header, params, EmptyRequestBody.getInstance())
                .get(2, TimeUnit.SECONDS);
    }

    private static Map<Integer, String> roster(JobVertexDetailsInfo detail) {
        var result = new TreeMap<Integer, String>();
        for (var task : detail.getSubtasks()) {
            if (task.getStatus() != ExecutionState.RUNNING
                    || !task.getOtherConcurrentAttempts().isEmpty()) {
                return Map.of();
            }
            result.put(task.getSubtaskIndex(),
                    task.getAttempt() + "/" + task.getStartTime() + "/" + task.getTaskmanagerId());
        }
        return result;
    }

    private static final class Frame {
        final long millis;
        final long l0;
        final long delayedBytesPerSecond;
        final long writes;
        final long stallMicros;

        Frame(String value) {
            long[] p = Arrays.stream(value.split("\\|", -1)).mapToLong(Long::parseLong).toArray();
            if (p.length != 8 || Arrays.stream(p).anyMatch(n -> n < 0)) {
                throw new IllegalArgumentException("Invalid RocksDB pressure frame");
            }
            millis = p[0];
            l0 = p[1];
            delayedBytesPerSecond = p[4];
            writes = p[6];
            stallMicros = p[7];
        }
    }

    private static final class WindowEnd {
        final Map<Integer, String> roster;
        final Map<Integer, Frame> frames;
        final long records;
        final long millis;

        WindowEnd(Map<Integer, String> roster, Map<Integer, Frame> frames, long records, long millis) {
            this.roster = roster;
            this.frames = frames;
            this.records = records;
            this.millis = millis;
        }
    }
}
