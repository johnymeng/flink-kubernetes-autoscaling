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

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.SubtaskExecutionAttemptDetailsInfo;

import io.a4s.api.ClusterSnapshot;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.ThroughputCalibration;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** In-memory wall-time input windows for the running Flink execution. */
public final class FlinkThroughputWindows {
    private static final int MAX_LOCAL_WINDOWS = 3;
    private final ArrayDeque<Sample> samples = new ArrayDeque<>();

    public static String attemptIdentity(SubtaskExecutionAttemptDetailsInfo task) {
        return task.getAttempt() + "/" + task.getStartTime() + "/" + task.getTaskmanagerId();
    }

    /** Counters and identities come from the same vertex-details response. */
    public static Map<JobVertexID, Map<Integer, TaskCounter>> counters(
            Map<JobVertexID, JobVertexDetailsInfo> vertices) {
        var result = new HashMap<JobVertexID, Map<Integer, TaskCounter>>();
        for (var entry : vertices.entrySet()) {
            var tasks = new HashMap<Integer, TaskCounter>();
            for (var task : entry.getValue().getSubtasks()) {
                var metrics = task.getIoMetricsInfo();
                if (task.getSubtaskIndex() < 0 || task.getStatus() != ExecutionState.RUNNING
                        || task.getAttempt() < 0 || task.getStartTime() <= 0
                        || task.getTaskmanagerId().isBlank()
                        || "(unassigned)".equals(task.getTaskmanagerId())
                        || !task.getOtherConcurrentAttempts().isEmpty()
                        || metrics == null || !metrics.isRecordsReadComplete() || metrics.getRecordsRead() < 0
                        || tasks.putIfAbsent(task.getSubtaskIndex(),
                                new TaskCounter(attemptIdentity(task), metrics.getRecordsRead())) != null) {
                    tasks.clear();
                    break;
                }
            }
            if (!tasks.isEmpty()) {
                result.put(entry.getKey(), Map.copyOf(tasks));
            }
        }
        return Map.copyOf(result);
    }

    /** Record only a counter sample bracketed by matching confirmed applied layouts. */
    public synchronized void observe(
            String jobId,
            long observedAtMillis,
            Map<JobVertexID, Map<Integer, TaskCounter>> counters,
            Map<JobVertexID, ResourceProfile> profiles,
            Map<JobVertexID, Long> backlogs,
            Duration window) {
        if (counters.isEmpty() || !profiles.keySet().containsAll(counters.keySet())) {
            samples.clear();
            return;
        }
        var next = new Sample(jobId, observedAtMillis, counters, profiles, backlogs);
        var last = samples.peekLast();
        long width = window.toMillis();
        if (last != null && (!next.sameExecution(last)
                || next.time - last.time > width || next.time <= last.time
                || next.countersRegressed(last))) {
            samples.clear();
        }
        while (!samples.isEmpty()
                && observedAtMillis - samples.getFirst().time > 2 * MAX_LOCAL_WINDOWS * width) {
            samples.removeFirst();
        }
        samples.addLast(next);
    }

    /**
     * Pool up to three consecutive reference windows of at least the requested duration.
     * Reading it never consumes the history, including during replay or dry-run evaluation.
     */
    public synchronized EvaluationRequest attach(
            EvaluationRequest request,
            Map<JobVertexID, ResourceProfile> profiles,
            Map<JobVertexID, Map<Integer, String>> liveAttempts,
            Duration window,
            double observationWeight) {
        var snapshot = request.snapshot;
        var calibrations = new HashMap<String, ThroughputCalibration>();
        var last = samples.peekLast();
        long width = window.toMillis();
        boolean cacheOperator = snapshot.operators.stream().anyMatch(op -> op.cacheSensitive);
        if (last != null && last.jobId.equals(snapshot.jobId) && last.profiles.equals(profiles)
                && last.attempts.equals(liveAttempts)
                && last.time <= snapshot.measuredAtMillis
                && request.evaluatedAtMillis - last.time <= width) {
            var byId = snapshot.operators.stream()
                    .collect(Collectors.toMap(op -> op.operatorId, Function.identity()));
            for (var operator : snapshot.operators) {
                if (!operator.cacheSensitive) {
                    continue;
                }
                var id = JobVertexID.fromHexString(operator.operatorId);
                if (last.counters.getOrDefault(id, Map.of()).size() != operator.current.parallelism) {
                    continue;
                }
                var sources = upstreamSources(operator, byId);
                var calibration = localCalibration(
                        snapshot, operator, id, sources, last, width, observationWeight);
                if (calibration != null) {
                    calibrations.put(operator.operatorId, calibration);
                }
            }
        }
        boolean managedCache = request.policy.cacheMemoryConversion != null;
        if (!cacheOperator || !managedCache) {
            snapshot = new ClusterSnapshot(snapshot.jobId, snapshot.snapshotId, snapshot.executionGeneration,
                    snapshot.measuredAtMillis, snapshot.windowStartMillis, snapshot.windowEndMillis,
                    false, snapshot.operators, snapshot.workers, snapshot.stateBackend,
                    snapshot.lastReconfigurationMillis, snapshot.reconfigurationInProgress,
                    snapshot.capabilities);
        }
        // No default fallback when the calibrated feature is explicitly enabled.
        return new EvaluationRequest(request.schemaVersion, snapshot, request.constraints, request.policy,
                request.previousState, request.evaluatedAtMillis, null, null, managedCache ? calibrations : null);
    }

    private ThroughputCalibration localCalibration(
            ClusterSnapshot snapshot,
            OperatorMetrics operator,
            JobVertexID id,
            Set<JobVertexID> sources,
            Sample last,
            long width,
            double observationWeight) {
        var end = last;
        int windows = 0;
        long pooledRecords = 0;
        double minimumRate = Double.POSITIVE_INFINITY;
        double maximumRate = 0;
        var prior = samples.descendingIterator();
        while (prior.hasNext() && windows < MAX_LOCAL_WINDOWS) {
            var point = prior.next();
            if (!hasBacklog(point.backlogs, sources)
                    || (snapshot.lastReconfigurationMillis != null
                            && point.time < snapshot.lastReconfigurationMillis)) {
                break;
            }
            long elapsed = end.time - point.time;
            if (elapsed < width) {
                continue;
            }
            if (elapsed > 2 * width) {
                break;
            }
            long pooled = last.recordsSince(point, id);
            long records = end.recordsSince(point, id);
            if (pooled <= 0 || records < 0) {
                break;
            }
            double rate = 1000.0 * records / elapsed;
            minimumRate = Math.min(minimumRate, rate);
            maximumRate = Math.max(maximumRate, rate);
            pooledRecords = pooled;
            end = point;
            windows++;
        }
        return windows == 0
                ? null
                : new ThroughputCalibration(
                        snapshot.jobId, snapshot.executionGeneration, operator.current,
                        end.time, last.time, pooledRecords, true, observationWeight,
                        new ThroughputCalibration.ObservedRateRange(minimumRate, maximumRate));
    }

    private static Set<JobVertexID> upstreamSources(
            OperatorMetrics vertex, Map<String, OperatorMetrics> topology) {
        var pending = new ArrayDeque<>(List.of(vertex.operatorId));
        var visited = new HashSet<String>();
        var sources = new HashSet<JobVertexID>();
        while (!pending.isEmpty()) {
            String id = pending.remove();
            if (visited.add(id)) {
                var operator = topology.get(id);
                if (operator.upstreamOperators.isEmpty()) {
                    sources.add(JobVertexID.fromHexString(id));
                } else {
                    pending.addAll(operator.upstreamOperators);
                }
            }
        }
        return sources;
    }

    private static boolean hasBacklog(Map<JobVertexID, Long> backlogs, Set<JobVertexID> sources) {
        return !sources.isEmpty() && sources.stream().allMatch(id -> backlogs.getOrDefault(id, -1L) >= 0)
                && sources.stream().anyMatch(id -> backlogs.get(id) > 0);
    }

    public static final class TaskCounter {
        private final String attempt;
        private final long records;

        private TaskCounter(String attempt, long records) {
            this.attempt = attempt;
            this.records = records;
        }
    }

    private static final class Sample {
        private final String jobId;
        private final long time;
        private final Map<JobVertexID, Map<Integer, TaskCounter>> counters;
        private final Map<JobVertexID, Map<Integer, String>> attempts;
        private final Map<JobVertexID, ResourceProfile> profiles;
        private final Map<JobVertexID, Long> backlogs;

        private Sample(String jobId, long time, Map<JobVertexID, Map<Integer, TaskCounter>> counters,
                Map<JobVertexID, ResourceProfile> profiles, Map<JobVertexID, Long> backlogs) {
            this.jobId = jobId;
            this.time = time;
            this.counters = counters;
            this.profiles = Map.copyOf(profiles);
            this.backlogs = Map.copyOf(backlogs);
            this.attempts = counters.entrySet().stream().collect(Collectors.toMap(
                    Map.Entry::getKey, entry -> entry.getValue().entrySet().stream()
                            .collect(Collectors.toMap(Map.Entry::getKey, task -> task.getValue().attempt))));
        }

        private boolean sameExecution(Sample previous) {
            return jobId.equals(previous.jobId) && profiles.equals(previous.profiles)
                    && attempts.equals(previous.attempts);
        }

        private boolean countersRegressed(Sample previous) {
            for (var vertex : counters.entrySet()) {
                for (var task : vertex.getValue().entrySet()) {
                    if (task.getValue().records < previous.counters.get(vertex.getKey()).get(task.getKey()).records) {
                        return true;
                    }
                }
            }
            return false;
        }

        private long recordsSince(Sample previous, JobVertexID vertex) {
            long records = 0;
            for (var task : counters.get(vertex).entrySet()) {
                long delta = task.getValue().records - previous.counters.get(vertex).get(task.getKey()).records;
                if (Long.MAX_VALUE - records < delta) {
                    return -1;
                }
                records += delta;
            }
            return records;
        }
    }
}
