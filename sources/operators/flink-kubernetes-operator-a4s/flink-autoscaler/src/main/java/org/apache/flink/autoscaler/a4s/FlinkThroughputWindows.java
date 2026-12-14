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
import org.apache.flink.runtime.metrics.TaskCounterSample;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.SubtaskExecutionAttemptDetailsInfo;

import io.a4s.api.ClusterSnapshot;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.ThroughputCalibration;
import io.a4s.api.ThroughputCalibration.CapacityEvidence;
import io.a4s.api.ThroughputCalibration.Kind;
import io.a4s.api.ThroughputCalibration.ObservedTiming;
import io.a4s.api.ThroughputCalibration.ReferenceRegime;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** In-memory input windows measured on the TaskManagers of a running Flink execution. */
public final class FlinkThroughputWindows {
    private static final int MAX_LOCAL_WINDOWS = 3;
    private static final long FORECAST_HORIZON_MILLIS = 15_000;
    private final ArrayDeque<Sample> samples = new ArrayDeque<>();

    public static String attemptIdentity(SubtaskExecutionAttemptDetailsInfo task) {
        return task.getAttempt() + "/" + task.getStartTime() + "/" + task.getTaskmanagerId();
    }

    /** Counters and identities come from the same vertex-details response. */
    public static Map<JobVertexID, Map<Integer, TaskCounter>> counters(
            Map<JobVertexID, JobVertexDetailsInfo> vertices, boolean nativeCounters) {
        var result = new HashMap<JobVertexID, Map<Integer, TaskCounter>>();
        for (var entry : vertices.entrySet()) {
            var tasks = new HashMap<Integer, TaskCounter>();
            for (var task : entry.getValue().getSubtasks()) {
                var metrics = task.getIoMetricsInfo();
                if (task.getSubtaskIndex() < 0
                        || task.getStatus() != ExecutionState.RUNNING
                        || task.getAttempt() < 0
                        || task.getStartTime() <= 0
                        || task.getTaskmanagerId().isBlank()
                        || "(unassigned)".equals(task.getTaskmanagerId())
                        || !task.getOtherConcurrentAttempts().isEmpty()
                        || metrics == null) {
                    tasks.clear();
                    break;
                }
                try {
                    TaskCounter counter;
                    if (nativeCounters && metrics.getTaskCounterSample() != null) {
                        counter =
                                new TaskCounter(
                                        attemptIdentity(task),
                                        TaskCounterSample.decode(metrics.getTaskCounterSample()));
                    } else if (metrics.isRecordsReadComplete() && metrics.getRecordsRead() >= 0) {
                        counter = new TaskCounter(attemptIdentity(task), metrics.getRecordsRead());
                    } else {
                        tasks.clear();
                        break;
                    }
                    if (tasks.putIfAbsent(task.getSubtaskIndex(), counter) != null) {
                        tasks.clear();
                        break;
                    }
                } catch (IllegalArgumentException invalidSample) {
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
            Duration window,
            boolean singleRescale) {
        if (counters.isEmpty() || !profiles.keySet().containsAll(counters.keySet())) {
            samples.clear();
            return;
        }
        var next = new Sample(jobId, observedAtMillis, counters, profiles, backlogs, singleRescale);
        var last = samples.peekLast();
        long width = window.toMillis();
        if (last != null
                && (!next.sameLayout(last)
                        || next.time <= last.time
                        || !singleRescale
                                && (next.time - last.time > width
                                        || !next.continuesLegacy(last)))) {
            samples.clear();
        }
        while (!samples.isEmpty()
                && observedAtMillis - samples.getFirst().time > 2 * MAX_LOCAL_WINDOWS * width) {
            samples.removeFirst();
        }
        samples.addLast(next);
    }

    /**
     * Pool up to three consecutive reference windows of at least the requested duration. Reading it
     * never consumes the history, including during replay or dry-run evaluation.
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
        if (last != null
                && last.jobId.equals(snapshot.jobId)
                && last.profiles.equals(profiles)
                && last.singleRescale == request.policy.singleRescaleEnabled
                && (last.singleRescale || last.attempts.equals(liveAttempts))
                && last.time <= snapshot.measuredAtMillis
                && request.evaluatedAtMillis - last.time <= width) {
            var byId =
                    snapshot.operators.stream()
                            .collect(Collectors.toMap(op -> op.operatorId, Function.identity()));
            for (var operator : snapshot.operators) {
                if (!operator.cacheSensitive) {
                    continue;
                }
                var id = JobVertexID.fromHexString(operator.operatorId);
                if (!last.matchesLiveAttempts(id, liveAttempts, operator.current.parallelism)) {
                    continue;
                }
                var sources = upstreamSources(operator, byId);
                var timing = last.timing(id);
                ThroughputCalibration calibration = null;
                if (timing == Timing.NATIVE) {
                    calibration =
                            localCalibration(
                                    request,
                                    operator,
                                    id,
                                    sources,
                                    exclusiveInputs(operator, byId, last, liveAttempts),
                                    last,
                                    width,
                                    observationWeight);
                } else if (timing == Timing.LEGACY) {
                    calibration =
                            legacyCalibration(
                                    snapshot,
                                    operator,
                                    id,
                                    sources,
                                    last,
                                    width,
                                    observationWeight);
                }
                if (calibration != null) {
                    calibrations.put(operator.operatorId, calibration);
                }
            }
        }
        boolean managedCache = request.policy.cacheMemoryConversion != null;
        if (!cacheOperator || !managedCache) {
            snapshot =
                    new ClusterSnapshot(
                            snapshot.jobId,
                            snapshot.snapshotId,
                            snapshot.executionGeneration,
                            snapshot.measuredAtMillis,
                            snapshot.windowStartMillis,
                            snapshot.windowEndMillis,
                            false,
                            snapshot.operators,
                            snapshot.workers,
                            snapshot.stateBackend,
                            snapshot.lastReconfigurationMillis,
                            snapshot.reconfigurationInProgress,
                            snapshot.capabilities);
        }
        // No default fallback when the calibrated feature is explicitly enabled.
        return new EvaluationRequest(
                request.schemaVersion,
                snapshot,
                request.constraints,
                request.policy,
                request.previousState,
                request.evaluatedAtMillis,
                null,
                null,
                managedCache ? calibrations : null);
    }

    private ThroughputCalibration localCalibration(
            EvaluationRequest request,
            OperatorMetrics operator,
            JobVertexID id,
            Set<JobVertexID> sources,
            Set<JobVertexID> exclusiveInputs,
            Sample last,
            long width,
            double observationWeight) {
        var snapshot = request.snapshot;
        long widthNanos = Duration.ofMillis(width).toNanos();
        long skewLimit = Math.min(1_000, width / 20);
        long lastProducerSample =
                last.counters.get(id).values().stream()
                        .mapToLong(task -> task.nativeSample.sampledAtMillis)
                        .min()
                        .orElseThrow();
        if (request.evaluatedAtMillis - lastProducerSample
                > Math.min(width, FORECAST_HORIZON_MILLIS)) {
            return null;
        }

        var end = last;
        var newer = last;
        var previousPoll = last;
        boolean compatibleInputs = !exclusiveInputs.isEmpty();
        int windows = 0;
        NativeWindow latest = null;
        NativeWindow pooled = null;
        ThroughputCalibration.CapacityWindow previousWindow = null;
        long pooledSkew = 0;
        long intervalSkew = 0;
        double intervalLow = Double.POSITIVE_INFINITY;
        double intervalHigh = 0;
        double minimumRate = Double.POSITIVE_INFINITY;
        double maximumRate = 0;
        boolean backlogged = hasBacklog(last.backlogs, sources);
        boolean intervalBacklogged = backlogged;
        CapacityEvidence intervalCapacity = null;
        CapacityEvidence pooledCapacity = null;
        var prior = samples.descendingIterator();
        prior.next();
        while (prior.hasNext() && windows < MAX_LOCAL_WINDOWS) {
            var point = prior.next();
            if (!previousPoll.continues(point, id, Timing.NATIVE)) {
                break;
            }
            for (var input : exclusiveInputs) {
                compatibleInputs &= previousPoll.continues(point, input, Timing.NATIVE);
            }
            previousPoll = point;
            var segment = nativeWindow(point, newer, id);
            if (segment == null) {
                // At least one task has not advanced at this endpoint.
                continue;
            }
            if (segment.maxElapsed > widthNanos + skewLimit * 1_000_000
                    || segment.skew > skewLimit
                    || (snapshot.lastReconfigurationMillis != null
                            && segment.start < snapshot.lastReconfigurationMillis)) {
                break;
            }

            var capacity =
                    compatibleInputs
                            ? capacityEvidence(point, newer, id, exclusiveInputs, skewLimit)
                            : null;
            intervalCapacity =
                    newer == end
                            ? capacity
                            : intervalCapacity != null && capacity != null
                                    ? intervalCapacity.combine(capacity)
                                    : null;
            intervalBacklogged &= hasBacklog(point.backlogs, sources);
            intervalSkew = Math.max(intervalSkew, segment.skew);
            intervalLow = Math.min(intervalLow, segment.rate);
            intervalHigh = Math.max(intervalHigh, segment.rate);
            newer = point;

            var interval = nativeWindow(point, end, id);
            if (interval == null || interval.maxElapsed > 2 * widthNanos) {
                break;
            }
            if (interval.minElapsed < widthNanos) {
                continue;
            }
            if (!ThroughputCalibration.sameRegime(intervalLow, intervalHigh)) {
                intervalCapacity = null;
            }
            if (windows != 0 && (pooledCapacity == null) != (intervalCapacity == null)) {
                break;
            }

            var combined = nativeWindow(point, last, id);
            if (combined == null) {
                break;
            }
            double nextMinimum = Math.min(interval.rate, Math.min(minimumRate, combined.rate));
            double nextMaximum = Math.max(interval.rate, Math.max(maximumRate, combined.rate));
            if (!ThroughputCalibration.sameRegime(nextMinimum, nextMaximum)) {
                break;
            }
            if (latest == null) {
                latest = interval;
            }
            if (windows == 1 && intervalCapacity != null) {
                // Both intervals share the same per-task endpoint. Use its earliest
                // native timestamp for the common boundary on the wire.
                previousWindow =
                        new ThroughputCalibration.CapacityWindow(
                                interval.start, latest.start, interval.rate);
            }
            pooled = combined;
            minimumRate = nextMinimum;
            maximumRate = nextMaximum;
            if (intervalCapacity != null) {
                pooledCapacity =
                        pooledCapacity == null
                                ? intervalCapacity
                                : pooledCapacity.combine(intervalCapacity);
            }
            pooledSkew = Math.max(pooledSkew, intervalSkew);
            intervalSkew = 0;
            intervalLow = Double.POSITIVE_INFINITY;
            intervalHigh = 0;
            backlogged &= intervalBacklogged;
            end = point;
            windows++;
        }
        return windows == 0 || pooled == null
                ? null
                : new ThroughputCalibration(
                        snapshot.jobId,
                        snapshot.executionGeneration,
                        operator.current,
                        pooled.start,
                        pooled.end,
                        pooled.records,
                        backlogged,
                        observationWeight,
                        new ThroughputCalibration.ObservedRateRange(
                                Math.min(minimumRate, pooled.rate),
                                Math.max(maximumRate, pooled.rate)),
                        pooledCapacity == null ? Kind.REALIZED_FLOW : Kind.CAPACITY,
                        pooledCapacity,
                        new ObservedTiming(
                                pooled.rate,
                                pooled.oldestEnd,
                                pooled.minElapsed,
                                pooled.maxElapsed,
                                pooledSkew),
                        new ReferenceRegime(
                                latest.start,
                                latest.rate,
                                windows,
                                FORECAST_HORIZON_MILLIS,
                                previousWindow));
    }

    private ThroughputCalibration legacyCalibration(
            ClusterSnapshot snapshot,
            OperatorMetrics operator,
            JobVertexID id,
            Set<JobVertexID> sources,
            Sample last,
            long width,
            double observationWeight) {
        var end = last;
        var previousPoll = last;
        int windows = 0;
        long pooledRecords = 0;
        double minimumRate = Double.POSITIVE_INFINITY;
        double maximumRate = 0;
        var prior = samples.descendingIterator();
        while (prior.hasNext() && windows < MAX_LOCAL_WINDOWS) {
            var point = prior.next();
            if (previousPoll.time - point.time > width
                    || !previousPoll.continues(point, id, Timing.LEGACY)) {
                break;
            }
            previousPoll = point;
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
                        snapshot.jobId,
                        snapshot.executionGeneration,
                        operator.current,
                        end.time,
                        last.time,
                        pooledRecords,
                        true,
                        observationWeight,
                        new ThroughputCalibration.ObservedRateRange(minimumRate, maximumRate));
    }

    private static NativeWindow nativeWindow(Sample before, Sample after, JobVertexID vertex) {
        var result = new NativeWindow();
        long latestStart = 0;
        for (var entry : after.counters.get(vertex).entrySet()) {
            var previous = before.counters.get(vertex).get(entry.getKey());
            var current = entry.getValue();
            long elapsed = current.elapsedNanosSince(previous);
            long records = current.records - previous.records;
            if (elapsed <= 0 || records < 0 || Long.MAX_VALUE - result.records < records) {
                return null;
            }
            result.start = Math.min(result.start, previous.nativeSample.sampledAtMillis);
            latestStart = Math.max(latestStart, previous.nativeSample.sampledAtMillis);
            result.end = Math.max(result.end, current.nativeSample.sampledAtMillis);
            result.oldestEnd = Math.min(result.oldestEnd, current.nativeSample.sampledAtMillis);
            result.minElapsed = Math.min(result.minElapsed, elapsed);
            result.maxElapsed = Math.max(result.maxElapsed, elapsed);
            result.records += records;
            result.rate += 1_000_000_000.0 * records / elapsed;
        }
        if (latestStart >= result.oldestEnd) {
            return null;
        }
        result.skew = Math.max(latestStart - result.start, result.end - result.oldestEnd);
        return result;
    }

    private static final class NativeWindow {
        private long start = Long.MAX_VALUE;
        private long end;
        private long oldestEnd = Long.MAX_VALUE;
        private long minElapsed = Long.MAX_VALUE;
        private long maxElapsed;
        private long records;
        private long skew;
        private double rate;
    }

    private static Set<JobVertexID> exclusiveInputs(
            OperatorMetrics operator,
            Map<String, OperatorMetrics> topology,
            Sample latest,
            Map<JobVertexID, Map<Integer, String>> liveAttempts) {
        for (String parent : operator.upstreamOperators) {
            var parentId = JobVertexID.fromHexString(parent);
            var upstream = topology.get(parent);
            if (upstream == null
                    || !latest.matchesLiveAttempts(
                            parentId, liveAttempts, upstream.current.parallelism)
                    || latest.timing(parentId) != Timing.NATIVE) {
                return Set.of();
            }
            if (topology.values().stream()
                    .anyMatch(
                            other ->
                                    other != operator
                                            && other.upstreamOperators.contains(parent))) {
                // Backpressure on a fan-out task cannot be assigned to a single consumer.
                return Set.of();
            }
        }
        return operator.upstreamOperators.stream()
                .map(JobVertexID::fromHexString)
                .collect(Collectors.toSet());
    }

    private static CapacityEvidence capacityEvidence(
            Sample before,
            Sample after,
            JobVertexID vertex,
            Set<JobVertexID> inputs,
            long skewLimit) {
        if (inputs.isEmpty()) {
            return null;
        }
        var vertices = new HashSet<>(inputs);
        vertices.add(vertex);
        if (before.endpointSkew(vertices) > skewLimit || after.endpointSkew(vertices) > skewLimit) {
            return null;
        }
        double upstreamPressure = 1;
        for (var id : inputs) {
            var tasks = after.counters.get(id);
            if (tasks == null) {
                return null;
            }
            for (var entry : tasks.entrySet()) {
                var previous = before.counters.get(id).get(entry.getKey());
                var current = entry.getValue();
                double elapsed = current.elapsedNanosSince(previous) / 1_000_000.0;
                long pressure = current.backpressured - previous.backpressured;
                if (elapsed <= 0
                        || previous.written < 0
                        || current.written <= previous.written
                        || previous.backpressured < 0
                        || pressure <= 0
                        || pressure > 1.1 * elapsed) {
                    return null;
                }
                upstreamPressure = Math.min(upstreamPressure, pressure / elapsed);
            }
        }

        double minBusy = 1;
        double maxIdle = 0;
        double maxBackpressured = 0;
        double minRate = Double.POSITIVE_INFINITY;
        double maxRate = 0;
        for (var entry : after.counters.get(vertex).entrySet()) {
            var previous = before.counters.get(vertex).get(entry.getKey());
            var current = entry.getValue();
            double elapsed = current.elapsedNanosSince(previous) / 1_000_000.0;
            double busy = current.busy - previous.busy;
            long idle = current.idle - previous.idle;
            long backpressured = current.backpressured - previous.backpressured;
            long records = current.records - previous.records;
            double total = busy + idle + backpressured;
            if (elapsed <= 0
                    || records <= 0
                    || previous.busy < 0
                    || previous.idle < 0
                    || previous.backpressured < 0
                    || !Double.isFinite(busy)
                    || busy < 0
                    || idle < 0
                    || backpressured < 0
                    || total < .9 * elapsed
                    || total > 1.1 * elapsed) {
                return null;
            }
            minBusy = Math.min(minBusy, busy / elapsed);
            // The details response can report zero for a missing timer. Count unaccounted
            // time against both idle and downstream availability rather than assume zero.
            maxIdle = Math.max(maxIdle, Math.max(idle, elapsed - busy - backpressured) / elapsed);
            maxBackpressured =
                    Math.max(
                            maxBackpressured,
                            Math.max(backpressured, elapsed - busy - idle) / elapsed);
            double rate = records / elapsed;
            minRate = Math.min(minRate, rate);
            maxRate = Math.max(maxRate, rate);
        }
        var evidence =
                new CapacityEvidence(
                        minBusy,
                        Math.min(1, maxIdle),
                        Math.min(1, maxBackpressured),
                        minRate / maxRate,
                        upstreamPressure);
        return evidence.qualifies() ? evidence : null;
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
        return !sources.isEmpty()
                && sources.stream().allMatch(id -> backlogs.getOrDefault(id, -1L) >= 0)
                && sources.stream().anyMatch(id -> backlogs.get(id) > 0);
    }

    public static final class TaskCounter {
        private final String attempt;
        private final TaskCounterSample nativeSample;
        private final long records;
        private final long written;
        private final long busy;
        private final long idle;
        private final long backpressured;

        private TaskCounter(String attempt, TaskCounterSample nativeSample) {
            this.attempt = attempt;
            this.nativeSample = nativeSample;
            this.records = nativeSample.read;
            this.written = nativeSample.written;
            this.busy = nativeSample.busy;
            this.idle = nativeSample.idle;
            this.backpressured = nativeSample.backpressured;
        }

        private TaskCounter(String attempt, long records) {
            this.attempt = attempt;
            this.records = records;
            this.nativeSample = null;
            this.written = -1;
            this.busy = -1;
            this.idle = -1;
            this.backpressured = -1;
        }

        private long elapsedNanosSince(TaskCounter previous) {
            return nativeSample.sequence > previous.nativeSample.sequence
                    ? nativeSample.relativeNanos - previous.nativeSample.relativeNanos
                    : 0;
        }
    }

    private enum Timing {
        NATIVE,
        LEGACY,
        UNAVAILABLE
    }

    private static final class Sample {
        private final String jobId;
        private final long time;
        private final Map<JobVertexID, Map<Integer, TaskCounter>> counters;
        private final Map<JobVertexID, Map<Integer, String>> attempts;
        private final Map<JobVertexID, ResourceProfile> profiles;
        private final Map<JobVertexID, Long> backlogs;
        private final Map<JobVertexID, Timing> timings;
        private final boolean singleRescale;

        private Sample(
                String jobId,
                long time,
                Map<JobVertexID, Map<Integer, TaskCounter>> counters,
                Map<JobVertexID, ResourceProfile> profiles,
                Map<JobVertexID, Long> backlogs,
                boolean singleRescale) {
            this.singleRescale = singleRescale;
            this.jobId = jobId;
            this.time = time;
            this.counters = counters;
            this.profiles = Map.copyOf(profiles);
            this.backlogs = Map.copyOf(backlogs);
            this.timings =
                    !singleRescale
                            ? Map.of()
                            : counters.entrySet().stream()
                                    .collect(
                                            Collectors.toMap(
                                                    Map.Entry::getKey,
                                                    entry -> timing(entry.getValue(), time)));
            this.attempts =
                    counters.entrySet().stream()
                            .collect(
                                    Collectors.toMap(
                                            Map.Entry::getKey,
                                            entry ->
                                                    entry.getValue().entrySet().stream()
                                                            .collect(
                                                                    Collectors.toMap(
                                                                            Map.Entry::getKey,
                                                                            task ->
                                                                                    task.getValue()
                                                                                            .attempt))));
        }

        private boolean sameLayout(Sample previous) {
            return jobId.equals(previous.jobId)
                    && profiles.equals(previous.profiles)
                    && singleRescale == previous.singleRescale;
        }

        private boolean continuesLegacy(Sample previous) {
            return attempts.equals(previous.attempts)
                    && counters.keySet().stream()
                            .allMatch(vertex -> continues(previous, vertex, Timing.LEGACY));
        }

        private static Timing timing(Map<Integer, TaskCounter> tasks, long receiptTime) {
            if (tasks.isEmpty()) {
                return Timing.UNAVAILABLE;
            }
            int nativeCount = 0;
            for (var task : tasks.values()) {
                if (task.nativeSample != null) {
                    if (task.nativeSample.sampledAtMillis > receiptTime) {
                        return Timing.UNAVAILABLE;
                    }
                    nativeCount++;
                }
            }
            if (nativeCount == tasks.size()) {
                return Timing.NATIVE;
            }
            return nativeCount == 0 ? Timing.LEGACY : Timing.UNAVAILABLE;
        }

        private Timing timing(JobVertexID vertex) {
            if (!singleRescale) {
                return counters.containsKey(vertex) ? Timing.LEGACY : Timing.UNAVAILABLE;
            }
            return timings.getOrDefault(vertex, Timing.UNAVAILABLE);
        }

        private boolean matchesLiveAttempts(
                JobVertexID vertex, Map<JobVertexID, Map<Integer, String>> live, int parallelism) {
            var sampled = attempts.getOrDefault(vertex, Map.of());
            return sampled.size() == parallelism && sampled.equals(live.get(vertex));
        }

        private boolean continues(Sample previous, JobVertexID vertex, Timing timing) {
            var currentAttempts = attempts.get(vertex);
            if (timing(vertex) != timing
                    || previous.timing(vertex) != timing
                    || currentAttempts == null
                    || !currentAttempts.equals(previous.attempts.get(vertex))) {
                return false;
            }
            for (var task : counters.get(vertex).entrySet()) {
                var current = task.getValue();
                var old = previous.counters.get(vertex).get(task.getKey());
                if (current.records < old.records) {
                    return false;
                }
                if (timing == Timing.NATIVE
                        && !continuesNative(current.nativeSample, old.nativeSample)) {
                    return false;
                }
            }
            return true;
        }

        private static boolean continuesNative(TaskCounterSample next, TaskCounterSample old) {
            if (!next.attemptId.equals(old.attemptId) || next.sequence < old.sequence) {
                return false;
            }
            if (next.sequence == old.sequence) {
                return next.encode().equals(old.encode());
            }
            return next.relativeNanos > old.relativeNanos
                    && next.sampledAtMillis >= old.sampledAtMillis;
        }

        private long recordsSince(Sample previous, JobVertexID vertex) {
            long records = 0;
            for (var task : counters.get(vertex).entrySet()) {
                long delta =
                        task.getValue().records
                                - previous.counters.get(vertex).get(task.getKey()).records;
                if (Long.MAX_VALUE - records < delta) {
                    return -1;
                }
                records += delta;
            }
            return records;
        }

        private long endpointSkew(Set<JobVertexID> vertices) {
            long earliest = Long.MAX_VALUE;
            long latest = 0;
            for (var id : vertices) {
                var tasks = counters.get(id);
                if (tasks == null) {
                    return Long.MAX_VALUE;
                }
                for (var task : tasks.values()) {
                    long time = task.nativeSample.sampledAtMillis;
                    earliest = Math.min(earliest, time);
                    latest = Math.max(latest, time);
                }
            }
            return latest - earliest;
        }
    }
}
