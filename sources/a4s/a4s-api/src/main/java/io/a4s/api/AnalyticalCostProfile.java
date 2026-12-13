/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.a4s.api;

import java.beans.ConstructorProperties;
import java.util.HashSet;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;

/** Estimated resource demands at a candidate allocation and worker placement. */
public final class AnalyticalCostProfile {
    public final OperatorConfiguration allocation;
    public final double foregroundBaseSecondsPerInput;
    public final double foregroundLookupsPerInput;
    public final double foregroundMissFraction;
    public final double foregroundSecondsPerMiss;
    public final double synchronousWriteSecondsPerInput;
    public final List<WorkerDemand> workers;
    public final RocksDbWriteBuffer rocksDbWriteBuffer;
    public final RocksDbWritePressure rocksDbWritePressure;
    /** Task service demands indexed by candidate subtask number. */
    public final List<TaskDemand> taskDemands;
    public final FlowAvailability flowAvailability;

    public AnalyticalCostProfile(
            OperatorConfiguration allocation,
            double foregroundBaseSecondsPerInput,
            double foregroundLookupsPerInput,
            double foregroundMissFraction,
            double foregroundSecondsPerMiss,
            double synchronousWriteSecondsPerInput,
            List<WorkerDemand> workers) {
        this(allocation, foregroundBaseSecondsPerInput, foregroundLookupsPerInput,
                foregroundMissFraction, foregroundSecondsPerMiss, synchronousWriteSecondsPerInput,
                workers, null);
    }

    public AnalyticalCostProfile(
            OperatorConfiguration allocation,
            double foregroundBaseSecondsPerInput,
            double foregroundLookupsPerInput,
            double foregroundMissFraction,
            double foregroundSecondsPerMiss,
            double synchronousWriteSecondsPerInput,
            List<WorkerDemand> workers,
            RocksDbWriteBuffer rocksDbWriteBuffer) {
        this(allocation, foregroundBaseSecondsPerInput, foregroundLookupsPerInput,
                foregroundMissFraction, foregroundSecondsPerMiss, synchronousWriteSecondsPerInput,
                workers, rocksDbWriteBuffer, null);
    }

    public AnalyticalCostProfile(
            OperatorConfiguration allocation, double foregroundBaseSecondsPerInput,
            double foregroundLookupsPerInput, double foregroundMissFraction,
            double foregroundSecondsPerMiss, double synchronousWriteSecondsPerInput,
            List<WorkerDemand> workers, RocksDbWriteBuffer rocksDbWriteBuffer,
            RocksDbWritePressure rocksDbWritePressure) {
        this(allocation, foregroundBaseSecondsPerInput, foregroundLookupsPerInput,
                foregroundMissFraction, foregroundSecondsPerMiss, synchronousWriteSecondsPerInput,
                workers, rocksDbWriteBuffer, rocksDbWritePressure, null, null);
    }

    @ConstructorProperties({
        "allocation",
        "foregroundBaseSecondsPerInput",
        "foregroundLookupsPerInput",
        "foregroundMissFraction",
        "foregroundSecondsPerMiss",
        "synchronousWriteSecondsPerInput",
        "workers",
        "rocksDbWriteBuffer",
        "rocksDbWritePressure", "taskDemands", "flowAvailability"
    })
    public AnalyticalCostProfile(
            OperatorConfiguration allocation,
            double foregroundBaseSecondsPerInput,
            double foregroundLookupsPerInput,
            double foregroundMissFraction,
            double foregroundSecondsPerMiss,
            double synchronousWriteSecondsPerInput,
            List<WorkerDemand> workers,
            RocksDbWriteBuffer rocksDbWriteBuffer,
            RocksDbWritePressure rocksDbWritePressure,
            List<TaskDemand> taskDemands,
            FlowAvailability flowAvailability) {
        this.taskDemands = taskDemands == null ? null : List.copyOf(taskDemands);
        this.flowAvailability = flowAvailability;
        this.allocation = Objects.requireNonNull(allocation, "allocation");
        Checks.require(allocation.cachePerTaskBytes != null, "Candidate cache capacity is required");
        Checks.require(
                allocation.managedMemoryPerTaskBytes != null
                        && allocation.managedMemoryPerTaskBytes > 0,
                "Candidate managed memory is required");
        Checks.require(allocation.cpuCoresPerTask != null, "Candidate task CPU is required");
        Checks.nonnegative(foregroundBaseSecondsPerInput, "foregroundBaseSecondsPerInput");
        Checks.nonnegative(foregroundLookupsPerInput, "foregroundLookupsPerInput");
        Checks.fraction(foregroundMissFraction, "foregroundMissFraction");
        Checks.nonnegative(foregroundSecondsPerMiss, "foregroundSecondsPerMiss");
        Checks.nonnegative(synchronousWriteSecondsPerInput, "synchronousWriteSecondsPerInput");
        this.foregroundBaseSecondsPerInput = foregroundBaseSecondsPerInput;
        this.foregroundLookupsPerInput = foregroundLookupsPerInput;
        this.foregroundMissFraction = foregroundMissFraction;
        this.foregroundSecondsPerMiss = foregroundSecondsPerMiss;
        this.synchronousWriteSecondsPerInput = synchronousWriteSecondsPerInput;
        double foregroundCost = foregroundSecondsPerInput();
        Checks.require(
                this.taskDemands != null || foregroundCost > 0
                        && Double.isFinite(foregroundCost)
                        && Double.isFinite(allocation.parallelism / foregroundCost),
                "Invalid foreground service cost");
        this.workers = List.copyOf(workers);
        this.rocksDbWriteBuffer = rocksDbWriteBuffer;
        this.rocksDbWritePressure = rocksDbWritePressure;
        Checks.require(
                rocksDbWritePressure == null || rocksDbWriteBuffer != null,
                "Write pressure requires a reference write buffer");
        if (rocksDbWriteBuffer != null) {
            rocksDbWriteBuffer.effectiveFlushBytes(allocation.managedMemoryPerTaskBytes);
        }
        var ids = new HashSet<String>();
        long tasks = 0;
        for (var worker : this.workers) {
            Checks.require(ids.add(worker.workerId), "Duplicate worker demand");
            Checks.require(
                    (rocksDbWriteBuffer == null) == (worker.rocksDbBackground == null),
                    "Write-buffer projection requires reference background demand for every worker");
            tasks += worker.tasks;
        }
        Checks.require(
                tasks == allocation.parallelism, "Worker demands must cover all candidate tasks");
        if (taskDemands != null) {
            Checks.require(taskDemands.size() == allocation.parallelism,
                    "Task service demands must cover the candidate allocation");
            var tasksByWorker = new HashMap<String, Integer>();
            double totalInput = 0.;
            for (var task : this.taskDemands) {
                Checks.require(task.effectiveCacheBytes <= allocation.cachePerTaskBytes,
                        "Effective cache exceeds the task cache reservation");
                totalInput += task.inputFraction;
                tasksByWorker.merge(task.workerId, 1, Integer::sum);
            }
            Checks.require(Math.abs(totalInput - 1) <= 1e-6, "Task input fractions must cover all input");
            for (var worker : this.workers) {
                Checks.require(tasksByWorker.getOrDefault(worker.workerId, 0) == worker.tasks,
                        "Task service demands disagree with worker placement");
            }
        }
    }

    public double foregroundSecondsPerInput() {
        return foregroundBaseSecondsPerInput
                + foregroundLookupsPerInput * foregroundMissFraction * foregroundSecondsPerMiss
                + synchronousWriteSecondsPerInput;
    }

    /** A task's input share and service demand for an explicitly modeled placement. */
    public static final class TaskDemand {
        public final String workerId;
        public final double inputFraction;
        public final long effectiveCacheBytes;
        public final String lookupPopulation;
        public final List<StreamDemand> streams;

        @ConstructorProperties({"workerId", "inputFraction", "effectiveCacheBytes", "lookupPopulation", "streams"})
        public TaskDemand(String workerId, double inputFraction, long effectiveCacheBytes,
                String lookupPopulation, List<StreamDemand> streams) {
            Checks.identity(workerId, "workerId");
            Checks.fraction(inputFraction, "inputFraction");
            Checks.nonnegative(effectiveCacheBytes, "effectiveCacheBytes");
            Checks.identity(lookupPopulation, "lookupPopulation");
            this.workerId = workerId;
            this.inputFraction = inputFraction;
            this.effectiveCacheBytes = effectiveCacheBytes;
            this.lookupPopulation = lookupPopulation;
            this.streams = List.copyOf(streams);
            var identities = new HashSet<String>();
            double total = 0;
            for (var stream : this.streams) {
                Checks.require(identities.add(stream.sourceId), "Duplicate delivered input stream");
                total += stream.deliveredFraction;
            }
            Checks.require(Math.abs(total - 1) <= 1e-6, "Delivered fractions must cover all task input");
            Checks.require(secondsPerInput() > 0 && Double.isFinite(secondsPerInput())
                            && (inputFraction == 0 || Double.isFinite(1 / (inputFraction * secondsPerInput()))),
                    "Invalid weighted task service cost");
        }

        public double secondsPerInput() {
            return streams.stream().mapToDouble(stream -> stream.deliveredFraction * stream.secondsPerInput()).sum();
        }
    }

    /** Costs for one delivered input, with miss and write times incremental to the all-hit baseline. */
    public static final class StreamDemand {
        public final String sourceId;
        public final double deliveredFraction;
        public final double baseSeconds;
        public final double lookupsPerInput;
        public final double missFraction;
        public final double incrementalSecondsPerMiss;
        public final double extraSynchronousWriteSeconds;

        @ConstructorProperties({"sourceId", "deliveredFraction", "baseSeconds", "lookupsPerInput",
                "missFraction", "incrementalSecondsPerMiss", "extraSynchronousWriteSeconds"})
        public StreamDemand(String sourceId, double deliveredFraction, double baseSeconds,
                double lookupsPerInput, double missFraction, double incrementalSecondsPerMiss,
                double extraSynchronousWriteSeconds) {
            Checks.identity(sourceId, "sourceId");
            Checks.fraction(deliveredFraction, "deliveredFraction");
            Checks.nonnegative(baseSeconds, "baseSeconds");
            Checks.nonnegative(lookupsPerInput, "lookupsPerInput");
            Checks.fraction(missFraction, "missFraction");
            Checks.nonnegative(incrementalSecondsPerMiss, "incrementalSecondsPerMiss");
            Checks.nonnegative(extraSynchronousWriteSeconds, "extraSynchronousWriteSeconds");
            this.sourceId = sourceId;
            this.deliveredFraction = deliveredFraction;
            this.baseSeconds = baseSeconds;
            this.lookupsPerInput = lookupsPerInput;
            this.missFraction = missFraction;
            this.incrementalSecondsPerMiss = incrementalSecondsPerMiss;
            this.extraSynchronousWriteSeconds = extraSynchronousWriteSeconds;
        }

        public double secondsPerInput() {
            return baseSeconds + lookupsPerInput * missFraction * incrementalSecondsPerMiss
                    + extraSynchronousWriteSeconds;
        }
    }

    /**
     * Delivered input and output service during the horizon, with separately counted input
     * already in the channel. Alignment/synchronous blocking and recovery are disjoint.
     * Asynchronous I/O consumes worker service budgets during execution.
     */
    public static final class FlowAvailability {
        public final long horizonMillis;
        public final double availableInputRecordsPerSecond;
        public final double availableOutputRecordsPerSecond;
        public final long synchronousBlockedMillis;
        public final long recoveryUnavailableMillis;
        public final long bufferedInputRecords;

        public FlowAvailability(long horizonMillis, double availableInputRecordsPerSecond,
                double availableOutputRecordsPerSecond, long synchronousBlockedMillis) {
            this(horizonMillis, availableInputRecordsPerSecond, availableOutputRecordsPerSecond,
                    synchronousBlockedMillis, 0, 0);
        }

        @ConstructorProperties({"horizonMillis", "availableInputRecordsPerSecond",
                "availableOutputRecordsPerSecond", "synchronousBlockedMillis",
                "recoveryUnavailableMillis", "bufferedInputRecords"})
        public FlowAvailability(long horizonMillis, double availableInputRecordsPerSecond,
                double availableOutputRecordsPerSecond, long synchronousBlockedMillis,
                long recoveryUnavailableMillis, long bufferedInputRecords) {
            Checks.require(horizonMillis > 0 && synchronousBlockedMillis >= 0
                    && recoveryUnavailableMillis >= 0 && recoveryUnavailableMillis <= horizonMillis
                    && synchronousBlockedMillis <= horizonMillis - recoveryUnavailableMillis
                    && bufferedInputRecords >= 0, "Invalid flow forecast interval");
            Checks.nonnegative(availableInputRecordsPerSecond, "availableInputRecordsPerSecond");
            Checks.nonnegative(availableOutputRecordsPerSecond, "availableOutputRecordsPerSecond");
            this.horizonMillis = horizonMillis;
            this.availableInputRecordsPerSecond = availableInputRecordsPerSecond;
            this.availableOutputRecordsPerSecond = availableOutputRecordsPerSecond;
            this.synchronousBlockedMillis = synchronousBlockedMillis;
            this.recoveryUnavailableMillis = recoveryUnavailableMillis;
            this.bufferedInputRecords = bufferedInputRecords;
        }
    }

    /**
     * Worker-local demand normalized by the entire operator's input count. Available CPU and
     * SSD service are the shares left for this operator. SSD demands include foreground reads,
     * flushes and compaction. When projecting from a reference write buffer, resource demands
     * include the reference background service and are apportioned to the candidate placement.
     */
    public static final class WorkerDemand {
        public final String workerId;
        public final int tasks;
        public final double availableCpuCores;
        public final double cpuCoreSecondsPerInput;
        public final double availableSsdSecondsPerSecond;
        public final double ssdReadSecondsPerInput;
        public final double ssdWriteSecondsPerInput;
        public final RocksDbBackgroundDemand rocksDbBackground;
        public final Double availableNetworkBytesPerSecond;
        public final Double networkBytesPerInput;

        public WorkerDemand(
                String workerId,
                int tasks,
                double availableCpuCores,
                double cpuCoreSecondsPerInput,
                double availableSsdSecondsPerSecond,
                double ssdReadSecondsPerInput,
                double ssdWriteSecondsPerInput) {
            this(workerId, tasks, availableCpuCores, cpuCoreSecondsPerInput,
                    availableSsdSecondsPerSecond, ssdReadSecondsPerInput, ssdWriteSecondsPerInput,
                    null);
        }

        public WorkerDemand(
                String workerId, int tasks, double availableCpuCores, double cpuCoreSecondsPerInput,
                double availableSsdSecondsPerSecond, double ssdReadSecondsPerInput,
                double ssdWriteSecondsPerInput, RocksDbBackgroundDemand rocksDbBackground) {
            this(workerId, tasks, availableCpuCores, cpuCoreSecondsPerInput,
                    availableSsdSecondsPerSecond, ssdReadSecondsPerInput,
                    ssdWriteSecondsPerInput, rocksDbBackground, null, null);
        }

        @ConstructorProperties({
            "workerId",
            "tasks",
            "availableCpuCores",
            "cpuCoreSecondsPerInput",
            "availableSsdSecondsPerSecond",
            "ssdReadSecondsPerInput",
            "ssdWriteSecondsPerInput",
            "rocksDbBackground", "availableNetworkBytesPerSecond", "networkBytesPerInput"
        })
        public WorkerDemand(
                String workerId,
                int tasks,
                double availableCpuCores,
                double cpuCoreSecondsPerInput,
                double availableSsdSecondsPerSecond,
                double ssdReadSecondsPerInput,
                double ssdWriteSecondsPerInput,
                RocksDbBackgroundDemand rocksDbBackground,
                Double availableNetworkBytesPerSecond,
                Double networkBytesPerInput) {
            Checks.identity(workerId, "workerId");
            Checks.require(tasks > 0, "Worker task count must be positive");
            Checks.nonnegative(availableCpuCores, "availableCpuCores");
            Checks.nonnegative(cpuCoreSecondsPerInput, "cpuCoreSecondsPerInput");
            Checks.fraction(availableSsdSecondsPerSecond, "availableSsdSecondsPerSecond");
            Checks.nonnegative(ssdReadSecondsPerInput, "ssdReadSecondsPerInput");
            Checks.nonnegative(ssdWriteSecondsPerInput, "ssdWriteSecondsPerInput");
            Checks.require(
                    Double.isFinite(ssdReadSecondsPerInput + ssdWriteSecondsPerInput),
                    "Invalid combined SSD demand");
            this.workerId = workerId;
            this.tasks = tasks;
            this.availableCpuCores = availableCpuCores;
            this.cpuCoreSecondsPerInput = cpuCoreSecondsPerInput;
            this.availableSsdSecondsPerSecond = availableSsdSecondsPerSecond;
            this.ssdReadSecondsPerInput = ssdReadSecondsPerInput;
            this.ssdWriteSecondsPerInput = ssdWriteSecondsPerInput;
            this.rocksDbBackground = rocksDbBackground;
            Checks.require((availableNetworkBytesPerSecond == null) == (networkBytesPerInput == null),
                    "Network service and demand must be supplied together");
            Checks.nonnegative(availableNetworkBytesPerSecond, "availableNetworkBytesPerSecond");
            Checks.nonnegative(networkBytesPerInput, "networkBytesPerInput");
            this.availableNetworkBytesPerSecond = availableNetworkBytesPerSecond;
            this.networkBytesPerInput = networkBytesPerInput;
            if (rocksDbBackground != null) {
                Checks.require(
                        rocksDbBackground.eventCpuCoreSecondsPerInput <= cpuCoreSecondsPerInput
                                && rocksDbBackground.overlapReadSecondsPerInput <= ssdReadSecondsPerInput
                                && rocksDbBackground.flushSetupSecondsPerInput
                                                + rocksDbBackground.overlapWriteSecondsPerInput
                                        <= ssdWriteSecondsPerInput,
                        "Reference background demand must be included in total worker demand");
            }
        }
    }

    /** Reference service per operator input which is proportional to flush or merge frequency. */
    public static final class RocksDbBackgroundDemand {
        public final double eventCpuCoreSecondsPerInput;
        public final double flushSetupSecondsPerInput;
        public final double overlapReadSecondsPerInput;
        public final double overlapWriteSecondsPerInput;

        @ConstructorProperties({
            "eventCpuCoreSecondsPerInput",
            "flushSetupSecondsPerInput",
            "overlapReadSecondsPerInput",
            "overlapWriteSecondsPerInput"
        })
        public RocksDbBackgroundDemand(
                double eventCpuCoreSecondsPerInput,
                double flushSetupSecondsPerInput,
                double overlapReadSecondsPerInput,
                double overlapWriteSecondsPerInput) {
            Checks.nonnegative(eventCpuCoreSecondsPerInput, "eventCpuCoreSecondsPerInput");
            Checks.nonnegative(flushSetupSecondsPerInput, "flushSetupSecondsPerInput");
            Checks.nonnegative(overlapReadSecondsPerInput, "overlapReadSecondsPerInput");
            Checks.nonnegative(overlapWriteSecondsPerInput, "overlapWriteSecondsPerInput");
            this.eventCpuCoreSecondsPerInput = eventCpuCoreSecondsPerInput;
            this.flushSetupSecondsPerInput = flushSetupSecondsPerInput;
            this.overlapReadSecondsPerInput = overlapReadSecondsPerInput;
            this.overlapWriteSecondsPerInput = overlapWriteSecondsPerInput;
        }
    }
}
