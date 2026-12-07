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

    @ConstructorProperties({
        "allocation",
        "foregroundBaseSecondsPerInput",
        "foregroundLookupsPerInput",
        "foregroundMissFraction",
        "foregroundSecondsPerMiss",
        "synchronousWriteSecondsPerInput",
        "workers",
        "rocksDbWriteBuffer",
        "rocksDbWritePressure"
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
            RocksDbWritePressure rocksDbWritePressure) {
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
                foregroundCost > 0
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
    }

    public double foregroundSecondsPerInput() {
        return foregroundBaseSecondsPerInput
                + foregroundLookupsPerInput * foregroundMissFraction * foregroundSecondsPerMiss
                + synchronousWriteSecondsPerInput;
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

        @ConstructorProperties({
            "workerId",
            "tasks",
            "availableCpuCores",
            "cpuCoreSecondsPerInput",
            "availableSsdSecondsPerSecond",
            "ssdReadSecondsPerInput",
            "ssdWriteSecondsPerInput",
            "rocksDbBackground"
        })
        public WorkerDemand(
                String workerId,
                int tasks,
                double availableCpuCores,
                double cpuCoreSecondsPerInput,
                double availableSsdSecondsPerSecond,
                double ssdReadSecondsPerInput,
                double ssdWriteSecondsPerInput,
                RocksDbBackgroundDemand rocksDbBackground) {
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
