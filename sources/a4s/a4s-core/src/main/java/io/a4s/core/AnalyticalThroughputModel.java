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

package io.a4s.core;

import io.a4s.api.AnalyticalCostProfile;

/** Capacity ceiling from serial foreground work and shared worker service budgets. */
public final class AnalyticalThroughputModel {
    private AnalyticalThroughputModel() {}

    public static Estimate estimate(AnalyticalCostProfile candidate) {
        double rate = candidate.allocation.parallelism / candidate.foregroundSecondsPerInput();
        String limit = "FOREGROUND";
        if (candidate.taskDemands != null) {
            rate = Double.POSITIVE_INFINITY;
            for (var task : candidate.taskDemands) {
                double share = task.inputFraction * task.secondsPerInput();
                if (share > 0 && 1 / share < rate) {
                    rate = 1 / share;
                    limit = "TASK:" + task.workerId;
                }
            }
        }
        double additionalEvents = candidate.rocksDbWriteBuffer == null
                ? 0
                : candidate.rocksDbWriteBuffer.flushFrequencyMultiplier(
                        candidate.allocation.managedMemoryPerTaskBytes) - 1;

        for (var worker : candidate.workers) {
            double cpuSeconds = worker.cpuCoreSecondsPerInput;
            double ssdSeconds = worker.ssdReadSecondsPerInput + worker.ssdWriteSecondsPerInput;
            var background = worker.rocksDbBackground;
            if (background != null) {
                // The reference totals already include the original flush and compaction costs.
                // Apply extra event work without multiplying the bytes that must be flushed once.
                cpuSeconds += additionalEvents * background.eventCpuCoreSecondsPerInput;
                ssdSeconds += additionalEvents * (background.flushSetupSecondsPerInput
                        + background.overlapReadSecondsPerInput
                        + background.overlapWriteSecondsPerInput);
            }
            if (cpuSeconds > 0) {
                double cpuRate = worker.availableCpuCores / cpuSeconds;
                if (cpuRate < rate) {
                    rate = cpuRate;
                    limit = "CPU:" + worker.workerId;
                }
            }
            if (worker.networkBytesPerInput != null && worker.networkBytesPerInput > 0) {
                double networkRate = worker.availableNetworkBytesPerSecond / worker.networkBytesPerInput;
                if (networkRate < rate) {
                    rate = networkRate;
                    limit = "NETWORK:" + worker.workerId;
                }
            }
            if (ssdSeconds > 0) {
                double ssdRate = worker.availableSsdSecondsPerSecond / ssdSeconds;
                if (ssdRate < rate) {
                    rate = ssdRate;
                    limit = "SSD:" + worker.workerId;
                }
            }
        }
        double unthrottled = rate;
        double firstPressure = Double.POSITIVE_INFINITY;
        var pressure = candidate.rocksDbWritePressure;
        if (pressure != null && rate > 0) {
            for (var queue : pressure.queues) {
                double work = queue.referenceUnitsPerInput
                        + additionalEvents * queue.referenceFlushUnitsPerInput;
                double growth = unthrottled * work - queue.drainUnitsPerSecond;
                double onset = queue.initialUnits >= queue.slowdownUnits ? 0
                        : growth <= 0 ? Double.POSITIVE_INFINITY
                        : (queue.slowdownUnits - queue.initialUnits) / growth;
                firstPressure = Math.min(firstPressure, onset);
                if (onset > pressure.horizonSeconds) {
                    continue;
                }
                // Once the queue fills, admission cannot sustainably exceed retirement.
                double cap = queue.drainUnitsPerSecond / work;
                String reason = "COMPACTION_BACKLOG:";
                if (queue.delayedRecordsPerSecond != null && queue.delayedRecordsPerSecond < cap) {
                    cap = queue.delayedRecordsPerSecond;
                    reason = "WRITE_DELAY:";
                }
                if (queue.initialUnits >= queue.stopUnits
                        && (queue.drainUnitsPerSecond == 0
                                || (queue.initialUnits - queue.stopUnits) / queue.drainUnitsPerSecond
                                        >= pressure.horizonSeconds)) {
                    cap = 0;
                    reason = "WRITE_STOP:";
                }
                if (cap < rate) {
                    rate = cap;
                    limit = reason + queue.resourceId;
                }
            }
        }
        var flow = candidate.flowAvailability;
        Double realized = null;
        if (flow != null) {
            long activeMillis = flow.horizonMillis - flow.synchronousBlockedMillis
                    - flow.recoveryUnavailableMillis;
            double activeFraction = activeMillis / (double) flow.horizonMillis;
            double input = flow.availableInputRecordsPerSecond + 1000.0 * flow.bufferedInputRecords
                    / flow.horizonMillis;
            realized = Math.min(rate * activeFraction, Math.min(input, flow.availableOutputRecordsPerSecond));
        }
        return new Estimate(rate, limit, unthrottled, firstPressure, realized);
    }

    public static final class Estimate {
        public final double recordsPerSecond;
        public final String limitingResource;
        public final double unthrottledRecordsPerSecond;
        public final double firstWritePressureAfterSeconds;
        public final Double realizedRecordsPerSecond;

        private Estimate(
                double recordsPerSecond,
                String limitingResource,
                double unthrottledRecordsPerSecond,
                double firstWritePressureAfterSeconds,
                Double realizedRecordsPerSecond) {
            this.recordsPerSecond = recordsPerSecond;
            this.limitingResource = limitingResource;
            this.unthrottledRecordsPerSecond = unthrottledRecordsPerSecond;
            this.firstWritePressureAfterSeconds = firstWritePressureAfterSeconds;
            this.realizedRecordsPerSecond = realizedRecordsPerSecond;
        }
    }
}
