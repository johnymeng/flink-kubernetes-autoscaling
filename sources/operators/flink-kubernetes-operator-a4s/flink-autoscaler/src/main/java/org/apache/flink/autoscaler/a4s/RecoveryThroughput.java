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

import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/** Decision-time estimate of the first minute of processing on a restored allocation. */
@Data
@NoArgsConstructor
public class RecoveryThroughput {
    private String jobId;
    private Long runningGenerationMillis;
    private Long lastObservationMillis;
    private long[] lastRecords;
    private long[] lastTaskMillis;
    private Double measuredIntervalSeconds;
    private int oldParallelism;
    private int newParallelism;
    private long oldNativeBytes;
    private long targetNativeBytes;
    private long targetManagedBytesPerSlot;
    private double trailingRate;
    private double demandBound;
    private double uncalibratedRate;
    private double expectedRate;
    private int matchingTransitions;
    private Double historicalLowRate;
    private Double historicalHighRate;
    private boolean shrinkingCacheBelowWriteBuffer;
    private Long completedCheckpointStateBytes;
    private Double checkpointStateToWriteBufferRatio;
    private Double measuredFirstMinute;
    private boolean closed;
    private boolean targetMismatchReported;
    private List<CacheCostSample> startSamples;

    public static Optional<RecoveryThroughput> predict(
            int oldP, int newP, long oldBytes, long targetBytes, long managedBytes,
            double trailing, double wall, double demand, List<RecoveryThroughput> history) {
        if (oldP <= 0 || newP <= 0 || oldBytes <= 0 || targetBytes <= 0 || managedBytes <= 0
                || !Double.isFinite(wall) || wall < 0 || !Double.isFinite(trailing) || trailing < 0) {
            return Optional.empty();
        }
        RecoveryThroughput out = new RecoveryThroughput();
        out.oldParallelism = oldP;
        out.newParallelism = newP;
        out.oldNativeBytes = oldBytes;
        out.targetNativeBytes = targetBytes;
        out.targetManagedBytesPerSlot = managedBytes;
        out.trailingRate = trailing;
        // With an unseen footprint, interpolate on the ratio scale between no throughput
        // change and proportional scaling of the tighter of task slots and aggregate cache.
        double resources = Math.min((double) newP / oldP, (double) targetBytes / oldBytes);
        out.uncalibratedRate = wall * Math.sqrt(resources);
        // Extra capacity is usable only if incoming or queued work supplies it.
        double demandBound = Double.isFinite(demand) && demand >= 0 ? Math.max(wall, demand) : wall;
        out.demandBound = demandBound;
        out.uncalibratedRate = Math.min(out.uncalibratedRate, demandBound);
        List<Double> ratios = new ArrayList<>();
        for (RecoveryThroughput previous : history) {
            if (previous != null && previous.oldParallelism == oldP && previous.newParallelism == newP
                    && previous.oldNativeBytes == oldBytes && previous.targetNativeBytes == targetBytes
                    && previous.targetManagedBytesPerSlot == managedBytes
                    && previous.uncalibratedRate > 0 && previous.measuredFirstMinute != null
                    && Double.isFinite(previous.measuredFirstMinute) && previous.measuredFirstMinute >= 0) {
                ratios.add(previous.measuredFirstMinute / previous.uncalibratedRate);
            }
        }
        out.matchingTransitions = ratios.size();
        if (!ratios.isEmpty()) {
            out.historicalLowRate = out.uncalibratedRate * Collections.min(ratios);
            out.historicalHighRate = out.uncalibratedRate * Collections.max(ratios);
        }
        ratios.add(1.0);  // One neutral observation regularizes sparse transition history.
        Collections.sort(ratios);
        int middle = ratios.size() / 2;
        double ratio = (ratios.get(middle) + ratios.get((ratios.size() - 1) / 2)) / 2;
        // Repeated recoveries can process checkpoint replay in addition to newly offered work.
        out.expectedRate = out.uncalibratedRate * ratio;
        return Optional.of(out);
    }

    public boolean matchesTarget(List<CacheCostSample> samples) {
        if (newParallelism <= 0 || samples == null || samples.size() != newParallelism) {
            return false;
        }
        long perSlotBytes = targetNativeBytes / newParallelism;
        for (int i = 0; i < samples.size(); i++) {
            CacheCostSample sample = samples.get(i);
            if (!OnlineCacheCost.sameAllocation(sample, sample, i)
                    || sample.getCapacityBytes() != perSlotBytes
                    || sample.getObservedAtMillis() <= 0 || sample.getRecordsIn() < 0) {
                return false;
            }
        }
        return true;
    }

    /** Achieved wall rate on a complete unchanged roster; independent of busy and cache timing. */
    public static Optional<Double> measuredRate(
            List<CacheCostSample> start, List<CacheCostSample> end, double minSeconds, double maxSeconds) {
        if (start == null || end == null || start.isEmpty() || start.size() != end.size()) {
            return Optional.empty();
        }
        double rate = 0;
        for (int i = 0; i < start.size(); i++) {
            CacheCostSample a = start.get(i);
            CacheCostSample b = end.get(i);
            if (!OnlineCacheCost.sameAllocation(a, b, i) || a.getObservedAtMillis() <= 0
                    || a.getRecordsIn() < 0 || b.getRecordsIn() < a.getRecordsIn()) {
                return Optional.empty();
            }
            double seconds = (b.getObservedAtMillis() - a.getObservedAtMillis()) / 1000.0;
            if (seconds < minSeconds || seconds > maxSeconds || seconds <= 0) {
                return Optional.empty();
            }
            rate += (b.getRecordsIn() - a.getRecordsIn()) / seconds;
        }
        return Optional.of(rate);
    }

    /** Discount the prior when replacements actually run at a different rate. */
    public double update(double measuredRate, double elapsedSeconds) {
        if (expectedRate <= 0 || measuredRate <= 0) {
            return measuredRate;
        }
        double agreement = Math.min(expectedRate, measuredRate) / Math.max(expectedRate, measuredRate);
        double priorSeconds = 15 * agreement;
        double priorWeight = priorSeconds / (priorSeconds + elapsedSeconds);
        return measuredRate * Math.exp(priorWeight * Math.log(expectedRate / measuredRate));
    }

    public boolean countersRegressed(List<CacheCostSample> samples) {
        if (lastRecords == null || lastTaskMillis == null) {
            return false;
        }
        for (int i = 0; i < samples.size(); i++) {
            if (samples.get(i).getObservedAtMillis() < lastTaskMillis[i]
                    || samples.get(i).getRecordsIn() < lastRecords[i]) {
                return true;
            }
        }
        return false;
    }

    public void remember(List<CacheCostSample> samples, long timestamp) {
        lastObservationMillis = timestamp;
        lastRecords = samples.stream().mapToLong(CacheCostSample::getRecordsIn).toArray();
        lastTaskMillis = samples.stream().mapToLong(CacheCostSample::getObservedAtMillis).toArray();
    }

    public void close() {
        closed = true;
        startSamples = null;
        lastRecords = null;
        lastTaskMillis = null;
    }
}
