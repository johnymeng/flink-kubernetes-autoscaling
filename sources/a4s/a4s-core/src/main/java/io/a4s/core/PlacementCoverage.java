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
import io.a4s.api.EvaluationRequest;
import io.a4s.api.OperatorMetrics;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Certifies coverage when the platform is free to choose any registered worker. */
final class PlacementCoverage {
    private PlacementCoverage() {}

    static boolean covers(EvaluationRequest request, OperatorMetrics operator,
            List<AnalyticalCostProfile> scenarios) {
        var workers = request.snapshot.workers;
        var target = scenarios.get(0).allocation;
        var telemetry = operator.telemetry;
        if (workers.isEmpty() || workers.size() > 256 || telemetry == null
                || telemetry.allocatedMemoryPerTaskBytes == null
                || operator.current.managedMemoryPerTaskBytes == null) {
            return false;
        }
        long otherMemory = telemetry.allocatedMemoryPerTaskBytes
                - operator.current.managedMemoryPerTaskBytes;
        if (otherMemory < 0 || target.managedMemoryPerTaskBytes > Long.MAX_VALUE - otherMemory) {
            return false;
        }
        long memoryPerTask = otherMemory + target.managedMemoryPerTaskBytes;
        int parallelism = target.parallelism;
        var cpuPerTask = BigDecimal.valueOf(target.cpuCoresPerTask);
        var limits = new ArrayList<Integer>(workers.size());
        var index = new HashMap<String, Integer>();
        for (var worker : workers) {
            long placementBytes = worker.placementUpperBytes == null
                    ? worker.allocatableBytes : worker.placementUpperBytes;
            int memoryFit = (int) Math.min(parallelism, placementBytes / memoryPerTask);
            int cpuFit = cpuPerTask.signum() == 0 ? parallelism
                    : BigDecimal.valueOf(worker.allocatableCpuCores).divideToIntegralValue(cpuPerTask)
                            .min(BigDecimal.valueOf(parallelism)).intValueExact();
            index.put(worker.workerId, limits.size());
            limits.add(Math.min(memoryFit, cpuFit));
        }

        var covered = new HashSet<List<Integer>>();
        for (var scenario : scenarios) {
            for (var worker : scenario.workers) {
                Integer slot = index.get(worker.workerId);
                if (slot == null || worker.tasks > limits.get(slot)
                        || worker.availableCpuCores > workers.get(slot).allocatableCpuCores) {
                    return false;
                }
            }
            var assignment = new ArrayList<Integer>(parallelism);
            for (var task : scenario.taskDemands) {
                var worker = index.get(task.workerId);
                if (worker == null) {
                    return false;
                }
                assignment.add(worker);
            }
            covered.add(List.copyOf(assignment));
        }
        long capacity = limits.stream().mapToLong(Integer::longValue).sum();
        return capacity >= parallelism && allCovered(limits, covered, parallelism);
    }

    private static boolean allCovered(List<Integer> limits, Set<List<Integer>> covered, int tasks) {
        int[] slots = limits.stream().mapToInt(Integer::intValue).toArray();
        int[] next = new int[tasks];
        var assignment = new ArrayList<Integer>(tasks);
        while (true) {
            int task = assignment.size();
            int worker = next[task];
            while (worker < slots.length && slots[worker] == 0) {
                worker++;
            }
            if (worker == slots.length) {
                if (task == 0) {
                    return true;
                }
                next[task] = 0;
                slots[assignment.remove(task - 1)]++;
                continue;
            }
            next[task] = worker + 1;
            assignment.add(worker);
            slots[worker]--;
            if (assignment.size() == tasks) {
                if (!covered.contains(assignment)) {
                    return false;
                }
                slots[assignment.remove(task)]++;
            }
        }
    }
}
