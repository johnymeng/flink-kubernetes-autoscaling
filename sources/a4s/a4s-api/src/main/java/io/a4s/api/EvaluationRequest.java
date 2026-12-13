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

package io.a4s.api;

import java.beans.ConstructorProperties;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Versioned request shared by the embedded engine, HTTP runner and replay. */
public final class EvaluationRequest {
    public final int schemaVersion;
    public final ClusterSnapshot snapshot;
    public final ScalingConstraints constraints;
    public final PolicyConfiguration policy;
    public final PolicyState previousState;
    /** Model time persisted with the request for deterministic replay. */
    public final long evaluatedAtMillis;
    /**
     * Optional measured cost input, keyed by cache-sensitive operator. The caller supplies
     * saturated, same-attempt windows from a comparable workload and worker placement.
     * Providing this field selects the measured model for all cache-sensitive operators.
     */
    public final Map<String, List<ServiceTimeObservation>> serviceTimeObservations;
    /** Optional analytical candidate demands, keyed by cache-sensitive operator. */
    public final Map<String, List<AnalyticalCostProfile>> analyticalCostProfiles;
    /** Optional reference windows with an explicit flow or capacity meaning. */
    public final Map<String, ThroughputCalibration> throughputCalibrations;
    public final AnalyticalEvidence analyticalEvidence;
    /** Optional live evidence for a bounded same-parallelism managed-memory trial. */
    public final Map<String, CompactionBacklog> compactionBacklogs;
    /** Optional write-demand observations for joint scale-up planning. */
    public final Map<String, JointWriteDemand> jointWriteDemands;
    /** Native cache timing windows supplement the calibrated MRC model. */
    public final Map<String, CacheTimingWindow> cacheTimingWindows;

    public EvaluationRequest(
            int schemaVersion,
            ClusterSnapshot snapshot,
            ScalingConstraints constraints,
            PolicyConfiguration policy,
            PolicyState previousState,
            long evaluatedAtMillis) {
        this(schemaVersion, snapshot, constraints, policy, previousState, evaluatedAtMillis, null);
    }

    public EvaluationRequest(
            int schemaVersion,
            ClusterSnapshot snapshot,
            ScalingConstraints constraints,
            PolicyConfiguration policy,
            PolicyState previousState,
            long evaluatedAtMillis,
            Map<String, List<ServiceTimeObservation>> serviceTimeObservations) {
        this(
                schemaVersion, snapshot, constraints, policy, previousState, evaluatedAtMillis,
                serviceTimeObservations, null);
    }

    public EvaluationRequest(
            int schemaVersion,
            ClusterSnapshot snapshot,
            ScalingConstraints constraints,
            PolicyConfiguration policy,
            PolicyState previousState,
            long evaluatedAtMillis,
            Map<String, List<ServiceTimeObservation>> serviceTimeObservations,
            Map<String, List<AnalyticalCostProfile>> analyticalCostProfiles) {
        this(schemaVersion, snapshot, constraints, policy, previousState, evaluatedAtMillis,
                serviceTimeObservations, analyticalCostProfiles, null);
    }

    public EvaluationRequest(
            int schemaVersion, ClusterSnapshot snapshot, ScalingConstraints constraints,
            PolicyConfiguration policy, PolicyState previousState, long evaluatedAtMillis,
            Map<String, List<ServiceTimeObservation>> serviceTimeObservations,
            Map<String, List<AnalyticalCostProfile>> analyticalCostProfiles,
            Map<String, ThroughputCalibration> throughputCalibrations) {
        this(schemaVersion, snapshot, constraints, policy, previousState, evaluatedAtMillis,
                serviceTimeObservations, analyticalCostProfiles, throughputCalibrations, null);
    }

    public EvaluationRequest(
            int schemaVersion, ClusterSnapshot snapshot, ScalingConstraints constraints,
            PolicyConfiguration policy, PolicyState previousState, long evaluatedAtMillis,
            Map<String, List<ServiceTimeObservation>> serviceTimeObservations,
            Map<String, List<AnalyticalCostProfile>> analyticalCostProfiles,
            Map<String, ThroughputCalibration> throughputCalibrations,
            AnalyticalEvidence analyticalEvidence) {
        this(schemaVersion, snapshot, constraints, policy, previousState, evaluatedAtMillis,
                serviceTimeObservations, analyticalCostProfiles, throughputCalibrations,
                analyticalEvidence, null);
    }

    public EvaluationRequest(
            int schemaVersion, ClusterSnapshot snapshot, ScalingConstraints constraints,
            PolicyConfiguration policy, PolicyState previousState, long evaluatedAtMillis,
            Map<String, List<ServiceTimeObservation>> serviceTimeObservations,
            Map<String, List<AnalyticalCostProfile>> analyticalCostProfiles,
            Map<String, ThroughputCalibration> throughputCalibrations,
            AnalyticalEvidence analyticalEvidence, Map<String, CompactionBacklog> compactionBacklogs) {
        this(schemaVersion, snapshot, constraints, policy, previousState, evaluatedAtMillis,
                serviceTimeObservations, analyticalCostProfiles, throughputCalibrations,
                analyticalEvidence, compactionBacklogs, null);
    }

    public EvaluationRequest(
            int schemaVersion,
            ClusterSnapshot snapshot,
            ScalingConstraints constraints,
            PolicyConfiguration policy,
            PolicyState previousState,
            long evaluatedAtMillis,
            Map<String, List<ServiceTimeObservation>> serviceTimeObservations,
            Map<String, List<AnalyticalCostProfile>> analyticalCostProfiles,
            Map<String, ThroughputCalibration> throughputCalibrations,
            AnalyticalEvidence analyticalEvidence,
            Map<String, CompactionBacklog> compactionBacklogs,
            Map<String, JointWriteDemand> jointWriteDemands) {
        this(schemaVersion, snapshot, constraints, policy, previousState, evaluatedAtMillis,
                serviceTimeObservations, analyticalCostProfiles, throughputCalibrations,
                analyticalEvidence, compactionBacklogs, jointWriteDemands, null);
    }

    public EvaluationRequest withCacheTimingWindows(Map<String, CacheTimingWindow> windows) {
        return new EvaluationRequest(schemaVersion, snapshot, constraints, policy, previousState, evaluatedAtMillis,
                serviceTimeObservations, analyticalCostProfiles, throughputCalibrations,
                analyticalEvidence, compactionBacklogs, jointWriteDemands, windows);
    }

    @ConstructorProperties({
        "schemaVersion",
        "snapshot",
        "constraints",
        "policy",
        "previousState",
        "evaluatedAtMillis",
        "serviceTimeObservations",
        "analyticalCostProfiles",
        "throughputCalibrations", "analyticalEvidence", "compactionBacklogs", "jointWriteDemands", "cacheTimingWindows"
    })
    public EvaluationRequest(
            int schemaVersion,
            ClusterSnapshot snapshot,
            ScalingConstraints constraints,
            PolicyConfiguration policy,
            PolicyState previousState,
            long evaluatedAtMillis,
            Map<String, List<ServiceTimeObservation>> serviceTimeObservations,
            Map<String, List<AnalyticalCostProfile>> analyticalCostProfiles,
            Map<String, ThroughputCalibration> throughputCalibrations,
            AnalyticalEvidence analyticalEvidence,
            Map<String, CompactionBacklog> compactionBacklogs,
            Map<String, JointWriteDemand> jointWriteDemands,
            Map<String, CacheTimingWindow> cacheTimingWindows) {
        Checks.require(schemaVersion == SCHEMA_VERSION, "Unsupported API schema version");
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(constraints, "constraints");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(previousState, "previousState");
        Checks.require(
                evaluatedAtMillis >= snapshot.measuredAtMillis, "Model time precedes snapshot");
        this.schemaVersion = schemaVersion;
        this.snapshot = snapshot;
        this.constraints = constraints;
        this.policy = policy;
        this.previousState = previousState;
        this.evaluatedAtMillis = evaluatedAtMillis;
        Checks.require(
                serviceTimeObservations == null || analyticalCostProfiles == null,
                "Select one cost input");
        Checks.require(
                serviceTimeObservations == null && analyticalCostProfiles == null
                        || policy.cacheMemoryConversion != null,
                "Explicit cost inputs require managed CACHE mode");
        this.serviceTimeObservations = copyCostInputs(snapshot, serviceTimeObservations);
        this.analyticalCostProfiles = copyCostInputs(snapshot, analyticalCostProfiles);
        if (throughputCalibrations != null) {
            Checks.require(serviceTimeObservations == null && analyticalCostProfiles == null,
                    "Select one cost input");
            Checks.require(policy.cacheMemoryConversion != null,
                    "Throughput calibration requires managed CACHE mode");
            for (var id : throughputCalibrations.keySet()) {
                requireCacheOperator(snapshot, id);
            }
        }
        this.throughputCalibrations = throughputCalibrations == null
                ? null : Map.copyOf(throughputCalibrations);
        Checks.require(analyticalEvidence == null || analyticalCostProfiles != null,
                "Analytical evidence requires candidate profiles");
        this.analyticalEvidence = analyticalEvidence;
        if (compactionBacklogs != null) {
            compactionBacklogs.keySet().forEach(id -> requireCacheOperator(snapshot, id));
        }
        this.compactionBacklogs = compactionBacklogs == null ? null : Map.copyOf(compactionBacklogs);
        if (jointWriteDemands != null) {
            jointWriteDemands.keySet().forEach(id -> requireCacheOperator(snapshot, id));
        }
        this.jointWriteDemands = jointWriteDemands == null ? null : Map.copyOf(jointWriteDemands);
        if (cacheTimingWindows != null) {
            Checks.require(throughputCalibrations != null, "Cache timings require calibrated CACHE mode");
            cacheTimingWindows.keySet().forEach(id -> requireCacheOperator(snapshot, id));
        }
        this.cacheTimingWindows = cacheTimingWindows == null ? null : Map.copyOf(cacheTimingWindows);
    }

    private static <T> Map<String, List<T>> copyCostInputs(
            ClusterSnapshot snapshot, Map<String, List<T>> inputs) {
        if (inputs == null) {
            return null;
        }
        var copy = new HashMap<String, List<T>>();
        inputs.forEach(
                (operatorId, samples) -> {
                    requireCacheOperator(snapshot, operatorId);
                    copy.put(operatorId, List.copyOf(samples));
                });
        return Map.copyOf(copy);
    }

    private static void requireCacheOperator(ClusterSnapshot snapshot, String operatorId) {
        Checks.require(snapshot.operators.stream()
                        .anyMatch(op -> op.cacheSensitive && op.operatorId.equals(operatorId)),
                "Unknown cache-sensitive operator " + operatorId);
    }

    public static final int SCHEMA_VERSION = 1;
}
