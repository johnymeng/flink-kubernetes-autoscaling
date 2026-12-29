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

import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.ScalingExecutor.RuntimeObservation;
import org.apache.flink.autoscaler.a4s.Flink118A4sAdapter;
import org.apache.flink.autoscaler.a4s.MemoryParallelismCurve;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.event.TestingEventCollector;
import org.apache.flink.autoscaler.metrics.EvaluatedMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedScalingMetric;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.autoscaler.resources.ResourceCheck;
import org.apache.flink.autoscaler.state.AutoScalerStateStore;
import org.apache.flink.autoscaler.state.InMemoryAutoScalerStateStore;
import org.apache.flink.autoscaler.topology.IOMetrics;
import org.apache.flink.autoscaler.topology.JobTopology;
import org.apache.flink.autoscaler.topology.VertexInfo;
import org.apache.flink.autoscaler.utils.justin.JustinResourceRequirements;
import org.apache.flink.autoscaler.utils.justin.JustinResourceRequirementsBody;
import org.apache.flink.autoscaler.utils.justin.JustinResourceRequirementsHeaders;
import org.apache.flink.autoscaler.utils.justin.JustinVertexResourceRequirements;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.highavailability.nonha.standalone.StandaloneClientHAServices;
import org.apache.flink.runtime.instance.SlotSharingGroupId;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobPlanInfo;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsHeaders;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsInfo;
import org.apache.flink.runtime.rest.messages.MessageHeaders;
import org.apache.flink.runtime.rest.messages.MessageParameters;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.messages.job.JobDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.SubtaskExecutionAttemptDetailsInfo;
import org.apache.flink.runtime.rest.messages.job.metrics.IOMetricsInfo;

import com.sun.net.httpserver.HttpServer;
import io.a4s.api.EvaluationRequest;
import io.a4s.api.ScalingPlan;
import io.a4s.core.A4sPolicy;
import io.a4s.http.Wire;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.autoscaler.TestingAutoscalerUtils.createDefaultJobAutoScalerContext;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_REPORT_REASON;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_SUMMARY_ENTRY;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_SUMMARY_HEADER_SCALING_EXECUTION_DISABLED;
import static org.apache.flink.autoscaler.event.AutoScalerEventHandler.SCALING_SUMMARY_HEADER_SCALING_EXECUTION_ENABLED;
import static org.apache.flink.autoscaler.topology.ShipStrategy.HASH;
import static org.apache.flink.autoscaler.topology.ShipStrategy.REBALANCE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/** Test for {@link ScalingExecutor}. */
public class ScalingExecutorTest {

    private static final int MAX_PARALLELISM = 720;

    private JobAutoScalerContext<JobID> context;
    private TestingEventCollector<JobID, JobAutoScalerContext<JobID>> eventCollector;
    private ScalingExecutor<JobID, JobAutoScalerContext<JobID>> scalingExecutor;

    private InMemoryAutoScalerStateStore<JobID, JobAutoScalerContext<JobID>> stateStore;

    private Configuration conf;

    private Configuration capturedConfForMaxResources;

    private final ScalingTracking scalingTracking = new ScalingTracking();

    private static final Map<ScalingMetric, EvaluatedScalingMetric> dummyGlobalMetrics =
            Map.of(
                    ScalingMetric.GC_PRESSURE, EvaluatedScalingMetric.of(Double.NaN),
                    ScalingMetric.HEAP_MAX_USAGE_RATIO, EvaluatedScalingMetric.of(Double.NaN));

    @BeforeEach
    public void setup() {
        eventCollector = new TestingEventCollector<>();
        context = createDefaultJobAutoScalerContext();
        stateStore = new InMemoryAutoScalerStateStore<>();

        capturedConfForMaxResources = null;
        scalingExecutor =
                new ScalingExecutor<>(eventCollector, stateStore) {
                    @Override
                    protected boolean scalingWouldExceedMaxResources(
                            Configuration tunedConfig,
                            JobTopology jobTopology,
                            EvaluatedMetrics evaluatedMetrics,
                            Map<JobVertexID, ScalingSummary> scalingSummaries,
                            JobAutoScalerContext<JobID> ctx) {
                        capturedConfForMaxResources = tunedConfig;
                        return super.scalingWouldExceedMaxResources(
                                tunedConfig, jobTopology, evaluatedMetrics, scalingSummaries, ctx);
                    }
                };
        conf = context.getConfiguration();
        conf.set(AutoScalerOptions.STABILIZATION_INTERVAL, Duration.ZERO);
        conf.set(AutoScalerOptions.SCALING_ENABLED, true);
        conf.set(AutoScalerOptions.MAX_SCALE_DOWN_FACTOR, 1.);
        conf.set(AutoScalerOptions.MAX_SCALE_UP_FACTOR, (double) Integer.MAX_VALUE);
        conf.set(AutoScalerOptions.CATCH_UP_DURATION, Duration.ZERO);
    }

    @ParameterizedTest
    @CsvSource({"true, true", "false, true", "false, false"})
    void handlesMissingCurveOnThroughputRescale(
            boolean scaleStateful, boolean statefulProfileAvailable) throws Exception {
        checkAppliedProfilesOnRescale(
                scaleStateful, statefulProfileAvailable, true, 0.0, false, false);
    }

    @ParameterizedTest
    @CsvSource({
        "true, true, 0, false",
        "false, true, 0, false",
        "true, false, 0, false",
        "true, true, NaN, false",
        "true, true, 1, false",
        "false, true, 0.942, false",
        "true, false, 0.942, false",
        "true, true, 1, true",
        "true, true, 0, true",
        "false, true, 0, true"
    })
    void justinPreservesProfilesWithoutAMemoryDecision(
            boolean scaleStateful,
            boolean statefulProfileAvailable,
            double cacheHitRate,
            boolean defaultSourceSlot)
            throws Exception {
        checkAppliedProfilesOnRescale(
                scaleStateful,
                statefulProfileAvailable,
                false,
                cacheHitRate,
                defaultSourceSlot,
                false);
    }

    @ParameterizedTest
    @CsvSource({"true,false", "true,true", "false,false", "false,true"})
    void legacyA4sPreservesAppliedProfilesForUncontrolledCache(
            boolean fixedSlot, boolean horizontal) throws Exception {
        conf.set(AutoScalerOptions.JUSTIN_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_MANAGED_MEMORY_OVERRIDE_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_MANAGED_MEMORY_OVERRIDE_MB, 42);
        if (fixedSlot) {
            conf.setString("state.backend.rocksdb.memory.fixed-per-slot", "128 mb");
        } else {
            conf.setBoolean("state.backend.rocksdb.memory.managed", false);
        }
        var id = new JobVertexID();
        var topology = new JobTopology(new VertexInfo(id, Map.of(), 1, MAX_PARALLELISM));
        var evaluated =
                new EvaluatedMetrics(
                        Map.of(id, evaluated(1, horizontal ? 110 : 70, 100)), dummyGlobalMetrics);
        // A previously evaluated placement may still reach the executor after a config change.
        evaluated.setMemoryParallelismCurves(
                Map.of(
                        id,
                        new MemoryParallelismCurve(
                                100,
                                List.of(
                                        new MemoryParallelismCurve.Point(1, 18),
                                        new MemoryParallelismCurve.Point(2, 10)))));
        var applied =
                ResourceProfile.newBuilder()
                        .setCpuCores(.25)
                        .setTaskHeapMemoryMB(64)
                        .setManagedMemoryMB(192)
                        .setNetworkMemoryMB(15)
                        .build();
        var requirements =
                new JustinVertexResourceRequirements(
                        new JustinVertexResourceRequirements.Parallelism(1, 1),
                        ResourceProfile.newBuilder(applied).setManagedMemoryMB(343).build(),
                        applied);
        var scaled =
                scalingExecutor.scaleResource(
                        context,
                        evaluated,
                        new HashMap<>(),
                        scalingTracking,
                        Instant.now(),
                        topology,
                        new DelayedScaleDown(),
                        Map.of(id, requirements));
        assertEquals(horizontal, scaled);
        if (horizontal) {
            assertThat(getScaledParallelism(stateStore, context)).isEqualTo(Map.of(id, 2));
            assertThat(stateStore.getResourceProfileOverrides(context))
                    .isEqualTo(Map.of(id.toString(), applied.toString()));
        } else {
            assertThat(stateStore.getParallelismOverrides(context)).isEmpty();
            assertThat(stateStore.getResourceProfileOverrides(context)).isEmpty();
        }
    }

    @Test
    void justinAppliesAnExplicitVerticalDecision() throws Exception {
        checkAppliedProfilesOnRescale(true, true, false, 0.01, false, true);
    }

    private void checkAppliedProfilesOnRescale(
            boolean scaleStateful,
            boolean statefulProfileAvailable,
            boolean a4s,
            double cacheHitRate,
            boolean defaultSourceSlot,
            boolean expectVertical)
            throws Exception {
        conf.set(AutoScalerOptions.JUSTIN_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_ENABLED, a4s);
        conf.set(AutoScalerOptions.A4S_RUNNER_URL, "invalid runner URL");
        conf.set(AutoScalerOptions.A4S_CONDITIONAL_JUSTIN_ENABLED, true);
        conf.set(AutoScalerOptions.MEMORY_TUNING_ENABLED, false);
        conf.set(AutoScalerOptions.MEMORY_SCALING_ENABLED, false);
        conf.set(TaskManagerOptions.TOTAL_PROCESS_MEMORY, MemorySize.ofMebiBytes(4096));
        if (!scaleStateful) {
            conf.set(AutoScalerOptions.A4S_MEMORY_BASE_MB, 16.0);
        }

        var source = new JobVertexID();
        var stateful = new JobVertexID();
        // A source chained to a local SQL window uses managed memory without a RocksDB gauge.
        var sourceProfile =
                ResourceProfile.newBuilder().setCpuCores(1).setManagedMemoryMB(158).build();
        var statefulProfile =
                ResourceProfile.newBuilder()
                        .setCpuCores(1)
                        .setTaskHeapMemoryMB(363)
                        .setManagedMemoryMB(192)
                        .setNetworkMemoryMB(84)
                        .build();
        // The legacy GET field can contain this template for an UNKNOWN group on a 4 GiB TM.
        var legacyProfile =
                ResourceProfile.newBuilder()
                        .setCpuCores(1)
                        .setTaskHeapMemoryMB(363)
                        .setManagedMemoryMB(343)
                        .setNetworkMemoryMB(84)
                        .build();
        var parallelism = new JustinVertexResourceRequirements.Parallelism(1, 1);
        var requirements =
                new JustinResourceRequirements(
                        Map.of(
                                source,
                                new JustinVertexResourceRequirements(
                                        parallelism,
                                        sourceProfile,
                                        defaultSourceSlot ? null : sourceProfile,
                                        defaultSourceSlot),
                                stateful,
                                new JustinVertexResourceRequirements(
                                        parallelism,
                                        legacyProfile,
                                        statefulProfileAvailable ? statefulProfile : null)));
        context =
                context.toBuilder()
                        .restClientSupplier(() -> resourceRequirementsClient(requirements, !a4s))
                        .build();
        var topology =
                new JobTopology(
                        new VertexInfo(source, Map.of(), 1, MAX_PARALLELISM),
                        new VertexInfo(stateful, Map.of(source, HASH), 1, MAX_PARALLELISM));
        var statefulMetrics = evaluated(1, scaleStateful ? 110 : 60, 100);
        statefulMetrics.put(
                ScalingMetric.ROCKS_DB_BLOCK_CACHE_HIT_RATE,
                new EvaluatedScalingMetric(0, cacheHitRate));
        var globalMetrics = new HashMap<>(dummyGlobalMetrics);
        globalMetrics.put(ScalingMetric.HEAP_MEMORY_USED, EvaluatedScalingMetric.avg(0));
        globalMetrics.put(ScalingMetric.MANAGED_MEMORY_USED, EvaluatedScalingMetric.avg(0));
        globalMetrics.put(ScalingMetric.METASPACE_MEMORY_USED, EvaluatedScalingMetric.avg(0));
        var metrics =
                new EvaluatedMetrics(
                        Map.of(
                                source,
                                evaluated(1, scaleStateful ? 60 : 110, 100),
                                stateful,
                                statefulMetrics),
                        globalMetrics,
                        Map.of());

        scalingExecutor =
                new ScalingExecutor<>(eventCollector, stateStore) {
                    @Override
                    RuntimeObservation readRuntimeObservation(
                            JobAutoScalerContext<JobID> ctx,
                            EvaluatedMetrics evaluated,
                            JobTopology topology) {
                        throw new AssertionError("Legacy A4S does not use standalone observations");
                    }
                };
        var scalingHistory = new HashMap<JobVertexID, SortedMap<Instant, ScalingSummary>>();
        boolean scaled =
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        scalingHistory,
                        scalingTracking,
                        Instant.now(),
                        topology,
                        new DelayedScaleDown());

        assertEquals(statefulProfileAvailable, scaled);
        if (!statefulProfileAvailable) {
            assertThat(scalingHistory).isEmpty();
            assertThat(stateStore.getParallelismOverrides(context)).isEmpty();
            assertThat(stateStore.getResourceProfileOverrides(context)).isEmpty();
            return;
        }
        assertThat(getScaledParallelism(stateStore, context))
                .containsEntry(source, scaleStateful ? 1 : 2)
                .containsEntry(stateful, scaleStateful && !expectVertical ? 2 : 1);
        var expectedStateful =
                expectVertical
                        ? ResourceProfile.newBuilder(legacyProfile).setManagedMemoryMB(686).build()
                        : statefulProfile;
        assertThat(stateStore.getResourceProfileOverrides(context))
                .containsEntry(stateful.toString(), expectedStateful.toString())
                .containsEntry(
                        source.toString(),
                        (defaultSourceSlot ? ResourceProfile.UNKNOWN : sourceProfile).toString());
    }

    private static RestClusterClient<String> resourceRequirementsClient(
            JustinResourceRequirements requirements, boolean includeDefaultSlot) throws Exception {
        return new RestClusterClient<>(
                new Configuration(),
                "test-cluster",
                (config, executor) -> new StandaloneClientHAServices("localhost")) {
            @Override
            public <
                            M extends MessageHeaders<R, P, U>,
                            U extends MessageParameters,
                            R extends RequestBody,
                            P extends ResponseBody>
                    CompletableFuture<P> sendRequest(M headers, U parameters, R request) {
                assertThat(headers).isSameAs(JustinResourceRequirementsHeaders.INSTANCE);
                assertThat(
                                MessageParameters.resolveUrl(
                                        headers.getTargetRestEndpointURL(), parameters))
                        .endsWith(
                                "/justin?include-applied-profile=true"
                                        + (includeDefaultSlot ? "&include-default-slot=true" : ""));
                return CompletableFuture.completedFuture(
                        headers.getResponseClass()
                                .cast(new JustinResourceRequirementsBody(requirements)));
            }
        };
    }

    @Test
    void failedJustinDecisionKeepsLastAppliedOverrides() throws Exception {
        conf.set(AutoScalerOptions.JUSTIN_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_ENABLED, false);
        conf.setString(AutoScalerOptions.MIN_CACHE_HIT_RATE_THRESHOLD.key(), "invalid");
        var vertex = new JobVertexID();
        var metrics = evaluated(1, 110, 100);
        metrics.put(ScalingMetric.ROCKS_DB_BLOCK_CACHE_HIT_RATE, EvaluatedScalingMetric.avg(0.5));
        var evaluatedMetrics = new EvaluatedMetrics(Map.of(vertex, metrics), dummyGlobalMetrics);
        var topology = new JobTopology(new VertexInfo(vertex, Map.of(), 1, 100, false, null));
        var previousParallelism = Map.of(vertex.toString(), "1");
        var profile = ResourceProfile.newBuilder().setManagedMemoryMB(128).build();
        var previousProfiles = Map.of(vertex.toString(), profile.toString());
        stateStore.storeParallelismOverrides(context, previousParallelism);
        stateStore.storeResourceProfileOverrides(context, previousProfiles);

        assertThatThrownBy(
                        () ->
                                scalingExecutor.scaleResource(
                                        context,
                                        evaluatedMetrics,
                                        stateStore.getScalingHistory(context),
                                        scalingTracking,
                                        Instant.now(),
                                        topology,
                                        new DelayedScaleDown()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(AutoScalerOptions.MIN_CACHE_HIT_RATE_THRESHOLD.key());

        assertThat(stateStore.getParallelismOverrides(context)).isEqualTo(previousParallelism);
        assertThat(stateStore.getResourceProfileOverrides(context)).isEqualTo(previousProfiles);
        assertThat(stateStore.getScalingHistory(context)).isEmpty();
        assertThat(stateStore.getScalingTracking(context).getLatestScalingRecordEntry()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "true,true"})
    void testA4SMemoryOnlyScaling(boolean standalone, boolean conditional) throws Exception {
        if (standalone) {
            conf.set(AutoScalerOptions.A4S_ENGINE, AutoScalerOptions.A4sEngine.CORE_EMBEDDED);
        }
        conf.set(AutoScalerOptions.A4S_CONDITIONAL_JUSTIN_ENABLED, conditional);
        conf.set(AutoScalerOptions.JUSTIN_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_MEMORY_BASE_MB, 16.0);
        var stateful = new JobVertexID();
        var source = new JobVertexID();
        var topology =
                new JobTopology(
                        new VertexInfo(source, Map.of(), 1, MAX_PARALLELISM, false, null),
                        new VertexInfo(
                                stateful, Map.of(source, HASH), 1, MAX_PARALLELISM, false, null));
        var metrics =
                new EvaluatedMetrics(
                        Map.of(source, evaluated(1, 70, 100), stateful, evaluated(1, 70, 100)),
                        dummyGlobalMetrics,
                        Map.of(
                                stateful,
                                new MissRateCurve(
                                        java.util.List.of(
                                                new MissRateCurve.Point(18L * 1024 * 1024, 0.1)))));
        if (!standalone) {
            metrics.setMemoryParallelismCurves(
                    Map.of(
                            stateful,
                            new MemoryParallelismCurve(
                                    100, List.of(new MemoryParallelismCurve.Point(1, 18)))));
        }
        metrics.setWindowStart(Instant.now().minusSeconds(10));
        metrics.setWindowEnd(Instant.now());
        var original =
                ResourceProfile.newBuilder()
                        .setCpuCores(.25)
                        .setTaskHeapMemory(new MemorySize(67108865))
                        .setManagedMemoryMB(128)
                        .setNetworkMemory(new MemorySize(15728641))
                        .build();
        var parallelism = new JustinVertexResourceRequirements.Parallelism(1, 1);
        var live = new HashMap<JobVertexID, JustinVertexResourceRequirements>();
        live.put(source, new JustinVertexResourceRequirements(parallelism, original, original));
        live.put(stateful, new JustinVertexResourceRequirements(parallelism, original, original));
        var executionToken = new ArrayDeque<String>();
        var recoveryAvailable = new ArrayDeque<Boolean>();
        scalingExecutor =
                new ScalingExecutor<>(eventCollector, stateStore) {
                    @Override
                    RuntimeObservation readRuntimeObservation(
                            JobAutoScalerContext<JobID> ctx,
                            EvaluatedMetrics evaluated,
                            JobTopology topology) {
                        return new RuntimeObservation("generation", Map.of());
                    }

                    @Override
                    Map<JobVertexID, JustinVertexResourceRequirements> readResourceRequirements(
                            JobAutoScalerContext<JobID> ctx) {
                        return live;
                    }

                    @Override
                    JustinResourceRequirementsBody readConditionalRequirements(
                            JobAutoScalerContext<JobID> ctx) {
                        String nextToken = executionToken.poll();
                        return new JustinResourceRequirementsBody(
                                new JustinResourceRequirements(live),
                                nextToken == null ? "stable" : nextToken,
                                recoveryAvailable.isEmpty() || recoveryAvailable.remove());
                    }
                };
        var history = new HashMap<JobVertexID, SortedMap<Instant, ScalingSummary>>();
        var now = Instant.now();
        assertThat(
                        scalingExecutor.computeScalingSummary(
                                context,
                                metrics,
                                history,
                                Duration.ZERO,
                                topology,
                                new DelayedScaleDown()))
                .isEmpty();

        // A memory-only recommendation still obeys the execution and exclusion switches.
        conf.set(AutoScalerOptions.SCALING_ENABLED, false);
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        history,
                        scalingTracking,
                        now,
                        topology,
                        new DelayedScaleDown()));
        assertThat(stateStore.getResourceProfileOverrides(context)).isEmpty();
        conf.set(AutoScalerOptions.SCALING_ENABLED, true);
        conf.set(AutoScalerOptions.VERTEX_EXCLUDE_IDS, List.of(stateful.toHexString()));
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        history,
                        scalingTracking,
                        now,
                        topology,
                        new DelayedScaleDown()));
        conf.set(AutoScalerOptions.VERTEX_EXCLUDE_IDS, List.of());
        conf.set(AutoScalerOptions.GC_PRESSURE_THRESHOLD, 0.5);
        metrics.setGlobalMetrics(
                Map.of(
                        ScalingMetric.GC_PRESSURE, EvaluatedScalingMetric.of(1.0),
                        ScalingMetric.HEAP_MAX_USAGE_RATIO, EvaluatedScalingMetric.avg(0.0)));
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        history,
                        scalingTracking,
                        now,
                        topology,
                        new DelayedScaleDown()));
        metrics.setGlobalMetrics(dummyGlobalMetrics);

        if (conditional) {
            for (var checks : List.of(List.of(false), List.of(true, false))) {
                recoveryAvailable.addAll(checks);
                assertFalse(
                        scalingExecutor.scaleResource(
                                context,
                                metrics,
                                history,
                                scalingTracking,
                                now,
                                topology,
                                new DelayedScaleDown()));
                assertThat(stateStore.getA4sScalingIntent(context)).isEmpty();
            }

            executionToken.addAll(List.of("before", "after"));
            assertFalse(
                    scalingExecutor.scaleResource(
                            context,
                            metrics,
                            history,
                            scalingTracking,
                            now,
                            topology,
                            new DelayedScaleDown()));
            assertThat(stateStore.getA4sScalingIntent(context)).isEmpty();
            assertThat(stateStore.getParallelismOverrides(context)).isEmpty();
            assertThat(stateStore.getResourceProfileOverrides(context)).isEmpty();
        }

        assertTrue(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        history,
                        scalingTracking,
                        now,
                        topology,
                        new DelayedScaleDown()));
        var expected = ResourceProfile.newBuilder(original).setManagedMemoryMB(34).build();
        var expectedProfiles =
                Map.of(
                        source.toString(),
                        original.toString(),
                        stateful.toString(),
                        expected.toString());
        if (conditional) {
            var intent = stateStore.getA4sScalingIntent(context).orElseThrow();
            assertThat(intent.getExecutionToken()).isEqualTo("stable");
            assertThat(intent.matchesConfiguration(conf)).isTrue();
            assertThat(intent.getParallelism())
                    .isEqualTo(Map.of(source.toString(), "1", stateful.toString(), "1"));
            assertThat(intent.getLowerBounds())
                    .isEqualTo(Map.of(source.toString(), 1, stateful.toString(), 1));
            assertThat(intent.getResourceProfiles()).isEqualTo(expectedProfiles);
            assertThat(stateStore.getParallelismOverrides(context)).isEmpty();
            assertThat(stateStore.getResourceProfileOverrides(context)).isEmpty();
        } else {
            assertThat(stateStore.getResourceProfileOverrides(context)).isEqualTo(expectedProfiles);
            assertThat(getScaledParallelism(stateStore, context))
                    .containsExactlyInAnyOrderEntriesOf(Map.of(source, 1, stateful, 1));
        }
        assertThat(history).isEmpty();

        live.put(stateful, new JustinVertexResourceRequirements(parallelism, expected, expected));
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        history,
                        scalingTracking,
                        now.plusSeconds(1),
                        topology,
                        new DelayedScaleDown()));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "embedded",
                "remote",
                "remote-observe-only",
                "stale",
                "unavailable",
                "timeout",
                "unverified-migration",
                "missing-runner"
            })
    void storesA4sRecommendationsOnlyWhenValidAndScalingIsEnabled(String mode) throws Exception {
        conf.set(
                AutoScalerOptions.A4S_ENGINE,
                mode.equals("embedded")
                        ? AutoScalerOptions.A4sEngine.CORE_EMBEDDED
                        : AutoScalerOptions.A4sEngine.CORE_REMOTE);
        conf.set(AutoScalerOptions.JUSTIN_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_ENABLED, true);
        if (mode.equals("remote-observe-only")) {
            conf.set(AutoScalerOptions.SCALING_ENABLED, false);
        }
        conf.set(AutoScalerOptions.A4S_MEMORY_BASE_MB, 16.0);
        conf.set(AutoScalerOptions.A4S_MISS_LATENCY_SEC, 0.025);
        var vertex = new JobVertexID();
        var topology =
                new JobTopology(new VertexInfo(vertex, Map.of(), 1, MAX_PARALLELISM, false, null));
        var metrics =
                new EvaluatedMetrics(
                        Map.of(vertex, evaluated(1, 70, 100)),
                        dummyGlobalMetrics,
                        Map.of(
                                vertex,
                                new MissRateCurve(
                                        java.util.List.of(
                                                new MissRateCurve.Point(100L * 1024 * 1024, 0.6),
                                                new MissRateCurve.Point(
                                                        700L * 1024 * 1024, 0.1)))));
        metrics.setWindowStart(Instant.now().minusSeconds(10));
        metrics.setWindowEnd(Instant.now());
        var original = ResourceProfile.newBuilder().setManagedMemoryMB(128).build();
        var validated = new HashMap<JobVertexID, ScalingSummary>();
        scalingExecutor =
                new ScalingExecutor<>(eventCollector, stateStore) {
                    @Override
                    RuntimeObservation readRuntimeObservation(
                            JobAutoScalerContext<JobID> ctx,
                            EvaluatedMetrics evaluated,
                            JobTopology topology) {
                        return new RuntimeObservation(
                                "generation", Map.of(vertex, Map.of("0", "tm-0")));
                    }

                    @Override
                    Map<JobVertexID, JustinVertexResourceRequirements> readResourceRequirements(
                            JobAutoScalerContext<JobID> ctx) {
                        return Map.of(
                                vertex,
                                new JustinVertexResourceRequirements(
                                        new JustinVertexResourceRequirements.Parallelism(1, 1),
                                        original,
                                        original));
                    }

                    @Override
                    protected boolean scalingWouldExceedMaxResources(
                            Configuration config,
                            JobTopology jobTopology,
                            EvaluatedMetrics evaluated,
                            Map<JobVertexID, ScalingSummary> summaries,
                            JobAutoScalerContext<JobID> ctx) {
                        validated.putAll(summaries);
                        return false;
                    }
                };
        var received = new CompletableFuture<EvaluationRequest>();
        var releaseResponse = new CountDownLatch(1);
        var delayedResponse = new CompletableFuture<Void>();
        if (mode.equals("embedded")) {
            conf.set(AutoScalerOptions.A4S_RUNNER_URL, "invalid runner URL");
        }
        var server =
                Set.of("embedded", "missing-runner").contains(mode)
                        ? null
                        : HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        if (server != null) {
            server.createContext(
                    "/v1/evaluate",
                    exchange -> {
                        try {
                            var request =
                                    Wire.decode(
                                            exchange.getRequestBody().readAllBytes(),
                                            EvaluationRequest.class);
                            received.complete(request);
                            if (mode.equals("unavailable")) {
                                exchange.sendResponseHeaders(503, -1);
                                return;
                            }
                            if (mode.equals("timeout")) {
                                exchange.sendResponseHeaders(200, 0);
                                exchange.getResponseBody().write('{');
                                exchange.getResponseBody().flush();
                                try {
                                    releaseResponse.await(5, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                } finally {
                                    delayedResponse.complete(null);
                                }
                                return;
                            }
                            byte[] body = Wire.encode(new A4sPolicy().evaluate(request));
                            if (mode.equals("stale")) {
                                body =
                                        new String(body, StandardCharsets.UTF_8)
                                                .replace(
                                                        "\"executionGeneration\":\"generation\"",
                                                        "\"executionGeneration\":\"previous-generation\"")
                                                .getBytes(StandardCharsets.UTF_8);
                            } else if (mode.equals("unverified-migration")) {
                                body =
                                        new String(body, StandardCharsets.UTF_8)
                                                .replace(
                                                        "\"migration\":null",
                                                        "\"migration\":{\"downtimeMillis\":1}")
                                                .getBytes(StandardCharsets.UTF_8);
                            }
                            exchange.getResponseHeaders().set("Content-Type", "application/json");
                            exchange.sendResponseHeaders(200, body.length);
                            exchange.getResponseBody().write(body);
                        } finally {
                            exchange.close();
                        }
                    });
            server.start();
            if (mode.equals("timeout")) {
                conf.set(AutoScalerOptions.A4S_RUNNER_TIMEOUT, Duration.ofSeconds(1));
            }
            conf.set(
                    AutoScalerOptions.A4S_RUNNER_URL,
                    "http://127.0.0.1:" + server.getAddress().getPort());
        }
        var history = new HashMap<JobVertexID, SortedMap<Instant, ScalingSummary>>();
        var now = Instant.now();
        boolean scaled;
        try {
            scaled =
                    scalingExecutor.scaleResource(
                            context,
                            metrics,
                            history,
                            scalingTracking,
                            now,
                            topology,
                            new DelayedScaleDown());
            if (server != null) {
                var request = received.get(1, TimeUnit.SECONDS);
                assertEquals(context.getJobID().toString(), request.snapshot.jobId);
                assertEquals("generation", request.snapshot.executionGeneration);
                assertEquals(vertex.toHexString(), request.snapshot.operators.get(0).operatorId);
                assertEquals(
                        Map.of("0", "tm-0"),
                        request.snapshot.operators.get(0).telemetry.taskPlacement);
            }
            if (mode.equals("timeout")) {
                assertFalse(
                        delayedResponse.isDone(),
                        "The client must return while the response is pending");
            }
        } finally {
            releaseResponse.countDown();
            if (server != null) {
                server.stop(0);
            }
        }

        if (Set.of(
                        "remote-observe-only",
                        "stale",
                        "unavailable",
                        "timeout",
                        "unverified-migration",
                        "missing-runner")
                .contains(mode)) {
            assertFalse(scaled);
            assertThat(validated).isEmpty();
            assertThat(history).isEmpty();
            assertThat(stateStore.getParallelismOverrides(context)).isEmpty();
            assertThat(stateStore.getResourceProfileOverrides(context)).isEmpty();
            if (mode.equals("remote-observe-only")) {
                assertEquals(
                        2.0,
                        metrics.getVertexMetrics()
                                .get(vertex)
                                .get(ScalingMetric.RECOMMENDED_PARALLELISM)
                                .getCurrent());
            }
            return;
        }

        assertTrue(scaled);
        assertEquals(2, validated.get(vertex).getNewParallelism());
        assertEquals(2, history.get(vertex).get(now).getNewParallelism());
        assertEquals(Map.of(vertex, 2), getScaledParallelism(stateStore, context));
        assertThat(stateStore.getResourceProfileOverrides(context))
                .containsEntry(
                        vertex.toHexString(),
                        ResourceProfile.newBuilder(original)
                                .setManagedMemoryMB(116)
                                .build()
                                .toString());
    }

    @Test
    void generationTracksEveryRunningSubtaskAndItsMeasurementWindow() throws Exception {
        var id = new JobVertexID();
        var topology = new JobTopology(new VertexInfo(id, Map.of(), 2, MAX_PARALLELISM));
        var evaluated = new EvaluatedMetrics(Map.of(), Map.of(), Map.of());
        evaluated.setJobRunningSince(Instant.ofEpochMilli(200));
        evaluated.setWindowStart(Instant.ofEpochMilli(1_000));

        var jobId = context.getJobID();
        var vertex =
                new JobDetailsInfo.JobVertexDetailsInfo(
                        id,
                        null,
                        "operator",
                        MAX_PARALLELISM,
                        2,
                        ExecutionState.RUNNING,
                        300,
                        -1,
                        900,
                        Map.of(ExecutionState.RUNNING, 2),
                        EMPTY_IO_METRICS);
        var job =
                new JobDetailsInfo(
                        jobId,
                        "job",
                        false,
                        JobStatus.RUNNING,
                        100,
                        -1,
                        1_100,
                        MAX_PARALLELISM,
                        1_200,
                        Map.of(JobStatus.RUNNING, 200L),
                        List.of(vertex),
                        Map.of(ExecutionState.RUNNING, 1),
                        new JobPlanInfo.RawJson("{}"));
        var first = subtask(0, 0, 300, "tm-0");
        var second = subtask(1, 0, 400, "tm-1");
        var subtasks = new AtomicReference<>(List.of(first, second));
        var ctx =
                new JobAutoScalerContext<>(
                        context.getJobKey(),
                        jobId,
                        JobStatus.RUNNING,
                        conf,
                        context.getMetricGroup(),
                        () ->
                                new RestClusterClient<String>(
                                        new Configuration(),
                                        "test-cluster",
                                        (config, executor) ->
                                                new StandaloneClientHAServices("localhost")) {
                                    @Override
                                    public CompletableFuture<JobDetailsInfo> getJobDetails(
                                            JobID requested) {
                                        assertEquals(jobId, requested);
                                        return CompletableFuture.completedFuture(job);
                                    }

                                    @Override
                                    public <
                                                    M extends MessageHeaders<R, P, U>,
                                                    U extends MessageParameters,
                                                    R extends RequestBody,
                                                    P extends ResponseBody>
                                            CompletableFuture<P> sendRequest(
                                                    M headers, U parameters, R request) {
                                        assertThat(headers)
                                                .isSameAs(JobVertexDetailsHeaders.getInstance());
                                        assertThat(
                                                        MessageParameters.resolveUrl(
                                                                headers.getTargetRestEndpointURL(),
                                                                parameters))
                                                .isEqualTo("/jobs/" + jobId + "/vertices/" + id);
                                        assertThat(request)
                                                .isSameAs(EmptyRequestBody.getInstance());
                                        return CompletableFuture.completedFuture(
                                                headers.getResponseClass()
                                                        .cast(
                                                                new JobVertexDetailsInfo(
                                                                        id,
                                                                        "operator",
                                                                        2,
                                                                        MAX_PARALLELISM,
                                                                        1_200,
                                                                        subtasks.get())));
                                    }
                                });
        var before = scalingExecutor.readRuntimeObservation(ctx, evaluated, topology);
        assertThat(before).isNotNull();
        assertThat(before.getTaskPlacements())
                .isEqualTo(Map.of(id, Map.of("0", "tm-0", "1", "tm-1")));

        subtasks.set(List.of(second, first));
        assertEquals(before, scalingExecutor.readRuntimeObservation(ctx, evaluated, topology));

        subtasks.set(List.of(first, subtask(1, 0, 400, "tm-replacement")));
        var relocated = scalingExecutor.readRuntimeObservation(ctx, evaluated, topology);
        assertThat(relocated.getGeneration()).isNotEqualTo(before.getGeneration());
        assertThat(relocated.getTaskPlacements().get(id)).containsEntry("1", "tm-replacement");

        // Only the second subtask restarts. The vertex start time and task counts stay the same.
        var restarted = subtask(1, 1, 1_100, "tm-1");
        subtasks.set(List.of(first, restarted));
        assertThat(scalingExecutor.readRuntimeObservation(ctx, evaluated, topology)).isNull();
        evaluated.setWindowStart(Instant.ofEpochMilli(1_200));
        assertThat(scalingExecutor.readRuntimeObservation(ctx, evaluated, topology))
                .isNotNull()
                .isNotEqualTo(before);

        subtasks.set(List.of(first));
        assertThat(scalingExecutor.readRuntimeObservation(ctx, evaluated, topology)).isNull();
    }

    private static final IOMetricsInfo EMPTY_IO_METRICS =
            new IOMetricsInfo(0, true, 0, true, 0, true, 0, true, 0, 0, 0);

    private static SubtaskExecutionAttemptDetailsInfo subtask(
            int index, int attempt, long start, String taskManager) {
        return new SubtaskExecutionAttemptDetailsInfo(
                index,
                ExecutionState.RUNNING,
                attempt,
                "host",
                start,
                -1,
                1_200 - start,
                EMPTY_IO_METRICS,
                taskManager,
                Map.of(
                        ExecutionState.CREATED,
                        0L,
                        ExecutionState.SCHEDULED,
                        0L,
                        ExecutionState.INITIALIZING,
                        0L,
                        ExecutionState.DEPLOYING,
                        0L,
                        ExecutionState.RUNNING,
                        1_200 - start),
                null);
    }

    @ParameterizedTest
    @CsvSource({"true,false", "false,true", "false,false"})
    void discardsA4sRecommendationAfterGenerationOrAppliedProfileChanges(
            boolean restart, boolean profileChange) throws Exception {
        conf.set(AutoScalerOptions.A4S_ENGINE, AutoScalerOptions.A4sEngine.CORE_EMBEDDED);
        conf.set(AutoScalerOptions.JUSTIN_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_ENABLED, true);
        conf.set(AutoScalerOptions.A4S_MEMORY_BASE_MB, 16.0);
        var vertex = new JobVertexID();
        var topology = new JobTopology(new VertexInfo(vertex, Map.of(), 1, MAX_PARALLELISM));
        var metrics =
                new EvaluatedMetrics(
                        Map.of(vertex, evaluated(1, 70, 100)),
                        dummyGlobalMetrics,
                        Map.of(
                                vertex,
                                new MissRateCurve(
                                        java.util.List.of(
                                                new MissRateCurve.Point(18L * 1024 * 1024, 0.1)))));
        var now = Instant.now();
        metrics.setWindowStart(now.minusSeconds(10));
        metrics.setWindowEnd(now);
        var current = ResourceProfile.newBuilder().setManagedMemoryMB(128).build();
        var changed = ResourceProfile.newBuilder().setManagedMemoryMB(256).build();
        var parallelism = new JustinVertexResourceRequirements.Parallelism(1, 1);

        scalingExecutor =
                new ScalingExecutor<>(eventCollector, stateStore) {
                    private int generationsRead;
                    private int profilesRead;

                    @Override
                    RuntimeObservation readRuntimeObservation(
                            JobAutoScalerContext<JobID> ctx,
                            EvaluatedMetrics evaluated,
                            JobTopology topology) {
                        return new RuntimeObservation(
                                ++generationsRead > 1 && restart ? "restarted" : "generation",
                                Map.of());
                    }

                    @Override
                    Map<JobVertexID, JustinVertexResourceRequirements> readResourceRequirements(
                            JobAutoScalerContext<JobID> ctx) {
                        var applied = ++profilesRead > 1 && profileChange ? changed : current;
                        return Map.of(
                                vertex,
                                new JustinVertexResourceRequirements(
                                        parallelism, current, applied));
                    }
                };
        if (!restart && !profileChange) {
            // An earlier scaling decision is still waiting for its requested profile.
            stateStore.storeResourceProfileOverrides(
                    context, Map.of(vertex.toHexString(), changed.toString()));
        }
        var history = new HashMap<JobVertexID, SortedMap<Instant, ScalingSummary>>();
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        history,
                        scalingTracking,
                        now,
                        topology,
                        new DelayedScaleDown()));
        assertThat(history).isEmpty();
        assertThat(stateStore.getParallelismOverrides(context)).isEmpty();
        assertThat(stateStore.getResourceProfileOverrides(context))
                .isEqualTo(
                        restart || profileChange
                                ? Map.of()
                                : Map.of(vertex.toHexString(), changed.toString()));
    }

    @Test
    public void testUtilizationBoundariesForAllRequiredVertices() throws Exception {
        // Restart time should not affect utilization boundary
        var conf = context.getConfiguration();
        conf.set(AutoScalerOptions.RESTART_TIME, Duration.ZERO);
        conf.set(AutoScalerOptions.CATCH_UP_DURATION, Duration.ZERO);

        var op1 = new JobVertexID();

        conf.set(AutoScalerOptions.TARGET_UTILIZATION, 0.6);
        conf.set(AutoScalerOptions.TARGET_UTILIZATION_BOUNDARY, 0.);

        var evaluated = Map.of(op1, evaluated(1, 70, 100));
        assertFalse(
                ScalingExecutor.allChangedVerticesWithinUtilizationTarget(
                        evaluated, evaluated.keySet()));

        conf.set(AutoScalerOptions.TARGET_UTILIZATION_BOUNDARY, 0.2);
        evaluated = Map.of(op1, evaluated(1, 70, 100));
        assertTrue(
                ScalingExecutor.allChangedVerticesWithinUtilizationTarget(
                        evaluated, evaluated.keySet()));
        assertTrue(getScaledParallelism(stateStore, context).isEmpty());

        var op2 = new JobVertexID();
        evaluated =
                Map.of(
                        op1, evaluated(1, 70, 100),
                        op2, evaluated(1, 85, 100));

        assertFalse(
                ScalingExecutor.allChangedVerticesWithinUtilizationTarget(
                        evaluated, evaluated.keySet()));

        evaluated =
                Map.of(
                        op1, evaluated(1, 70, 100),
                        op2, evaluated(1, 70, 100));
        assertTrue(
                ScalingExecutor.allChangedVerticesWithinUtilizationTarget(
                        evaluated, evaluated.keySet()));

        // Test with backlog based scaling
        evaluated = Map.of(op1, evaluated(1, 70, 100, 15));
        assertFalse(
                ScalingExecutor.allChangedVerticesWithinUtilizationTarget(
                        evaluated, evaluated.keySet()));
    }

    @Test
    public void testUtilizationBoundariesWithOptionalVertex() {
        // Restart time should not affect utilization boundary
        var conf = context.getConfiguration();
        conf.set(AutoScalerOptions.RESTART_TIME, Duration.ZERO);
        conf.set(AutoScalerOptions.CATCH_UP_DURATION, Duration.ZERO);
        var op1 = new JobVertexID();
        var op2 = new JobVertexID();

        // All vertices are optional
        conf.set(AutoScalerOptions.TARGET_UTILIZATION, 0.6);
        conf.set(AutoScalerOptions.TARGET_UTILIZATION_BOUNDARY, 0.);

        var evaluated =
                Map.of(
                        op1, evaluated(1, 70, 100),
                        op2, evaluated(1, 85, 100));

        assertTrue(ScalingExecutor.allChangedVerticesWithinUtilizationTarget(evaluated, Set.of()));

        // One vertex is required, and it's out of range.
        assertFalse(
                ScalingExecutor.allChangedVerticesWithinUtilizationTarget(evaluated, Set.of(op1)));

        // One vertex is required, and it's within the range.
        // The op2 is optional, so it shouldn't affect the scaling even if it is out of range,
        conf.set(AutoScalerOptions.TARGET_UTILIZATION_BOUNDARY, 0.1);
        evaluated =
                Map.of(
                        op1, evaluated(1, 65, 100),
                        op2, evaluated(1, 85, 100));
        assertTrue(
                ScalingExecutor.allChangedVerticesWithinUtilizationTarget(evaluated, Set.of(op1)));
    }

    @Test
    public void testNoScaleDownOnZeroLowerUtilizationBoundary() throws Exception {
        var conf = context.getConfiguration();
        // Target utilization and boundary are identical
        // which will set the scale down boundary to infinity
        conf.set(AutoScalerOptions.TARGET_UTILIZATION, 0.6);
        conf.set(AutoScalerOptions.TARGET_UTILIZATION_BOUNDARY, 0.6);

        var vertex = new JobVertexID();
        int parallelism = 100;
        int expectedParallelism = 1;
        int targetRate = 1000;
        // Intentionally also set the true processing rate to infinity
        // to test the boundaries of the scaling condition.
        double trueProcessingRate = Double.POSITIVE_INFINITY;

        var evaluated =
                new EvaluatedMetrics(
                        Map.of(vertex, evaluated(parallelism, targetRate, trueProcessingRate)),
                        dummyGlobalMetrics);

        assertTrue(
                ScalingExecutor.allChangedVerticesWithinUtilizationTarget(
                        evaluated.getVertexMetrics(), evaluated.getVertexMetrics().keySet()));

        // Execute the full scaling path
        var now = Instant.now();
        var jobTopology =
                new JobTopology(
                        new VertexInfo(
                                vertex,
                                Map.of(),
                                parallelism,
                                Integer.MAX_VALUE,
                                new IOMetrics(10000, 10000, 100)));
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        evaluated,
                        new HashMap<>(),
                        scalingTracking,
                        now,
                        jobTopology,
                        new DelayedScaleDown()));
    }

    @Test
    public void testVertexesExclusionForScaling() throws Exception {
        var sourceHexString = "0bfd135746ac8efb3cce668b12e16d3a";
        var source = JobVertexID.fromHexString(sourceHexString);
        var filterOperatorHexString = "869fb403873411306404e9f2e4438c0e";
        var filterOperator = JobVertexID.fromHexString(filterOperatorHexString);
        var sinkHexString = "a6b7102b8d3e3a9564998c1ffeb5e2b7";
        var sink = JobVertexID.fromHexString(sinkHexString);

        JobTopology jobTopology =
                new JobTopology(
                        new VertexInfo(source, Map.of(), 10, 1000, false, null),
                        new VertexInfo(filterOperator, Map.of(source, HASH), 10, 1000, false, null),
                        new VertexInfo(sink, Map.of(filterOperator, HASH), 10, 1000, false, null));

        var conf = context.getConfiguration();
        conf.set(AutoScalerOptions.SCALE_DOWN_INTERVAL, Duration.ofSeconds(0));
        conf.set(AutoScalerOptions.TARGET_UTILIZATION, .8);
        var metrics =
                new EvaluatedMetrics(
                        Map.of(
                                source,
                                evaluated(10, 80, 100),
                                filterOperator,
                                evaluated(10, 30, 100),
                                sink,
                                evaluated(10, 80, 100)),
                        dummyGlobalMetrics);
        // filter operator should not scale
        conf.set(AutoScalerOptions.VERTEX_EXCLUDE_IDS, List.of(filterOperatorHexString));
        var now = Instant.now();
        var delayedScaleDown = new DelayedScaleDown();
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));
        // filter operator should scale
        conf.set(AutoScalerOptions.VERTEX_EXCLUDE_IDS, List.of());
        assertTrue(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));
    }

    @Test
    public void testExcludedPeriodsForScaling() throws Exception {
        var sourceHexString = "0bfd135746ac8efb3cce668b12e16d3a";
        var source = JobVertexID.fromHexString(sourceHexString);
        var sinkHexString = "a6b7102b8d3e3a9564998c1ffeb5e2b7";
        var sink = JobVertexID.fromHexString(sinkHexString);

        JobTopology jobTopology =
                new JobTopology(
                        new VertexInfo(source, Map.of(), 10, 1000, false, null),
                        new VertexInfo(sink, Map.of(source, HASH), 10, 1000, false, null));

        var conf = context.getConfiguration();
        var now = Instant.now();
        var localTime = ZonedDateTime.ofInstant(now, ZoneId.systemDefault()).toLocalTime();

        // scaling execution in excluded periods
        var excludedPeriod =
                new StringBuilder(localTime.toString().split("\\.")[0])
                        .append("-")
                        .append(localTime.plusSeconds(300).toString().split("\\.")[0])
                        .toString();
        conf.set(AutoScalerOptions.EXCLUDED_PERIODS, List.of(excludedPeriod));
        var metrics =
                new EvaluatedMetrics(
                        Map.of(source, evaluated(10, 110, 100), sink, evaluated(10, 110, 100)),
                        dummyGlobalMetrics);
        var delayedScaleDown = new DelayedScaleDown();
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));
        // scaling execution outside excluded periods
        excludedPeriod =
                new StringBuilder(localTime.plusSeconds(100).toString().split("\\.")[0])
                        .append("-")
                        .append(localTime.plusSeconds(300).toString().split("\\.")[0])
                        .toString();
        conf.set(AutoScalerOptions.EXCLUDED_PERIODS, List.of(excludedPeriod));
        assertTrue(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));
    }

    @Test
    public void testBlockScalingOnFailedResourceCheck() throws Exception {
        var sourceHexString = "0bfd135746ac8efb3cce668b12e16d3a";
        var source = JobVertexID.fromHexString(sourceHexString);
        var sinkHexString = "a6b7102b8d3e3a9564998c1ffeb5e2b7";
        var sink = JobVertexID.fromHexString(sinkHexString);

        JobTopology jobTopology =
                new JobTopology(
                        new VertexInfo(source, Map.of(), 10, 1000, false, null),
                        new VertexInfo(sink, Map.of(source, HASH), 10, 1000, false, null));

        var now = Instant.now();
        var metrics =
                new EvaluatedMetrics(
                        Map.of(source, evaluated(10, 100, 50), sink, evaluated(10, 100, 50)),
                        Map.of(
                                ScalingMetric.NUM_TASK_SLOTS_USED,
                                EvaluatedScalingMetric.of(9),
                                ScalingMetric.GC_PRESSURE,
                                EvaluatedScalingMetric.of(Double.NaN),
                                ScalingMetric.HEAP_MAX_USAGE_RATIO,
                                EvaluatedScalingMetric.of(Double.NaN)));

        // Would normally scale without resource usage check
        var delayedScaleDown = new DelayedScaleDown();
        assertTrue(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));

        scalingExecutor =
                new ScalingExecutor<>(
                        eventCollector,
                        stateStore,
                        new ResourceCheck() {
                            @Override
                            public boolean trySchedule(
                                    int currentInstances,
                                    int newInstances,
                                    double cpuPerInstance,
                                    MemorySize memoryPerInstance) {
                                return false;
                            }
                        });

        // Scaling blocked due to unavailable resources
        assertFalse(
                scalingExecutor.scaleResource(
                        TestingAutoscalerUtils.createResourceAwareContext(),
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testMemoryTuning(boolean memoryTuningEnabled) throws Exception {
        context = TestingAutoscalerUtils.createResourceAwareContext();
        context.getConfiguration()
                .set(AutoScalerOptions.MEMORY_TUNING_ENABLED, memoryTuningEnabled);
        // Allow the 32-task plan assumed by the memory expectations below.
        context.getConfiguration().set(AutoScalerOptions.VERTEX_MAX_PARALLELISM, MAX_PARALLELISM);
        context.getConfiguration().set(TaskManagerOptions.NUM_TASK_SLOTS, 5);
        context.getConfiguration()
                .set(TaskManagerOptions.TOTAL_PROCESS_MEMORY, MemorySize.parse("30 gb"));

        var source = new JobVertexID();
        var sink = new JobVertexID();
        var now = Instant.now();

        var globalMetrics =
                Map.of(
                        ScalingMetric.NUM_TASK_SLOTS_USED,
                        EvaluatedScalingMetric.of(9),
                        ScalingMetric.HEAP_MEMORY_USED,
                        EvaluatedScalingMetric.avg(MemorySize.parse("5 Gb").getBytes()),
                        ScalingMetric.MANAGED_MEMORY_USED,
                        EvaluatedScalingMetric.avg(MemorySize.parse("2 Gb").getBytes()),
                        ScalingMetric.METASPACE_MEMORY_USED,
                        EvaluatedScalingMetric.avg(MemorySize.parse("300 mb").getBytes()),
                        ScalingMetric.HEAP_MAX_USAGE_RATIO,
                        EvaluatedScalingMetric.of(Double.NaN),
                        ScalingMetric.GC_PRESSURE,
                        EvaluatedScalingMetric.of(Double.NaN));
        var vertexMetrics =
                Map.of(source, evaluated(10, 100, 50, 0), sink, evaluated(10, 100, 50, 0));

        var jobTopology =
                new JobTopology(
                        new VertexInfo(source, Map.of(), 10, 1000, false, null),
                        new VertexInfo(sink, Map.of(source, REBALANCE), 10, 1000, false, null));

        var metrics = new EvaluatedMetrics(vertexMetrics, globalMetrics);
        assertTrue(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        new DelayedScaleDown()));
        assertEquals(Map.of(source, 32, sink, 32), getScaledParallelism(stateStore, context));
        Map<String, String> expected;
        if (memoryTuningEnabled) {
            assertNotEquals(context.getConfiguration(), capturedConfForMaxResources);
            expected =
                    Map.of(
                            TaskManagerOptions.MANAGED_MEMORY_FRACTION.key(),
                            "0.652",
                            TaskManagerOptions.NETWORK_MEMORY_MIN.key(),
                            "23040 kb",
                            TaskManagerOptions.NETWORK_MEMORY_MAX.key(),
                            "23040 kb",
                            TaskManagerOptions.JVM_METASPACE.key(),
                            "360 mb",
                            TaskManagerOptions.JVM_OVERHEAD_FRACTION.key(),
                            "0.053",
                            TaskManagerOptions.FRAMEWORK_HEAP_MEMORY.key(),
                            "0 bytes",
                            TaskManagerOptions.TOTAL_PROCESS_MEMORY.key(),
                            "20399521976 bytes");
        } else {
            assertEquals(context.getConfiguration(), capturedConfForMaxResources);
            expected = Map.of();
        }
        assertThat(stateStore.getConfigChanges(context).getOverrides())
                .containsExactlyInAnyOrderEntriesOf(expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testScalingEventsWith0IntervalConfig(boolean scalingEnabled) throws Exception {
        testScalingEvents(scalingEnabled, Duration.ofSeconds(0));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testScalingEventsWithIntervalConfig(boolean scalingEnabled) throws Exception {
        testScalingEvents(scalingEnabled, Duration.ofSeconds(1800));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testScalingEventsWithDefaultIntervalConfig(boolean scalingEnabled)
            throws Exception {
        testScalingEvents(scalingEnabled, null);
    }

    private void testScalingEvents(boolean scalingEnabled, Duration interval) throws Exception {
        var delayedScaleDown = new DelayedScaleDown();
        var jobVertexID = new JobVertexID();

        JobTopology jobTopology =
                new JobTopology(new VertexInfo(jobVertexID, Map.of(), 10, 1000, false, null));

        var conf = context.getConfiguration();
        conf.set(AutoScalerOptions.SCALING_ENABLED, scalingEnabled);
        if (interval != null) {
            conf.set(AutoScalerOptions.SCALING_EVENT_INTERVAL, interval);
        }

        var now = Instant.now();
        var metrics =
                new EvaluatedMetrics(
                        Map.of(jobVertexID, evaluated(1, 110, 100)), dummyGlobalMetrics);
        assertEquals(
                scalingEnabled,
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));
        assertEquals(
                scalingEnabled,
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));
        int expectedSize = (interval == null || interval.toMillis() > 0) && !scalingEnabled ? 1 : 2;
        assertEquals(expectedSize, eventCollector.events.size());

        TestingEventCollector.Event<JobID, JobAutoScalerContext<JobID>> event;
        do {
            event = eventCollector.events.poll();
        } while (!eventCollector.events.isEmpty());

        assertTrue(
                event.getMessage()
                        .contains(
                                String.format(
                                        SCALING_SUMMARY_ENTRY,
                                        jobVertexID,
                                        1,
                                        2,
                                        100.0,
                                        157.0,
                                        110.0)));
        assertTrue(
                event.getMessage()
                        .contains(
                                scalingEnabled
                                        ? SCALING_SUMMARY_HEADER_SCALING_EXECUTION_ENABLED
                                        : SCALING_SUMMARY_HEADER_SCALING_EXECUTION_DISABLED));
        assertEquals(SCALING_REPORT_REASON, event.getReason());

        metrics =
                new EvaluatedMetrics(
                        Map.of(jobVertexID, evaluated(1, 110, 101)), dummyGlobalMetrics);
        assertEquals(
                scalingEnabled,
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        now,
                        jobTopology,
                        delayedScaleDown));
        var event2 = eventCollector.events.poll();
        assertThat(event2).isNotNull();
        assertThat(event2.getContext()).isSameAs(event.getContext());
        assertEquals(expectedSize + 1, event2.getCount());
        assertEquals(!scalingEnabled, stateStore.getParallelismOverrides(context).isEmpty());
    }

    @Test
    public void testScalingUnderGcPressure() throws Exception {
        var delayedScaleDown = new DelayedScaleDown();
        var jobVertexID = new JobVertexID();
        conf.set(AutoScalerOptions.SCALING_ENABLED, true);
        conf.set(AutoScalerOptions.GC_PRESSURE_THRESHOLD, 0.5);
        conf.set(AutoScalerOptions.HEAP_USAGE_THRESHOLD, 0.8);

        var vertexMetrics = Map.of(jobVertexID, evaluated(1, 110, 100));
        JobTopology jobTopology =
                new JobTopology(new VertexInfo(jobVertexID, Map.of(), 10, 1000, false, null));
        var metrics =
                new EvaluatedMetrics(
                        vertexMetrics,
                        Map.of(
                                ScalingMetric.GC_PRESSURE,
                                EvaluatedScalingMetric.of(Double.NaN),
                                ScalingMetric.HEAP_MAX_USAGE_RATIO,
                                EvaluatedScalingMetric.of(Double.NaN)));

        // Baseline, no GC/Heap metrics
        assertTrue(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        Instant.now(),
                        jobTopology,
                        delayedScaleDown));

        // Just below the thresholds
        metrics =
                new EvaluatedMetrics(
                        vertexMetrics,
                        Map.of(
                                ScalingMetric.GC_PRESSURE,
                                EvaluatedScalingMetric.of(0.49),
                                ScalingMetric.HEAP_MAX_USAGE_RATIO,
                                new EvaluatedScalingMetric(0.9, 0.79)));
        assertTrue(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        Instant.now(),
                        jobTopology,
                        delayedScaleDown));

        eventCollector.events.clear();

        // GC Pressure above limit
        metrics =
                new EvaluatedMetrics(
                        vertexMetrics,
                        Map.of(
                                ScalingMetric.GC_PRESSURE,
                                EvaluatedScalingMetric.of(0.51),
                                ScalingMetric.HEAP_MAX_USAGE_RATIO,
                                new EvaluatedScalingMetric(0.9, 0.79)));
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        Instant.now(),
                        jobTopology,
                        delayedScaleDown));
        assertEquals("MemoryPressure", eventCollector.events.poll().getReason());
        assertTrue(eventCollector.events.isEmpty());

        // Heap usage above limit
        metrics =
                new EvaluatedMetrics(
                        vertexMetrics,
                        Map.of(
                                ScalingMetric.GC_PRESSURE,
                                EvaluatedScalingMetric.of(0.49),
                                ScalingMetric.HEAP_MAX_USAGE_RATIO,
                                new EvaluatedScalingMetric(0.6, 0.81)));
        assertFalse(
                scalingExecutor.scaleResource(
                        context,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        Instant.now(),
                        jobTopology,
                        delayedScaleDown));
        assertEquals("MemoryPressure", eventCollector.events.poll().getReason());
        assertTrue(eventCollector.events.isEmpty());
    }

    @Test
    public void testAdjustByMaxParallelism() throws Exception {
        var sourceHexString = "0bfd135746ac8efb3cce668b12e16d3a";
        var source = JobVertexID.fromHexString(sourceHexString);
        var filterOperatorHexString = "869fb403873411306404e9f2e4438c0e";
        var filterOperator = JobVertexID.fromHexString(filterOperatorHexString);
        var sinkHexString = "a6b7102b8d3e3a9564998c1ffeb5e2b7";
        var sink = JobVertexID.fromHexString(sinkHexString);

        JobTopology jobTopology =
                new JobTopology(
                        new VertexInfo(source, Map.of(), 2, MAX_PARALLELISM, false, null),
                        new VertexInfo(
                                filterOperator,
                                Map.of(source, REBALANCE),
                                2,
                                MAX_PARALLELISM,
                                false,
                                null),
                        new VertexInfo(
                                sink,
                                Map.of(filterOperator, HASH),
                                2,
                                MAX_PARALLELISM,
                                false,
                                null));

        var conf = context.getConfiguration();
        conf.set(AutoScalerOptions.TARGET_UTILIZATION, 1.d);

        // The expected new parallelism is 7 without adjustment by max parallelism.
        var metrics =
                new EvaluatedMetrics(
                        Map.of(
                                source,
                                evaluated(2, 70, 20),
                                filterOperator,
                                evaluated(2, 70, 20),
                                sink,
                                evaluated(2, 70, 20)),
                        dummyGlobalMetrics);
        var now = Instant.now();
        assertThat(
                        scalingExecutor.scaleResource(
                                context,
                                metrics,
                                new HashMap<>(),
                                new ScalingTracking(),
                                now,
                                jobTopology,
                                new DelayedScaleDown()))
                .isTrue();

        Map<String, String> parallelismOverrides = stateStore.getParallelismOverrides(context);
        // The source and keyed Operator should enable the parallelism adjustment, so the
        // parallelism of source and sink are adjusted, but filter is not.
        assertThat(parallelismOverrides)
                .containsAllEntriesOf(
                        Map.of(
                                "0bfd135746ac8efb3cce668b12e16d3a",
                                "7",
                                "869fb403873411306404e9f2e4438c0e",
                                "7",
                                "a6b7102b8d3e3a9564998c1ffeb5e2b7",
                                "8"));
    }

    @ParameterizedTest
    @CsvSource({
        "exclusive, 16.0, true",
        "unreported, 16.0, true",
        "shared, 16.0, false",
        "exclusive, 9.0, false",
        "exclusive, Infinity, false"
    })
    void a4sPublishesAnAttestedExclusiveSlotCpuBudget(
            String groupReporting, double configuredQuota, boolean publishBudget) {
        conf.set(AutoScalerOptions.CPU_QUOTA, configuredQuota);
        var bids = new JobVertexID();
        var auctions = new JobVertexID();
        var join = new JobVertexID();
        var bidSlots = groupReporting.equals("unreported") ? null : new SlotSharingGroupId();
        var auctionSlots = groupReporting.equals("exclusive") ? new SlotSharingGroupId() : bidSlots;
        var joinSlots = bidSlots == null ? null : new SlotSharingGroupId();
        var topology =
                new JobTopology(
                        new VertexInfo(bids, bidSlots, Map.of(), 6, 24, false, null),
                        new VertexInfo(auctions, auctionSlots, Map.of(), 3, 24, false, null),
                        new VertexInfo(
                                join,
                                joinSlots,
                                Map.of(bids, HASH, auctions, HASH),
                                1,
                                24,
                                false,
                                null));
        var joinMetrics = evaluated(1, 70, 100);
        var evaluation =
                new EvaluatedMetrics(
                        Map.of(
                                bids,
                                evaluated(6, 70, 100),
                                auctions,
                                evaluated(3, 70, 100),
                                join,
                                joinMetrics),
                        dummyGlobalMetrics,
                        Map.of());
        var now = Instant.now();
        evaluation.setWindowStart(now.minusSeconds(10));
        evaluation.setWindowEnd(now);
        var profile = ResourceProfile.newBuilder().setCpuCores(1).setManagedMemoryMB(192).build();
        var request =
                new Flink118A4sAdapter()
                        .request(
                                context.getJobID().toString(),
                                "generation",
                                now,
                                topology,
                                evaluation,
                                Map.of(join, new ScalingSummary(1, 18, joinMetrics)),
                                Map.of(bids, profile, auctions, profile, join, profile),
                                conf,
                                true,
                                Map.of());

        assertThat(request.constraints.cpuBudgetCores)
                .isEqualTo(publishBudget ? configuredQuota : null);
        long bytesPerSlot = profile.getTotalMemory().getBytes();
        assertThat(request.snapshot.operators)
                .allSatisfy(
                        operator -> {
                            assertThat(operator.telemetry.allocatedMemoryPerTaskBytes)
                                    .isEqualTo(bytesPerSlot);
                            assertThat(operator.telemetry.allocatedTotalMemoryBytes)
                                    .isEqualTo(bytesPerSlot * operator.current.parallelism);
                        });
        assertThat(new A4sPolicy().evaluate(request).action)
                .isEqualTo(
                        publishBudget
                                ? ScalingPlan.Action.INFEASIBLE_CONFIGURATION
                                : ScalingPlan.Action.RESCALE);
    }

    @ParameterizedTest
    @ValueSource(strings = {"cpu", "memory"})
    void quotaIncludesUnchangedGroupsAndRoundsUpPartiallyOccupiedTaskManagers(String budget) {
        var ctx = TestingAutoscalerUtils.createResourceAwareContext(2.0, "2g");
        var conf = ctx.getConfiguration();
        conf.set(TaskManagerOptions.NUM_TASK_SLOTS, 4);
        if (budget.equals("cpu")) {
            conf.set(AutoScalerOptions.CPU_QUOTA, 2.0);
        } else {
            conf.set(AutoScalerOptions.MEMORY_QUOTA, MemorySize.parse("2g"));
        }

        var changing = new JobVertexID();
        var unchanged = new JobVertexID();
        var topology =
                new JobTopology(
                        new VertexInfo(
                                changing, new SlotSharingGroupId(), Map.of(), 2, 8, false, null),
                        new VertexInfo(
                                unchanged, new SlotSharingGroupId(), Map.of(), 2, 8, false, null));
        // The unchanged group occupies two slots. Growing from four total slots to five
        // adds a TaskManager even though the changing vertex fits in one by itself.
        assertTrue(
                ScalingExecutor.scalingWouldExceedResourceQuota(
                        conf, topology, Map.of(changing, new ScalingSummary(2, 3, Map.of())), ctx));

        var shared = new SlotSharingGroupId();
        var sharedTopology =
                new JobTopology(
                        new VertexInfo(changing, shared, Map.of(), 2, 8, false, null),
                        new VertexInfo(unchanged, shared, Map.of(), 4, 8, false, null));
        assertFalse(
                ScalingExecutor.scalingWouldExceedResourceQuota(
                        conf,
                        sharedTopology,
                        Map.of(changing, new ScalingSummary(2, 3, Map.of())),
                        ctx));
    }

    @Test
    void quotaIncludesTaskManagerMemoryGrowthAtFixedParallelism() {
        var ctx = TestingAutoscalerUtils.createResourceAwareContext(2.0, "2g");
        var conf = ctx.getConfiguration();
        conf.set(TaskManagerOptions.NUM_TASK_SLOTS, 4);
        conf.set(AutoScalerOptions.MEMORY_QUOTA, MemorySize.parse("2g"));
        var vertex = new JobVertexID();
        var topology =
                new JobTopology(
                        new VertexInfo(
                                vertex, new SlotSharingGroupId(), Map.of(), 4, 8, false, null));

        var largerWorker = new Configuration(conf);
        largerWorker.set(TaskManagerOptions.TOTAL_PROCESS_MEMORY, MemorySize.parse("3g"));
        assertTrue(
                ScalingExecutor.scalingWouldExceedResourceQuota(
                        largerWorker, topology, Map.of(), ctx));
        assertFalse(ScalingExecutor.scalingWouldExceedResourceQuota(conf, topology, Map.of(), ctx));
    }

    @ParameterizedTest
    @MethodSource("testDataForQuota")
    public void testQuota(
            SlotSharingGroupId slotSharingGroupId1,
            SlotSharingGroupId slotSharingGroupId2,
            Optional<Double> cpuQuota,
            Optional<String> memoryQuota,
            boolean quotaReached)
            throws Exception {

        var ctx = TestingAutoscalerUtils.createResourceAwareContext(2., "2g");
        var conf = ctx.getConfiguration();
        conf.setString("taskmanager.numberOfTaskSlots", "2");
        cpuQuota.ifPresent(v -> conf.set(AutoScalerOptions.CPU_QUOTA, v));
        memoryQuota.ifPresent(v -> conf.set(AutoScalerOptions.MEMORY_QUOTA, MemorySize.parse(v)));
        conf.set(AutoScalerOptions.TARGET_UTILIZATION, 0.6);
        conf.set(AutoScalerOptions.TARGET_UTILIZATION_BOUNDARY, 0.);

        testQuotaReached(slotSharingGroupId1, slotSharingGroupId2, quotaReached, ctx);
    }

    private static Stream<Arguments> testDataForQuota() {
        var slotSharingGroupId1 = new SlotSharingGroupId();
        var slotSharingGroupId2 = new SlotSharingGroupId();
        return Stream.of(
                arguments(
                        slotSharingGroupId1,
                        slotSharingGroupId1,
                        Optional.of(30.),
                        Optional.empty(),
                        false),
                arguments(
                        slotSharingGroupId1,
                        slotSharingGroupId2,
                        Optional.of(50.),
                        Optional.empty(),
                        false),
                arguments(
                        slotSharingGroupId1,
                        slotSharingGroupId1,
                        Optional.empty(),
                        Optional.of("30g"),
                        false),
                arguments(
                        slotSharingGroupId1,
                        slotSharingGroupId2,
                        Optional.empty(),
                        Optional.of("50g"),
                        false),
                arguments(
                        slotSharingGroupId1,
                        slotSharingGroupId1,
                        Optional.of(3.),
                        Optional.empty(),
                        true),
                arguments(
                        slotSharingGroupId1,
                        slotSharingGroupId2,
                        Optional.of(5.),
                        Optional.empty(),
                        true),
                arguments(
                        slotSharingGroupId1,
                        slotSharingGroupId1,
                        Optional.empty(),
                        Optional.of("3g"),
                        true),
                arguments(
                        slotSharingGroupId1,
                        slotSharingGroupId2,
                        Optional.empty(),
                        Optional.of("5g"),
                        true));
    }

    private void testQuotaReached(
            SlotSharingGroupId slotSharingGroupId1,
            SlotSharingGroupId slotSharingGroupId2,
            boolean quotaReached,
            JobAutoScalerContext<JobID> ctx)
            throws Exception {
        var op1 = new JobVertexID();
        var op2 = new JobVertexID();
        var jobTopology =
                new JobTopology(
                        new VertexInfo(op1, slotSharingGroupId1, Map.of(), 1, 720, false, null),
                        new VertexInfo(op2, slotSharingGroupId2, Map.of(), 1, 720, false, null));
        var vertexMetrics = Map.of(op1, evaluated(1, 210, 100), op2, evaluated(1, 110, 100));
        var metrics =
                new EvaluatedMetrics(
                        vertexMetrics,
                        Map.of(
                                ScalingMetric.NUM_TASK_SLOTS_USED,
                                EvaluatedScalingMetric.of(0.),
                                ScalingMetric.GC_PRESSURE,
                                EvaluatedScalingMetric.of(Double.NaN),
                                ScalingMetric.HEAP_MAX_USAGE_RATIO,
                                EvaluatedScalingMetric.of(Double.NaN)));

        assertEquals(
                !quotaReached,
                scalingExecutor.scaleResource(
                        ctx,
                        metrics,
                        new HashMap<>(),
                        new ScalingTracking(),
                        Instant.now(),
                        jobTopology,
                        new DelayedScaleDown()));
        if (quotaReached) {
            assertEquals("ScalingReport", eventCollector.events.poll().getReason());
            assertEquals("ResourceQuotaReached", eventCollector.events.poll().getReason());
            assertTrue(eventCollector.events.isEmpty());
        }
    }

    private Map<ScalingMetric, EvaluatedScalingMetric> evaluated(
            int parallelism, double target, double trueProcessingRate, double catchupRate) {
        var metrics = new HashMap<ScalingMetric, EvaluatedScalingMetric>();
        metrics.put(ScalingMetric.PARALLELISM, EvaluatedScalingMetric.of(parallelism));
        metrics.put(ScalingMetric.MAX_PARALLELISM, EvaluatedScalingMetric.of(MAX_PARALLELISM));
        metrics.put(ScalingMetric.NUM_SOURCE_PARTITIONS, EvaluatedScalingMetric.of(0));
        metrics.put(ScalingMetric.TARGET_DATA_RATE, new EvaluatedScalingMetric(target, target));
        metrics.put(ScalingMetric.CATCH_UP_DATA_RATE, EvaluatedScalingMetric.of(catchupRate));
        metrics.put(
                ScalingMetric.TRUE_PROCESSING_RATE,
                new EvaluatedScalingMetric(trueProcessingRate, trueProcessingRate));

        var restartTime = context.getConfiguration().get(AutoScalerOptions.RESTART_TIME);
        ScalingMetricEvaluator.computeProcessingRateThresholds(
                metrics, context.getConfiguration(), false, restartTime);
        return metrics;
    }

    private Map<ScalingMetric, EvaluatedScalingMetric> evaluated(
            int parallelism, double target, double trueProcessingRate) {
        return evaluated(parallelism, target, trueProcessingRate, 0.);
    }

    protected static <KEY, Context extends JobAutoScalerContext<KEY>>
            Map<JobVertexID, Integer> getScaledParallelism(
                    AutoScalerStateStore<KEY, Context> stateStore, Context context)
                    throws Exception {
        return stateStore.getParallelismOverrides(context).entrySet().stream()
                .collect(
                        Collectors.toMap(
                                e -> JobVertexID.fromHexString(e.getKey()),
                                e -> Integer.valueOf(e.getValue())));
    }
}
