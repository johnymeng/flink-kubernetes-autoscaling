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

package org.apache.flink.kubernetes.operator.autoscaler.state;

import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.autoscaler.ScalingSummary;
import org.apache.flink.autoscaler.a4s.RecoveryThroughput;
import org.apache.flink.autoscaler.a4s.SourceSupply;
import org.apache.flink.autoscaler.metrics.CollectedMetrics;
import org.apache.flink.autoscaler.metrics.EvaluatedScalingMetric;
import org.apache.flink.autoscaler.metrics.ScalingMetric;
import org.apache.flink.autoscaler.state.AbstractAutoScalerStateStoreTest;
import org.apache.flink.autoscaler.state.AutoScalerStateStore;
import org.apache.flink.kubernetes.operator.autoscaler.KubernetesJobAutoScalerContext;
import org.apache.flink.runtime.jobgraph.JobVertexID;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.type.TypeReference;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.zip.GZIPInputStream;

import static org.apache.flink.autoscaler.metrics.ScalingHistoryUtils.addToScalingHistoryAndStore;
import static org.apache.flink.autoscaler.metrics.ScalingHistoryUtils.getTrimmedScalingHistory;
import static org.apache.flink.kubernetes.operator.autoscaler.TestingKubernetesAutoscalerUtils.createContext;
import static org.apache.flink.kubernetes.operator.autoscaler.state.KubernetesAutoScalerStateStore.YAML_MAPPER;
import static org.apache.flink.kubernetes.operator.autoscaler.state.KubernetesAutoScalerStateStore.serializeScalingHistory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Test for {@link KubernetesAutoScalerStateStore}. */
@EnableKubernetesMockClient(crud = true)
public class KubernetesAutoScalerStateStoreTest
        extends AbstractAutoScalerStateStoreTest<ResourceID, KubernetesJobAutoScalerContext> {

    KubernetesClient kubernetesClient;

    ConfigMapStore configMapStore;

    @Override
    protected AutoScalerStateStore<ResourceID, KubernetesJobAutoScalerContext>
            createPhysicalAutoScalerStateStore() {
        return new KubernetesAutoScalerStateStore(new ConfigMapStore(kubernetesClient));
    }

    @Override
    protected AutoScalerStateStore<ResourceID, KubernetesJobAutoScalerContext>
            createCachedAutoScalerStateStore() {
        return new KubernetesAutoScalerStateStore(configMapStore);
    }

    @Override
    protected KubernetesJobAutoScalerContext createJobContext() {
        return createContext("cr1", kubernetesClient);
    }

    @Override
    protected void preSetup() {
        configMapStore = new ConfigMapStore(kubernetesClient);
    }

    @Test
    void testCompressionMigration() throws Exception {
        var jobUpdateTs = Instant.now();
        var v1 = new JobVertexID();

        var metricHistory = new TreeMap<Instant, CollectedMetrics>();
        metricHistory.put(
                jobUpdateTs,
                new CollectedMetrics(
                        Map.of(v1, Map.of(ScalingMetric.TRUE_PROCESSING_RATE, 1.)), Map.of()));

        var scalingHistory = new HashMap<JobVertexID, SortedMap<Instant, ScalingSummary>>();
        scalingHistory.put(v1, new TreeMap<>());
        scalingHistory
                .get(v1)
                .put(
                        jobUpdateTs,
                        new ScalingSummary(
                                1, 2, Map.of(ScalingMetric.LAG, EvaluatedScalingMetric.of(2.))));

        // Store uncompressed data in map to simulate migration
        configMapStore.putSerializedState(
                ctx,
                KubernetesAutoScalerStateStore.COLLECTED_METRICS_KEY,
                YAML_MAPPER.writeValueAsString(metricHistory));
        configMapStore.putSerializedState(
                ctx,
                KubernetesAutoScalerStateStore.SCALING_HISTORY_KEY,
                serializeScalingHistory(scalingHistory));

        var now = Instant.now();

        Assertions.assertEquals(scalingHistory, getTrimmedScalingHistory(stateStore, ctx, now));
        assertThat(stateStore.getCollectedMetrics(ctx)).isEqualTo(metricHistory);

        // Override with compressed data
        var newTs = Instant.now();

        addToScalingHistoryAndStore(stateStore, ctx, newTs, Map.of());
        stateStore.storeCollectedMetrics(ctx, metricHistory);

        // Make sure we can still access everything
        Assertions.assertEquals(scalingHistory, getTrimmedScalingHistory(stateStore, ctx, newTs));
        assertThat(stateStore.getCollectedMetrics(ctx)).isEqualTo(metricHistory);

        // An older operator can still read the compressed history after a rollback.
        var encodedMetrics =
                configMapStore
                        .getSerializedState(ctx, KubernetesAutoScalerStateStore.COLLECTED_METRICS_KEY)
                        .orElseThrow();
        try (var decodedMetrics =
                new GZIPInputStream(
                        new ByteArrayInputStream(Base64.getDecoder().decode(encodedMetrics)))) {
            SortedMap<Instant, CollectedMetrics> legacyRead =
                    YAML_MAPPER.readValue(decodedMetrics, new TypeReference<>() {});
            assertThat(legacyRead).isEqualTo(metricHistory);
        }
    }

    @Test
    void testMetricsTrimming() throws Exception {
        var v1 = new JobVertexID();
        Random rnd = new Random();

        var metricHistory = new TreeMap<Instant, CollectedMetrics>();
        for (int i = 0; i < 50; i++) {
            var m = new HashMap<JobVertexID, Map<ScalingMetric, Double>>();
            for (int j = 0; j < 500; j++) {
                m.put(
                        new JobVertexID(),
                        Map.of(ScalingMetric.TRUE_PROCESSING_RATE, rnd.nextDouble()));
            }
            metricHistory.put(Instant.now(), new CollectedMetrics(m, Collections.emptyMap()));
        }

        var scalingHistory = new HashMap<JobVertexID, SortedMap<Instant, ScalingSummary>>();
        scalingHistory.put(v1, new TreeMap<>());
        scalingHistory
                .get(v1)
                .put(
                        Instant.now(),
                        new ScalingSummary(
                                1, 2, Map.of(ScalingMetric.LAG, EvaluatedScalingMetric.of(2.))));

        addToScalingHistoryAndStore(
                stateStore,
                ctx,
                Instant.now(),
                Map.of(
                        v1,
                        new ScalingSummary(
                                1, 2, Map.of(ScalingMetric.LAG, EvaluatedScalingMetric.of(2.)))));

        stateStore.storeCollectedMetrics(ctx, metricHistory);

        assertFalse(
                configMapStore
                                        .getSerializedState(
                                                ctx,
                                                KubernetesAutoScalerStateStore
                                                        .COLLECTED_METRICS_KEY)
                                        .get()
                                        .length()
                                + configMapStore
                                        .getSerializedState(
                                                ctx,
                                                KubernetesAutoScalerStateStore.SCALING_HISTORY_KEY)
                                        .get()
                                        .length()
                        < KubernetesAutoScalerStateStore.MAX_CM_BYTES);

        ((KubernetesAutoScalerStateStore) stateStore).trimHistoryToMaxCmSize(ctx);
        assertTrue(
                configMapStore
                                        .getSerializedState(
                                                ctx,
                                                KubernetesAutoScalerStateStore
                                                        .COLLECTED_METRICS_KEY)
                                        .get()
                                        .length()
                                + configMapStore
                                        .getSerializedState(
                                                ctx,
                                                KubernetesAutoScalerStateStore.SCALING_HISTORY_KEY)
                                        .get()
                                        .length()
                        < KubernetesAutoScalerStateStore.MAX_CM_BYTES);
        var trimmed = stateStore.getCollectedMetrics(ctx);
        assertThat(trimmed).isNotEmpty();
        assertThat(trimmed.keySet())
                .containsExactlyElementsOf(metricHistory.tailMap(trimmed.firstKey()).keySet());
    }

    @Test
    void testRoundTripsRecentHistoryWhenCompressibleYamlExceedsReaderLimit() throws Exception {
        var vertex = new JobVertexID();
        var history = new TreeMap<Instant, CollectedMetrics>();
        var curve = new MissRateCurve(Collections.nCopies(110_000,
                new MissRateCurve.Point(65_536, 0.375)));
        var supply = new SourceSupply.Snapshot("job", 1, 6, 7,
                new String[]{"source", "target"}, new long[]{10}, new long[]{10}, new long[]{9}, 20);
        for (int i = 0; i < 7; i++) {
            var metrics = new CollectedMetrics(Map.of(), Map.of(), Map.of(vertex, curve));
            metrics.setSourceSupply(Map.of(vertex, supply));
            history.put(Instant.ofEpochSecond(i + 1), metrics);
        }

        stateStore.storeCollectedMetrics(ctx, history);
        stateStore.flush(ctx);
        var restarted = createPhysicalAutoScalerStateStore().getCollectedMetrics(ctx);

        assertThat(history).hasSize(7);
        assertThat(restarted).isNotEmpty();
        assertThat(restarted.firstKey()).isAfter(history.firstKey());
        assertThat(restarted.lastKey()).isEqualTo(history.lastKey());
        var latest = restarted.get(restarted.lastKey());
        assertThat(latest.getSourceSupply()).containsEntry(vertex, supply);
        assertThat(latest.getMissRateCurves().get(vertex).getPoints()).hasSize(110_000);
    }

    @Test
    void testMemoryGrowthProbeSurvivesScalingHistoryReload() throws Exception {
        var vertex = new JobVertexID();
        var modeledTime = Instant.EPOCH;
        var probeTime = modeledTime.plusSeconds(10);
        var modeled = new ScalingSummary(2, 2, Map.of());
        var probe = new ScalingSummary(2, 2, Map.of());
        probe.setMemoryGrowthProbe(true);
        var history = new TreeMap<>(Map.of(modeledTime, modeled, probeTime, probe));
        stateStore.storeScalingHistory(ctx, Map.of(vertex, history));
        stateStore.flush(ctx);

        var reloaded = createPhysicalAutoScalerStateStore().getScalingHistory(ctx).get(vertex);
        assertThat(reloaded.get(modeledTime).isMemoryGrowthProbe()).isFalse();
        assertThat(reloaded.get(probeTime).isMemoryGrowthProbe()).isTrue();
        assertThat(YAML_MAPPER.readValue(
                "currentParallelism: 2\nnewParallelism: 2\n", ScalingSummary.class)
                .isMemoryGrowthProbe()).isFalse();
    }

    @Test
    void testScopedPressureObservationSurvivesRestartAndSupportsTheNextDecision() throws Exception {
        var vertex = new JobVertexID();
        var firstDecision = Instant.ofEpochSecond(50);
        var first = new ScalingSummary(1, 2, Map.of());
        var completed = pressureDecision();
        completed.setEpisodeAdvanced(true);
        completed.setClosed(true);
        completed.setMeasuredFirstMinute(25.0);
        completed.setMeasuredIntervalSeconds(62.0);
        completed.setMaximumInterpolationSeconds(6.0);
        completed.setLastObservationMillis(firstDecision.plusSeconds(82).toEpochMilli());
        first.setRecoveryThroughput(completed);
        var history = new TreeMap<>(Map.of(firstDecision, first));
        stateStore.storeScalingHistory(ctx, Map.of(vertex, history));
        stateStore.flush(ctx);

        var reloaded = createPhysicalAutoScalerStateStore().getScalingHistory(ctx);
        var observed = reloaded.get(vertex).get(firstDecision).getRecoveryThroughput();
        assertThat(observed.getPressureCalibrationScope()).isEqualTo(completed.getPressureCalibrationScope());
        assertThat(observed.getMeasuredFirstMinute()).isEqualTo(25);

        var next = pressureDecision();
        next.applyPressureRecoveryHistory(new TreeMap<>(Map.of(firstDecision, observed)));
        assertThat(next.getLearnedRecoveryRatio()).isEqualTo(0.25);
        assertThat(next.getExpectedRate()).isEqualTo(25);
        assertThat(next.getSupportStatus()).isEqualTo(
                RecoveryThroughput.SupportStatus.SINGLE_MATCHING_CACHE_PRESSURE_RECOVERY);
        assertThat(next.getHistoricalLowRate()).isNull();
    }

    private static RecoveryThroughput pressureDecision() {
        var recovery = RecoveryThroughput.predict(1, 2, 1_000, 400, 240,
                100, 100, 100, Collections.emptyList()).orElseThrow();
        recovery.setJobId("job");
        recovery.setResourceInstanceId("deployment");
        recovery.setPressureCalibrationScope("workload-runtime-storage-v1");
        recovery.setPressureWriteBufferBytesPerSlot(50L);
        recovery.setPressureMemtableBytes(100L);
        recovery.setShrinkingCacheBelowWriteBuffer(true);
        recovery.applyContractionPressure(4, 1, 1_000, 50, 0.8, 10, Collections.emptyList());
        return recovery;
    }

    @Test
    void testDiscardInvalidHistory() throws Exception {
        configMapStore.putSerializedState(
                ctx, KubernetesAutoScalerStateStore.COLLECTED_METRICS_KEY, "invalid");
        configMapStore.putSerializedState(
                ctx, KubernetesAutoScalerStateStore.SCALING_HISTORY_KEY, "invalid2");

        var now = Instant.now();

        assertThat(
                        configMapStore.getSerializedState(
                                ctx, KubernetesAutoScalerStateStore.COLLECTED_METRICS_KEY))
                .isPresent();
        assertThat(stateStore.getCollectedMetrics(ctx)).isEmpty();
        assertThat(
                        configMapStore.getSerializedState(
                                ctx, KubernetesAutoScalerStateStore.COLLECTED_METRICS_KEY))
                .isEmpty();

        assertThat(
                        configMapStore.getSerializedState(
                                ctx, KubernetesAutoScalerStateStore.SCALING_HISTORY_KEY))
                .isPresent();
        Assertions.assertEquals(new TreeMap<>(), getTrimmedScalingHistory(stateStore, ctx, now));
        assertThat(
                        configMapStore.getSerializedState(
                                ctx, KubernetesAutoScalerStateStore.SCALING_HISTORY_KEY))
                .isEmpty();
    }

    @Test
    protected void testDiscardAllState() throws Exception {
        super.testDiscardAllState();

        // We haven't flushed the clear operation, ConfigMap in Kubernetes should not be empty
        assertThat(configMapStore.getConfigMapFromKubernetes(ctx).getDataReadOnly()).isNotEmpty();

        stateStore.flush(ctx);

        // Contents should be removed from Kubernetes
        assertThat(configMapStore.getConfigMapFromKubernetes(ctx).getDataReadOnly()).isEmpty();
    }
}
