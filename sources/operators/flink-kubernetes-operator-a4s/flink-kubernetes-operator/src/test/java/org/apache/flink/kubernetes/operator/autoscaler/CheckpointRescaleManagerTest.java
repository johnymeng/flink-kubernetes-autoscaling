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

package org.apache.flink.kubernetes.operator.autoscaler;

import org.apache.flink.a4s.core.RunningRescaleExecution;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.autoscaler.CheckpointRescaleTransaction;
import org.apache.flink.autoscaler.CheckpointRescaleTransaction.Phase;
import org.apache.flink.autoscaler.ScalingRecord;
import org.apache.flink.autoscaler.ScalingTracking;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.autoscaler.utils.justin.JustinResourceRequirements;
import org.apache.flink.autoscaler.utils.justin.JustinResourceRequirementsBody;
import org.apache.flink.autoscaler.utils.justin.JustinResourceRequirementsHeaders;
import org.apache.flink.autoscaler.utils.justin.JustinVertexResourceRequirements;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingFlinkService;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.autoscaler.state.ConfigMapStore;
import org.apache.flink.kubernetes.operator.autoscaler.state.KubernetesAutoScalerStateStore;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.controller.FlinkDeploymentContext;
import org.apache.flink.kubernetes.operator.service.CheckpointHistoryWrapper;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.util.jackson.JacksonMapperFactory;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/** Tests the durable checkpoint-rescale transaction. */
@EnableKubernetesMockClient(crud = true)
class CheckpointRescaleManagerTest {

    private static final Map<String, String> PREVIOUS_PARALLELISM = Map.of("vertex", "1");
    private static final Map<String, String> PREVIOUS_PROFILES = Map.of("vertex", "profile-0");
    private static final Map<String, String> TARGET_PARALLELISM = Map.of("vertex", "2");
    private static final Map<String, String> TARGET_PROFILES = Map.of("vertex", "profile-1");
    private static final Instant DECISION_TIME = Instant.parse("2026-08-09T12:00:00Z");
    private static final Instant APPLY_TIME = DECISION_TIME.plusSeconds(90);
    private static final Instant RESTORED_TIME = APPLY_TIME.plusSeconds(20);

    KubernetesClient kubernetesClient;

    private TestingFlinkService flinkService;
    private KubernetesAutoScalerStateStore stateStore;
    private TestingCheckpointRescaleManager manager;
    private FlinkDeployment deployment;

    @BeforeEach
    void setup() throws Exception {
        flinkService = new TestingFlinkService(kubernetesClient);
        flinkService.setCheckpointInfo(Tuple2.of(Optional.empty(), Optional.empty()));
        deployment = createDeployment();
        stateStore = new KubernetesAutoScalerStateStore(new ConfigMapStore(kubernetesClient));
        var scalingTracking = new ScalingTracking();
        scalingTracking.addScalingRecord(DECISION_TIME, new ScalingRecord());
        stateStore.storeScalingTracking(createContext(), scalingTracking);
        manager = new TestingCheckpointRescaleManager(stateStore);
        manager.setClock(Clock.fixed(DECISION_TIME, ZoneOffset.UTC));
        manager.runningTimestamp = DECISION_TIME.minusSeconds(60).toEpochMilli();
    }

    @Test
    void jobWithoutCheckpointSupportCanResizeByDefault() throws Exception {
        flinkService = spy(flinkService);
        doThrow(new IllegalStateException("Checkpointing is disabled for this job"))
                .when(flinkService)
                .getCheckpointHistory(any(), any());
        var config = deployment.getSpec().getFlinkConfiguration();
        config.remove(AutoScalerOptions.CHECKPOINT_RESCALE_ENABLED.key());
        var context = createContext();
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        verify(flinkService, never()).getCheckpointHistory(any(), any());
        assertThat(stateStore.getCheckpointRescaleTransaction(context)).isEmpty();

        config.put(AutoScalerOptions.CHECKPOINT_RESCALE_ENABLED.key(), "true");
        var gated = createContext();
        assertThat(manager.prepareScaling(gated, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(gated, Phase.FAILED);
        assertThat(manager.blocksNewDecision(gated)).isTrue();
        assertThat(manager.blocksScalingApplication(gated)).isTrue();
    }

    @Test
    void nativeOwnerSendsTargetOnceAndVerifiesItsRestoreAfterOperatorRestart() throws Exception {
        flinkService = spy(flinkService);
        var history = new CheckpointHistoryWrapper();
        history.setRescaleCheckpointMode("FRESH");
        history.setLastCheckpointRescaleTimestamp(DECISION_TIME.minusSeconds(60).toEpochMilli());
        doReturn(history).when(flinkService).getCheckpointHistory(any(), any());
        var context = createContext();
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        assertPhase(context, Phase.APPLYING);
        assertThat(transaction(context).getCheckpointTriggerId()).isNull();
        assertThat(transaction(context).getPreviousNativeRescaleTimestamp())
                .isEqualTo(history.getLastCheckpointRescaleTimestamp());
        applyTargetToObservedSpec(TARGET_PROFILES);
        var resumed = createContext();
        stateStore = new KubernetesAutoScalerStateStore(new ConfigMapStore(kubernetesClient));
        manager = new TestingCheckpointRescaleManager(stateStore);
        manager.runningTimestamp = RESTORED_TIME.toEpochMilli();
        manager.setClock(Clock.fixed(RESTORED_TIME.plusSeconds(600), ZoneOffset.UTC));
        var latest = JsonNodeFactory.instance.objectNode();
        latest.putObject("completed")
                .put("id", 11)
                .put("trigger_timestamp", 1)
                .put("external_path", "newer");
        var restore = latest.putObject("restored").put("id", 8).put("restore_timestamp", 1);
        history.setLatestCheckpoints(latest);
        doThrow(new java.io.IOException("temporarily unavailable"))
                .doReturn(history)
                .when(flinkService)
                .getCheckpointHistory(any(), any());
        assertThat(manager.prepareScaling(resumed, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertThat(transaction(resumed).getError()).contains("Still waiting");
        assertThat(manager.prepareScaling(resumed, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(resumed, Phase.VERIFYING);
        history.setLastCheckpointRescaleTimestamp(RESTORED_TIME.minusSeconds(2).toEpochMilli());
        assertThat(manager.prepareScaling(resumed, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(resumed, Phase.VERIFYING);
        restore.put("id", 10)
                .put("restore_timestamp", RESTORED_TIME.minusSeconds(1).toEpochMilli());
        manager.prepareScaling(resumed, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(resumed, Phase.COMPLETED);
        assertThat(transaction(resumed).getError()).isNull();
        assertThat(transaction(resumed).getCompletedCheckpointId()).isEqualTo(10);
        assertThat(transaction(resumed).getObservedRestartDurationMillis()).isEqualTo(2000L);
        verify(flinkService, never()).triggerCheckpoint(any(), any(), any());
        verify(flinkService, never()).fetchCheckpointInfo(any(), any(), any());
    }

    @Test
    void leaderLossBeforeHandoffRetriesAndLostWriteReplyIsSafe() throws Exception {
        flinkService = spy(flinkService);
        var waiting = nativeHistory("");
        var running = nativeHistory("first-execution");
        doReturn(waiting, running).when(flinkService).getCheckpointHistory(any(), any());
        var context = createContext();
        manager.initialReadFailure = new IOException("leader electing");
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(context, Phase.WAITING_CHECKPOINT);
        manager.initialReadFailure = null;
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(context, Phase.WAITING_CHECKPOINT);
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        var id = transaction(context).getTransactionId();
        manager.handleScalingFailure(context, new RuntimeException(new IOException("reply lost")));
        assertPhase(context, Phase.APPLYING);
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        assertThat(transaction(context).getTransactionId()).isEqualTo(id);

        manager.handleScalingFailure(context, new IllegalArgumentException("invalid target"));
        assertPhase(context, Phase.FAILED);
    }

    @Test
    void newLeaderVerifiesActualTargetWithoutAnOldCutoverClockAndAllowsAnotherDecision()
            throws Exception {
        flinkService = spy(flinkService);
        var first = nativeHistory("before");
        first.setLastCheckpointRescaleTimestamp(42L);
        doReturn(first).when(flinkService).getCheckpointHistory(any(), any());
        var context = createContext();
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        applyTargetToObservedSpec(TARGET_PROFILES);
        context = createContext();
        stateStore = new KubernetesAutoScalerStateStore(new ConfigMapStore(kubernetesClient));
        manager = new TestingCheckpointRescaleManager(stateStore);
        manager.setClock(Clock.fixed(RESTORED_TIME, ZoneOffset.UTC));
        var replacement = nativeHistory("after");
        var latest = JsonNodeFactory.instance.objectNode();
        latest.putObject("restored")
                .put("id", 7)
                .put("restore_timestamp", RESTORED_TIME.minusSeconds(1).toEpochMilli());
        replacement.setLatestCheckpoints(latest);

        // A cached checkpoint response belongs to the preceding execution.
        manager.liveId = "other";
        manager.realized = Optional.of(RESTORED_TIME.toEpochMilli());
        doReturn(replacement).when(flinkService).getCheckpointHistory(any(), any());
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.blocksNewDecision(context)).isTrue();
        manager.liveId = "after";
        manager.realized = Optional.empty();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.blocksNewDecision(context)).isTrue();

        manager.realized = Optional.of(RESTORED_TIME.toEpochMilli());
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.COMPLETED);
        assertThat(transaction(context).getCompletedCheckpointId()).isEqualTo(7);
        assertThat(transaction(context).getVerifiedNativeExecutionId()).isEqualTo("after");
        assertThat(transaction(context).getObservedRestartDurationMillis()).isNull();
        assertThat(manager.blocksNewDecision(context)).isFalse();
        assertThat(manager.prepareScaling(context, Map.of("vertex", "3"), TARGET_PROFILES))
                .isPresent();
        assertThat(transaction(context).getInitialNativeExecutionId()).isEqualTo("after");
    }

    @Test
    void leaderLossBeforeFirstEverCheckpointWaitsForADurableRunningTarget() throws Exception {
        flinkService = spy(flinkService);
        var initial = nativeHistory("first");
        var replacement = nativeHistory("replacement");
        doReturn(initial).when(flinkService).getCheckpointHistory(any(), any());
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        applyTargetToObservedSpec(TARGET_PROFILES);
        context = createContext();
        manager.realized = Optional.of(700L);
        var latest = JsonNodeFactory.instance.objectNode();
        var cp =
                latest.putObject("completed")
                        .put("id", 2)
                        .put("external_path", "state")
                        .put("trigger_timestamp", 699);
        replacement.setLatestCheckpoints(latest);
        doReturn(replacement).when(flinkService).getCheckpointHistory(any(), any());
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.blocksNewDecision(context)).isTrue();
        cp.put("id", 3).put("trigger_timestamp", 701);
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.COMPLETED);
        assertThat(transaction(context).getCompletedCheckpointId()).isEqualTo(3);
        assertThat(transaction(context).getObservedRestartDurationMillis()).isNull();
    }

    @Test
    void verifiesAnOlderPendingTransactionAfterBothComponentsUpgrade() throws Exception {
        flinkService = spy(flinkService);
        var old = new CheckpointHistoryWrapper();
        old.setRescaleCheckpointMode("PERIODIC");
        old.setLastCheckpointRescaleTimestamp(400L);
        doReturn(old).when(flinkService).getCheckpointHistory(any(), any());
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(transaction(context).getInitialNativeExecutionId()).isNull();
        applyTargetToObservedSpec(TARGET_PROFILES);
        context = createContext();
        var newer = nativeHistory("replacement");
        var latest = JsonNodeFactory.instance.objectNode();
        latest.putObject("restored").put("id", 7).put("restore_timestamp", 420);
        newer.setLatestCheckpoints(latest);
        doReturn(newer).when(flinkService).getCheckpointHistory(any(), any());
        manager.realized = Optional.of(410L);
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.blocksNewDecision(context)).isTrue();
        latest.putObject("completed")
                .put("id", 8)
                .put("trigger_timestamp", DECISION_TIME.plusSeconds(1).toEpochMilli())
                .put("external_path", "state");
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.COMPLETED);
        assertThat(transaction(context).getCompletedCheckpointId()).isEqualTo(8);
        assertThat(transaction(context).getObservedRestartDurationMillis()).isNull();
    }

    @Test
    void noOpInSameExecutionFinishesWithoutReportingARestart() throws Exception {
        flinkService = spy(flinkService);
        doReturn(nativeHistory("same")).when(flinkService).getCheckpointHistory(any(), any());
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        applyTargetToObservedSpec(TARGET_PROFILES);
        context = createContext();
        manager.realized = Optional.of(manager.runningTimestamp);
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.COMPLETED);
        assertThat(transaction(context).getCompletedCheckpointId()).isNull();
        assertThat(transaction(context).getObservedRestartDurationMillis()).isNull();
        verify(flinkService, never()).triggerCheckpoint(any(), any(), any());
    }

    @Test
    void verificationChecksTheAllocatedProfileAndAcceptedParallelismRange() throws Exception {
        var id = new JobVertexID();
        var small = ResourceProfile.newBuilder().setCpuCores(1).setManagedMemoryMB(32).build();
        var large = ResourceProfile.newBuilder().setCpuCores(1).setManagedMemoryMB(64).build();
        var transaction = new CheckpointRescaleTransaction();
        transaction.setTargetParallelismOverrides(Map.of(id.toString(), "2"));
        transaction.setTargetResourceProfileOverrides(Map.of(id.toString(), large.toString()));
        var range = new JustinVertexResourceRequirements.Parallelism(1, 2);
        var pending = Map.of(id, new JustinVertexResourceRequirements(range, large, small));
        var applied = Map.of(id, new JustinVertexResourceRequirements(range, large, large));
        assertThat(CheckpointRescaleManager.matchesRequestedTarget(pending, transaction)).isTrue();
        assertThat(
                        CheckpointRescaleManager.matchesRequestedTarget(
                                Map.of(
                                        id,
                                        new JustinVertexResourceRequirements(range, small, large)),
                                transaction))
                .isFalse();
        var two = new RunningRescaleExecution("after", 100L, Map.of(id.toString(), 2));
        transaction.setInitialNativeExecutionId("before");
        assertThat(CheckpointRescaleManager.matchesRunningTarget(two, pending, transaction))
                .isFalse();
        assertThat(CheckpointRescaleManager.matchesRunningTarget(two, applied, transaction))
                .isTrue();
        var one = new RunningRescaleExecution("after", 100L, Map.of(id.toString(), 1));
        assertThat(CheckpointRescaleManager.matchesRunningTarget(one, applied, transaction))
                .isFalse();
        transaction.setTargetResourceProfileOverrides(Map.of());
        assertThat(CheckpointRescaleManager.matchesRunningTarget(one, applied, transaction))
                .isTrue();
        transaction.setInitialNativeExecutionId("after");
        assertThat(CheckpointRescaleManager.matchesRunningTarget(one, applied, transaction))
                .isFalse();
    }

    @Test
    void staleHistoryCannotReleaseOrRewriteTheNewExecution() throws Exception {
        flinkService = spy(flinkService);
        var context = spy(createContext());
        @SuppressWarnings("unchecked")
        RestClusterClient<String> rest = mock(RestClusterClient.class);
        doReturn(rest).when(context).getRestClusterClient();
        var observer = new CheckpointRescaleManager(stateStore);
        var tx = new CheckpointRescaleTransaction();
        var id = new JobVertexID();
        tx.setInitialNativeExecutionId("old");
        tx.setTargetParallelismOverrides(Map.of(id.toString(), "2"));
        var small = ResourceProfile.newBuilder().setCpuCores(1).setManagedMemoryMB(32).build();
        var large = ResourceProfile.newBuilder().setCpuCores(1).setManagedMemoryMB(64).build();
        tx.setTargetResourceProfileOverrides(Map.of(id.toString(), large.toString()));
        var range = new JustinVertexResourceRequirements.Parallelism(1, 2);
        var live = new RunningRescaleExecution("current", 1200L, Map.of(id.toString(), 2));
        var mapper = JacksonMapperFactory.createObjectMapper();
        var old =
                new JustinResourceRequirementsBody(
                        new JustinResourceRequirements(
                                Map.of(
                                        id,
                                        new JustinVertexResourceRequirements(
                                                range, small, small))));
        ObjectNode wire = mapper.valueToTree(old);
        wire.set("runningExecution", mapper.valueToTree(live));
        var response = mapper.treeToValue(wire, JustinResourceRequirementsBody.class);
        doReturn(CompletableFuture.completedFuture(response))
                .when(rest)
                .sendRequest(any(JustinResourceRequirementsHeaders.class), any(), any());
        assertThat(observer.runningTargetTimestamp(context, tx, "old")).isEmpty();
        verify(flinkService, never()).scale(any(), any());
        doReturn(true).when(flinkService).scale(any(), any());
        assertThat(observer.runningTargetTimestamp(context, tx, "current")).isEmpty();
        verify(flinkService).scale(any(), any());

        var applied =
                new JustinResourceRequirementsBody(
                        new JustinResourceRequirements(
                                Map.of(
                                        id,
                                        new JustinVertexResourceRequirements(
                                                range, large, large))));
        ObjectNode matched = mapper.valueToTree(applied);
        matched.set("runningExecution", mapper.valueToTree(live));
        doReturn(
                        CompletableFuture.completedFuture(
                                mapper.treeToValue(matched, JustinResourceRequirementsBody.class)))
                .when(rest)
                .sendRequest(any(JustinResourceRequirementsHeaders.class), any(), any());
        assertThat(observer.runningTargetTimestamp(context, tx, "current")).contains(1200L);
    }

    private static CheckpointHistoryWrapper nativeHistory(String execution) {
        var history = new CheckpointHistoryWrapper();
        history.setRescaleCheckpointMode("PERIODIC");
        history.setRescaleExecutionId(execution);
        return history;
    }

    @Test
    void successfulPollMaterializesTargetInTheSameRealization() throws Exception {
        var context = createContext();
        var realizer = new KubernetesScalingRealizer(manager);
        realizer.realizeParallelismOverrides(context, TARGET_PARALLELISM, TARGET_PROFILES);
        realizer.realizeParallelismOverrides(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);
        assertThat(manager.blocksScalingApplication(context)).isTrue();
        assertThat(
                        Configuration.fromMap(deployment.getSpec().getFlinkConfiguration())
                                .get(PipelineOptions.PARALLELISM_OVERRIDES))
                .isEqualTo(PREVIOUS_PARALLELISM);
        realizer.realizeParallelismOverrides(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.APPLYING);
        assertThat(transaction(context).getCompletedCheckpointId()).isNotNull();
        var desired = Configuration.fromMap(deployment.getSpec().getFlinkConfiguration());
        assertThat(desired.get(PipelineOptions.PARALLELISM_OVERRIDES))
                .isEqualTo(TARGET_PARALLELISM);
        assertThat(desired.get(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES))
                .isEqualTo(TARGET_PROFILES);
        assertThat(manager.blocksScalingApplication(context)).isFalse();
    }

    @Test
    void failedPollDoesNotApplyTheTarget() throws Exception {
        var context = createContext();
        var realizer = new KubernetesScalingRealizer(manager);
        realizer.realizeParallelismOverrides(context, TARGET_PARALLELISM, TARGET_PROFILES);
        var triggered = transaction(context);
        triggered.setCheckpointTriggerId("unknown-to-flink");
        stateStore.storeCheckpointRescaleTransaction(context, triggered);
        stateStore.flush(context);
        realizer.realizeParallelismOverrides(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.FAILED);
        assertThat(manager.blocksScalingApplication(context)).isTrue();
        assertThat(transaction(context).isTargetApplied()).isFalse();
        assertThat(
                        Configuration.fromMap(deployment.getSpec().getFlinkConfiguration())
                                .get(PipelineOptions.PARALLELISM_OVERRIDES))
                .isEqualTo(PREVIOUS_PARALLELISM);
    }

    @Test
    void restartFromPersistedReadyStateStillApplies() throws Exception {
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        var ready = transaction(context);
        ready.setCompletedCheckpointId(16L);
        ready.setCheckpointCompletedTimestamp(DECISION_TIME);
        ready.setPhase(Phase.READY_TO_APPLY);
        stateStore.storeCheckpointRescaleTransaction(context, ready);
        stateStore.flush(context);
        stateStore = new KubernetesAutoScalerStateStore(new ConfigMapStore(kubernetesClient));
        manager = new TestingCheckpointRescaleManager(stateStore);
        manager.setClock(Clock.fixed(APPLY_TIME, ZoneOffset.UTC));
        var recovered = createContext();
        new KubernetesScalingRealizer(manager)
                .realizeParallelismOverrides(recovered, TARGET_PARALLELISM, TARGET_PROFILES);
        assertPhase(recovered, Phase.APPLYING);
        assertThat(transaction(recovered).getCompletedCheckpointId()).isEqualTo(16L);
        assertThat(manager.blocksScalingApplication(recovered)).isFalse();
    }

    @Test
    void testCheckpointCompletesBeforeTargetIsApplied() throws Exception {
        var context = createContext();

        assertThat(manager.blocksScalingApplication(context)).isFalse();

        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);
        assertThat(manager.blocksScalingApplication(context)).isTrue();

        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);

        manager.setClock(Clock.fixed(APPLY_TIME, ZoneOffset.UTC));
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        assertPhase(context, Phase.APPLYING);
        assertThat(manager.blocksScalingApplication(context)).isTrue();

        // Reload the recorded apply intent before the realizer has received the target.
        stateStore = new KubernetesAutoScalerStateStore(new ConfigMapStore(kubernetesClient));
        manager = new TestingCheckpointRescaleManager(stateStore);
        manager.setClock(Clock.fixed(APPLY_TIME, ZoneOffset.UTC));
        manager.runningTimestamp = DECISION_TIME.minusSeconds(60).toEpochMilli();
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        var applying = transaction(context);
        assertThat(applying.getPhase()).isEqualTo(Phase.APPLYING);
        assertThat(applying.isTargetApplied()).isTrue();
        assertThat(applying.getCompletedCheckpointId()).isNotNull();
        assertThat(manager.blocksScalingApplication(context)).isTrue();

        new KubernetesScalingRealizer(manager)
                .realizeParallelismOverrides(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.blocksScalingApplication(context)).isFalse();

        applyTargetToObservedSpec(TARGET_PROFILES);
        manager.runningTimestamp = RESTORED_TIME.toEpochMilli();
        manager.setClock(Clock.fixed(RESTORED_TIME, ZoneOffset.UTC));
        var restoredContext = createContext();
        assertThat(manager.prepareScaling(restoredContext, TARGET_PARALLELISM, TARGET_PROFILES))
                .isEmpty();
        assertPhase(restoredContext, Phase.COMPLETED);
        var completed = transaction(restoredContext);
        assertThat(completed.getRestoredRunningTimestamp()).isEqualTo(RESTORED_TIME.toEpochMilli());
        assertThat(completed.getObservedRestartDurationMillis())
                .isEqualTo(Duration.ofSeconds(20).toMillis());
        assertThat(
                        stateStore
                                .getScalingTracking(restoredContext)
                                .getLatestScalingRecordEntry()
                                .orElseThrow()
                                .getValue()
                                .getRestartDuration())
                .isEqualTo(Duration.ofSeconds(20));
        assertThat(manager.blocksNewDecision(restoredContext)).isFalse();
        assertThat(manager.blocksScalingApplication(restoredContext)).isFalse();

        // A fresh Kubernetes reconcile starts from the raw user manifest. Keep it gated until the
        // autoscaler replays its completed target into the in-memory deployment spec.
        var rawDesired = Configuration.fromMap(deployment.getSpec().getFlinkConfiguration());
        rawDesired.set(PipelineOptions.PARALLELISM_OVERRIDES, PREVIOUS_PARALLELISM);
        rawDesired.removeConfig(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES);
        deployment.getSpec().setFlinkConfiguration(rawDesired.toMap());
        assertThat(manager.blocksScalingApplication(restoredContext)).isTrue();

        new KubernetesScalingRealizer(manager)
                .realizeParallelismOverrides(restoredContext, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.blocksScalingApplication(restoredContext)).isFalse();
    }

    @Test
    void testEnablingGatePreservesAlreadyAppliedOverrides() throws Exception {
        var config = deployment.getSpec().getFlinkConfiguration();
        config.remove(PipelineOptions.PARALLELISM_OVERRIDES.key());
        config.remove(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES.key());
        var context = createContext();

        new KubernetesScalingRealizer(manager)
                .realizeParallelismOverrides(context, PREVIOUS_PARALLELISM, PREVIOUS_PROFILES);

        assertThat(Configuration.fromMap(config).get(PipelineOptions.PARALLELISM_OVERRIDES))
                .isEqualTo(PREVIOUS_PARALLELISM);
        assertThat(
                        Configuration.fromMap(config)
                                .get(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES))
                .isEqualTo(PREVIOUS_PROFILES);
        assertThat(stateStore.getCheckpointRescaleTransaction(context)).isEmpty();
    }

    @Test
    void testA4sMemoryOnlyChangeWaitsForCheckpoint() throws Exception {
        deployment
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoScalerOptions.A4S_ENABLED.key(), "true");
        var context = createContext();
        var realizer = new KubernetesScalingRealizer(manager);

        realizer.realizeParallelismOverrides(context, PREVIOUS_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);
        assertThat(
                        Configuration.fromMap(deployment.getSpec().getFlinkConfiguration())
                                .get(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES))
                .isEqualTo(PREVIOUS_PROFILES);
        realizer.realizeParallelismOverrides(context, PREVIOUS_PARALLELISM, TARGET_PROFILES);
        realizer.realizeParallelismOverrides(context, PREVIOUS_PARALLELISM, TARGET_PROFILES);
        assertPhase(context, Phase.APPLYING);
        var applied = Configuration.fromMap(deployment.getSpec().getFlinkConfiguration());
        assertThat(applied.get(PipelineOptions.PARALLELISM_OVERRIDES))
                .isEqualTo(PREVIOUS_PARALLELISM);
        assertThat(applied.get(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES))
                .isEqualTo(TARGET_PROFILES);
    }

    @Test
    void testProducerIsPausedBeforeCheckpointAndResumedAfterRestore() throws Exception {
        enableProducerPause();
        var context = createContext();

        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        var waitingForPause = transaction(context);
        assertThat(waitingForPause.getPhase()).isEqualTo(Phase.WAITING_PRODUCER_PAUSE);
        assertThat(waitingForPause.getTransactionId()).isNotBlank();
        assertThat(waitingForPause.getCheckpointTriggerId()).isNull();

        acknowledge(
                CheckpointRescaleManager.PRODUCER_PAUSE_ACK_ANNOTATION,
                waitingForPause.getTransactionId());
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(context, Phase.WAITING_CHECKPOINT);
        assertThat(transaction(context).getCheckpointTriggerId()).isNull();

        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);
        assertThat(transaction(context).getCheckpointTriggerId()).isNotBlank();

        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);

        manager.setClock(Clock.fixed(APPLY_TIME, ZoneOffset.UTC));
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        applyTargetToObservedSpec(TARGET_PROFILES);
        manager.runningTimestamp = RESTORED_TIME.toEpochMilli();
        manager.setClock(Clock.fixed(RESTORED_TIME, ZoneOffset.UTC));
        var restoredContext = createContext();
        assertThat(manager.prepareScaling(restoredContext, TARGET_PARALLELISM, TARGET_PROFILES))
                .isEmpty();
        assertPhase(restoredContext, Phase.WAITING_PRODUCER_RESUME);
        assertThat(manager.blocksNewDecision(restoredContext)).isTrue();

        var transactionId = transaction(restoredContext).getTransactionId();
        acknowledge(CheckpointRescaleManager.PRODUCER_RESUME_ACK_ANNOTATION, transactionId);
        assertThat(manager.prepareScaling(restoredContext, TARGET_PARALLELISM, TARGET_PROFILES))
                .isEmpty();
        assertPhase(restoredContext, Phase.COMPLETED);
        assertThat(manager.blocksNewDecision(restoredContext)).isFalse();
    }

    @Test
    void testProducerPauseTimeoutFailsBeforeCheckpoint() throws Exception {
        enableProducerPause();
        var context = createContext();

        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        manager.setClock(Clock.fixed(DECISION_TIME.plusSeconds(61), ZoneOffset.UTC));
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);

        var failed = transaction(context);
        assertThat(failed.getPhase()).isEqualTo(Phase.FAILED);
        assertThat(failed.getCheckpointTriggerId()).isNull();
        assertThat(failed.getError()).contains("WAITING_PRODUCER_PAUSE");
    }

    @Test
    void testScalingApplicationIsGatedOutsideApplyAndCompletedPhases() throws Exception {
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        var transaction = transaction(context);

        for (var phase :
                new Phase[] {
                    Phase.WAITING_PRODUCER_PAUSE,
                    Phase.WAITING_CHECKPOINT,
                    Phase.CHECKPOINT_TRIGGERED,
                    Phase.READY_TO_APPLY,
                    Phase.RESTORING,
                    Phase.VERIFYING,
                    Phase.WAITING_PRODUCER_RESUME,
                    Phase.FAILED
                }) {
            transaction.setPhase(phase);
            stateStore.storeCheckpointRescaleTransaction(context, transaction);
            assertThat(manager.blocksScalingApplication(context)).as("phase %s", phase).isTrue();
        }

        transaction.setPhase(Phase.APPLYING);
        stateStore.storeCheckpointRescaleTransaction(context, transaction);
        assertThat(manager.blocksScalingApplication(context)).isTrue();

        new KubernetesScalingRealizer(manager)
                .realizeParallelismOverrides(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.blocksScalingApplication(context)).isFalse();
    }

    @Test
    void testApplyingTargetIsReemittedAfterOperatorRestart() throws Exception {
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);

        manager.setClock(Clock.fixed(APPLY_TIME, ZoneOffset.UTC));
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        assertPhase(context, Phase.APPLYING);

        // Simulate a crash after APPLYING was persisted but before the realizer mutated the spec.
        stateStore = new KubernetesAutoScalerStateStore(new ConfigMapStore(kubernetesClient));
        manager = new TestingCheckpointRescaleManager(stateStore);
        manager.setClock(Clock.fixed(APPLY_TIME.plusSeconds(1), ZoneOffset.UTC));
        manager.runningTimestamp = DECISION_TIME.minusSeconds(60).toEpochMilli();
        var restartedContext = createContext();

        new KubernetesScalingRealizer(manager)
                .realizeParallelismOverrides(
                        restartedContext, Map.of("vertex", "3"), Map.of("vertex", "later-profile"));

        var desired = Configuration.fromMap(deployment.getSpec().getFlinkConfiguration());
        assertThat(desired.get(PipelineOptions.PARALLELISM_OVERRIDES))
                .isEqualTo(TARGET_PARALLELISM);
        assertThat(desired.get(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES))
                .isEqualTo(TARGET_PROFILES);
        assertPhase(restartedContext, Phase.APPLYING);
        assertThat(transaction(restartedContext).getAppliedTimestamp()).isEqualTo(APPLY_TIME);
    }

    @Test
    void testAbortRestoresPreviousOverridesBeforeApply() throws Exception {
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);

        deployment
                .getMetadata()
                .getAnnotations()
                .put(CheckpointRescaleManager.ABORT_NONCE_ANNOTATION, "1");
        assertThat(manager.blocksNewDecision(context)).isTrue();
        assertThat(stateStore.getCheckpointRescaleTransaction(context)).isEmpty();
        assertThat(stateStore.getParallelismOverrides(context)).isEqualTo(PREVIOUS_PARALLELISM);
        assertThat(stateStore.getResourceProfileOverrides(context)).isEqualTo(PREVIOUS_PROFILES);
    }

    @Test
    void testDs2DecisionUsesCheckpointGate() throws Exception {
        deployment
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoScalerOptions.JUSTIN_ENABLED.key(), "false");
        var context = createContext();

        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, Map.of())).isEmpty();
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);
        assertThat(manager.blocksNewDecision(context)).isTrue();
        assertThat(transaction(context).getTargetResourceProfileOverrides()).isEmpty();
    }

    @Test
    void testDs2CheckpointTransactionCompletes() throws Exception {
        deployment
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoScalerOptions.JUSTIN_ENABLED.key(), "false");
        var context = createContext();

        var realizer = new KubernetesScalingRealizer(manager);
        realizer.realizeParallelismOverrides(context, TARGET_PARALLELISM);
        realizer.realizeParallelismOverrides(context, TARGET_PARALLELISM);
        assertPhase(context, Phase.CHECKPOINT_TRIGGERED);

        manager.setClock(Clock.fixed(APPLY_TIME, ZoneOffset.UTC));
        realizer.realizeParallelismOverrides(context, TARGET_PARALLELISM);
        var target = Configuration.fromMap(deployment.getSpec().getFlinkConfiguration());
        assertThat(target.get(PipelineOptions.PARALLELISM_OVERRIDES)).isEqualTo(TARGET_PARALLELISM);
        assertThat(target.get(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES))
                .isEqualTo(PREVIOUS_PROFILES);
        deployment
                .getStatus()
                .getReconciliationStatus()
                .serializeAndSetLastReconciledSpec(deployment.getSpec(), deployment);
        manager.runningTimestamp = RESTORED_TIME.toEpochMilli();
        manager.setClock(Clock.fixed(RESTORED_TIME, ZoneOffset.UTC));
        var restoredContext = createContext();
        realizer.realizeParallelismOverrides(restoredContext, TARGET_PARALLELISM);
        assertPhase(restoredContext, Phase.COMPLETED);
        assertThat(transaction(restoredContext).getObservedRestartDurationMillis())
                .isEqualTo(Duration.ofSeconds(20).toMillis());
    }

    @Test
    void testTimeoutLatchesFailureAndRetryKeepsFrozenTarget() throws Exception {
        var initialTime = Instant.parse("2026-08-05T12:00:00Z");
        manager.setClock(Clock.fixed(initialTime, ZoneOffset.UTC));
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);

        manager.setClock(Clock.fixed(initialTime.plusSeconds(301), ZoneOffset.UTC));
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES)).isEmpty();
        var failed = transaction(context);
        assertThat(failed.getPhase()).isEqualTo(Phase.FAILED);
        assertThat(failed.getTargetParallelismOverrides()).isEqualTo(TARGET_PARALLELISM);
        assertThat(
                        stateStore
                                .getScalingTracking(context)
                                .getLatestScalingRecordEntry()
                                .orElseThrow()
                                .getValue()
                                .getRestartDuration())
                .isNull();

        deployment
                .getMetadata()
                .getAnnotations()
                .put(CheckpointRescaleManager.RETRY_NONCE_ANNOTATION, "1");
        assertThat(manager.blocksNewDecision(context)).isTrue();
        var retrying = transaction(context);
        assertThat(retrying.getPhase()).isEqualTo(Phase.WAITING_CHECKPOINT);
        assertThat(retrying.getTargetParallelismOverrides()).isEqualTo(TARGET_PARALLELISM);
        assertThat(retrying.getError()).isNull();
    }

    @Test
    void testApplyFailureIsDurableAndRetryReusesFrozenTarget() throws Exception {
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES);
        manager.setClock(Clock.fixed(APPLY_TIME, ZoneOffset.UTC));
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, TARGET_PROFILES))
                .isPresent();
        assertPhase(context, Phase.APPLYING);

        manager.handleScalingFailure(
                context,
                new RuntimeException(
                        "REST request failed", new IllegalStateException("requirements rejected")));

        var failed = transaction(context);
        assertThat(failed.getPhase()).isEqualTo(Phase.FAILED);
        assertThat(failed.getError())
                .isEqualTo(
                        "Failed to apply checkpoint rescale target: "
                                + "IllegalStateException: requirements rejected");
        assertThat(failed.getTargetParallelismOverrides()).isEqualTo(TARGET_PARALLELISM);
        assertThat(failed.getTargetResourceProfileOverrides()).isEqualTo(TARGET_PROFILES);
        assertThat(manager.blocksNewDecision(context)).isTrue();
        assertThat(manager.blocksScalingApplication(context)).isTrue();

        // Verify that an operator restart observes the latched failure from the ConfigMap.
        stateStore = new KubernetesAutoScalerStateStore(new ConfigMapStore(kubernetesClient));
        manager = new TestingCheckpointRescaleManager(stateStore);
        var restartedContext = createContext();
        assertPhase(restartedContext, Phase.FAILED);
        assertThat(manager.blocksNewDecision(restartedContext)).isTrue();

        deployment
                .getMetadata()
                .getAnnotations()
                .put(CheckpointRescaleManager.RETRY_NONCE_ANNOTATION, "1");
        assertThat(manager.blocksNewDecision(restartedContext)).isTrue();
        var retrying = transaction(restartedContext);
        assertThat(retrying.getPhase()).isEqualTo(Phase.APPLYING);
        assertThat(manager.blocksScalingApplication(restartedContext)).isTrue();
        assertThat(retrying.getError()).isNull();
        assertThat(retrying.getTargetParallelismOverrides()).isEqualTo(TARGET_PARALLELISM);
        assertThat(retrying.getTargetResourceProfileOverrides()).isEqualTo(TARGET_PROFILES);

        new KubernetesScalingRealizer(manager)
                .realizeParallelismOverrides(restartedContext, TARGET_PARALLELISM, TARGET_PROFILES);
        assertThat(manager.blocksScalingApplication(restartedContext)).isFalse();
    }

    @Test
    void testDs2ApplyFailureLatchesTransaction() throws Exception {
        deployment
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoScalerOptions.JUSTIN_ENABLED.key(), "false");
        var context = createContext();
        manager.prepareScaling(context, TARGET_PARALLELISM, Map.of());
        manager.prepareScaling(context, TARGET_PARALLELISM, Map.of());
        manager.prepareScaling(context, TARGET_PARALLELISM, Map.of());
        manager.setClock(Clock.fixed(APPLY_TIME, ZoneOffset.UTC));
        assertThat(manager.prepareScaling(context, TARGET_PARALLELISM, Map.of())).isPresent();

        manager.handleScalingFailure(context, new IllegalStateException("requirements rejected"));

        var failed = transaction(context);
        assertThat(failed.getPhase()).isEqualTo(Phase.FAILED);
        assertThat(failed.getTargetParallelismOverrides()).isEqualTo(TARGET_PARALLELISM);
        assertThat(failed.getTargetResourceProfileOverrides()).isEmpty();
    }

    private FlinkDeployment createDeployment() {
        var resource = TestUtils.buildApplicationCluster();
        resource.getMetadata().setName("checkpoint-test");
        resource.getMetadata().setAnnotations(new HashMap<>());
        resource.getStatus().getJobStatus().setJobId(new JobID().toHexString());
        resource.getStatus().getJobStatus().setState(JobStatus.RUNNING);

        var observed = Configuration.fromMap(resource.getSpec().getFlinkConfiguration());
        observed.set(PipelineOptions.PARALLELISM_OVERRIDES, PREVIOUS_PARALLELISM);
        observed.set(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES, PREVIOUS_PROFILES);
        resource.getSpec().setFlinkConfiguration(observed.toMap());
        resource.getStatus()
                .getReconciliationStatus()
                .serializeAndSetLastReconciledSpec(resource.getSpec(), resource);

        var desired = Configuration.fromMap(resource.getSpec().getFlinkConfiguration());
        desired.set(AutoScalerOptions.JUSTIN_ENABLED, true);
        desired.set(AutoScalerOptions.CHECKPOINT_RESCALE_ENABLED, true);
        resource.getSpec().setFlinkConfiguration(desired.toMap());
        return resource;
    }

    private KubernetesJobAutoScalerContext createContext() {
        var configManager = new FlinkConfigManager(new Configuration());
        return new FlinkDeploymentContext(
                        deployment,
                        flinkService.getContext(),
                        null,
                        configManager,
                        ignored -> flinkService)
                .getJobAutoScalerContext();
    }

    private void enableProducerPause() {
        deployment
                .getSpec()
                .getFlinkConfiguration()
                .put(AutoScalerOptions.CHECKPOINT_RESCALE_PRODUCER_PAUSE_ENABLED.key(), "true");
    }

    private void acknowledge(String annotation, String transactionId) {
        deployment.getMetadata().getAnnotations().put(annotation, transactionId);
    }

    private void applyTargetToObservedSpec(Map<String, String> resourceProfiles) {
        var target = Configuration.fromMap(deployment.getSpec().getFlinkConfiguration());
        target.set(PipelineOptions.PARALLELISM_OVERRIDES, TARGET_PARALLELISM);
        target.set(KubernetesScalingRealizer.RESOURCE_PROFILE_OVERRIDES, resourceProfiles);
        deployment.getSpec().setFlinkConfiguration(target.toMap());
        deployment
                .getStatus()
                .getReconciliationStatus()
                .serializeAndSetLastReconciledSpec(deployment.getSpec(), deployment);
    }

    private void assertPhase(KubernetesJobAutoScalerContext context, Phase phase) throws Exception {
        assertThat(transaction(context).getPhase()).isEqualTo(phase);
    }

    private CheckpointRescaleTransaction transaction(KubernetesJobAutoScalerContext context)
            throws Exception {
        return stateStore.getCheckpointRescaleTransaction(context).orElseThrow();
    }

    private static class TestingCheckpointRescaleManager extends CheckpointRescaleManager {

        private long runningTimestamp = 100L;
        private IOException initialReadFailure;
        private String liveId;
        private Optional<Long> realized = Optional.empty();

        @Override
        Optional<Long> runningTargetTimestamp(
                KubernetesJobAutoScalerContext context,
                CheckpointRescaleTransaction transaction,
                String execution) {
            return liveId == null || liveId.equals(execution) ? realized : Optional.empty();
        }

        private TestingCheckpointRescaleManager(KubernetesAutoScalerStateStore stateStore) {
            super(stateStore);
        }

        @Override
        long getRunningTimestamp(KubernetesJobAutoScalerContext context) throws IOException {
            if (initialReadFailure != null) {
                throw initialReadFailure;
            }
            return runningTimestamp;
        }
    }
}
