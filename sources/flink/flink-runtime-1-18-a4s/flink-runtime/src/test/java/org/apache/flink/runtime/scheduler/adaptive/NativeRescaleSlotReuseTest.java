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

package org.apache.flink.runtime.scheduler.adaptive;

import org.apache.flink.a4s.core.CheckpointRescaleOptions;
import org.apache.flink.a4s.core.RunningRescaleExecution;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.testutils.ScheduledTask;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ManuallyTriggeredComponentMainThreadExecutor;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.executiongraph.utils.SimpleAckingTaskManagerGateway;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobResourceRequirements;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.justin.JustinResourceRequirements;
import org.apache.flink.runtime.jobmanager.scheduler.NoResourceAvailableException;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.jobmaster.slotpool.DefaultAllocatedSlotPool;
import org.apache.flink.runtime.jobmaster.slotpool.DefaultDeclarativeSlotPool;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.rest.messages.job.justin.JustinResourceRequirementsBody;
import org.apache.flink.runtime.rest.util.RestMapperUtils;
import org.apache.flink.runtime.slots.ResourceRequirement;
import org.apache.flink.runtime.taskexecutor.slot.SlotOffer;
import org.apache.flink.runtime.taskmanager.LocalTaskManagerLocation;
import org.apache.flink.runtime.taskmanager.TaskExecutionState;
import org.apache.flink.runtime.testtasks.NoOpInvokable;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.jobgraph.JobGraphTestUtils.streamingJobGraph;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests restart timing and allocation reuse during native scaling. */
class NativeRescaleSlotReuseTest {

    private static final ResourceProfile ORIGINAL_PROFILE = profileWithManagedMemory(32);
    private static final ResourceProfile CHANGED_PROFILE = profileWithManagedMemory(64);
    private static final Duration PREPARATION_TIMEOUT = Duration.ofMinutes(1);
    private static final Duration RESOURCE_WAIT_TIMEOUT = Duration.ofMinutes(5);

    private final JobVertex vertex = new JobVertex("stateful operator");
    private final SlotOffer originalSlot = newSlot(ORIGINAL_PROFILE);
    private final List<AllocationID> deployed = new ArrayList<>();
    private final List<AllocationID> released = new ArrayList<>();
    private final LocalTaskManagerLocation location = new LocalTaskManagerLocation();
    private final SimpleAckingTaskManagerGateway gateway = new SimpleAckingTaskManagerGateway();
    private final ManuallyTriggeredComponentMainThreadExecutor executor =
            new ManuallyTriggeredComponentMainThreadExecutor(Thread.currentThread());

    private AdaptiveScheduler scheduler;
    private DefaultDeclarativeSlotPool slotPool;

    @BeforeEach
    void startJob() throws Exception {
        vertex.setParallelism(1);
        vertex.setInvokableClass(NoOpInvokable.class);
        final SlotSharingGroup group = new SlotSharingGroup();
        group.setResourceProfile(ORIGINAL_PROFILE);
        vertex.setSlotSharingGroup(group);
        final JobGraph jobGraph = streamingJobGraph(vertex);

        slotPool =
                new DefaultDeclarativeSlotPool(
                        jobGraph.getJobID(),
                        new DefaultAllocatedSlotPool(),
                        ignored -> {},
                        Time.minutes(5),
                        Time.minutes(5));
        scheduler =
                new AdaptiveSchedulerBuilder(jobGraph, executor, executor)
                        .setDeclarativeSlotPool(slotPool)
                        .setFatalErrorHandler(
                                error -> {
                                    throw new AssertionError(error);
                                })
                        .build();
        gateway.setSubmitConsumer(task -> deployed.add(task.getAllocationId()));
        gateway.setFreeSlotFunction(
                (allocation, cause) -> {
                    released.add(allocation);
                    return CompletableFuture.completedFuture(Acknowledge.get());
                });
        gateway.setCancelConsumer(
                attempt ->
                        executor.execute(
                                () ->
                                        scheduler.updateTaskExecutionState(
                                                new TaskExecutionState(
                                                        attempt, ExecutionState.CANCELED))));

        scheduler.startScheduling();
        assertThat(offerSlots(originalSlot)).containsExactly(originalSlot);
        drainImmediateTasks();
        assertThat(deployed).containsExactly(originalSlot.getAllocationId());
        deployed.clear();
    }

    @Test
    void restartsImmediatelyAndKeepsCompatibleAllocationsWhileWaiting() {
        requestResize(ORIGINAL_PROFILE, 2);
        assertThat(scheduler.getState().getJobStatus()).isEqualTo(JobStatus.RESTARTING);
        assertThat(slotPool.getResourceRequirements())
                .containsExactly(ResourceRequirement.create(ORIGINAL_PROFILE, 2));
        drainImmediateTasks();
        assertThat(scheduler.getState()).isInstanceOf(WaitingForResources.class);
        assertThat(offerSlots(newSlot(CHANGED_PROFILE))).isEmpty();
        assertThat(deployed).isEmpty();

        final SlotOffer additionalSlot = newSlot(ORIGINAL_PROFILE);
        assertThat(offerSlots(additionalSlot)).containsExactly(additionalSlot);
        drainImmediateTasks();

        assertThat(deployed)
                .containsExactlyInAnyOrder(
                        originalSlot.getAllocationId(), additionalSlot.getAllocationId());
        assertThat(released).isEmpty();
        assertThat(triggerTimers(PREPARATION_TIMEOUT)).isFalse();
    }

    @Test
    void declaresReplacementProfilesAfterTheRetiringGraphReturnsItsSlots() {
        requestResize(CHANGED_PROFILE, 1);
        assertThat(scheduler.getState().getJobStatus()).isEqualTo(JobStatus.RESTARTING);
        assertThat(released).isEmpty();
        assertThat(slotPool.getResourceRequirements())
                .containsExactly(ResourceRequirement.create(ORIGINAL_PROFILE, 1));

        drainImmediateTasks();
        assertThat(released).containsExactly(originalSlot.getAllocationId());
        assertThat(slotPool.getResourceRequirements())
                .containsExactly(ResourceRequirement.create(CHANGED_PROFILE, 1));
        final SlotOffer replacement = newSlot(CHANGED_PROFILE);
        assertThat(offerSlots(replacement)).containsExactly(replacement);
        drainImmediateTasks();
        assertThat(deployed).containsExactly(replacement.getAllocationId());
    }

    @Test
    void parallelismOnlyUpdatePreservesExistingExplicitSlotProfile() {
        scheduler.updateJobResourceRequirements(
                JobResourceRequirements.newBuilder()
                        .setParallelismForJobVertex(vertex.getID(), 1, 2)
                        .build());
        drainImmediateTasks();
        assertThat(scheduler.getState()).isInstanceOf(WaitingForResources.class);
        assertThat(scheduler.requestJustinResourceRequirements().getResourceProfile(vertex.getID()))
                .isEqualTo(ORIGINAL_PROFILE);

        final SlotOffer additional = newSlot(ORIGINAL_PROFILE);
        assertThat(offerSlots(additional)).containsExactly(additional);
        drainImmediateTasks();
        assertThat(deployed)
                .containsExactlyInAnyOrder(
                        originalSlot.getAllocationId(), additional.getAllocationId());
    }

    @Test
    void waitsForTheLatestTargetWhenAScaleUpIsSuperseded() {
        requestResize(ORIGINAL_PROFILE, 2);
        drainImmediateTasks();
        assertThat(scheduler.getState()).isInstanceOf(WaitingForResources.class);
        requestResize(ORIGINAL_PROFILE, 3);
        assertThat(triggerTimers(PREPARATION_TIMEOUT)).isFalse();

        final SlotOffer second = newSlot(ORIGINAL_PROFILE);
        assertThat(offerSlots(second)).containsExactly(second);
        drainImmediateTasks();
        assertThat(deployed).isEmpty();
        assertThat(scheduler.getState()).isInstanceOf(WaitingForResources.class);

        final SlotOffer third = newSlot(ORIGINAL_PROFILE);
        assertThat(offerSlots(third)).containsExactly(third);
        drainImmediateTasks();
        assertThat(deployed)
                .containsExactlyInAnyOrder(
                        originalSlot.getAllocationId(),
                        second.getAllocationId(),
                        third.getAllocationId());
        assertThat(released).isEmpty();
    }

    @Test
    void releasesRetainedSlotsIfThePendingTargetChangesProfile() {
        requestResize(ORIGINAL_PROFILE, 2);
        drainImmediateTasks();
        assertThat(scheduler.getState()).isInstanceOf(WaitingForResources.class);
        requestResize(CHANGED_PROFILE, 2);
        assertThat(released).containsExactly(originalSlot.getAllocationId());

        final SlotOffer first = newSlot(CHANGED_PROFILE);
        final SlotOffer second = newSlot(CHANGED_PROFILE);
        assertThat(offerSlots(first, second)).containsExactlyInAnyOrder(first, second);
        drainImmediateTasks();
        assertThat(deployed)
                .containsExactlyInAnyOrder(first.getAllocationId(), second.getAllocationId());
    }

    @Test
    void acceptsAWildcardSlotForTheRemainingConcreteRequirement() {
        requestResize(ORIGINAL_PROFILE, 2);
        final SlotOffer wildcard = newSlot(ResourceProfile.ANY);
        assertThat(offerSlots(wildcard)).containsExactly(wildcard);
        drainImmediateTasks();

        assertThat(deployed)
                .containsExactlyInAnyOrder(
                        originalSlot.getAllocationId(), wildcard.getAllocationId());
        assertThat(released).isEmpty();
    }

    @Test
    void releasesIncompatibleAllocationsBeforeWaitingForNewProfiles() {
        requestResize(CHANGED_PROFILE, 2);
        assertThat(scheduler.getState().getJobStatus()).isEqualTo(JobStatus.RESTARTING);
        drainImmediateTasks();
        assertThat(released).containsExactly(originalSlot.getAllocationId());

        final SlotOffer first = newSlot(CHANGED_PROFILE);
        final SlotOffer second = newSlot(CHANGED_PROFILE);
        assertThat(offerSlots(first, second)).containsExactlyInAnyOrder(first, second);
        drainImmediateTasks();

        assertThat(deployed)
                .containsExactlyInAnyOrder(first.getAllocationId(), second.getAllocationId());
    }

    @Test
    void startsTheNormalAllocationDeadlineWithoutAPreparationWait() {
        requestResize(ORIGINAL_PROFILE, 2);
        assertThat(scheduler.getState().getJobStatus()).isEqualTo(JobStatus.RESTARTING);
        drainImmediateTasks();
        assertThat(scheduler.getState()).isInstanceOf(WaitingForResources.class);
        assertThat(triggerTimers(PREPARATION_TIMEOUT)).isFalse();
        assertThat(scheduler.hasSufficientResources()).isFalse();
        assertThat(released).isEmpty();

        assertThat(triggerTimers(RESOURCE_WAIT_TIMEOUT)).isTrue();
        drainImmediateTasks();
        assertThat(scheduler.getState().getJobStatus()).isEqualTo(JobStatus.FAILED);
        assertThat(scheduler.requestJob().getArchivedExecutionGraph().getFailureInfo())
                .isNotNull()
                .satisfies(
                        failure ->
                                assertThat(
                                                failure.getException()
                                                        .deserializeError(
                                                                getClass().getClassLoader()))
                                        .isInstanceOf(NoResourceAvailableException.class));
    }

    @Test
    void persistsNativeScaleTargetsWithTheirResourceProfiles() throws Exception {
        final JobGraph jobGraph = new JobGraph("native rescale");
        final JobVertexID vertexId = new JobVertexID();
        JustinResourceRequirements.writeToJobGraph(
                jobGraph,
                JustinResourceRequirements.newBuilder()
                        .setParallelismForJobVertex(vertexId, 1, 2, CHANGED_PROFILE)
                        .build());
        final JustinResourceRequirements saved =
                JustinResourceRequirements.readFromJobGraph(jobGraph).orElseThrow();
        assertThat(saved.getParallelism(vertexId).getLowerBound()).isEqualTo(1);
        assertThat(saved.getParallelism(vertexId).getUpperBound()).isEqualTo(2);
        assertThat(saved.getResourceProfile(vertexId)).isEqualTo(CHANGED_PROFILE);
    }

    @Test
    void operatorDefaultAppliesOnlyUntilAnExplicitModeIsConfigured() {
        Configuration config = new Configuration();
        assertThat(RescaleCheckpointMode.resolve(config))
                .isEqualTo(RescaleCheckpointMode.IMMEDIATE);
        config.set(CheckpointRescaleOptions.DEFAULT_TO_PERIODIC, true);
        assertThat(RescaleCheckpointMode.resolve(config)).isEqualTo(RescaleCheckpointMode.PERIODIC);
        config.set(CheckpointRescaleOptions.DEFAULT_TO_FRESH, true);
        assertThat(RescaleCheckpointMode.resolve(config)).isEqualTo(RescaleCheckpointMode.FRESH);
        for (RescaleCheckpointMode mode : RescaleCheckpointMode.values()) {
            config.set(RescaleCheckpointMode.OPTION, mode);
            assertThat(RescaleCheckpointMode.resolve(config)).isEqualTo(mode);
        }
    }

    @Test
    void defaultOnANonCheckpointedJobDoesNotWaitForAnImpossibleCheckpoint() throws Exception {
        Configuration config = new Configuration();
        config.set(CheckpointRescaleOptions.DEFAULT_TO_FRESH, true);
        JobVertex v = new JobVertex("stateless");
        v.setInvokableClass(NoOpInvokable.class);
        v.setParallelism(1);
        JobGraph graph = streamingJobGraph(v);
        assertThat(graph.isCheckpointingEnabled()).isFalse();
        AdaptiveScheduler ordinaryJob =
                new AdaptiveSchedulerBuilder(graph, executor, executor)
                        .setJobMasterConfiguration(config)
                        .build();
        ExecutionGraph live = ((Executing) scheduler.getState()).getExecutionGraph();
        assertThat(ordinaryJob.checkpointBeforeRescale(live)).isEmpty();
    }

    @Test
    void liveResourceObservationIdentifiesTheGraphOnlyAfterAllTasksAreRunning() throws Exception {
        ExecutionGraph graph = ((Executing) scheduler.getState()).getExecutionGraph();
        ExecutionVertex runningVertex = graph.getJobVertex(vertex.getID()).getTaskVertices()[0];
        assertThat(AdaptiveScheduler.observeRunningExecution(graph)).isNull();
        ExecutionAttemptID attempt = runningVertex.getCurrentExecutionAttempt().getAttemptId();
        scheduler.updateTaskExecutionState(
                new TaskExecutionState(attempt, ExecutionState.INITIALIZING));
        scheduler.updateTaskExecutionState(new TaskExecutionState(attempt, ExecutionState.RUNNING));
        RunningRescaleExecution execution = AdaptiveScheduler.observeRunningExecution(graph);
        assertThat(execution.getId()).isEqualTo(graph.getExecutionGraphID().toString());
        assertThat(execution.getParallelism()).containsEntry(vertex.getID().toString(), 1);
        assertThat(execution.getRunningSince())
                .isEqualTo(graph.getStatusTimestamp(JobStatus.RUNNING));

        JustinResourceRequirements requirements = scheduler.requestJustinResourceRequirements();
        ObjectMapper mapper = RestMapperUtils.getStrictObjectMapper();
        String ordinary =
                mapper.writeValueAsString(new JustinResourceRequirementsBody(requirements));
        assertThat(ordinary).doesNotContain("runningExecution");
        JustinResourceRequirementsBody withExecution =
                new JustinResourceRequirementsBody(requirements, execution);
        JustinResourceRequirementsBody response =
                mapper.readValue(
                        mapper.writeValueAsBytes(withExecution),
                        JustinResourceRequirementsBody.class);
        assertThat(response.getRunningExecution().getId()).isEqualTo(execution.getId());
        assertThat(response.getRunningExecution().getParallelism())
                .isEqualTo(execution.getParallelism());
        assertThat(response.asJobResourceRequirements().get().getRunningExecution()).isNull();
    }

    @Test
    void retryOfTheSameAcceptedRequestKeepsTheRunningExecution() {
        requestResize(ORIGINAL_PROFILE, 2);
        assertThat(offerSlots(newSlot(ORIGINAL_PROFILE))).hasSize(1);
        drainImmediateTasks();
        final State executing = scheduler.getState();
        assertThat(executing).isInstanceOf(Executing.class);
        requestResize(ORIGINAL_PROFILE, 2);
        drainImmediateTasks();
        assertThat(scheduler.getState()).isSameAs(executing);
        assertThat(released).isEmpty();
    }

    @Test
    void recoveredSchedulerUsesLatestParallelismAndSavedSlotProfiles() throws Exception {
        final JobVertex v = new JobVertex("recovered");
        v.setInvokableClass(NoOpInvokable.class);
        v.setParallelism(1);
        final JobGraph graph = streamingJobGraph(v);

        JustinResourceRequirements.writeToJobGraph(
                graph,
                JustinResourceRequirements.newBuilder()
                        .setParallelismForJobVertex(v.getID(), 1, 2, ORIGINAL_PROFILE)
                        .build());
        JobResourceRequirements.writeToJobGraph(
                graph,
                JobResourceRequirements.newBuilder()
                        .setParallelismForJobVertex(v.getID(), 2, 3)
                        .build());
        assertRecoveredRequest(graph, v.getID(), 2, 3, ORIGINAL_PROFILE);

        JustinResourceRequirements.writeToJobGraph(
                graph,
                JustinResourceRequirements.newBuilder()
                        .setParallelismForJobVertex(v.getID(), 1, 2, CHANGED_PROFILE)
                        .build());
        assertRecoveredRequest(graph, v.getID(), 1, 2, CHANGED_PROFILE);

        v.setMaxParallelism(8);
        JustinResourceRequirements.writeToJobGraph(
                graph,
                JustinResourceRequirements.newBuilder()
                        .setParallelismForJobVertex(v.getID(), -1, -1, CHANGED_PROFILE)
                        .build());
        assertRecoveredRequest(graph, v.getID(), 1, 8, CHANGED_PROFILE);
    }

    @Test
    void recoveredSchedulerReadsLegacyProfileOnlyJobGraph() throws Exception {
        final JobVertex v = new JobVertex("legacy");
        v.setInvokableClass(NoOpInvokable.class);
        v.setParallelism(1);
        final JobGraph graph = streamingJobGraph(v);
        final JustinResourceRequirements saved =
                JustinResourceRequirements.newBuilder()
                        .setParallelismForJobVertex(v.getID(), 1, 2, CHANGED_PROFILE)
                        .build();
        org.apache.flink.util.InstantiationUtil.writeObjectToConfig(
                saved, graph.getJobConfiguration(), "$internal.justin-resource-requirements");
        assertThat(JobResourceRequirements.readFromJobGraph(graph)).isEmpty();
        assertRecoveredRequest(graph, v.getID(), 1, 2, CHANGED_PROFILE);
    }

    private void assertRecoveredRequest(
            JobGraph graph, JobVertexID vertexId, int min, int max, ResourceProfile expected)
            throws Exception {
        AdaptiveScheduler recovered =
                new AdaptiveSchedulerBuilder(graph, executor, executor)
                        .setJobResourceRequirements(
                                JobResourceRequirements.readFromJobGraph(graph).orElse(null))
                        .build();
        JustinResourceRequirements request = recovered.requestJustinResourceRequirements();
        assertThat(request.getParallelism(vertexId).getLowerBound()).isEqualTo(min);
        assertThat(request.getParallelism(vertexId).getUpperBound()).isEqualTo(max);
        assertThat(request.getResourceProfile(vertexId)).isEqualTo(expected);
        assertThat(
                        recovered
                                .requestJobResourceRequirements()
                                .getParallelism(vertexId)
                                .getUpperBound())
                .isEqualTo(max);
    }

    private void requestResize(ResourceProfile profile, int parallelism) {
        scheduler.updateJustinResourceRequirements(
                JustinResourceRequirements.newBuilder()
                        .setParallelismForJobVertex(vertex.getID(), 1, parallelism, profile)
                        .build());
    }

    private Collection<SlotOffer> offerSlots(SlotOffer... offers) {
        return slotPool.offerSlots(Arrays.asList(offers), location, gateway, 0);
    }

    private void drainImmediateTasks() {
        do {
            executor.triggerAll();
        } while (triggerTimers(Duration.ZERO));
    }

    private boolean triggerTimers(Duration delay) {
        final List<ScheduledTask<?>> timers =
                executor.getActiveNonPeriodicScheduledTask().stream()
                        .filter(task -> !task.isDone())
                        .filter(task -> task.getDelay(TimeUnit.MILLISECONDS) == delay.toMillis())
                        .map(task -> (ScheduledTask<?>) task)
                        .collect(Collectors.toList());
        timers.forEach(ScheduledTask::execute);
        return !timers.isEmpty();
    }

    private static SlotOffer newSlot(ResourceProfile profile) {
        return new SlotOffer(new AllocationID(), -1, profile);
    }

    private static ResourceProfile profileWithManagedMemory(int memoryMiB) {
        return ResourceProfile.newBuilder().setCpuCores(1).setManagedMemoryMB(memoryMiB).build();
    }
}
