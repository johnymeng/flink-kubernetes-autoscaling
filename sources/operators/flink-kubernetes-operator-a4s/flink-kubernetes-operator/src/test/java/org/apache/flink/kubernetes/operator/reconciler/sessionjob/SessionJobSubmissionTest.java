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

package org.apache.flink.kubernetes.operator.reconciler.sessionjob;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.autoscaler.NoopJobAutoscaler;
import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingFlinkService;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.diff.DiffType;
import org.apache.flink.kubernetes.operator.api.spec.AbstractFlinkSpec;
import org.apache.flink.kubernetes.operator.api.spec.JobState;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.api.status.FlinkSessionJobStatus;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.config.FlinkOperatorConfiguration;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.observer.JobStatusObserver;
import org.apache.flink.kubernetes.operator.observer.sessionjob.FlinkSessionJobObserver;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.service.FlinkService;
import org.apache.flink.kubernetes.operator.service.SuspendMode;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;
import org.apache.flink.kubernetes.operator.utils.StatusRecorder;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;

import io.javaoperatorsdk.operator.api.reconciler.Context;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Checks the status persisted before sending a new session job ID to Flink. */
class SessionJobSubmissionTest {

    @Test
    @SuppressWarnings("unchecked")
    void recoveryPersistsNewJobIdStateAndAppliedPolicyTogether() throws Exception {
        var job = TestUtils.buildSessionJob();
        var oldJobId = new JobID().toHexString();
        var jobStatus = job.getStatus().getJobStatus();
        jobStatus.setJobId(oldJobId);
        jobStatus.setState(JobStatus.CANCELLING);
        ReconciliationUtils.updateStatusForDeployedSpec(job, new Configuration());
        jobStatus.setState(JobStatus.CANCELLING);
        var recoveryConfig =
                new Configuration().set(AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED, true);

        var context = (FlinkResourceContext<FlinkSessionJob>) mock(FlinkResourceContext.class);
        var recorder =
                (StatusRecorder<FlinkSessionJob, FlinkSessionJobStatus>) mock(StatusRecorder.class);
        var service = mock(FlinkService.class);
        when(context.getResource()).thenReturn(job);
        when(context.getFlinkService()).thenReturn(service);
        when(context.getObserveConfig()).thenReturn(recoveryConfig);
        doAnswer(
                        invocation -> {
                            assertNotEquals(oldJobId, jobStatus.getJobId());
                            assertEquals(JobStatus.RECONCILING, jobStatus.getState());
                            assertEquals(
                                    Optional.of(true),
                                    ReconciliationUtils.getDeployedA4sSingleRescale(job));
                            return null;
                        })
                .when(recorder)
                .patchAndCacheStatus(job, null);
        doThrow(new IllegalStateException("Submission response lost"))
                .when(service)
                .submitJobToSessionCluster(any(), any(), any(), any(), isNull());

        var reconciler =
                new SessionJobReconciler(
                        mock(EventRecorder.class), recorder, new NoopJobAutoscaler<>()) {
                    void recover(FlinkResourceContext<FlinkSessionJob> ctx) throws Exception {
                        resubmitJob(ctx, false);
                    }
                };
        assertThrows(IllegalStateException.class, () -> reconciler.recover(context));
        verify(recorder).patchAndCacheStatus(job, null);
        assertEquals(JobStatus.RECONCILING, jobStatus.getState());
    }

    @Test
    @SuppressWarnings("unchecked")
    void terminalPreviousJobCannotConfirmPendingSubmission() throws Exception {
        var job = TestUtils.buildSessionJob();
        var flag = AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED;
        var oldConfig = new Configuration();
        var newConfig = new Configuration().set(flag, true);
        ReconciliationUtils.updateStatusForSubmittedSpec(job, oldConfig);
        job.getSpec().getJob().setUpgradeMode(UpgradeMode.STATELESS);
        var reconciliation = job.getStatus().getReconciliationStatus();
        var oldSpec = reconciliation.deserializeLastReconciledSpec();
        var jobStatus = job.getStatus().getJobStatus();
        var oldJobId = new JobID();
        jobStatus.setJobId(oldJobId.toHexString());
        jobStatus.setState(JobStatus.FINISHED);

        var context = (FlinkResourceContext<FlinkSessionJob>) mock(FlinkResourceContext.class);
        var recorder =
                (StatusRecorder<FlinkSessionJob, FlinkSessionJobStatus>) mock(StatusRecorder.class);
        var service = mock(FlinkService.class);
        when(context.getResource()).thenReturn(job);
        when(context.getObserveConfig()).thenReturn(oldConfig);
        when(context.getFlinkService()).thenReturn(service);
        when(service.cancelSessionJob(any(), any(), any()))
                .thenReturn(FlinkService.CancelResult.completed(null));
        doAnswer(
                        invocation -> {
                            assertNull(jobStatus.getJobId());
                            assertEquals(JobStatus.RECONCILING, jobStatus.getState());
                            assertEquals(ReconciliationState.UPGRADING, reconciliation.getState());
                            assertEquals(
                                    Optional.of(false),
                                    ReconciliationUtils.getDeployedA4sSingleRescale(job));
                            throw new IllegalStateException(
                                    "Operator stopped before assigning the replacement ID");
                        })
                .when(recorder)
                .patchAndCacheStatus(job, null);

        var reconciler =
                new SessionJobReconciler(
                        mock(EventRecorder.class), recorder, new NoopJobAutoscaler<>()) {
                    boolean restart(FlinkResourceContext<FlinkSessionJob> ctx) throws Exception {
                        return reconcileSpecChange(DiffType.UPGRADE, ctx, newConfig, oldSpec);
                    }
                };
        assertThrows(IllegalStateException.class, () -> reconciler.restart(context));
        verify(service).cancelSessionJob(any(), any(), any());

        var observer =
                new FlinkSessionJobObserver(null) {
                    boolean confirm(FlinkResourceContext<FlinkSessionJob> ctx) {
                        return isResourceReadyToBeObserved(ctx);
                    }
                };
        assertFalse(observer.confirm(context));
        assertEquals(ReconciliationState.UPGRADING, reconciliation.getState());
        assertEquals(Optional.of(false), ReconciliationUtils.getDeployedA4sSingleRescale(job));

        var newJobId = new JobID();
        jobStatus.setJobId(newJobId.toHexString());
        when(service.getJobStatusById(oldConfig, newJobId))
                .thenThrow(new TimeoutException("Job details RPC unavailable"))
                .thenReturn(
                        Optional.of(
                                new JobStatusMessage(
                                        newJobId, "replacement", JobStatus.FINISHED, 0)));
        assertThrows(RuntimeException.class, () -> observer.confirm(context));
        assertEquals(ReconciliationState.UPGRADING, reconciliation.getState());
        assertEquals(Optional.of(false), ReconciliationUtils.getDeployedA4sSingleRescale(job));
        assertTrue(observer.confirm(context));
        assertEquals(ReconciliationState.DEPLOYED, reconciliation.getState());
        assertEquals(Optional.of(true), ReconciliationUtils.getDeployedA4sSingleRescale(job));
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "true,true"})
    @SuppressWarnings("unchecked")
    void interruptedExplicitSavepointRedeployRetriesWithTheRecordedPath(
            boolean loseSubmissionReply, boolean submittedJobVisible) throws Exception {
        var job = TestUtils.buildSessionJob();
        var reconciliation = job.getStatus().getReconciliationStatus();
        var jobStatus = job.getStatus().getJobStatus();
        var oldJobId = new JobID().toHexString();
        var oldConfig =
                new Configuration()
                        .set(KubernetesOperatorConfigOptions.SNAPSHOT_RESOURCE_ENABLED, false);
        var newConfig = new Configuration().set(AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED, true);
        var jobSpec = job.getSpec().getJob();
        jobSpec.setUpgradeMode(UpgradeMode.STATELESS);
        jobStatus.setJobId(oldJobId);
        jobStatus.setState(JobStatus.RUNNING);
        ReconciliationUtils.updateStatusForSubmittedSpec(job, oldConfig);

        var savepoint = "file:///savepoints/explicit";
        jobSpec.setSavepointRedeployNonce(1L);
        jobSpec.setInitialSavepointPath(savepoint);
        var context = (FlinkResourceContext<FlinkSessionJob>) mock(FlinkResourceContext.class);
        var recorder =
                (StatusRecorder<FlinkSessionJob, FlinkSessionJobStatus>) mock(StatusRecorder.class);
        var service = mock(FlinkService.class);
        when(context.getResource()).thenReturn(job);
        when(context.getObserveConfig()).thenReturn(oldConfig);
        when(context.getFlinkService()).thenReturn(service);
        when(context.getDeployConfig(any()))
                .thenAnswer(
                        invocation -> {
                            var spec = invocation.getArgument(0, AbstractFlinkSpec.class);
                            assertEquals(UpgradeMode.SAVEPOINT, spec.getJob().getUpgradeMode());
                            assertEquals(1L, spec.getJob().getSavepointRedeployNonce());
                            return newConfig;
                        });
        when(service.cancelSessionJob(any(), any(), any()))
                .thenAnswer(
                        invocation -> {
                            jobStatus.setState(JobStatus.CANCELLING);
                            return FlinkService.CancelResult.pending();
                        });

        var reconciler =
                new SessionJobReconciler(
                        mock(EventRecorder.class), recorder, new NoopJobAutoscaler<>()) {
                    boolean reconcileChange(DiffType diffType) throws Exception {
                        return reconcileSpecChange(
                                diffType,
                                context,
                                oldConfig,
                                reconciliation.deserializeLastReconciledSpec());
                    }
                };
        assertTrue(reconciler.reconcileChange(DiffType.SAVEPOINT_REDEPLOY));
        verify(recorder).patchAndCacheStatus(job, null);
        assertEquals(oldJobId, jobStatus.getJobId());
        assertTrue(ReconciliationUtils.hasPendingSavepointRedeploy(job));
        assertEquals(savepoint, jobStatus.getUpgradeSavepointPath());
        assertTrue(
                reconciliation
                        .deserializeLastReconciledSpecWithMeta()
                        .getMeta()
                        .isPendingSavepointCancellation());

        jobSpec.setSavepointRedeployNonce(null);
        jobSpec.setUpgradeMode(loseSubmissionReply ? UpgradeMode.SAVEPOINT : UpgradeMode.STATELESS);
        jobSpec.setInitialSavepointPath("file:///savepoints/late-edit");
        job.getSpec()
                .getFlinkConfiguration()
                .put(AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED.key(), "false");
        when(context.getOperatorConfig())
                .thenReturn(FlinkOperatorConfiguration.fromConfiguration(oldConfig));
        var original = JobID.fromHexString(oldJobId);
        when(service.getJobStatusById(oldConfig, original))
                .thenReturn(
                        submittedJobVisible
                                ? Optional.of(
                                        new JobStatusMessage(
                                                original, "original", JobStatus.CANCELED, 0))
                                : Optional.empty());
        new FlinkSessionJobObserver(mock(EventRecorder.class)).observe(context);
        if (submittedJobVisible) {
            verify(service).getLastCheckpoint(original, oldConfig);
            assertNull(jobStatus.getUpgradeSavepointPath());
        }
        assertEquals(JobStatus.CANCELED, jobStatus.getState());
        assertEquals(ReconciliationState.UPGRADING, reconciliation.getState());
        assertTrue(ReconciliationUtils.hasPendingSavepointCancellation(job));
        doThrow(new IllegalStateException("Operator stopped after recording the restore intent"))
                .doNothing()
                .when(recorder)
                .patchAndCacheStatus(job, null);
        assertThrows(
                IllegalStateException.class, () -> reconciler.reconcileChange(DiffType.IGNORE));
        assertTrue(ReconciliationUtils.hasPendingSavepointRedeploy(job));

        int submissions = 1;
        if (loseSubmissionReply) {
            when(service.submitJobToSessionCluster(
                            any(), any(), any(), eq(newConfig), eq(savepoint)))
                    .thenThrow(new TimeoutException("Submission may have reached Flink"))
                    .thenAnswer(invocation -> invocation.getArgument(2));
            assertThrows(TimeoutException.class, () -> reconciler.reconcileChange(DiffType.IGNORE));
            var submittedId = JobID.fromHexString(jobStatus.getJobId());
            var observer =
                    new FlinkSessionJobObserver(mock(EventRecorder.class)) {
                        boolean confirm(FlinkResourceContext<FlinkSessionJob> ctx) {
                            return isResourceReadyToBeObserved(ctx);
                        }
                    };
            var submitted = new JobStatusMessage(submittedId, "replacement", JobStatus.CANCELED, 0);
            when(service.getJobStatusById(oldConfig, submittedId))
                    .thenThrow(new TimeoutException("Submission status temporarily unavailable"))
                    .thenReturn(submittedJobVisible ? Optional.of(submitted) : Optional.empty());
            assertThrows(RuntimeException.class, () -> observer.confirm(context));
            assertTrue(ReconciliationUtils.hasPendingSavepointRedeploy(job));
            if (submittedJobVisible) {
                assertTrue(observer.confirm(context));
                assertTrue(
                        new JobStatusObserver<FlinkSessionJob>(mock(EventRecorder.class))
                                .observe(context));
            } else {
                assertFalse(observer.confirm(context));
                assertTrue(reconciler.reconcileChange(DiffType.IGNORE));
                submissions++;
                verify(service, times(2))
                        .submitJobToSessionCluster(
                                any(), any(), eq(submittedId), eq(newConfig), eq(savepoint));
            }
            assertEquals(submittedId.toHexString(), jobStatus.getJobId());
        } else {
            assertTrue(reconciler.reconcileChange(DiffType.IGNORE));
        }
        verify(service, times(submissions))
                .submitJobToSessionCluster(any(), any(), any(), eq(newConfig), eq(savepoint));
        assertFalse(ReconciliationUtils.hasPendingSavepointRedeploy(job));
        assertEquals(
                1L,
                reconciliation
                        .deserializeLastReconciledSpec()
                        .getJob()
                        .getSavepointRedeployNonce());
        assertEquals(Optional.of(true), ReconciliationUtils.getDeployedA4sSingleRescale(job));
        if (loseSubmissionReply && submittedJobVisible) {
            assertEquals(JobStatus.CANCELED, jobStatus.getState());
            assertEquals(
                    JobState.SUSPENDED,
                    reconciliation.deserializeLastReconciledSpec().getJob().getState());
        } else {
            assertTrue(reconciliation.isLastReconciledSpecStable());
        }
        assertEquals(savepoint, jobStatus.getUpgradeSavepointPath());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    void explicitSavepointRedeployWaitsForTheTargetedCancellation(boolean jobExists)
            throws Exception {
        var job = TestUtils.buildSessionJob();
        var revision = job.getStatus().getReconciliationStatus();
        var config = new Configuration();
        ReconciliationUtils.updateStatusForSubmittedSpec(job, config);
        var oldJobId = new JobID();
        job.getStatus().getJobStatus().setJobId(oldJobId.toHexString());
        job.getStatus().getJobStatus().setState(JobStatus.CANCELLING);

        var savepoint = "file:///savepoints/replacement";
        job.getSpec().getJob().setInitialSavepointPath(savepoint);
        job.getSpec().getJob().setSavepointRedeployNonce(1L);
        // A partial job overview marks the stateless job spec SUSPENDED. The old ID is retained.
        job.getSpec()
                .getJob()
                .setUpgradeMode(jobExists ? UpgradeMode.STATELESS : UpgradeMode.SAVEPOINT);

        var context = (FlinkResourceContext<FlinkSessionJob>) mock(FlinkResourceContext.class);
        var recorder =
                (StatusRecorder<FlinkSessionJob, FlinkSessionJobStatus>) mock(StatusRecorder.class);
        var events = mock(EventRecorder.class);
        var service = mock(FlinkService.class);
        var client = (RestClusterClient<String>) mock(RestClusterClient.class);
        var cancellation =
                new TestingFlinkService() {
                    @Override
                    public RestClusterClient<String> getClusterClient(Configuration ignored) {
                        return client;
                    }
                };
        when(context.getResource()).thenReturn(job);
        when(context.getObserveConfig()).thenReturn(config);
        when(context.getDeployConfig(any())).thenReturn(config);
        when(context.getFlinkService()).thenReturn(service);
        when(service.getJobStatusById(config, oldJobId)).thenReturn(Optional.empty());
        when(client.cancel(oldJobId))
                .thenReturn(
                        jobExists
                                ? CompletableFuture.completedFuture(Acknowledge.get())
                                : CompletableFuture.failedFuture(
                                        new FlinkJobNotFoundException(oldJobId)));
        when(service.cancelSessionJob(any(), any(), any()))
                .thenAnswer(
                        invocation ->
                                cancellation.cancelSessionJob(
                                        job, invocation.getArgument(1), config));

        var observer = new JobStatusObserver<FlinkSessionJob>(events);
        if (jobExists) {
            // A previous operator may have persisted a suspended spec from an incomplete overview.
            ReconciliationUtils.updateLastReconciledSpec(
                    job, (spec, meta) -> spec.getJob().setState(JobState.SUSPENDED));
            job.getStatus().getJobStatus().setState(JobStatus.RECONCILING);
        } else {
            observer.observe(context);
            assertEquals(JobStatusObserver.JOB_NOT_FOUND_ERR, job.getStatus().getError());
        }
        assertEquals(JobStatus.RECONCILING, job.getStatus().getJobStatus().getState());

        var reconciler =
                new SessionJobReconciler(events, recorder, new NoopJobAutoscaler<>()) {
                    boolean redeploy() throws Exception {
                        return reconcileSpecChange(
                                DiffType.SAVEPOINT_REDEPLOY,
                                context,
                                config,
                                revision.deserializeLastReconciledSpec());
                    }
                };
        assertTrue(reconciler.redeploy());
        verify(client).cancel(oldJobId);

        if (jobExists) {
            verify(service, never()).submitJobToSessionCluster(any(), any(), any(), any(), any());
            assertEquals(oldJobId.toHexString(), job.getStatus().getJobStatus().getJobId());
            assertEquals(JobStatus.CANCELLING, job.getStatus().getJobStatus().getState());

            when(service.getJobStatusById(config, oldJobId))
                    .thenReturn(
                            Optional.of(
                                    new JobStatusMessage(
                                            oldJobId, "original", JobStatus.CANCELED, 0)));
            observer.observe(context);
            assertEquals(JobStatus.CANCELED, job.getStatus().getJobStatus().getState());
            assertTrue(reconciler.redeploy());
        }

        verify(service).submitJobToSessionCluster(any(), any(), any(), eq(config), eq(savepoint));
        assertTrue(revision.isLastReconciledSpecStable());
    }

    @ParameterizedTest
    @CsvSource({"true,false", "false,false", "true,true", "false,true"})
    @SuppressWarnings("unchecked")
    void deletionCancelsTheRetainedJobDuringAnExplicitRedeploy(
            boolean originalJob, boolean savepointOnDeletion) throws Exception {
        var job = TestUtils.buildSessionJob();
        var config =
                new Configuration()
                        .set(
                                KubernetesOperatorConfigOptions.SAVEPOINT_ON_DELETION,
                                savepointOnDeletion);
        ReconciliationUtils.updateStatusForSubmittedSpec(job, config);
        ReconciliationUtils.recordSessionSavepointRedeployIntent(job, config, Clock.systemUTC());
        ReconciliationUtils.updateLastReconciledSpec(
                job, (spec, meta) -> meta.setPendingSavepointCancellation(originalJob));
        var jobStatus = job.getStatus().getJobStatus();
        jobStatus.setJobId(new JobID().toHexString());
        jobStatus.setState(originalJob ? JobStatus.RUNNING : JobStatus.RECONCILING);

        var context = (FlinkResourceContext<FlinkSessionJob>) mock(FlinkResourceContext.class);
        var josdk = (Context<FlinkSessionJob>) mock(Context.class);
        var service = mock(FlinkService.class);
        var recorder =
                (StatusRecorder<FlinkSessionJob, FlinkSessionJobStatus>) mock(StatusRecorder.class);
        when(context.getResource()).thenReturn(job);
        doReturn(josdk).when(context).getJosdkContext();
        when(context.getFlinkService()).thenReturn(service);
        when(context.getObserveConfig()).thenReturn(config);
        when(context.getOperatorConfig())
                .thenReturn(FlinkOperatorConfiguration.fromConfiguration(config));
        when(josdk.getSecondaryResource(FlinkDeployment.class))
                .thenReturn(Optional.of(TestUtils.buildSessionCluster()));
        when(service.cancelSessionJob(eq(job), any(), eq(config)))
                .thenReturn(FlinkService.CancelResult.pending());

        var id = JobID.fromHexString(jobStatus.getJobId());
        when(service.getJobStatusById(config, id))
                .thenReturn(
                        originalJob
                                ? Optional.of(
                                        new JobStatusMessage(id, "original", JobStatus.RUNNING, 0))
                                : Optional.empty());
        var reconciler =
                new SessionJobReconciler(
                        mock(EventRecorder.class), recorder, new NoopJobAutoscaler<>());
        var cleanup = reconciler.cleanupInternal(context);
        if (savepointOnDeletion && !originalJob) {
            assertTrue(cleanup.isRemoveFinalizer());
            verify(service, never()).cancelSessionJob(eq(job), any(), eq(config));
        } else {
            assertFalse(cleanup.isRemoveFinalizer());
            var mode = savepointOnDeletion ? SuspendMode.SAVEPOINT : SuspendMode.STATELESS;
            verify(service).cancelSessionJob(eq(job), eq(mode), eq(config));
        }
    }
}
