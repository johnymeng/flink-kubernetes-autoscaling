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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.diff.DiffType;
import org.apache.flink.kubernetes.operator.api.spec.UpgradeMode;
import org.apache.flink.kubernetes.operator.api.status.FlinkSessionJobStatus;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.observer.JobStatusObserver;
import org.apache.flink.kubernetes.operator.observer.sessionjob.FlinkSessionJobObserver;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.service.FlinkService;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;
import org.apache.flink.kubernetes.operator.utils.StatusRecorder;
import org.apache.flink.runtime.client.JobStatusMessage;

import org.junit.jupiter.api.Test;

import java.util.Optional;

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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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
        when(service.getJobStatus(oldConfig, newJobId))
                .thenReturn(
                        Optional.of(
                                new JobStatusMessage(
                                        newJobId, "replacement", JobStatus.FINISHED, 0)));
        assertTrue(observer.confirm(context));
        verify(service).getJobStatus(oldConfig, newJobId);
        assertEquals(ReconciliationState.DEPLOYED, reconciliation.getState());
        assertEquals(Optional.of(true), ReconciliationUtils.getDeployedA4sSingleRescale(job));
    }

    @Test
    @SuppressWarnings("unchecked")
    void interruptedExplicitSavepointRedeployRetriesWithTheRecordedPath() throws Exception {
        var job = TestUtils.buildSessionJob();
        var reconciliation = job.getStatus().getReconciliationStatus();
        var jobStatus = job.getStatus().getJobStatus();
        var oldJobId = new JobID().toHexString();
        var oldConfig = new Configuration();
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
                            assertEquals(UpgradeMode.SAVEPOINT, jobSpec.getUpgradeMode());
                            return newConfig;
                        });
        var oldId = JobID.fromHexString(oldJobId);
        when(service.getJobStatus(oldConfig, oldId))
                .thenReturn(
                        Optional.of(new JobStatusMessage(oldId, "original", JobStatus.RUNNING, 0)));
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
        verify(recorder, never()).patchAndCacheStatus(job, null);
        assertEquals(oldJobId, jobStatus.getJobId());

        jobStatus.setState(JobStatus.CANCELED);
        doThrow(new IllegalStateException("Operator stopped after recording the restore intent"))
                .doNothing()
                .when(recorder)
                .patchAndCacheStatus(job, null);
        assertThrows(
                IllegalStateException.class,
                () -> reconciler.reconcileChange(DiffType.SAVEPOINT_REDEPLOY));
        assertTrue(ReconciliationUtils.hasPendingSavepointRedeploy(job));

        // Reload the desired mode as the operator would after a restart.
        jobSpec.setUpgradeMode(UpgradeMode.STATELESS);
        jobSpec.setInitialSavepointPath("file:///savepoints/another-path-with-the-same-nonce");
        assertTrue(reconciler.reconcileChange(DiffType.IGNORE));
        verify(service)
                .submitJobToSessionCluster(any(), any(), any(), eq(newConfig), eq(savepoint));
        assertFalse(ReconciliationUtils.hasPendingSavepointRedeploy(job));
        assertTrue(reconciliation.isLastReconciledSpecStable());
    }

    @Test
    @SuppressWarnings("unchecked")
    void explicitSavepointRedeployProceedsWhenThePreviousSessionJobIsMissing() throws Exception {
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
        job.getSpec().getJob().setUpgradeMode(UpgradeMode.SAVEPOINT);

        var context = (FlinkResourceContext<FlinkSessionJob>) mock(FlinkResourceContext.class);
        var recorder =
                (StatusRecorder<FlinkSessionJob, FlinkSessionJobStatus>) mock(StatusRecorder.class);
        var events = mock(EventRecorder.class);
        var service = mock(FlinkService.class);
        when(context.getResource()).thenReturn(job);
        when(context.getObserveConfig()).thenReturn(config);
        when(context.getDeployConfig(job.getSpec())).thenReturn(config);
        when(context.getFlinkService()).thenReturn(service);
        when(service.getJobStatus(config, oldJobId)).thenReturn(Optional.empty());

        new FlinkSessionJobObserver(events).observe(context);
        assertEquals(JobStatusObserver.JOB_NOT_FOUND_ERR, job.getStatus().getError());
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
        verify(service, never()).cancelSessionJob(any(), any(), any());
        verify(service).submitJobToSessionCluster(any(), any(), any(), eq(config), eq(savepoint));
        assertTrue(revision.isLastReconciledSpecStable());
    }
}
