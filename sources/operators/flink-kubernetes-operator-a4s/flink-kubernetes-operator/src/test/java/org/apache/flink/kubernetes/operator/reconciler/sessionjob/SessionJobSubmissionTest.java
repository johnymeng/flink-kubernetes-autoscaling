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
import org.apache.flink.kubernetes.operator.api.status.FlinkSessionJobStatus;
import org.apache.flink.kubernetes.operator.controller.FlinkResourceContext;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.service.FlinkService;
import org.apache.flink.kubernetes.operator.utils.EventRecorder;
import org.apache.flink.kubernetes.operator.utils.StatusRecorder;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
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
}
