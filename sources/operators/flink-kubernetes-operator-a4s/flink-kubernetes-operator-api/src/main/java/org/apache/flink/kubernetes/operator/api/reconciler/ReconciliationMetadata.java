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

package org.apache.flink.kubernetes.operator.api.reconciler;

import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Extra metadata to be attached to the reconciled spec. */
@Data
@NoArgsConstructor
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ReconciliationMetadata {

    private String apiVersion;

    private boolean firstDeployment;

    /** The effective A4S policy flag submitted to Flink. Null for older status records. */
    @JsonIgnore private Boolean a4sSingleRescaleEnabled;

    /** The flag configured for the deployment attempt recorded before submission. */
    @JsonIgnore private Boolean pendingA4sSingleRescaleEnabled;

    /** A savepoint nonce has been recorded but its explicit restore is not yet confirmed. */
    @JsonIgnore private boolean pendingSavepointRedeploy;

    /** The recorded session redeploy is still stopping the previous job. */
    @JsonIgnore private boolean pendingSavepointCancellation;

    public ReconciliationMetadata(String apiVersion, boolean firstDeployment) {
        this.apiVersion = apiVersion;
        this.firstDeployment = firstDeployment;
    }

    public static ReconciliationMetadata from(AbstractFlinkResource<?, ?> resource) {

        var firstDeploy =
                resource.getStatus().getReconciliationStatus().isBeforeFirstDeployment()
                        || isFirstDeployment(resource);

        var metadata = new ReconciliationMetadata(resource.getApiVersion(), firstDeploy);
        var previous =
                resource.getStatus()
                        .getReconciliationStatus()
                        .deserializeLastReconciledSpecWithMeta();
        if (previous != null && previous.getMeta() != null) {
            metadata.setA4sSingleRescaleEnabled(previous.getMeta().getA4sSingleRescaleEnabled());
            metadata.setPendingA4sSingleRescaleEnabled(
                    previous.getMeta().getPendingA4sSingleRescaleEnabled());
            metadata.setPendingSavepointRedeploy(previous.getMeta().isPendingSavepointRedeploy());
            metadata.setPendingSavepointCancellation(
                    previous.getMeta().isPendingSavepointCancellation());
        }
        return metadata;
    }

    private static boolean isFirstDeployment(AbstractFlinkResource<?, ?> resource) {
        var reconStatus = resource.getStatus().getReconciliationStatus();
        if (reconStatus.getState() != ReconciliationState.DEPLOYED) {
            return false;
        }
        var reconciled = reconStatus.deserializeLastReconciledSpecWithMeta();
        return reconciled != null
                && reconciled.getMeta() != null
                && reconciled.getMeta().firstDeployment;
    }
}
