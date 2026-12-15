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

package org.apache.flink.kubernetes.operator.controller;

import org.apache.flink.autoscaler.config.AutoScalerOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingFlinkService;
import org.apache.flink.kubernetes.operator.api.AbstractFlinkResource;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkSessionJob;
import org.apache.flink.kubernetes.operator.api.spec.FlinkVersion;
import org.apache.flink.kubernetes.operator.api.spec.KubernetesDeploymentMode;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.config.KubernetesOperatorConfigOptions;
import org.apache.flink.kubernetes.operator.observer.AbstractFlinkResourceObserver;
import org.apache.flink.kubernetes.operator.reconciler.ReconciliationUtils;
import org.apache.flink.kubernetes.operator.service.FlinkService;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Resource Context tests. */
public class FlinkResourceContextTest {

    private Context<HasMetadata> josdkCtx;
    private FlinkConfigManager configManager;
    private Function<FlinkResourceContext<?>, FlinkService> serviceFactory;

    @BeforeEach
    void setup() {
        josdkCtx = TestUtils.createContextWithReadyFlinkDeployment();
        configManager = new FlinkConfigManager(new Configuration());
        serviceFactory = ctx -> new TestingFlinkService();
    }

    @ParameterizedTest
    @MethodSource("crTypes")
    void testCreateService(AbstractFlinkResource<?, ?> cr) {
        var counter = new AtomicInteger(0);
        var service = new TestingFlinkService();
        serviceFactory =
                ctx -> {
                    counter.incrementAndGet();
                    return service;
                };

        var ctx = getContext(cr);
        assertTrue(ctx.getFlinkService() == service);
        assertTrue(ctx.getFlinkService() == service);
        assertTrue(ctx.getFlinkService() == service);
        assertEquals(1, counter.get());
    }

    @ParameterizedTest
    @CsvSource({"LEGACY, false", "CORE_EMBEDDED, true", "CORE_REMOTE, true"})
    void conditionalJustinDefaultsToStandaloneA4s(
            AutoScalerOptions.A4sEngine engine, boolean enabled) {
        var deployment = TestUtils.buildApplicationCluster();
        deployment.getSpec().setMode(KubernetesDeploymentMode.NATIVE);
        var config = deployment.getSpec().getFlinkConfiguration();
        config.put(AutoScalerOptions.JUSTIN_ENABLED.key(), "true");
        config.put(AutoScalerOptions.A4S_ENABLED.key(), "true");
        if (engine == AutoScalerOptions.A4sEngine.LEGACY) {
            config.put(AutoScalerOptions.A4S_CONDITIONAL_JUSTIN_ENABLED.key(), "true");
        } else {
            config.put(AutoScalerOptions.A4S_ENGINE.key(), engine.name());
        }

        var effective = getContext(deployment).getJobAutoScalerContext().getConfiguration();
        assertEquals(engine, effective.get(AutoScalerOptions.A4S_ENGINE));
        assertEquals(enabled, effective.get(AutoScalerOptions.A4S_CONDITIONAL_JUSTIN_ENABLED));
    }

    @Test
    void autoscalerUsesTheDeployedSingleRescaleFlag() {
        var deployment = TestUtils.buildApplicationCluster();
        var flag = AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED;
        ReconciliationUtils.updateStatusForSubmittedSpec(
                deployment,
                configManager.getDeployConfig(deployment.getMetadata(), deployment.getSpec()));

        deployment.getSpec().getFlinkConfiguration().put(flag.key(), "true");
        assertEquals(
                false,
                getContext(deployment).getJobAutoScalerContext().getConfiguration().get(flag));

        ReconciliationUtils.updateStatusForSubmittedSpec(
                deployment,
                configManager.getDeployConfig(deployment.getMetadata(), deployment.getSpec()));
        deployment.getSpec().getFlinkConfiguration().remove(flag.key());
        assertEquals(
                true,
                getContext(deployment).getJobAutoScalerContext().getConfiguration().get(flag));
    }

    @Test
    void confirmingASubmittedSessionJobRefreshesTheSameContext() {
        var job = TestUtils.buildSessionJob();
        var flag = AutoScalerOptions.A4S_SINGLE_RESCALE_ENABLED;
        var ctx = new FlinkSessionJobContext(job, josdkCtx, null, configManager, serviceFactory);
        ReconciliationUtils.updateStatusForSubmittedSpec(job, ctx.getDeployConfig(job.getSpec()));

        job.getSpec().setFlinkConfiguration(Map.of(flag.key(), "true"));
        ReconciliationUtils.updateStatusBeforeDeploymentAttempt(
                job, ctx.getDeployConfig(job.getSpec()));
        assertFalse(ctx.getObserveConfig().get(flag));
        assertFalse(ctx.getJobAutoScalerContext().getConfiguration().get(flag));

        var observer =
                new AbstractFlinkResourceObserver<FlinkSessionJob>(null) {
                    @Override
                    protected boolean checkIfAlreadyUpgraded(
                            FlinkResourceContext<FlinkSessionJob> context) {
                        assertFalse(context.getObserveConfig().get(flag));
                        return true;
                    }

                    @Override
                    protected void observeInternal(FlinkResourceContext<FlinkSessionJob> context) {}

                    boolean confirm(FlinkResourceContext<FlinkSessionJob> context) {
                        return isResourceReadyToBeObserved(context);
                    }
                };

        assertTrue(observer.confirm(ctx));
        assertTrue(ctx.getObserveConfig().get(flag));
        assertTrue(ctx.getJobAutoScalerContext().getConfiguration().get(flag));
    }

    @Test
    void confirmingAnApplicationUpgradeRestoresTheScaleStatus() {
        var deployment = TestUtils.buildApplicationCluster();
        var ctx = getContext(deployment);
        var config = ctx.getDeployConfig(deployment.getSpec());
        ReconciliationUtils.updateStatusForSubmittedSpec(deployment, config);
        var previous = deployment.getStatus().getTaskManager();
        assertTrue(previous.getReplicas() > 0);

        ReconciliationUtils.updateStatusBeforeDeploymentAttempt(deployment, config);
        assertEquals(0, deployment.getStatus().getTaskManager().getReplicas());
        ReconciliationUtils.updateLastReconciledSpec(
                deployment, (spec, meta) -> meta.setPendingSavepointRedeploy(true));

        var observer =
                new AbstractFlinkResourceObserver<FlinkDeployment>(null) {
                    @Override
                    protected boolean checkIfAlreadyUpgraded(
                            FlinkResourceContext<FlinkDeployment> context) {
                        return true;
                    }

                    @Override
                    protected void observeInternal(FlinkResourceContext<FlinkDeployment> context) {}

                    boolean confirm(FlinkResourceContext<FlinkDeployment> context) {
                        return isResourceReadyToBeObserved(context);
                    }
                };

        assertTrue(observer.confirm(ctx));
        assertEquals(previous.getReplicas(), deployment.getStatus().getTaskManager().getReplicas());
        assertEquals(
                previous.getLabelSelector(),
                deployment.getStatus().getTaskManager().getLabelSelector());
        assertFalse(ReconciliationUtils.hasPendingSavepointRedeploy(deployment));
        assertTrue(deployment.getStatus().getReconciliationStatus().isLastReconciledSpecStable());
    }

    @Test
    void testOperatorConfigHandling() {
        var counter = new AtomicInteger(0);
        var conf = new Configuration();
        conf.set(
                KubernetesOperatorConfigOptions.OPERATOR_RECONCILE_INTERVAL, Duration.ofMinutes(1));
        conf.set(
                KubernetesOperatorConfigOptions.OPERATOR_OBSERVER_REST_READY_DELAY,
                Duration.ofMinutes(2));

        conf.setString(
                KubernetesOperatorConfigOptions.VERSION_CONF_PREFIX
                        + "v1_17.kubernetes.operator.reconcile.interval",
                "17m");
        conf.setString(
                KubernetesOperatorConfigOptions.VERSION_CONF_PREFIX
                        + "v1_18.kubernetes.operator.reconcile.interval",
                "18m");

        configManager =
                new FlinkConfigManager(conf) {

                    @Override
                    public Configuration getDefaultConfig(
                            String namespace, FlinkVersion flinkVersion) {
                        counter.incrementAndGet();
                        return super.getDefaultConfig(namespace, flinkVersion);
                    }
                };

        var ctx = getContext(TestUtils.buildApplicationCluster(FlinkVersion.v1_18));
        assertEquals(Duration.ofMinutes(18), ctx.getOperatorConfig().getReconcileInterval());
        assertEquals(Duration.ofMinutes(2), ctx.getOperatorConfig().getRestApiReadyDelay());

        assertEquals(1, counter.get());

        ctx = getContext(TestUtils.buildApplicationCluster(FlinkVersion.v1_17));
        assertEquals(Duration.ofMinutes(17), ctx.getOperatorConfig().getReconcileInterval());
        assertEquals(Duration.ofMinutes(2), ctx.getOperatorConfig().getRestApiReadyDelay());

        assertEquals(2, counter.get());
    }

    @Test
    void testObserveConfigHandling() {
        var counter = new AtomicInteger(0);
        var conf = new Configuration();
        configManager =
                new FlinkConfigManager(new Configuration()) {
                    @Override
                    public Configuration getObserveConfig(FlinkDeployment deployment) {
                        counter.incrementAndGet();
                        return conf;
                    }
                };

        var deployCtx = getContext(TestUtils.buildApplicationCluster());
        assertTrue(deployCtx.getObserveConfig() == conf);
        assertTrue(deployCtx.getObserveConfig() == conf);
        assertTrue(deployCtx.getObserveConfig() == conf);
        assertEquals(1, counter.get());

        josdkCtx = TestUtils.createEmptyContext();
        var sessionJobCtx = getContext(TestUtils.buildSessionJob());
        assertNull(sessionJobCtx.getObserveConfig());
        assertEquals(1, counter.get());

        josdkCtx = TestUtils.createContextWithReadyFlinkDeployment();
        sessionJobCtx = getContext(TestUtils.buildSessionJob());
        assertTrue(sessionJobCtx.getObserveConfig() == conf);
        assertTrue(sessionJobCtx.getObserveConfig() == conf);
        assertEquals(2, counter.get());
    }

    FlinkResourceContext getContext(AbstractFlinkResource<?, ?> cr) {
        if (cr instanceof FlinkDeployment) {
            return new FlinkDeploymentContext(
                    (FlinkDeployment) cr, josdkCtx, null, configManager, serviceFactory);
        } else {
            return new FlinkSessionJobContext(
                    (FlinkSessionJob) cr, josdkCtx, null, configManager, serviceFactory);
        }
    }

    private static Stream<AbstractFlinkResource<?, ?>> crTypes() {
        return Stream.of(TestUtils.buildApplicationCluster(), TestUtils.buildSessionJob());
    }
}
