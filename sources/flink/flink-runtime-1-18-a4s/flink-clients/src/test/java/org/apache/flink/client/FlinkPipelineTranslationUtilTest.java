/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.flink.client;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests job configuration forwarding during pipeline translation. */
class FlinkPipelineTranslationUtilTest {

    @Test
    void forwardsExplicitSingleRescaleOverridesAndPreservesAbsence() {
        var flag = TaskManagerOptions.A4S_SINGLE_RESCALE_ENABLED;
        var config = new Configuration();
        var env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.fromElements(1).print();
        var streamGraph = env.getStreamGraph();
        var classLoader = getClass().getClassLoader();

        for (boolean enabled : List.of(true, false)) {
            config.set(flag, enabled);
            var jobGraph =
                    FlinkPipelineTranslationUtil.getJobGraph(classLoader, streamGraph, config, 1);
            assertThat(jobGraph.getJobConfiguration().getOptional(flag)).contains(enabled);
        }

        config.removeConfig(flag);
        var jobGraph =
                FlinkPipelineTranslationUtil.getJobGraph(classLoader, streamGraph, config, 1);
        assertThat(jobGraph.getJobConfiguration().getOptional(flag)).isEmpty();
    }
}
