/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.a4s.core;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

/** Settings shared by the adaptive scheduler and its Kubernetes operator. */
public final class CheckpointRescaleOptions {
    private CheckpointRescaleOptions() {}

    public static final String MODE_KEY = "jobmanager.adaptive-scheduler.rescale-checkpoint.mode";

    // Public mode overrides take precedence. An older coordinator ignores unknown internal keys.
    public static final ConfigOption<Boolean> DEFAULT_TO_FRESH =
            ConfigOptions.key(
                            "$internal.jobmanager.adaptive-scheduler.rescale-checkpoint.default-fresh")
                    .booleanType()
                    .defaultValue(false);

    // Retain the periodic default when only one side of a previously compatible pair is upgraded.
    public static final ConfigOption<Boolean> DEFAULT_TO_PERIODIC =
            ConfigOptions.key(
                            "$internal.jobmanager.adaptive-scheduler.rescale-checkpoint.default-periodic")
                    .booleanType()
                    .defaultValue(false);
}
