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

package org.apache.flink.runtime.scheduler.adaptive;

import org.apache.flink.a4s.core.CheckpointRescaleOptions;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;

import java.time.Duration;
import java.util.Optional;

/** Selects the recovery point for a pending native adaptive-scheduler rescale. */
public enum RescaleCheckpointMode {
    IMMEDIATE,
    PERIODIC,
    FRESH,
    REUSE_RECENT;

    static final ConfigOption<RescaleCheckpointMode> OPTION =
            ConfigOptions.key(CheckpointRescaleOptions.MODE_KEY)
                    .enumType(RescaleCheckpointMode.class)
                    .defaultValue(IMMEDIATE)
                    .withDescription("Recovery-point policy for an adaptive restart.");

    static RescaleCheckpointMode resolve(Configuration config) {
        Optional<RescaleCheckpointMode> explicitMode = config.getOptional(OPTION);
        if (explicitMode.isPresent()) {
            return explicitMode.get();
        }
        if (config.get(CheckpointRescaleOptions.DEFAULT_TO_FRESH)) {
            return FRESH;
        }
        return config.get(CheckpointRescaleOptions.DEFAULT_TO_PERIODIC) ? PERIODIC : IMMEDIATE;
    }

    static final ConfigOption<Duration> MAX_AGE =
            ConfigOptions.key("jobmanager.adaptive-scheduler.rescale-checkpoint.max-replay-age")
                    .durationType()
                    .defaultValue(Duration.ZERO)
                    .withDescription(
                            "Maximum time since the saved checkpoint started for urgent scale-up in REUSE_RECENT mode.");
}
