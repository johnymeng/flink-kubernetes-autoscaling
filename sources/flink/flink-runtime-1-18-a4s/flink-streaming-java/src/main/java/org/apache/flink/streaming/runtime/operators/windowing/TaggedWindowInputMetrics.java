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

package org.apache.flink.streaming.runtime.operators.windowing;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.datastream.CoGroupedStreams.TaggedUnion;
import org.apache.flink.streaming.api.datastream.CoGroupedStreams.UnionSerializer;

/** Attempt-local witness for both logical inputs of a co-group window. */
final class TaggedWindowInputMetrics implements Gauge<String> {
    private static final String ENABLE_PARAMETER = "benchmark-window-tagged-input";
    private static final String SAMPLE_METRIC = "taggedWindowInputSample";

    private final String attemptId;

    // The task thread is the sole writer. The metrics query thread reads these values.
    private volatile long inputOne;
    private volatile long inputTwo;

    private TaggedWindowInputMetrics(String attemptId) {
        this.attemptId = attemptId;
    }

    static boolean shouldRegister(ExecutionConfig config, StateDescriptor<?, ?> windowState) {
        // Non-evicting co-group windows store TaggedUnion elements directly in this list state.
        return Boolean.parseBoolean(config.getGlobalJobParameters().toMap().get(ENABLE_PARAMETER))
                && windowState instanceof ListStateDescriptor<?>
                && ((ListStateDescriptor<?>) windowState).getElementSerializer()
                        instanceof UnionSerializer<?, ?>;
    }

    static TaggedWindowInputMetrics register(MetricGroup metrics, String attemptId) {
        return metrics.gauge(SAMPLE_METRIC, new TaggedWindowInputMetrics(attemptId));
    }

    void recordDelivery(Object value) {
        if (value instanceof TaggedUnion<?, ?>) {
            TaggedUnion<?, ?> tagged = (TaggedUnion<?, ?>) value;
            if (tagged.isOne()) {
                inputOne++;
            } else if (tagged.isTwo()) {
                inputTwo++;
            }
        }
    }

    @Override
    public String getValue() {
        // The two reads can interleave with processing. Retain the local UTC interval for both.
        long beforeMs = System.currentTimeMillis();
        long one = inputOne;
        long two = inputTwo;
        long afterExclusiveMs = System.currentTimeMillis() + 1;
        return "1," + attemptId + "," + beforeMs + "," + afterExclusiveMs + "," + one + "," + two;
    }
}
