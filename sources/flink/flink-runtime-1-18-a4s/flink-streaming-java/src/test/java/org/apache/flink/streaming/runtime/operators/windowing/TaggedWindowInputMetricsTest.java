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
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.streaming.api.datastream.CoGroupedStreams.TaggedUnion;
import org.apache.flink.streaming.api.datastream.CoGroupedStreams.UnionSerializer;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TaggedWindowInputMetricsTest {
    @Test
    void registersOnlyForOptedInTaggedListState() {
        ExecutionConfig execution = new ExecutionConfig();
        var taggedState =
                new ListStateDescriptor<>(
                        "tagged", new UnionSerializer<>(StringSerializer.INSTANCE, IntSerializer.INSTANCE));
        assertFalse(TaggedWindowInputMetrics.shouldRegister(execution, taggedState));
        Configuration configuration = new Configuration();
        configuration.setString(
                "pipeline.global-job-parameters", "benchmark-window-tagged-input:true");
        execution.configure(configuration, getClass().getClassLoader());
        assertTrue(TaggedWindowInputMetrics.shouldRegister(execution, taggedState));
        assertFalse(
                TaggedWindowInputMetrics.shouldRegister(
                        execution, new ListStateDescriptor<>("ordinary", StringSerializer.INSTANCE)));
        // EvictingWindowOperator passes a null state descriptor to its WindowOperator base.
        assertFalse(TaggedWindowInputMetrics.shouldRegister(execution, null));
    }

    @Test
    void recordsBothEdgesOncePerDeliveryAndDoesNotCarryAcrossAttempts() {
        UnregisteredMetricsGroup metrics = new UnregisteredMetricsGroup();
        TaggedWindowInputMetrics old = TaggedWindowInputMetrics.register(metrics, "old-attempt");
        TaggedUnion<String, Integer> person = TaggedUnion.one("Person");
        old.recordDelivery(person);
        old.recordDelivery(TaggedUnion.two(42));
        old.recordDelivery(person);
        old.recordDelivery("untagged value");

        long earliest = System.currentTimeMillis();
        String[] fields = old.getValue().split(",");
        long latest = System.currentTimeMillis();
        assertEquals(6, fields.length);
        assertEquals("1", fields[0]);
        assertEquals("old-attempt", fields[1]);
        long before = Long.parseLong(fields[2]);
        long afterExclusive = Long.parseLong(fields[3]);
        assertTrue(before >= earliest && afterExclusive <= latest + 1 && before < afterExclusive);
        assertEquals("2", fields[4]);
        assertEquals("1", fields[5]);

        TaggedWindowInputMetrics replacement =
                TaggedWindowInputMetrics.register(metrics, "replacement-attempt");
        String[] replacementFields = replacement.getValue().split(",");
        assertEquals("replacement-attempt", replacementFields[1]);
        assertEquals("0", replacementFields[4]);
        assertEquals("0", replacementFields[5]);
    }
}
