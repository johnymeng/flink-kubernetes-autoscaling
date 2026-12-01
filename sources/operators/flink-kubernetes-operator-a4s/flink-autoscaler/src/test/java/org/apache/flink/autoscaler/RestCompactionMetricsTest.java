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

package org.apache.flink.autoscaler;

import org.apache.flink.runtime.rest.messages.job.metrics.Metric;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricCollectionResponseBody;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RestCompactionMetricsTest {
    @Test
    void resolvesOneDatabaseAndExcludesColumnFamilyAliases() {
        String writes = "join.rocksdb_bytes_written";
        String reads = "join.rocksdb_compact_read_bytes";
        String compacts = "join.rocksdb_compact_write_bytes";
        assertEquals(List.of(writes, reads, compacts),
                RestCompactionMetrics.databaseCounters(listing(writes, compacts, reads,
                        "join.column_family.windowContents.rocksdb_bytes_written")));
        assertTrue(RestCompactionMetrics.databaseCounters(listing(writes, compacts)).isEmpty());
        assertTrue(RestCompactionMetrics.databaseCounters(listing(writes, compacts, reads,
                "another_backend.rocksdb_bytes_written")).isEmpty());
        assertTrue(RestCompactionMetrics.databaseCounters(listing(writes, compacts, reads, reads)).isEmpty());
    }

    private static MetricCollectionResponseBody listing(String... ids) {
        return new MetricCollectionResponseBody(Arrays.stream(ids).map(id -> new Metric(id, null))
                .collect(Collectors.toList()));
    }
}
