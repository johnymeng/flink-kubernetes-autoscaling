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

import org.apache.flink.api.common.JobID;
import org.apache.flink.autoscaler.a4s.CacheCostSample;
import org.apache.flink.autoscaler.a4s.CompactionPressure;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.SubtaskIndexPathParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricCollectionResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.MetricsFilterParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.SubtaskMetricsHeaders;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** Optional exact per-rank DB counters, scoped to one RocksDB backend per active vertex rank. */
final class RestCompactionMetrics {
    private static final Logger LOG = LoggerFactory.getLogger(RestCompactionMetrics.class);
    private static final long TIMEOUT_MILLIS = 1_500;
    private static final String LOGICAL_WRITE = ".rocksdb_bytes_written";
    private static final String COMPACT_READ = ".rocksdb_compact_read_bytes";
    private static final String COMPACT_WRITE = ".rocksdb_compact_write_bytes";

    private RestCompactionMetrics() {}

    static Map<JobVertexID, CompactionPressure.Snapshot> query(JobAutoScalerContext<?> context,
            Map<JobVertexID, List<CacheCostSample>> nativeSamples, Instant running, Clock clock) {
        var result = new HashMap<JobVertexID, CompactionPressure.Snapshot>();
        try (var client = context.getRestClusterClient()) {
            for (var entry : nativeSamples.entrySet()) {
                var witness = queryVertex(client, context.getJobID(), entry.getKey(), entry.getValue(), running, clock);
                if (witness != null) {
                    result.put(entry.getKey(), witness);
                }
            }
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        } catch (Exception unavailable) {
            LOG.debug("A4S_COMPACTION_SAMPLE_SKIP reason=REST_QUERY_FAILED", unavailable);
        }
        return result;
    }

    private static CompactionPressure.Snapshot queryVertex(RestClusterClient<?> client, JobID job,
            JobVertexID vertex, List<CacheCostSample> nativeSamples, Instant running, Clock clock)
            throws Exception {
        long start = clock.millis();
        var details = RestSourceSupplyMetrics.readDetails(client, job, vertex);
        var listing = readRank(client, job, vertex, 0, List.of());
        CompletableFuture.allOf(details, listing).get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        var tasks = RestSourceSupplyMetrics.taskRoster(details.join(), nativeSamples.size(), start);
        var counters = databaseCounters(listing.join());
        if (counters.isEmpty() || tasks.isEmpty()) {
            return null;
        }

        var values = new ArrayList<CompletableFuture<MetricCollectionResponseBody>>();
        for (var task : tasks) {
            values.add(readRank(client, job, vertex, task.getSubtaskIndex(), counters));
        }
        CompletableFuture.allOf(values.toArray(new CompletableFuture<?>[0])).get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        var finalDetails = RestSourceSupplyMetrics.readDetails(client, job, vertex)
                .get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        long complete = clock.millis();
        var verified = RestSourceSupplyMetrics.taskRoster(finalDetails, nativeSamples.size(), start);
        if (complete < start || complete - start > 3_000 || tasks.size() != verified.size()) {
            return null;
        }
        int ranks = tasks.size();
        var identities = new String[ranks];
        var records = new long[ranks];
        var written = new long[ranks];
        var compactRead = new long[ranks];
        var compactWrite = new long[ranks];
        for (int i = 0; i < ranks; i++) {
            var earlier = tasks.get(i);
            var after = verified.get(i);
            var nativeSample = nativeSamples.get(i);
            String identity = RestSourceSupplyMetrics.identity(vertex, earlier);
            String suffix = "_" + vertex.toHexString() + "_" + i + "_" + earlier.getAttempt();
            if (!identity.equals(RestSourceSupplyMetrics.identity(vertex, after))
                    || nativeSample == null || nativeSample.getAttempt() == null
                    || !nativeSample.getAttempt().endsWith(suffix)
                    || nativeSample.getObservedAtMillis() < earlier.getStartTime()
                    || start - nativeSample.getObservedAtMillis() > 8_000
                    || nativeSample.getObservedAtMillis() > complete || nativeSample.getRecordsIn() < 0) {
                return null;
            }
            var sample = values.get(i).join();
            written[i] = counter(sample, counters.get(0));
            compactRead[i] = counter(sample, counters.get(1));
            compactWrite[i] = counter(sample, counters.get(2));
            if (written[i] < 0 || compactRead[i] < 0 || compactWrite[i] < 0) {
                return null;
            }
            records[i] = nativeSample.getRecordsIn();
            identities[i] = identity + ":" + nativeSample.getAttempt() + ":" + nativeSample.getCacheId()
                    + ":" + nativeSample.getCacheEpoch() + ":" + nativeSample.getCapacityBytes() + ":" + counters.get(0);
        }
        return new CompactionPressure.Snapshot(job.toString(), running.toEpochMilli(), start + (complete - start) / 2,
                complete, identities, records, written, compactRead, compactWrite);
    }

    static List<String> databaseCounters(MetricCollectionResponseBody listing) {
        var names = listing.getMetrics().stream().map(metric -> metric.getId())
                .filter(id -> !id.contains(".column_family.")).collect(Collectors.toList());
        var writes = names.stream().filter(id -> id.endsWith(LOGICAL_WRITE)).collect(Collectors.toList());
        if (writes.size() != 1) {
            return List.of();
        }
        String prefix = writes.get(0).substring(0, writes.get(0).length() - LOGICAL_WRITE.length());
        var keys = List.of(writes.get(0), prefix + COMPACT_READ, prefix + COMPACT_WRITE);
        return keys.stream().allMatch(key -> names.stream().filter(key::equals).count() == 1) ? keys : List.of();
    }

    private static long counter(MetricCollectionResponseBody sample, String name) {
        var matching = sample.getMetrics().stream().filter(metric -> name.equals(metric.getId()))
                .collect(Collectors.toList());
        if (matching.size() != 1 || matching.get(0).getValue() == null) {
            return -1;
        }
        try {
            return Long.parseLong(matching.get(0).getValue());
        } catch (NumberFormatException invalid) {
            return -1;
        }
    }

    private static CompletableFuture<MetricCollectionResponseBody> readRank(RestClusterClient<?> client,
            JobID job, JobVertexID vertex, int rank, List<String> filters) {
        var headers = SubtaskMetricsHeaders.getInstance();
        var parameters = headers.getUnresolvedMessageParameters();
        parameters.jobPathParameter.resolve(job);
        parameters.jobVertexIdPathParameter.resolve(vertex);
        parameters.getPathParameters().stream().filter(SubtaskIndexPathParameter.class::isInstance)
                .map(SubtaskIndexPathParameter.class::cast).findFirst().orElseThrow().resolve(rank);
        if (!filters.isEmpty()) {
            ((MetricsFilterParameter) parameters.getQueryParameters().iterator().next()).resolve(filters);
        }
        return client.sendRequest(headers, parameters, EmptyRequestBody.getInstance());
    }
}
