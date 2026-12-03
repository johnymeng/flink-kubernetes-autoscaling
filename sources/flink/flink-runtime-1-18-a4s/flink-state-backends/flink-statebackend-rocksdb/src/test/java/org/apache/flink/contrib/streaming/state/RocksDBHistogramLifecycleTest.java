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
 */

package org.apache.flink.contrib.streaming.state;

import org.apache.flink.a4s.core.MissRateCurve;
import org.apache.flink.a4s.core.StackDistanceHistogram;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.metrics.A4SHistogramMetricCodec;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.FlushOptions;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies that a queued histogram update respects the monitor's lifetime. */
class RocksDBHistogramLifecycleTest {

    @Test
    void retiredViewStopsReadingEvenWhileAnotherMonitorUsesTheCache(@TempDir Path directory)
            throws Exception {
        RocksDB.loadLibrary();
        final RocksDBNativeMetricOptions metrics = new RocksDBNativeMetricOptions();
        metrics.enableStackDistanceHistogram();
        final UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();

        try (Options options = new Options().setCreateIfMissing(true);
                RocksDB db = RocksDB.open(options, directory.resolve("db").toString());
                CountingCache cache = new CountingCache();
                RocksDBNativeMetricMonitor retired =
                        new RocksDBNativeMetricMonitor(metrics, metricGroup, db, null, cache);
                RocksDBNativeMetricMonitor active =
                        new RocksDBNativeMetricMonitor(metrics, metricGroup, db, null, cache)) {
            final RocksDBNativeMetricMonitor.RocksDBStackDistanceHistogramView retiredView =
                    retired.new RocksDBStackDistanceHistogramView(cache);
            final RocksDBNativeMetricMonitor.RocksDBStackDistanceHistogramView activeView =
                    active.new RocksDBStackDistanceHistogramView(cache);

            retiredView.update();
            assertEquals(1, cache.reads);
            assertEquals(0, cache.resets);

            retired.close();
            // Keep the cache live so a stale poll is detected without entering freed memory.
            retiredView.update();
            assertEquals(1, cache.reads, "A retired view accessed the cache");
            assertEquals(0, cache.resets, "A retired view reset the cache");

            activeView.update();
            assertEquals(2, cache.reads);
            assertEquals(0, cache.resets, "Polling must preserve native reuse history");
        }
    }

    @Test
    void publishesMeasuredNativeHitsAcrossAnIdlePoll(@TempDir Path directory) throws Exception {
        RocksDB.loadLibrary();
        var metrics = new RocksDBNativeMetricOptions();
        metrics.enableStackDistanceHistogram();
        try (var cache = new LRUCache(1 << 20, 0, false, 0.0, true, 64, 1, 1.0, 64);
                var options =
                        new Options()
                                .setCreateIfMissing(true)
                                .setTableFormatConfig(
                                        new BlockBasedTableConfig().setBlockCache(cache));
                var db = RocksDB.open(options, directory.resolve("db").toString());
                var flushOptions = new FlushOptions().setWaitForFlush(true);
                var monitor =
                        new RocksDBNativeMetricMonitor(
                                metrics, new UnregisteredMetricsGroup(), db, null, cache)) {
            byte[] key = {7};
            db.put(key, new byte[1024]);
            db.flush(flushOptions);
            var view = monitor.new RocksDBStackDistanceHistogramView(cache);
            view.update();
            for (int i = 0; i < 16; i++) {
                db.get(key);
            }
            view.update();
            var active =
                    StackDistanceHistogram.fromMetricString(
                            A4SHistogramMetricCodec.decode(view.getValue()));
            assertFalse(MissRateCurve.fromStackDistanceHistogram(active).getPoints().isEmpty());

            view.update();
            var idle =
                    StackDistanceHistogram.fromMetricString(
                            A4SHistogramMetricCodec.decode(view.getValue()));
            assertArrayEquals(active.getBucketCounts(), idle.getBucketCounts());
            assertEquals(active.getCompleteMisses(), idle.getCompleteMisses());
        }
    }

    @Test
    void sparsePollsKeepRecentSamplesUntilTheirWindowExpires() {
        var window = new QuickMrcHistogramWindow(1, 4096);
        long[] idle = {7, 2};
        assertEquals(0, window.record(seconds(0), idle).getTotalFrequency());

        long[] afterBurst = {10, 0, 4, 5};
        var active = window.record(seconds(5), afterBurst);
        assertArrayEquals(new long[] {3, 0, 4}, active.getBucketCounts());
        assertEquals(3, active.getCompleteMisses());

        for (int second = 10; second <= 60; second += 5) {
            var retained = window.record(seconds(second), afterBurst.clone());
            assertArrayEquals(new long[] {3, 0, 4}, retained.getBucketCounts());
            assertEquals(3, retained.getCompleteMisses());
            assertFalse(MissRateCurve.fromStackDistanceHistogram(retained).getPoints().isEmpty());
        }

        var expired = window.record(seconds(65), afterBurst.clone());
        assertEquals(0, expired.getTotalFrequency());
        assertTrue(MissRateCurve.fromStackDistanceHistogram(expired).getPoints().isEmpty());
    }

    @Test
    void keepsMissOnlyIntervalsAndRebasesWhenCountersReset() {
        var window = new QuickMrcHistogramWindow(1, 4096);
        window.record(seconds(0), new long[] {4, 2, 3});
        var missesOnly = window.record(seconds(5), new long[] {4, 2, 6});
        assertEquals(3, missesOnly.getCompleteMisses());
        assertTrue(MissRateCurve.fromStackDistanceHistogram(missesOnly).getPoints().isEmpty());

        assertEquals(0, window.record(seconds(10), new long[] {2, 7}).getTotalFrequency());
        var afterReset = window.record(seconds(15), new long[] {4, 8});
        assertArrayEquals(new long[] {2}, afterReset.getBucketCounts());
        assertEquals(1, afterReset.getCompleteMisses());

        assertEquals(0, window.record(seconds(80), new long[] {5, 8}).getTotalFrequency());
    }

    private static long seconds(long seconds) {
        return TimeUnit.SECONDS.toNanos(seconds);
    }

    private static final class CountingCache extends LRUCache {
        private int reads;
        private int resets;

        private CountingCache() {
            super(1 << 20, 0, false, 0.0, true, 64, 1, 1.0, 64);
        }

        @Override
        public long[] getStackDistanceHistogram() {
            reads++;
            return super.getStackDistanceHistogram();
        }

        @Override
        public void resetQuickMRCStats() {
            resets++;
            super.resetQuickMRCStats();
        }
    }
}
