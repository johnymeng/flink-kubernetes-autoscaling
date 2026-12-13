/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.contrib.streaming.state;

import org.apache.flink.a4s.core.StackDistanceHistogram;
import org.apache.flink.a4s.logging.A4SMetricsFlowStep;
import org.apache.flink.annotation.Internal;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.View;
import org.apache.flink.runtime.metrics.MetricNames;

import org.rocksdb.Cache;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.HistogramData;
import org.rocksdb.HistogramType;
import org.rocksdb.LRUCache;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.Statistics;
import org.rocksdb.TickerType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.Closeable;
import java.math.BigInteger;
import java.util.Map;
import java.util.UUID;
import java.util.WeakHashMap;

/**
 * A monitor which pulls {{@link RocksDB}} native metrics and forwards them to Flink's metric group.
 * All metrics are unsigned longs and are reported at the column family level.
 */
@Internal
public class RocksDBNativeMetricMonitor implements Closeable {
    private static final Logger LOG = LoggerFactory.getLogger(RocksDBNativeMetricMonitor.class);

    private final RocksDBNativeMetricOptions options;

    private final MetricGroup metricGroup;

    private final Object lock;

    static final String COLUMN_FAMILY_KEY = "column_family";

    @GuardedBy("lock")
    private RocksDB rocksDB;

    @Nullable
    @GuardedBy("lock")
    private Statistics statistics;

    @GuardedBy("lock")
    private long cacheCounterSequence;

    @GuardedBy("lock")
    private long dbGetTimingSequence;

    @Nullable
    @GuardedBy("lock")
    private LiveStateSizeView liveStateSizeView;

    @Nullable private final LRUCache lruCache;
    private final boolean shardsEnabled;

    // Values indicate whether more than one monitor has used a cache. Once shared,
    // its cumulative histogram cannot be attributed to a single backend.
    @GuardedBy("CACHE_OWNERSHIP")
    private static final Map<LRUCache, Boolean> CACHE_OWNERSHIP = new WeakHashMap<>();

    public RocksDBNativeMetricMonitor(
            @Nonnull RocksDBNativeMetricOptions options,
            @Nonnull MetricGroup metricGroup,
            @Nonnull RocksDB rocksDB,
            @Nullable Statistics statistics,
            @Nullable Cache blockCache) {
        this.options = options;
        this.metricGroup = metricGroup;
        this.rocksDB = rocksDB;
        this.statistics = statistics;
        this.lruCache = (blockCache instanceof LRUCache) ? (LRUCache) blockCache : null;
        this.lock = new Object();
        this.shardsEnabled = lruCache != null && lruCache.getShardsMrcHistogram().length > 0;
        if (lruCache != null) {
            synchronized (CACHE_OWNERSHIP) {
                CACHE_OWNERSHIP.put(lruCache, CACHE_OWNERSHIP.containsKey(lruCache));
            }
        }
        registerStatistics();
        registerDatabaseObservations();
        registerStackDistanceHistogram();
    }

    private boolean isSharedHistogramCache() {
        synchronized (CACHE_OWNERSHIP) {
            return Boolean.TRUE.equals(CACHE_OWNERSHIP.get(lruCache));
        }
    }

    /** Register gauges to pull native metrics for the database. */
    private void registerStatistics() {
        if (statistics != null) {
            for (TickerType tickerType : options.getMonitorTickerTypes()) {
                metricGroup.gauge(
                        String.format("rocksdb.%s", tickerType.name().toLowerCase()),
                        new RocksDBNativeStatisticsMetricView(tickerType));
            }
        }
    }

    private void registerDatabaseObservations() {
        final boolean reportCacheCounters =
                statistics != null
                        && options.getMonitorTickerTypes().contains(TickerType.BLOCK_CACHE_HIT)
                        && options.getMonitorTickerTypes().contains(TickerType.BLOCK_CACHE_MISS);
        final boolean reportLiveState =
                options.getProperties()
                        .contains(RocksDBProperty.EstimateLiveDataSize.getRocksDBProperty());
        final boolean reportGetTiming = statistics != null && options.isDbGetTimingEnabled();
        if (!reportCacheCounters && !reportLiveState && !reportGetTiming) {
            return;
        }
        final String databaseId = UUID.randomUUID().toString();
        if (reportCacheCounters) {
            metricGroup.gauge(
                    MetricNames.A4S_BLOCK_CACHE_COUNTERS, () -> sampleCacheCounters(databaseId));
        }
        if (reportLiveState) {
            liveStateSizeView = new LiveStateSizeView(databaseId);
            metricGroup.gauge(MetricNames.A4S_ROCKSDB_STATE_SIZE, liveStateSizeView);
        }
        if (reportGetTiming) {
            metricGroup.gauge(
                    MetricNames.A4S_ROCKSDB_GET_TIMING, () -> sampleDbGetTiming(databaseId));
        }
    }

    private String sampleCacheCounters(String databaseId) {
        synchronized (lock) {
            if (statistics == null || cacheCounterSequence == Long.MAX_VALUE) {
                return "";
            }
            long hits = statistics.getTickerCount(TickerType.BLOCK_CACHE_HIT);
            long misses = statistics.getTickerCount(TickerType.BLOCK_CACHE_MISS);
            return databaseId + ":" + (++cacheCounterSequence) + ":" + hits + ":" + misses;
        }
    }

    private String sampleDbGetTiming(String databaseId) {
        synchronized (lock) {
            if (statistics == null || dbGetTimingSequence == Long.MAX_VALUE) {
                return "";
            }
            HistogramData histogram = statistics.getHistogramData(HistogramType.DB_GET);
            long micros = histogram.getSum();
            long count = histogram.getCount();
            if (micros < 0
                    || micros > Long.MAX_VALUE / 1_000
                    || count < 0
                    || count == 0 && micros != 0) {
                return "";
            }
            long nanos = micros * 1_000;
            return databaseId + ":" + (++dbGetTimingSequence) + ":" + nanos + ":" + count;
        }
    }

    /** Registers the stack distance histogram metric if enabled. */
    private void registerStackDistanceHistogram() {
        if (options.isStackDistanceHistogramEnabled()) {
            LOG.info(
                    "Registering RocksDB stack distance histogram for {}.",
                    shardsEnabled ? "SHARDS" : "QuickMRC");
            RocksDBStackDistanceHistogramView view =
                    new RocksDBStackDistanceHistogramView(lruCache);
            metricGroup.gauge("rocksdb.stack-distance-histogram", view);
        }
    }

    /**
     * Register gauges to pull native metrics for the column family.
     *
     * @param columnFamilyName group name for the new gauges
     * @param handle native handle to the column family
     */
    void registerColumnFamily(String columnFamilyName, ColumnFamilyHandle handle) {

        boolean columnFamilyAsVariable = options.isColumnFamilyAsVariable();
        MetricGroup group =
                columnFamilyAsVariable
                        ? metricGroup.addGroup(COLUMN_FAMILY_KEY, columnFamilyName)
                        : metricGroup.addGroup(columnFamilyName);

        if (options.isWritePressureEnabled()) {
            group.gauge("rocksdb.a4s-write-pressure", () -> writePressure(handle));
        }

        for (String property : options.getProperties()) {
            RocksDBNativePropertyMetricView gauge =
                    new RocksDBNativePropertyMetricView(handle, property);
            group.gauge(property, gauge);
        }
    }

    // Publish values and their acquisition time in one gauge. A REST cache can retain this
    // string, but it cannot give the cached read a newer native observation timestamp.
    @Nullable
    private String writePressure(ColumnFamilyHandle handle) {
        synchronized (lock) {
            if (rocksDB == null || statistics == null) {
                return null;
            }
            try {
                String files = rocksDB.getProperty(handle, "rocksdb.num-files-at-level0");
                long pending =
                        rocksDB.getLongProperty(handle, "rocksdb.estimate-pending-compaction-bytes");
                long immutable = rocksDB.getLongProperty(handle, "rocksdb.num-immutable-mem-table");
                long delayed = rocksDB.getLongProperty(handle, "rocksdb.actual-delayed-write-rate");
                long stopped = rocksDB.getLongProperty(handle, "rocksdb.is-write-stopped");
                long writes = statistics.getTickerCount(TickerType.BYTES_WRITTEN);
                long stall = statistics.getTickerCount(TickerType.STALL_MICROS);
                return System.currentTimeMillis()
                        + "|" + Long.parseLong(files) + "|" + pending + "|" + immutable
                        + "|" + delayed + "|" + stopped + "|" + writes + "|" + stall;
            } catch (RocksDBException | NumberFormatException e) {
                LOG.debug("Failed to sample RocksDB write pressure", e);
                return null;
            }
        }
    }

    /** Updates the value of metricView if the reference is still valid. */
    private void setProperty(RocksDBNativePropertyMetricView metricView) {
        if (metricView.isClosed()) {
            return;
        }
        try {
            synchronized (lock) {
                if (rocksDB != null) {
                    long value = rocksDB.getLongProperty(metricView.handle, metricView.property);
                    metricView.setValue(value);
                }
            }
        } catch (RocksDBException e) {
            metricView.close();
            LOG.warn("Failed to read native metric {} from RocksDB.", metricView.property, e);
        }
    }

    private void setStatistics(RocksDBNativeStatisticsMetricView metricView) {
        if (metricView.isClosed()) {
            return;
        }
        if (statistics != null) {
            synchronized (lock) {
                metricView.setValue(statistics.getTickerCount(metricView.tickerType));
            }
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            rocksDB = null;
            statistics = null;
            if (liveStateSizeView != null) {
                liveStateSizeView.observation = "";
            }
        }
    }

    abstract static class RocksDBNativeView implements View {
        private boolean closed;

        RocksDBNativeView() {
            this.closed = false;
        }

        void close() {
            closed = true;
        }

        boolean isClosed() {
            return closed;
        }
    }

    /**
     * A gauge which periodically pulls a RocksDB property-based native metric for the specified
     * column family / metric pair.
     *
     * <p><strong>Note</strong>: As the returned property is of type {@code uint64_t} on C++ side
     * the returning value can be negative. Because java does not support unsigned long types, this
     * gauge wraps the result in a {@link BigInteger}.
     */
    class RocksDBNativePropertyMetricView extends RocksDBNativeView implements Gauge<BigInteger> {
        private final String property;

        private final ColumnFamilyHandle handle;

        private BigInteger bigInteger;

        private RocksDBNativePropertyMetricView(
                ColumnFamilyHandle handle, @Nonnull String property) {
            this.handle = handle;
            this.property = property;
            this.bigInteger = BigInteger.ZERO;
        }

        public void setValue(long value) {
            if (value >= 0L) {
                bigInteger = BigInteger.valueOf(value);
            } else {
                int upper = (int) (value >>> 32);
                int lower = (int) value;

                bigInteger =
                        BigInteger.valueOf(Integer.toUnsignedLong(upper))
                                .shiftLeft(32)
                                .add(BigInteger.valueOf(Integer.toUnsignedLong(lower)));
            }
        }

        @Override
        public BigInteger getValue() {
            return bigInteger;
        }

        @Override
        public void update() {
            setProperty(this);
        }
    }

    /**
     * A gauge which periodically pulls a RocksDB statistics-based native metric for the database.
     */
    class RocksDBNativeStatisticsMetricView extends RocksDBNativeView implements Gauge<Long> {
        private final TickerType tickerType;
        private long value;

        private RocksDBNativeStatisticsMetricView(TickerType tickerType) {
            this.tickerType = tickerType;
        }

        @Override
        public Long getValue() {
            return value;
        }

        void setValue(long value) {
            this.value = value;
        }

        @Override
        public void update() {
            setStatistics(this);
        }
    }

    /** A periodically refreshed estimate across the database's column families. */
    private final class LiveStateSizeView implements Gauge<String>, View {
        private final String databaseId;
        private volatile String observation = "";

        @GuardedBy("lock")
        private long sequence;

        private LiveStateSizeView(String databaseId) {
            this.databaseId = databaseId;
        }

        @Override
        public String getValue() {
            return observation;
        }

        @Override
        public void update() {
            synchronized (lock) {
                if (rocksDB == null || sequence == Long.MAX_VALUE) {
                    observation = "";
                    return;
                }
                try {
                    long bytes =
                            rocksDB.getAggregatedLongProperty(
                                    RocksDBProperty.EstimateLiveDataSize.getRocksDBProperty());
                    observation = bytes < 0 ? "" : databaseId + ":" + (++sequence) + ":" + bytes;
                } catch (RocksDBException e) {
                    observation = "";
                    LOG.debug("Unable to observe RocksDB live state size", e);
                }
            }
        }
    }

    /** A stack distance histogram gauge updated by the shared {@link View} update cycle. */
    class RocksDBStackDistanceHistogramView extends RocksDBNativeView implements Gauge<String> {

        @Nullable private final LRUCache viewLruCache;
        private final long bucketSizeScaling;
        private final long cacheItemSizeBytes;
        @Nullable private StackDistanceHistogram latestHistogram;
        private String referenceEpoch = UUID.randomUUID().toString();

        RocksDBStackDistanceHistogramView(@Nullable LRUCache lruCache) {
            this.viewLruCache = lruCache;
            this.bucketSizeScaling = options.getStackDistanceHistogramBucketSizeScaling();
            this.cacheItemSizeBytes = options.getStackDistanceHistogramCacheItemSizeBytes();
            this.latestHistogram =
                    shardsEnabled
                            ? null
                            : new StackDistanceHistogram(
                                    new long[0], 0L, 1, bucketSizeScaling, cacheItemSizeBytes);
        }

        @Override
        public void update() {
            synchronized (lock) {
                // A queued update can outlive the monitor and its native cache handle.
                if (rocksDB == null || isClosed() || (shardsEnabled && isSharedHistogramCache())) {
                    return;
                }
                if (viewLruCache == null) {
                    StackDistanceHistogram emptyHistogram =
                            new StackDistanceHistogram(
                                    new long[0], 0L, 1, bucketSizeScaling, cacheItemSizeBytes);
                    LOG.debug(
                            "A4S [{}]: histogramFingerprint={} numBuckets={} numPartitions={} reason=lru_cache_null",
                            A4SMetricsFlowStep.ROCKSDB_HISTOGRAM_UPDATE_FAILED.name(),
                            emptyHistogram.getHistogramFingerprint(),
                            0,
                            1);
                    latestHistogram = emptyHistogram;
                    return;
                }
                try {
                    if (shardsEnabled) {
                        StackDistanceHistogram histogram =
                                StackDistanceHistogram.fromShardsMrcArray(
                                        viewLruCache.getShardsMrcHistogram());
                        publishHistogram(histogram, histogram.getShards().getTotalRefs());
                        return;
                    }
                    long[] histogramCounts = viewLruCache.getStackDistanceHistogram();
                    viewLruCache.resetQuickMRCStats();
                    if (histogramCounts == null) {
                        StackDistanceHistogram emptyHistogram =
                                new StackDistanceHistogram(
                                        new long[0], 0L, 1, bucketSizeScaling, cacheItemSizeBytes);
                        LOG.warn(
                                "A4S [{}]: histogramFingerprint={} numBuckets={} numPartitions={} reason=histogram_null",
                                A4SMetricsFlowStep.ROCKSDB_HISTOGRAM_UPDATE_FAILED.name(),
                                emptyHistogram.getHistogramFingerprint(),
                                0,
                                1);
                        referenceEpoch = UUID.randomUUID().toString();
                        latestHistogram = emptyHistogram;
                        return;
                    }

                    long completeMisses =
                            histogramCounts.length == 0
                                    ? 0L
                                    : histogramCounts[histogramCounts.length - 1];
                    long[] finiteBucketCounts =
                            histogramCounts.length == 0
                                    ? new long[0]
                                    : java.util.Arrays.copyOf(
                                            histogramCounts, histogramCounts.length - 1);
                    StackDistanceHistogram histogram =
                            new StackDistanceHistogram(
                                    finiteBucketCounts,
                                    completeMisses,
                                    1,
                                    bucketSizeScaling,
                                    cacheItemSizeBytes);
                    long references =
                            isSharedHistogramCache()
                                    ? -1
                                    : viewLruCache.getQuickMRCReferenceCount();
                    publishHistogram(histogram, references);
                    LOG.debug(
                            "A4S [{}]: histogramFingerprint={} numBuckets={} numPartitions={} totalFrequency={}",
                            A4SMetricsFlowStep.ROCKSDB_HISTOGRAM_UPDATED.name(),
                            latestHistogram.getHistogramFingerprint(),
                            latestHistogram.getNumBuckets(),
                            latestHistogram.getNumPartitions(),
                            latestHistogram.getTotalFrequency());
                } catch (RuntimeException e) {
                    referenceEpoch = UUID.randomUUID().toString();
                    StackDistanceHistogram empty =
                            new StackDistanceHistogram(
                                    new long[0], 0L, 1, bucketSizeScaling, cacheItemSizeBytes);
                    LOG.warn(
                            "A4S [{}]: histogramFingerprint={} numBuckets={} numPartitions={} reason=exception message={}",
                            A4SMetricsFlowStep.ROCKSDB_HISTOGRAM_UPDATE_FAILED.name(),
                            empty.getHistogramFingerprint(),
                            0,
                            1,
                            e.getMessage(),
                            e);
                    latestHistogram = shardsEnabled ? null : empty;
                }
            }
        }

        private void publishHistogram(StackDistanceHistogram histogram, long references) {
            Long previous =
                    latestHistogram == null ? null : latestHistogram.getCumulativeReferences();
            if (references < 0 || (previous != null && references < previous)) {
                referenceEpoch = UUID.randomUUID().toString();
            }
            latestHistogram =
                    references < 0
                            ? histogram
                            : histogram.withReferenceCounter(references, referenceEpoch);
        }

        @Override
        public String getValue() {
            StackDistanceHistogram histogram;
            synchronized (lock) {
                if (shardsEnabled
                        && (rocksDB == null
                                || isClosed()
                                || isSharedHistogramCache()
                                || latestHistogram == null)) {
                    return "";
                }
                histogram = latestHistogram;
                if (histogram != null
                        && histogram.getReferenceEpoch() != null
                        && (rocksDB == null || isClosed() || isSharedHistogramCache())) {
                    histogram = histogram.withReferenceCounter(null, null);
                }
            }
            if (histogram == null) {
                histogram =
                        new StackDistanceHistogram(
                                new long[0], 0L, 1, bucketSizeScaling, cacheItemSizeBytes);
            }
            return histogram.toMetricString();
        }
    }
}
