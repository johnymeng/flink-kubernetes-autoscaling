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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.contrib.streaming.state.RocksDBMemoryControllerUtils.ShardsMrcSettings;
import org.apache.flink.contrib.streaming.state.RocksDBOptions.A4SMrcEstimator;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.io.Serializable;

import static org.apache.flink.util.Preconditions.checkArgument;

/** The settings regarding RocksDBs memory usage. */
public final class RocksDBMemoryConfiguration implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Flag whether to use the managed memory budget for RocksDB. Null is not set. */
    @Nullable private Boolean useManagedMemory;

    /** The total memory for all RocksDB instances at this slot. Null is not set. */
    @Nullable private MemorySize fixedMemoryPerSlot;

    /**
     * The maximum fraction of the total shared memory consumed by the write buffers. Null if not
     * set.
     */
    @Nullable private Double writeBufferRatio;

    /**
     * The high priority pool ratio in the shared cache, used for index & filter blocks. Null if not
     * set.
     */
    @Nullable private Double highPriorityPoolRatio;

    /** The number of shard bits for the shared RocksDB LRU cache. Null if not set. */
    @Nullable private Integer lruCacheNumShardBits;

    /** Flag whether to use partition index/filters. Null if not set. */
    @Nullable private Boolean usePartitionedIndexFilters;

    /** Whether QuickMRC is enabled for shared RocksDB cache. Null if not set. */
    @Nullable private Boolean quickMrcEnabled;

    /** QuickMRC max bucket size. Null if not set. */
    @Nullable private Integer quickMrcMaxBucketSize;

    /** QuickMRC ghost cache multiplier. Null if not set. */
    @Nullable private Integer quickMrcGhostCacheMultiplier;

    /** QuickMRC sampling rate. Null if not set. */
    @Nullable private Double quickMrcSamplingRate;

    /** QuickMRC histogram bin size. Null if not set. */
    @Nullable private Integer quickMrcHistogramBinSize;

    /** A4S MRC estimator of the shared cache. Null if not set. */
    @Nullable private A4SMrcEstimator mrcEstimator;

    /** SHARDS estimator settings. Null if not set. */
    @Nullable private ShardsMrcSettings shardsMrcSettings;

    // ------------------------------------------------------------------------

    /**
     * Configures RocksDB to use the managed memory of a slot. See {@link
     * RocksDBOptions#USE_MANAGED_MEMORY} for details.
     */
    public void setUseManagedMemory(boolean useManagedMemory) {
        this.useManagedMemory = useManagedMemory;
    }

    /**
     * Configures RocksDB to use a fixed amount of memory shared between all instances (operators)
     * in a slot. See {@link RocksDBOptions#FIX_PER_SLOT_MEMORY_SIZE} for details.
     */
    public void setFixedMemoryPerSlot(MemorySize fixedMemoryPerSlot) {
        checkArgument(
                fixedMemoryPerSlot == null || fixedMemoryPerSlot.getBytes() > 0,
                "Total memory per slot must be > 0");

        this.fixedMemoryPerSlot = fixedMemoryPerSlot;
    }

    /**
     * Configures RocksDB to use a fixed amount of memory shared between all instances (operators)
     * in a slot. See {@link #setFixedMemoryPerSlot(MemorySize)} for details.
     */
    public void setFixedMemoryPerSlot(String totalMemoryPerSlotStr) {
        setFixedMemoryPerSlot(MemorySize.parse(totalMemoryPerSlotStr));
    }

    /**
     * Sets the fraction of the total memory to be used for write buffers. This only has an effect
     * is either {@link #setUseManagedMemory(boolean)} or {@link #setFixedMemoryPerSlot(MemorySize)}
     * are set.
     *
     * <p>See {@link RocksDBOptions#WRITE_BUFFER_RATIO} for details.
     */
    public void setWriteBufferRatio(double writeBufferRatio) {
        Preconditions.checkArgument(
                writeBufferRatio > 0 && writeBufferRatio < 1.0,
                "Write Buffer ratio %s must be in (0, 1)",
                writeBufferRatio);
        this.writeBufferRatio = writeBufferRatio;
    }

    /**
     * Sets the fraction of the total memory to be used for high priority blocks like indexes,
     * dictionaries, etc. This only has an effect is either {@link #setUseManagedMemory(boolean)} or
     * {@link #setFixedMemoryPerSlot(MemorySize)} are set.
     *
     * <p>See {@link RocksDBOptions#HIGH_PRIORITY_POOL_RATIO} for details.
     */
    public void setHighPriorityPoolRatio(double highPriorityPoolRatio) {
        Preconditions.checkArgument(
                highPriorityPoolRatio > 0 && highPriorityPoolRatio < 1.0,
                "High priority pool ratio %s must be in (0, 1)",
                highPriorityPoolRatio);
        this.highPriorityPoolRatio = highPriorityPoolRatio;
    }

    /**
     * Sets the number of shard bits for RocksDB's shared LRU cache.
     *
     * <p>See {@link RocksDBOptions#LRU_CACHE_NUM_SHARD_BITS} for details.
     */
    public void setLruCacheNumShardBits(int lruCacheNumShardBits) {
        Preconditions.checkArgument(
                lruCacheNumShardBits >= -1,
                "LRU cache num shard bits %s must be >= -1",
                lruCacheNumShardBits);
        this.lruCacheNumShardBits = lruCacheNumShardBits;
    }

    /**
     * Gets whether the state backend is configured to use the managed memory of a slot for RocksDB.
     * See {@link RocksDBOptions#USE_MANAGED_MEMORY} for details.
     */
    public boolean isUsingManagedMemory() {
        return useManagedMemory != null
                ? useManagedMemory
                : RocksDBOptions.USE_MANAGED_MEMORY.defaultValue();
    }

    /**
     * Gets whether the state backend is configured to use a fixed amount of memory shared between
     * all RocksDB instances (in all tasks and operators) of a slot. See {@link
     * RocksDBOptions#FIX_PER_SLOT_MEMORY_SIZE} for details.
     */
    public boolean isUsingFixedMemoryPerSlot() {
        return fixedMemoryPerSlot != null;
    }

    /**
     * Gets the fixed amount of memory to be shared between all RocksDB instances (in all tasks and
     * operators) of a slot. Null is not configured. See {@link RocksDBOptions#USE_MANAGED_MEMORY}
     * for details.
     */
    @Nullable
    public MemorySize getFixedMemoryPerSlot() {
        return fixedMemoryPerSlot;
    }

    /**
     * Gets the fraction of the total memory to be used for write buffers. This only has an effect
     * is either {@link #setUseManagedMemory(boolean)} or {@link #setFixedMemoryPerSlot(MemorySize)}
     * are set.
     *
     * <p>See {@link RocksDBOptions#WRITE_BUFFER_RATIO} for details.
     */
    public double getWriteBufferRatio() {
        return writeBufferRatio != null
                ? writeBufferRatio
                : RocksDBOptions.WRITE_BUFFER_RATIO.defaultValue();
    }

    /**
     * Gets the fraction of the total memory to be used for high priority blocks like indexes,
     * dictionaries, etc. This only has an effect is either {@link #setUseManagedMemory(boolean)} or
     * {@link #setFixedMemoryPerSlot(MemorySize)} are set.
     *
     * <p>See {@link RocksDBOptions#HIGH_PRIORITY_POOL_RATIO} for details.
     */
    public double getHighPriorityPoolRatio() {
        return highPriorityPoolRatio != null
                ? highPriorityPoolRatio
                : RocksDBOptions.HIGH_PRIORITY_POOL_RATIO.defaultValue();
    }

    /**
     * Gets the number of shard bits for RocksDB's shared LRU cache.
     *
     * <p>See {@link RocksDBOptions#LRU_CACHE_NUM_SHARD_BITS} for details.
     */
    public int getLruCacheNumShardBits() {
        return lruCacheNumShardBits != null
                ? lruCacheNumShardBits
                : RocksDBOptions.LRU_CACHE_NUM_SHARD_BITS.defaultValue();
    }

    /**
     * Gets whether the state backend is configured to use partitioned index/filters for RocksDB.
     *
     * <p>See {@link RocksDBOptions#USE_PARTITIONED_INDEX_FILTERS} for details.
     */
    public Boolean isUsingPartitionedIndexFilters() {
        return usePartitionedIndexFilters != null
                ? usePartitionedIndexFilters
                : RocksDBOptions.USE_PARTITIONED_INDEX_FILTERS.defaultValue();
    }

    /** QuickMRC runs only if it is the selected estimator; otherwise its cache hook is off. */
    public boolean isQuickMrcEnabled() {
        return getMrcEstimator() == A4SMrcEstimator.QUICKMRC
                && (quickMrcEnabled != null
                        ? quickMrcEnabled
                        : RocksDBOptions.A4S_QUICK_MRC_ENABLED.defaultValue());
    }

    public A4SMrcEstimator getMrcEstimator() {
        return mrcEstimator != null
                ? mrcEstimator
                : RocksDBOptions.A4S_MRC_ESTIMATOR.defaultValue();
    }

    /** Gets the SHARDS settings, or null if SHARDS is not the selected estimator. */
    @Nullable
    public ShardsMrcSettings getShardsMrcSettings() {
        if (getMrcEstimator() != A4SMrcEstimator.SHARDS) {
            return null;
        }
        return shardsMrcSettings != null
                ? shardsMrcSettings
                : ShardsMrcSettings.fromConfig(new Configuration());
    }

    public int getQuickMrcMaxBucketSize() {
        return quickMrcMaxBucketSize != null
                ? quickMrcMaxBucketSize
                : RocksDBOptions.A4S_QUICK_MRC_MAX_BUCKET_SIZE.defaultValue();
    }

    public int getQuickMrcGhostCacheMultiplier() {
        return quickMrcGhostCacheMultiplier != null
                ? quickMrcGhostCacheMultiplier
                : RocksDBOptions.A4S_QUICK_MRC_GHOST_CACHE_MULTIPLIER.defaultValue();
    }

    public double getQuickMrcSamplingRate() {
        return quickMrcSamplingRate != null
                ? quickMrcSamplingRate
                : RocksDBOptions.A4S_QUICK_MRC_SAMPLING_RATE.defaultValue();
    }

    public int getQuickMrcHistogramBinSize() {
        return quickMrcHistogramBinSize != null
                ? quickMrcHistogramBinSize
                : RocksDBOptions.A4S_QUICK_MRC_HISTOGRAM_BIN_SIZE.defaultValue();
    }

    // ------------------------------------------------------------------------

    // AGENT NOTE: MUST FIX: validate() does not check lruCacheNumShardBits (< 20),
    // highPriorityPoolRatio, writeBufferRatio (negative/NaN/>=3), or quickMrc* bounds.
    // Invalid config values cause native NewLRUCache to return nullptr -> JVM SIGSEGV in
    // enableShardsMrc/getStackDistanceHistogram even when quickMrcEnabled is false.
    /** Validates if the configured options are valid with respect to one another. */
    public void validate() {
        if (getMrcEstimator() == A4SMrcEstimator.SHARDS) {
            Preconditions.checkArgument(
                    isUsingManagedMemory() && !isUsingFixedMemoryPerSlot(),
                    "SHARDS requires Flink-managed RocksDB memory");
        }
        // As FLINK-15512 introduce a new mechanism to calculate the cache capacity,
        // the relationship of write_buffer_manager_capacity and cache_capacity has changed to:
        // write_buffer_manager_capacity / cache_capacity = 2 * writeBufferRatio / (3 -
        // writeBufferRatio)
        // we should ensure the sum of write buffer manager capacity and high priority pool less
        // than cache capacity.
        // TODO change the formula once FLINK-15532 resolved.
        if (writeBufferRatio != null
                && highPriorityPoolRatio != null
                && 2 * writeBufferRatio / (3 - writeBufferRatio) + highPriorityPoolRatio >= 1.0) {
            throw new IllegalArgumentException(
                    String.format(
                            "Invalid configuration: writeBufferRatio %s with highPriPoolRatio %s",
                            writeBufferRatio, highPriorityPoolRatio));
        }
    }

    // ------------------------------------------------------------------------

    /**
     * Derives a RocksDBMemoryConfiguration from another object and a configuration. The values set
     * on the other object take precedence, and the values from the configuration are used if no
     * values are set on the other config object.
     */
    // AGENT NOTE: MUST FIX: Assigns fields directly from config, bypassing all setter
    // validation (e.g. fixedMemoryPerSlot, writeBufferRatio, highPriorityPoolRatio,
    // lruCacheNumShardBits, quickMrc*). Pair with missing checks in validate().
    public static RocksDBMemoryConfiguration fromOtherAndConfiguration(
            RocksDBMemoryConfiguration other, ReadableConfig config) {

        final RocksDBMemoryConfiguration newConfig = new RocksDBMemoryConfiguration();

        newConfig.useManagedMemory =
                other.useManagedMemory != null
                        ? other.useManagedMemory
                        : config.get(RocksDBOptions.USE_MANAGED_MEMORY);

        newConfig.fixedMemoryPerSlot =
                other.fixedMemoryPerSlot != null
                        ? other.fixedMemoryPerSlot
                        : config.get(RocksDBOptions.FIX_PER_SLOT_MEMORY_SIZE);

        newConfig.writeBufferRatio =
                other.writeBufferRatio != null
                        ? other.writeBufferRatio
                        : config.get(RocksDBOptions.WRITE_BUFFER_RATIO);

        newConfig.highPriorityPoolRatio =
                other.highPriorityPoolRatio != null
                        ? other.highPriorityPoolRatio
                        : config.get(RocksDBOptions.HIGH_PRIORITY_POOL_RATIO);

        newConfig.lruCacheNumShardBits =
                other.lruCacheNumShardBits != null
                        ? other.lruCacheNumShardBits
                        : config.get(RocksDBOptions.LRU_CACHE_NUM_SHARD_BITS);

        newConfig.usePartitionedIndexFilters =
                other.usePartitionedIndexFilters != null
                        ? other.usePartitionedIndexFilters
                        : config.get(RocksDBOptions.USE_PARTITIONED_INDEX_FILTERS);

        newConfig.quickMrcEnabled =
                other.quickMrcEnabled != null
                        ? other.quickMrcEnabled
                        : config.get(RocksDBOptions.A4S_QUICK_MRC_ENABLED);

        newConfig.quickMrcMaxBucketSize =
                other.quickMrcMaxBucketSize != null
                        ? other.quickMrcMaxBucketSize
                        : config.get(RocksDBOptions.A4S_QUICK_MRC_MAX_BUCKET_SIZE);

        newConfig.quickMrcGhostCacheMultiplier =
                other.quickMrcGhostCacheMultiplier != null
                        ? other.quickMrcGhostCacheMultiplier
                        : config.get(RocksDBOptions.A4S_QUICK_MRC_GHOST_CACHE_MULTIPLIER);

        newConfig.quickMrcSamplingRate =
                other.quickMrcSamplingRate != null
                        ? other.quickMrcSamplingRate
                        : config.get(RocksDBOptions.A4S_QUICK_MRC_SAMPLING_RATE);

        newConfig.quickMrcHistogramBinSize =
                other.quickMrcHistogramBinSize != null
                        ? other.quickMrcHistogramBinSize
                        : config.get(RocksDBOptions.A4S_QUICK_MRC_HISTOGRAM_BIN_SIZE);

        newConfig.mrcEstimator =
                other.mrcEstimator != null
                        ? other.mrcEstimator
                        : config.get(RocksDBOptions.A4S_MRC_ESTIMATOR);

        if (newConfig.getMrcEstimator() == A4SMrcEstimator.SHARDS) {
            newConfig.shardsMrcSettings =
                    other.shardsMrcSettings != null
                            ? other.shardsMrcSettings
                            : ShardsMrcSettings.fromConfig(config);
        }

        return newConfig;
    }

    public static RocksDBMemoryConfiguration fromConfiguration(Configuration configuration) {
        return fromOtherAndConfiguration(new RocksDBMemoryConfiguration(), configuration);
    }
}
