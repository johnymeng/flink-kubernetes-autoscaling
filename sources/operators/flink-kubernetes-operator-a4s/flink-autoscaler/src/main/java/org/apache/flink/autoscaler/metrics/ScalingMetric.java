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

package org.apache.flink.autoscaler.metrics;

import lombok.Getter;

import java.util.Set;

/**
 * Supported scaling metrics. These represent high level metrics computed from Flink job metrics
 * that are used for scaling decisions in the autoscaler module.
 */
public enum ScalingMetric {

    /** Subtask load (busy time ratio 0 (idle) to 1 (fully utilized)). */
    LOAD(true),

    /** Processing rate at full capacity (records/sec). */
    TRUE_PROCESSING_RATE(true),

    /** Observed true processing rate for sources. */
    OBSERVED_TPR(true),

    /** Target processing rate of operators as derived from source inputs (records/sec). */
    TARGET_DATA_RATE(true),

    /** Target processing rate of operators as derived from backlog (records/sec). */
    CATCH_UP_DATA_RATE(false),

    /** Total number of pending records. */
    LAG(false),

    /** Pending input projected through paths with a reported pending-records metric at each source. */
    A4S_RECOVERY_PENDING_INPUT(false),

    /** Job vertex parallelism. */
    PARALLELISM(false),

    /** Recommended job vertex parallelism. */
    RECOMMENDED_PARALLELISM(false),

    /**
     * Recommended job vertex parallelism.
     */
    RECOMMENDED_RESOURCE_PROFILE(false),

    /** Job vertex max parallelism. */
    MAX_PARALLELISM(false),

    /** Source vertex partition count. */
    NUM_SOURCE_PARTITIONS(false),

    /** Upper boundary of the target data rate range. */
    SCALE_UP_RATE_THRESHOLD(false),

    /** Lower boundary of the target data rate range. */
    SCALE_DOWN_RATE_THRESHOLD(false),

    /** Expected true processing rate after scale up. */
    EXPECTED_PROCESSING_RATE(false),

    NUM_RECORDS_IN(false),

    NUM_RECORDS_OUT(false),

    ACCUMULATED_BUSY_TIME(false),

    /**
     * Maximum GC pressure across taskmanagers. Percentage of time spent garbage collecting between
     * 0 (no time in GC) and 1 (100% time in GC).
     */
    GC_PRESSURE(false),

    /** Measured max used heap size in bytes. */
    HEAP_MEMORY_USED(true),

    /** Measured max managed memory size in bytes. */
    MANAGED_MEMORY_USED(true),

    /** Measured max metaspace memory size in bytes. */
    METASPACE_MEMORY_USED(true),

    /** Percentage of max heap used (between 0 and 1). */
    HEAP_MAX_USAGE_RATIO(true),

    NUM_TASK_SLOTS_USED(false),

    ROCKS_DB_BLOCK_CACHE_HIT_RATE(true),

    ROCKS_DB_BLOCK_CACHE_HIT(true),

    ROCKS_DB_BLOCK_CACHE_MISS(true),

    ROCKS_DB_BLOCK_CACHE_USAGE(true),

    ROCKS_DB_ESTIMATE_NUM_KEYS(true),

    ROCKS_DB_LIVE_SST_FILES_SIZE(true),

    LIST_STATE_GET_MEAN_LATENCY(true),

    MAP_STATE_GET_MEAN_LATENCY(true),

    /**
     * Expected true processing rate after scale up.
     */
    VALUE_STATE_GET_MEAN_LATENCY(true),

    /**
     * Expected true processing rate after scale up.
     */
    AGGREGATE_STATE_GET_MEAN_LATENCY(true),


    REDUCING_STATE_GET_MEAN_LATENCY(true),
    /**
     * Expected true processing rate after scale up.
     */
    LIST_STATE_GET_COUNT(true),

    /**
     * Expected true processing rate after scale up.
     */
    MAP_STATE_GET_COUNT(true),

    /**
     * Expected true processing rate after scale up.
     */
    VALUE_STATE_GET_COUNT(true),

    /**
     * Expected true processing rate after scale up.
     */
    AGGREGATE_STATE_GET_COUNT(true),

    REDUCING_STATE_GET_COUNT(true),


    /**
     * Expected true processing rate after scale up.
     */
    LIST_STATE_ADD_MEAN_LATENCY(true),

    /**
     * Expected true processing rate after scale up.
     */
    MAP_STATE_PUT_MEAN_LATENCY(true),

    /**
     * Expected true processing rate after scale up.
     */
    VALUE_STATE_UPDATE_MEAN_LATENCY(true),

    /**
     * Expected true processing rate after scale up.
     */
    AGGREGATE_STATE_ADD_MEAN_LATENCY(true),


    REDUCING_STATE_ADD_MEAN_LATENCY(true),
    /**
     * Expected true processing rate after scale up.
     */
    LIST_STATE_ADD_COUNT(true),

    /**
     * Expected true processing rate after scale up.
     */
    MAP_STATE_PUT_COUNT(true),

    /**
     * Expected true processing rate after scale up.
     */
    VALUE_STATE_UPDATE_COUNT(true),

    /**
     * Expected true processing rate after scale up.
     */
    AGGREGATE_STATE_ADD_COUNT(true),

    REDUCING_STATE_ADD_COUNT(true),

    VALUE_STATE_ABSOLUTE_BUSY_TIME(true),

    LIST_STATE_ABSOLUTE_BUSY_TIME(true),

    MAP_STATE_ABSOLUTE_BUSY_TIME(true),

    AGGREGATE_STATE_ABSOLUTE_BUSY_TIME(true),

    REDUCING_STATE_ABSOLUTE_BUSY_TIME(true),

    VALUE_STATE_RELATIVE_BUSY_TIME(true),

    LIST_STATE_RELATIVE_BUSY_TIME(true),

    MAP_STATE_RELATIVE_BUSY_TIME(true),

    AGGREGATE_STATE_RELATIVE_BUSY_TIME(true),

    REDUCING_STATE_RELATIVE_BUSY_TIME(true),

    RELATIVE_ROCKSDB_BUSY_TIME(true),

    ABSOLUTE_ROCKSDB_BUSY_TIME(true),

    /** Full-busy records/s required for the qualified online placement. */
    A4S_REQUIRED_PROCESSING_CAPACITY(false),

    /** A complete current MRC and compatible cache snapshots with too few timed lookups. */
    A4S_CACHE_TIMING_SAMPLE_SHORTFALL(false),

    /** Aggregate realized input records/s at the observed parallelism and cache allocation. */
    A4S_OBSERVED_WALL_THROUGHPUT(false),

    /** Forecast for the next minute at the same allocation. */
    A4S_CURRENT_WALL_THROUGHPUT_FORECAST(false),

    /** Current wall forecast before the finite source-work estimate is applied. */
    A4S_UNCAPPED_CURRENT_WALL_THROUGHPUT_FORECAST(false),

    /** Inferred supply to a direct-input vertex over the next minute. */
    A4S_AVAILABLE_INPUT_RATE(false),

    /** Expected first restored minute at the requested P and managed memory. */
    A4S_TARGET_WALL_THROUGHPUT_FORECAST(false),

    /** Forward minute updated from advancing replacement attempts. */
    A4S_RECOVERY_WALL_THROUGHPUT_FORECAST(false),

    /** One when a scale-up shrinks total native cache and leaves a sub-memtable write buffer per slot. */
    A4S_TARGET_CACHE_PRESSURE_RISK(false),

    /** Availability of comparable recent logical state when a contraction carries cache pressure. */
    A4S_TARGET_CONTRACTION_STATE_EVIDENCE(false),

    /** Completed matching local transitions available when this target forecast was issued. */
    A4S_TARGET_MATCHING_TRANSITIONS(false),

    /** Observed same-transition scenario endpoints; absent while no comparable result exists. */
    A4S_TARGET_HISTORICAL_LOW(false),
    A4S_TARGET_HISTORICAL_HIGH(false),

    /** Measured aggregate RocksDB block-cache allocation in bytes at this forecast origin. */
    A4S_NATIVE_CACHE_BYTES(false),

    /** Latest observation timestamp among the subtasks used for an issued wall forecast. */
    A4S_NATIVE_OBSERVED_MILLIS(false),

    INPUT_RATE(false);

    @Getter private final boolean calculateAverage;

    /** List of {@link ScalingMetric}s to be reported as per vertex Flink metrics. */
    public static final Set<ScalingMetric> REPORTED_VERTEX_METRICS =
            Set.of(
                    LOAD,
                    TRUE_PROCESSING_RATE,
                    A4S_REQUIRED_PROCESSING_CAPACITY,
                    A4S_OBSERVED_WALL_THROUGHPUT,
                    A4S_CURRENT_WALL_THROUGHPUT_FORECAST,
                    A4S_UNCAPPED_CURRENT_WALL_THROUGHPUT_FORECAST,
                    A4S_AVAILABLE_INPUT_RATE,
                    A4S_TARGET_WALL_THROUGHPUT_FORECAST,
                    A4S_RECOVERY_WALL_THROUGHPUT_FORECAST,
                    A4S_TARGET_CACHE_PRESSURE_RISK,
                    A4S_TARGET_CONTRACTION_STATE_EVIDENCE,
                    A4S_TARGET_MATCHING_TRANSITIONS,
                    A4S_TARGET_HISTORICAL_LOW,
                    A4S_TARGET_HISTORICAL_HIGH,
                    TARGET_DATA_RATE,
                    CATCH_UP_DATA_RATE,
                    LAG,
                    PARALLELISM,
                    RECOMMENDED_PARALLELISM,
                    RECOMMENDED_RESOURCE_PROFILE,
                    MAX_PARALLELISM,
                    NUM_SOURCE_PARTITIONS,
                    SCALE_UP_RATE_THRESHOLD,
                    SCALE_DOWN_RATE_THRESHOLD,
                    EXPECTED_PROCESSING_RATE,
                    ROCKS_DB_BLOCK_CACHE_HIT_RATE,
                    ROCKS_DB_BLOCK_CACHE_HIT,
                    ROCKS_DB_BLOCK_CACHE_MISS,
                    ROCKS_DB_BLOCK_CACHE_USAGE,
                    ROCKS_DB_ESTIMATE_NUM_KEYS,
                    ROCKS_DB_LIVE_SST_FILES_SIZE,
                    LIST_STATE_GET_MEAN_LATENCY,
                    MAP_STATE_GET_MEAN_LATENCY,
                    VALUE_STATE_GET_MEAN_LATENCY,

                    AGGREGATE_STATE_GET_MEAN_LATENCY,


                    REDUCING_STATE_GET_MEAN_LATENCY,
                    /**
                     * Expected true processing rate after scale up.
                     */
                    LIST_STATE_GET_COUNT,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    MAP_STATE_GET_COUNT,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    VALUE_STATE_GET_COUNT,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    AGGREGATE_STATE_GET_COUNT,

                    REDUCING_STATE_GET_COUNT,


                    /**
                     * Expected true processing rate after scale up.
                     */
                    LIST_STATE_ADD_MEAN_LATENCY,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    MAP_STATE_PUT_MEAN_LATENCY,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    VALUE_STATE_UPDATE_MEAN_LATENCY,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    AGGREGATE_STATE_ADD_MEAN_LATENCY,


                    REDUCING_STATE_ADD_MEAN_LATENCY,
                    /**
                     * Expected true processing rate after scale up.
                     */
                    LIST_STATE_ADD_COUNT,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    MAP_STATE_PUT_COUNT,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    VALUE_STATE_UPDATE_COUNT,

                    /**
                     * Expected true processing rate after scale up.
                     */
                    AGGREGATE_STATE_ADD_COUNT,

                    REDUCING_STATE_ADD_COUNT,

                    VALUE_STATE_ABSOLUTE_BUSY_TIME,

                    LIST_STATE_ABSOLUTE_BUSY_TIME,

                    MAP_STATE_ABSOLUTE_BUSY_TIME,

                    AGGREGATE_STATE_ABSOLUTE_BUSY_TIME,

                    REDUCING_STATE_ABSOLUTE_BUSY_TIME,

                    VALUE_STATE_RELATIVE_BUSY_TIME,

                    LIST_STATE_RELATIVE_BUSY_TIME,

                    MAP_STATE_RELATIVE_BUSY_TIME,

                    AGGREGATE_STATE_RELATIVE_BUSY_TIME,

                    REDUCING_STATE_RELATIVE_BUSY_TIME,

                    RELATIVE_ROCKSDB_BUSY_TIME,

                    ABSOLUTE_ROCKSDB_BUSY_TIME);

    ScalingMetric(boolean calculateAverage) {
        this.calculateAverage = calculateAverage;
    }
}
