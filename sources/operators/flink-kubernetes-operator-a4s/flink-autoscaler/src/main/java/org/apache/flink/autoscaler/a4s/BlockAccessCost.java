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

package org.apache.flink.autoscaler.a4s;

import org.apache.flink.a4s.core.CacheAccessSample;
import org.apache.flink.a4s.core.MissRateCurve;

import java.util.List;
import java.util.Objects;
import java.util.OptionalDouble;

/** Per-record cost using an empirically measured number of block accesses per record. */
public final class BlockAccessCost {
    private final double baselineSeconds;
    private final double missPenaltySeconds;
    private final double accessesPerRecord;

    public BlockAccessCost(
            double baselineSeconds, double missPenaltySeconds, double accessesPerRecord) {
        if (!(baselineSeconds > 0)
                || !Double.isFinite(baselineSeconds)
                || !(missPenaltySeconds > 0)
                || !Double.isFinite(missPenaltySeconds)
                || !(accessesPerRecord >= 0)
                || !Double.isFinite(accessesPerRecord)) {
            throw new IllegalArgumentException("Invalid per-record cache cost inputs");
        }
        this.baselineSeconds = baselineSeconds;
        this.missPenaltySeconds = missPenaltySeconds;
        this.accessesPerRecord = accessesPerRecord;
    }

    /** The newest uninterrupted cumulative window for the same task and cache allocation. */
    public static OptionalDouble accessesPerRecord(List<CacheAccessSample> newestFirst) {
        if (newestFirst.isEmpty() || newestFirst.get(0) == null) {
            return OptionalDouble.empty();
        }
        var newest = newestFirst.get(0);
        var oldest = newest;
        for (int i = 1; i < newestFirst.size(); i++) {
            var earlier = newestFirst.get(i);
            if (earlier == null
                    || !earlier.getAttempts().equals(newest.getAttempts())
                    || !Objects.equals(
                            earlier.getUniformCacheBytesPerTask(),
                            newest.getUniformCacheBytesPerTask())
                    || earlier.getLookups() > oldest.getLookups()
                    || earlier.getRecords() > oldest.getRecords()) {
                break;
            }
            oldest = earlier;
        }
        long records = newest.getRecords() - oldest.getRecords();
        return records > 0
                ? OptionalDouble.of((double) (newest.getLookups() - oldest.getLookups()) / records)
                : OptionalDouble.empty();
    }

    public double capacity(int parallelism, double blockMissFraction) {
        return parallelism
                / (baselineSeconds + accessesPerRecord * blockMissFraction * missPenaltySeconds);
    }

    public double missBudget(int parallelism, double targetRecordsPerSecond) {
        return (parallelism / targetRecordsPerSecond - baselineSeconds)
                / (accessesPerRecord * missPenaltySeconds);
    }

    public static OptionalDouble missFractionAt(MissRateCurve curve, long cacheBytes) {
        var points = curve.getPoints();
        if (points.isEmpty()
                || cacheBytes < points.get(0).getCacheSizeBytes()
                || cacheBytes > points.get(points.size() - 1).getCacheSizeBytes()) {
            return OptionalDouble.empty();
        }
        double fraction = points.get(0).getMissRate();
        for (var point : points) {
            if (point.getCacheSizeBytes() > cacheBytes) {
                break;
            }
            fraction = point.getMissRate();
        }
        return OptionalDouble.of(fraction);
    }
}
