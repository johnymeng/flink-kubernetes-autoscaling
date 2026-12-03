/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.contrib.streaming.state;

import org.apache.flink.a4s.core.StackDistanceHistogram;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.TimeUnit;

/** A recent histogram derived from non-destructive cumulative snapshots of one cache. */
final class QuickMrcHistogramWindow {
    private static final long WINDOW_NANOS = TimeUnit.SECONDS.toNanos(60);
    // Keep at most five anchors instead of copying a baseline for every five-second poll.
    private static final long ANCHOR_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(15);

    private final long bucketSizeScaling;
    private final long cacheItemSizeBytes;
    private final Deque<Snapshot> anchors = new ArrayDeque<>();
    private final StackDistanceHistogram empty;
    @Nullable private long[] previous;

    QuickMrcHistogramWindow(long bucketSizeScaling, long cacheItemSizeBytes) {
        this.bucketSizeScaling = bucketSizeScaling;
        this.cacheItemSizeBytes = cacheItemSizeBytes;
        this.empty =
                new StackDistanceHistogram(new long[0], 0, 1, bucketSizeScaling, cacheItemSizeBytes);
    }

    /**
     * Records a fresh JNI array whose last element holds the cumulative complete misses. The
     * oldest retained anchor keeps the observations bounded to the last minute.
     */
    StackDistanceHistogram record(long nowNanos, long[] counts) {
        if (counts.length == 0) {
            return clear();
        }
        for (long count : counts) {
            if (count < 0) {
                clear();
                throw new IllegalArgumentException("Negative cumulative QuickMRC count");
            }
        }
        if (previous != null && countersDecreased(previous, counts)) {
            clear();
        }
        previous = counts;

        while (!anchors.isEmpty() && nowNanos - anchors.getFirst().timeNanos > WINDOW_NANOS) {
            anchors.removeFirst();
        }
        if (anchors.isEmpty()
                || nowNanos - anchors.getLast().timeNanos >= ANCHOR_INTERVAL_NANOS) {
            anchors.addLast(new Snapshot(nowNanos, counts));
        }

        long[] baseline = anchors.getFirst().counts;
        if (baseline == counts) {
            return empty;
        }
        int length = counts.length - 1;
        while (length > 0 && counts[length - 1] == bucket(baseline, length - 1)) {
            length--;
        }
        long misses = completeMisses(counts) - completeMisses(baseline);
        if (length == 0 && misses == 0) {
            return empty;
        }
        long[] interval = new long[length];
        for (int i = 0; i < length; i++) {
            interval[i] = counts[i] - bucket(baseline, i);
        }
        return new StackDistanceHistogram(interval, misses, 1, bucketSizeScaling, cacheItemSizeBytes);
    }

    StackDistanceHistogram clear() {
        anchors.clear();
        previous = null;
        return empty;
    }

    private static boolean countersDecreased(long[] before, long[] after) {
        if (completeMisses(after) < completeMisses(before)) {
            return true;
        }
        for (int i = 0; i < before.length - 1; i++) {
            if (bucket(after, i) < before[i]) {
                return true;
            }
        }
        return false;
    }

    private static long bucket(long[] counts, int index) {
        return index < counts.length - 1 ? counts[index] : 0;
    }

    private static long completeMisses(long[] counts) {
        return counts[counts.length - 1];
    }

    private static final class Snapshot {
        private final long timeNanos;
        private final long[] counts;

        private Snapshot(long timeNanos, long[] counts) {
            this.timeNanos = timeNanos;
            this.counts = counts;
        }
    }
}
