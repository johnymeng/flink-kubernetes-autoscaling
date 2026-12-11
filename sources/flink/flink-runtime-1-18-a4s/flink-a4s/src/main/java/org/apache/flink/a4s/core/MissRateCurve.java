package org.apache.flink.a4s.core;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonValue;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

public class MissRateCurve {
    private final List<Point> points;

    @JsonCreator
    public MissRateCurve(List<Point> points) {
        this.points = points == null ? Collections.emptyList() : List.copyOf(points);
    }

    @JsonValue
    public List<Point> getPoints() {
        return points;
    }

    /** Whether the curve contains supported, ordered cache sizes and monotonic miss rates. */
    public boolean isUsable() {
        long previousSize = -1;
        double previousRate = 1.0;
        for (Point point : points) {
            long size = point.getCacheSizeBytes();
            double rate = point.getMissRate();
            if (size <= previousSize || !Double.isFinite(rate) || rate < 0 || rate > previousRate) {
                return false;
            }
            previousSize = size;
            previousRate = rate;
        }
        return !points.isEmpty();
    }

    /** Represents a point on the Miss Rate Curve: cache size -> miss rate. */
    public static class Point {
        public static final String FIELD_NAME_CACHE_SIZE_BYTES = "cacheSizeBytes";
        public static final String FIELD_NAME_MISS_RATE = "missRate";

        @JsonProperty(FIELD_NAME_CACHE_SIZE_BYTES)
        private final long cacheSizeBytes;

        @JsonProperty(FIELD_NAME_MISS_RATE)
        private final double missRate;

        public Point(long cacheSizeBytes, double missRate) {
            this.cacheSizeBytes = cacheSizeBytes;
            this.missRate = missRate;
        }

        @JsonCreator
        private static Point fromMeasurements(
                @JsonProperty(FIELD_NAME_CACHE_SIZE_BYTES) @Nullable Long cacheSizeBytes,
                @JsonProperty(FIELD_NAME_MISS_RATE) @Nullable Double missRate) {
            // Keep incomplete wire or stored points distinguishable from genuine measurements.
            return new Point(
                    cacheSizeBytes == null ? -1 : cacheSizeBytes,
                    missRate == null ? Double.NaN : missRate);
        }

        public long getCacheSizeBytes() {
            return cacheSizeBytes;
        }

        public double getMissRate() {
            return missRate;
        }

        @Override
        public String toString() {
            return String.format(
                    "Point{cacheSizeBytes=%d, missRate=%.6f}", cacheSizeBytes, missRate);
        }
    }

    public static MissRateCurve fromStackDistanceHistogram(StackDistanceHistogram histogram) {
        if (histogram == null) {
            throw new IllegalArgumentException("Merged histogram cannot be null");
        }

        long totalFrequency = histogram.getTotalFrequency();
        if (totalFrequency == 0) {
            return new MissRateCurve(Collections.emptyList());
        }

        if (histogram.getShards() != null) {
            return fromShardsHistogram(histogram, totalFrequency);
        }

        List<Point> mrc = new ArrayList<>();
        long cumulativeFreqAtSize = 0L;
        long bucketSizeScaling = histogram.getBucketSizeScaling();
        long cacheItemSizeBytes = histogram.getCacheItemSizeBytes();
        int numBuckets = histogram.getNumBuckets();

        for (int i = 0; i < numBuckets; i++) {
            cumulativeFreqAtSize += histogram.getFrequency(i);
            long currentCacheSize = Math.multiplyExact(i + 1L, bucketSizeScaling);
            double missRate = 1.0 - ((double) cumulativeFreqAtSize / totalFrequency);
            missRate = Math.max(0.0, Math.min(1.0, missRate));
            long cacheSizeBytes = Math.multiplyExact(currentCacheSize, cacheItemSizeBytes);
            long scaledCacheSizeBytes =
                    Math.multiplyExact(cacheSizeBytes, histogram.getNumPartitions());
            mrc.add(new Point(scaledCacheSizeBytes, missRate));
        }

        return new MissRateCurve(mrc);
    }

    /**
     * SHARDS (v2): bins 0..i are the sampled hits at per-task cache size (i + 1) * binBytes; the
     * infinite bin counts as a miss at every size, so the denominator is all sampled references.
     * The operator-level point is MRC_operator(m * P) = MRC_task(m), with P the vertex parallelism
     * carried in {@code numPartitions}.
     */
    private static MissRateCurve fromShardsHistogram(
            StackDistanceHistogram histogram, long sampledRefs) {
        StackDistanceHistogram.ShardsHeader header = histogram.getShards();
        long binBytes = header.getBinBytes();
        int parallelism = histogram.getNumPartitions();
        List<Point> mrc = new ArrayList<>(histogram.getNumBuckets());
        long hits = 0L;
        for (int i = 0; i < histogram.getNumBuckets(); i++) {
            hits += histogram.getFrequency(i);
            double missRate = 1.0 - (double) hits / sampledRefs;
            long cacheSize =
                    i + 1 == histogram.getNumBuckets()
                            ? header.getMaxDistanceBytes()
                            : Math.multiplyExact(i + 1L, binBytes);
            mrc.add(new Point(Math.multiplyExact(cacheSize, parallelism), missRate));
        }
        return new MissRateCurve(mrc);
    }

    public double leastMemoryBytesForMissRate(double maxMissRate) {
        if (points.isEmpty()) {
            throw new IllegalStateException("MissRateCurve has no points");
        }

        Optional<Point> bestPoint =
                points.stream()
                        .filter(point -> point.getMissRate() <= maxMissRate)
                        .min(Comparator.comparingDouble(Point::getCacheSizeBytes));

        if (bestPoint.isPresent()) {
            return bestPoint.get().getCacheSizeBytes();
        }

        // At this point, no point on the MRC can achieve the miss rate we want
        // We can just return the last point, but our MRC may be entering a
        // plateau region so returning the last point may be wasteful.
        // In this case, we attempt to detect the start of the plateau
        // and return the cache size at that point.
        if (points.size() == 1) {
            return points.get(0).getCacheSizeBytes();
        }

        // We say we're entering a plateau region if the rate of decrease
        // in missrate between consecutive points is less than some threshold
        // AGENT NOTE: MUST FIX: Fixed per-step delta (< 0.01) scans forward from i=1
        // regardless of bin width. On SHARDS 1 MiB bins (up to 4096 bins) or zero-padded
        // multi-shard QuickMRC bins, this fires immediately at i=1 and returns points[0]
        // (smallest cache size) for infeasible low parallelisms, starving the operator.
        for (int i = 1; i < points.size(); i++) {
            double currentDifference = points.get(i - 1).getMissRate() - points.get(i).getMissRate();
            if (currentDifference < 0.01) {
                return points.get(i - 1).getCacheSizeBytes();
            }
        }

        return points.get(points.size() - 1).getCacheSizeBytes();
    }

    @Override
    public String toString() {
        if (points.isEmpty()) {
            return "MissRateCurve{points=[]}";
        }
        StringBuilder sb = new StringBuilder();
        sb.append("MissRateCurve{points=[");
        for (int i = 0; i < points.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            Point p = points.get(i);
            double cacheMiB = p.getCacheSizeBytes() / (1024.0 * 1024.0);
            sb.append(String.format("cacheSizeMiB=%.6f missRate=%.6f", cacheMiB, p.getMissRate()));
        }
        sb.append("]}");
        return sb.toString();
    }
}
