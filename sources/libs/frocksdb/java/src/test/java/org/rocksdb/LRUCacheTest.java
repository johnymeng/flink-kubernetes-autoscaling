// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

package org.rocksdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.fail;

import java.nio.charset.StandardCharsets;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class LRUCacheTest {
  @ClassRule
  public static final RocksNativeLibraryResource ROCKS_NATIVE_LIBRARY_RESOURCE =
      new RocksNativeLibraryResource();

  @Rule public TemporaryFolder dbFolder = new TemporaryFolder();

  @Test
  public void newLRUCache() {
    final long capacity = 80000000;
    final int numShardBits = 16;
    final boolean strictCapacityLimit = true;
    final double highPriPoolRatio = 0.05;
    try(final Cache lruCache = new LRUCache(capacity,
        numShardBits, strictCapacityLimit, highPriPoolRatio)) {
      //no op
      assertThat(lruCache.getUsage()).isGreaterThanOrEqualTo(0);
      assertThat(lruCache.getPinnedUsage()).isGreaterThanOrEqualTo(0);
    }
  }

  @Test
  public void newLRUCacheWithQuickMRC() throws RocksDBException {
    final long capacity = 8 << 20;
    final int numShardBits = 0;
    final boolean strictCapacityLimit = false;
    final double highPriPoolRatio = 0.0;
    final boolean quickMrcEnabled = true;
    final int quickMrcMaxBucketSize = 1;
    final int quickMrcGhostCacheMultiplier = 1;
    final double quickMrcSamplingRate = 1.0;
    final int quickMrcHistogramBinSize = 1;
    try (final LRUCache lruCache = new LRUCache(capacity, numShardBits,
        strictCapacityLimit, highPriPoolRatio, quickMrcEnabled,
        quickMrcMaxBucketSize, quickMrcGhostCacheMultiplier,
        quickMrcSamplingRate, quickMrcHistogramBinSize)) {
      assertThat(lruCache.getQuickMRCReferenceCount()).isZero();
      try (final Options options = new Options().setCreateIfMissing(true).setTableFormatConfig(
               new BlockBasedTableConfig().setBlockCache(lruCache));
           final RocksDB db = RocksDB.open(options, dbFolder.getRoot().getAbsolutePath())) {
        final byte[] key = "key".getBytes(StandardCharsets.UTF_8);
        db.put(key, new byte[100]);
        db.flush(new FlushOptions());
        assertThat(db.get(key)).isNotNull();
        assertThat(db.get(key)).isNotNull();
      }
      final long refsBeforeReset = lruCache.getQuickMRCReferenceCount();
      assertThat(refsBeforeReset).isGreaterThan(0);
      final long[] histogram = lruCache.getStackDistanceHistogram();
      assertThat(histogram.length).isGreaterThan(1);
      long total = 0;
      for (final long count : histogram) {
        total += count;
      }
      assertThat(total).isGreaterThan(0);
      lruCache.resetQuickMRCStats();
      assertThat(lruCache.getQuickMRCReferenceCount()).isEqualTo(refsBeforeReset);
      assertThat(lruCache.getStackDistanceHistogram()).containsExactly(0L);
    }
  }

  @Test
  public void constructorRejectsInvalidArguments() {
    try {
      new LRUCache(-1);
      fail("Expected IllegalArgumentException for negative capacity");
    } catch (final IllegalArgumentException expected) {
    }
    try {
      new LRUCache(4096, -2);
      fail("Expected IllegalArgumentException for numShardBits < -1");
    } catch (final IllegalArgumentException expected) {
    }
    try {
      new LRUCache(4096, 20);
      fail("Expected IllegalArgumentException for numShardBits >= 20");
    } catch (final IllegalArgumentException expected) {
    }
    try {
      new LRUCache(4096, 0, false, Double.NaN);
      fail("Expected IllegalArgumentException for NaN highPriPoolRatio");
    } catch (final IllegalArgumentException expected) {
    }
    try {
      new LRUCache(4096, 0, false, 1.5);
      fail("Expected IllegalArgumentException for highPriPoolRatio > 1");
    } catch (final IllegalArgumentException expected) {
    }
    try {
      new LRUCache(4096, 0, false, 0.0, false, -1, 1, 0.01, 1);
      fail("Expected IllegalArgumentException for negative quickMrcMaxBucketSize");
    } catch (final IllegalArgumentException expected) {
    }
    try {
      new LRUCache(4096, 0, false, 0.0, true, 60, 1, 0.0, 1);
      fail("Expected IllegalArgumentException for quickMrcSamplingRate == 0");
    } catch (final IllegalArgumentException expected) {
    }
    try {
      new LRUCache(4096, 0, false, 0.0, true, 60, 1, Double.NaN, 1);
      fail("Expected IllegalArgumentException for NaN quickMrcSamplingRate");
    } catch (final IllegalArgumentException expected) {
    }
    // Zero QuickMRC args are accepted when QuickMRC is disabled.
    try (final LRUCache disabled = new LRUCache(4096, 0, false, 0.0, false, 0, 0, 0.0, 0)) {
      disabled.resetQuickMRCStats();
    }
  }

  @Test
  public void shardsMrcHistogram() throws RocksDBException {
    final int h = LRUCache.SHARDS_MRC_HEADER_LENGTH;
    try (final LRUCache lruCache = new LRUCache(8 << 20)) {
      assertThat(lruCache.getShardsMrcHistogram()).isEmpty();
      lruCache.enableShardsMrc(1.0, 42, 1024, 1 << 20);
      long[] histogram = lruCache.getShardsMrcHistogram();
      assertThat(histogram).hasSize(h + 1024 + 1);
      assertThat(Double.longBitsToDouble(histogram[0])).isEqualTo(1.0);
      assertThat(histogram[1]).isEqualTo(42);
      assertThat(histogram[2]).isEqualTo(1024);
      assertThat(histogram[3]).isEqualTo(1 << 20);
      assertThat(histogram[4]).isEqualTo(0);

      try (final Options options = new Options().setCreateIfMissing(true).setTableFormatConfig(
               new BlockBasedTableConfig().setBlockCache(lruCache));
           final RocksDB db = RocksDB.open(options, dbFolder.getRoot().getAbsolutePath())) {
        for (int i = 0; i < 100; i++) {
          db.put(("key" + i).getBytes(StandardCharsets.UTF_8), new byte[100]);
        }
        db.flush(new FlushOptions());
        for (int i = 0; i < 100; i++) {
          assertThat(db.get(("key" + i).getBytes(StandardCharsets.UTF_8))).isNotNull();
        }
      }
      histogram = lruCache.getShardsMrcHistogram();
      assertThat(histogram[4]).isEqualTo(100); // total_refs: one data block per get
      assertThat(histogram[5]).isEqualTo(100); // sampled_refs at R = 1
      long binned = 0;
      for (int i = h; i < histogram.length; i++) {
        binned += histogram[i];
      }
      assertThat(binned).isEqualTo(100);
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void shardsMrcRejectsInvalidRate() {
    try (final LRUCache lruCache = new LRUCache(8 << 20)) {
      lruCache.enableShardsMrc(0.0, 0, 1024, 1 << 20);
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void shardsMrcRejectsExcessiveBins() {
    try (final LRUCache lruCache = new LRUCache(8 << 20)) {
      lruCache.enableShardsMrc(1.0, 0, 1, LRUCache.SHARDS_MRC_MAX_NUM_BINS + 1);
    }
  }

  @Test(expected = IllegalStateException.class)
  public void shardsMrcRejectsDoubleEnable() {
    try (final LRUCache lruCache = new LRUCache(8 << 20)) {
      lruCache.enableShardsMrc(1.0, 0, 1024, 1 << 20);
      lruCache.enableShardsMrc(1.0, 0, 1024, 1 << 20);
    }
  }

  @Test
  public void closedCacheThrowsIllegalStateException() {
    final LRUCache lruCache = new LRUCache(8 << 20);
    lruCache.close();
    try {
      lruCache.getStackDistanceHistogram();
      fail("Expected IllegalStateException");
    } catch (final IllegalStateException expected) {
    }
    try {
      lruCache.getQuickMRCReferenceCount();
      fail("Expected IllegalStateException");
    } catch (final IllegalStateException expected) {
    }
    try {
      lruCache.resetQuickMRCStats();
      fail("Expected IllegalStateException");
    } catch (final IllegalStateException expected) {
    }
    try {
      lruCache.enableShardsMrc(1.0, 0, 1024, 1 << 20);
      fail("Expected IllegalStateException");
    } catch (final IllegalStateException expected) {
    }
    try {
      lruCache.getShardsMrcHistogram();
      fail("Expected IllegalStateException");
    } catch (final IllegalStateException expected) {
    }
  }
}
