//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "cache/lru_cache.h"

#include <cmath>
#include <limits>
#include <numeric>
#include <string>
#include <vector>

#include "port/port.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {

class LRUCacheTest : public testing::Test {
 public:
  LRUCacheTest() {}
  ~LRUCacheTest() override { DeleteCache(); }

  void DeleteCache() {
    if (cache_ != nullptr) {
      cache_->~LRUCacheShard();
      port::cacheline_aligned_free(cache_);
      cache_ = nullptr;
    }
  }

  void NewCache(size_t capacity, double high_pri_pool_ratio = 0.0,
                bool use_adaptive_mutex = kDefaultToAdaptiveMutex) {
    DeleteCache();
    cache_ = reinterpret_cast<LRUCacheShard*>(
        port::cacheline_aligned_alloc(sizeof(LRUCacheShard)));
    new (cache_) LRUCacheShard(capacity, false /*strict_capacity_limit*/,
                               high_pri_pool_ratio, use_adaptive_mutex,
                               kDontChargeCacheMetadata,
                               true /*quick_mrc_enabled*/,
                               60 /*quick_mrc_max_bucket_size*/,
                               1 /*quick_mrc_ghost_cache_multiplier*/,
                               1.0 /*quick_mrc_sampling_rate*/,
                               1 /*quick_mrc_histogram_bin_size*/);
  }

  void Insert(const std::string& key,
              Cache::Priority priority = Cache::Priority::LOW) {
    EXPECT_OK(cache_->Insert(key, 0 /*hash*/, nullptr /*value*/, 1 /*charge*/,
                             nullptr /*deleter*/, nullptr /*handle*/,
                             priority));
  }

  void Insert(char key, Cache::Priority priority = Cache::Priority::LOW) {
    Insert(std::string(1, key), priority);
  }

  bool Lookup(const std::string& key) {
    auto handle = cache_->Lookup(key, 0 /*hash*/);
    if (handle) {
      cache_->Release(handle);
      return true;
    }
    return false;
  }

  bool Lookup(char key) { return Lookup(std::string(1, key)); }

  void Erase(const std::string& key) { cache_->Erase(key, 0 /*hash*/); }

  void ValidateLRUList(std::vector<std::string> keys,
                       size_t num_high_pri_pool_keys = 0) {
    LRUHandle* lru;
    LRUHandle* lru_low_pri;
    cache_->TEST_GetLRUList(&lru, &lru_low_pri);
    LRUHandle* iter = lru;
    bool in_high_pri_pool = false;
    size_t high_pri_pool_keys = 0;
    if (iter == lru_low_pri) {
      in_high_pri_pool = true;
    }
    for (const auto& key : keys) {
      iter = iter->next;
      ASSERT_NE(lru, iter);
      ASSERT_EQ(key, iter->key().ToString());
      ASSERT_EQ(in_high_pri_pool, iter->InHighPriPool());
      if (in_high_pri_pool) {
        high_pri_pool_keys++;
      }
      if (iter == lru_low_pri) {
        ASSERT_FALSE(in_high_pri_pool);
        in_high_pri_pool = true;
      }
    }
    ASSERT_EQ(lru, iter->next);
    ASSERT_TRUE(in_high_pri_pool);
    ASSERT_EQ(num_high_pri_pool_keys, high_pri_pool_keys);
  }

 protected:
  std::vector<uint64_t> QuickMRCHistogram() const {
    return cache_->GetQuickMRCStackDistanceHistogram();
  }

  void ResetQuickMRCStats() { cache_->ResetQuickMRCStats(); }

  LRUCacheShard* cache_ = nullptr;
};

TEST_F(LRUCacheTest, BasicLRU) {
  NewCache(5);
  for (char ch = 'a'; ch <= 'e'; ch++) {
    Insert(ch);
  }
  ValidateLRUList({"a", "b", "c", "d", "e"});
  for (char ch = 'x'; ch <= 'z'; ch++) {
    Insert(ch);
  }
  ValidateLRUList({"d", "e", "x", "y", "z"});
  ASSERT_FALSE(Lookup("b"));
  ValidateLRUList({"d", "e", "x", "y", "z"});
  ASSERT_TRUE(Lookup("e"));
  ValidateLRUList({"d", "x", "y", "z", "e"});
  ASSERT_TRUE(Lookup("z"));
  ValidateLRUList({"d", "x", "y", "e", "z"});
  Erase("x");
  ValidateLRUList({"d", "y", "e", "z"});
  ASSERT_TRUE(Lookup("d"));
  ValidateLRUList({"y", "e", "z", "d"});
  Insert("u");
  ValidateLRUList({"y", "e", "z", "d", "u"});
  Insert("v");
  ValidateLRUList({"e", "z", "d", "u", "v"});
}

TEST_F(LRUCacheTest, MidpointInsertion) {
  // Allocate 2 cache entries to high-pri pool.
  NewCache(5, 0.45);

  Insert("a", Cache::Priority::LOW);
  Insert("b", Cache::Priority::LOW);
  Insert("c", Cache::Priority::LOW);
  Insert("x", Cache::Priority::HIGH);
  Insert("y", Cache::Priority::HIGH);
  ValidateLRUList({"a", "b", "c", "x", "y"}, 2);

  // Low-pri entries inserted to the tail of low-pri list (the midpoint).
  // After lookup, it will move to the tail of the full list.
  Insert("d", Cache::Priority::LOW);
  ValidateLRUList({"b", "c", "d", "x", "y"}, 2);
  ASSERT_TRUE(Lookup("d"));
  ValidateLRUList({"b", "c", "x", "y", "d"}, 2);

  // High-pri entries will be inserted to the tail of full list.
  Insert("z", Cache::Priority::HIGH);
  ValidateLRUList({"c", "x", "y", "d", "z"}, 2);
}

TEST_F(LRUCacheTest, EntriesWithPriority) {
  // Allocate 2 cache entries to high-pri pool.
  NewCache(5, 0.45);

  Insert("a", Cache::Priority::LOW);
  Insert("b", Cache::Priority::LOW);
  Insert("c", Cache::Priority::LOW);
  ValidateLRUList({"a", "b", "c"}, 0);

  // Low-pri entries can take high-pri pool capacity if available
  Insert("u", Cache::Priority::LOW);
  Insert("v", Cache::Priority::LOW);
  ValidateLRUList({"a", "b", "c", "u", "v"}, 0);

  Insert("X", Cache::Priority::HIGH);
  Insert("Y", Cache::Priority::HIGH);
  ValidateLRUList({"c", "u", "v", "X", "Y"}, 2);

  // High-pri entries can overflow to low-pri pool.
  Insert("Z", Cache::Priority::HIGH);
  ValidateLRUList({"u", "v", "X", "Y", "Z"}, 2);

  // Low-pri entries will be inserted to head of low-pri pool.
  Insert("a", Cache::Priority::LOW);
  ValidateLRUList({"v", "X", "a", "Y", "Z"}, 2);

  // Low-pri entries will be inserted to head of high-pri pool after lookup.
  ASSERT_TRUE(Lookup("v"));
  ValidateLRUList({"X", "a", "Y", "Z", "v"}, 2);

  // High-pri entries will be inserted to the head of the list after lookup.
  ASSERT_TRUE(Lookup("X"));
  ValidateLRUList({"a", "Y", "Z", "v", "X"}, 2);
  ASSERT_TRUE(Lookup("Z"));
  ValidateLRUList({"a", "Y", "v", "X", "Z"}, 2);

  Erase("Y");
  ValidateLRUList({"a", "v", "X", "Z"}, 2);
  Erase("X");
  ValidateLRUList({"a", "v", "Z"}, 1);
  Insert("d", Cache::Priority::LOW);
  Insert("e", Cache::Priority::LOW);
  ValidateLRUList({"a", "v", "d", "e", "Z"}, 1);
  Insert("f", Cache::Priority::LOW);
  Insert("g", Cache::Priority::LOW);
  ValidateLRUList({"d", "e", "f", "g", "Z"}, 1);
  ASSERT_TRUE(Lookup("d"));
  ValidateLRUList({"e", "f", "g", "Z", "d"}, 2);
}

TEST_F(LRUCacheTest, QuickMRCHistogramTracksHitsAndGhostHits) {
  NewCache(3);
  Insert("a");
  Insert("b");
  Insert("c");

  ASSERT_TRUE(Lookup("a"));   // distance 3 -> bin 2
  Insert("d");                // evicts "b" into ghost
  ASSERT_FALSE(Lookup("b"));  // ghost hit at distance 3 + 1 = 4 -> bin 3
  ASSERT_EQ(std::vector<uint64_t>({0, 0, 1, 1}), QuickMRCHistogram());

  Insert("e");  // evicts "c" into ghost
  ResetQuickMRCStats();
  ASSERT_TRUE(QuickMRCHistogram().empty());
  // "b" was not re-inserted on ProbeGhost; "c" survived ResetQuickMRCStats.
  ASSERT_FALSE(Lookup("b"));
  ASSERT_FALSE(Lookup("c"));
  ASSERT_EQ(std::vector<uint64_t>({0, 0, 0, 1}), QuickMRCHistogram());
}

TEST_F(LRUCacheTest, QuickMRCGhostExcludesForceEraseOverwriteEraseAndReadmit) {
  NewCache(2);
  Insert("a");
  Insert("b");
  Insert("a");  // overwrite must not push resident key to ghost
  Erase("a");   // Erase must not push key to ghost
  ASSERT_FALSE(Lookup("a"));
  ASSERT_TRUE(QuickMRCHistogram().empty());

  Insert("c");  // resident: {b, c}
  Insert("d");  // evicts "b" into ghost; resident: {c, d}
  Insert("b");  // re-admit must remove "b" from ghost; evicts "c"
  Erase("b");   // Erase must not push "b" back to ghost
  ASSERT_FALSE(Lookup("b"));
  ASSERT_TRUE(QuickMRCHistogram().empty());

  Cache::Handle* dummy = nullptr;
  ASSERT_OK(cache_->Insert("dummy", 0, nullptr, 1, nullptr, &dummy,
                           Cache::Priority::LOW));
  ASSERT_TRUE(cache_->Release(dummy, /*force_erase=*/true));
  ASSERT_FALSE(Lookup("dummy"));
  ASSERT_TRUE(QuickMRCHistogram().empty());
}

TEST(LRUCacheQuickMRCTest, ValidatesParametersAndHandlesTinySamplingRate) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  LRUCacheOptions opts;
  opts.capacity = 1 << 16;
  opts.num_shard_bits = 0;
  opts.high_pri_pool_ratio = nan;
  ASSERT_EQ(nullptr, NewLRUCache(opts));

  // Invalid QuickMRC params are ignored when QuickMRC is disabled.
  opts.high_pri_pool_ratio = 0.0;
  opts.quick_mrc_enabled = false;
  opts.quick_mrc_max_bucket_size = 0;
  opts.quick_mrc_ghost_cache_multiplier = 0;
  opts.quick_mrc_histogram_bin_size = 0;
  opts.quick_mrc_sampling_rate = 0.0;
  auto disabled = NewLRUCache(opts);
  ASSERT_NE(nullptr, disabled);
  disabled->ResetQuickMRCStats();

  // Enabled QuickMRC rejects NaN and 0.0 sampling rate.
  opts.quick_mrc_enabled = true;
  opts.quick_mrc_max_bucket_size = 60;
  opts.quick_mrc_ghost_cache_multiplier = 1;
  opts.quick_mrc_histogram_bin_size = 1;
  opts.quick_mrc_sampling_rate = 0.0;
  ASSERT_EQ(nullptr, NewLRUCache(opts));
  opts.quick_mrc_sampling_rate = nan;
  ASSERT_EQ(nullptr, NewLRUCache(opts));

  // Extremely small positive rate must not wrap denominator to 1 (100%).
  opts.quick_mrc_sampling_rate = 1e-20;
  auto tiny_rate = NewLRUCache(opts);
  ASSERT_NE(nullptr, tiny_rate);
  ASSERT_OK(tiny_rate->Insert("k", nullptr, 4096, nullptr));
  for (int i = 0; i < 64; ++i) {
    auto* h = tiny_rate->Lookup("k");
    ASSERT_NE(nullptr, h);
    tiny_rate->Release(h);
  }
  ASSERT_EQ(std::vector<uint64_t>{0},
            tiny_rate->GetQuickMRCStackDistanceHistogram());
}

TEST(LRUCacheQuickMRCTest, MultiShardAndSamplingProduceShardAlignedBins) {
  LRUCacheOptions opts;
  opts.capacity = 4096 * 64;
  opts.num_shard_bits = 2;  // 4 shards
  opts.metadata_charge_policy = kDontChargeCacheMetadata;
  opts.quick_mrc_enabled = true;
  opts.quick_mrc_max_bucket_size = 1;
  opts.quick_mrc_sampling_rate = 0.5;
  opts.quick_mrc_histogram_bin_size = 1;
  auto cache = NewLRUCache(opts);
  ASSERT_NE(nullptr, cache);

  for (int i = 0; i < 16; ++i) {
    ASSERT_OK(cache->Insert("k" + std::to_string(i), nullptr, 4096, nullptr));
  }
  for (int i = 0; i < 16; ++i) {
    for (int r = 0; r < 8; ++r) {
      auto* h = cache->Lookup("k" + std::to_string(i));
      ASSERT_NE(nullptr, h);
      cache->Release(h);
    }
  }
  const auto hist = cache->GetQuickMRCStackDistanceHistogram();
  ASSERT_FALSE(hist.empty());
  ASSERT_EQ(0U, hist.back());  // no complete misses
  for (size_t i = 0; i + 1 < hist.size(); ++i) {
    if (hist[i] != 0) {
      EXPECT_EQ(0U, (i + 1) % 4);
      EXPECT_EQ(0U, hist[i] % 2);  // weight == ceil(1 / 0.5) == 2
    }
  }
  EXPECT_GT(std::accumulate(hist.begin(), hist.end(), uint64_t{0}), 0U);
}

TEST(LRUCacheQuickMRCTest, CountsUnsampledHitsAndMissesAcrossResets) {
  LRUCacheOptions options;
  options.capacity = 1 << 20;
  options.num_shard_bits = 2;
  options.quick_mrc_enabled = true;
  options.quick_mrc_sampling_rate = 0.01;
  const auto cache = NewLRUCache(options);
  ASSERT_OK(cache->Insert("a", nullptr, 1, nullptr));
  for (int i = 0; i < 10; ++i) {
    auto* handle = cache->Lookup("a");
    ASSERT_NE(nullptr, handle);
    cache->Release(handle);
  }
  ASSERT_EQ(nullptr, cache->Lookup("b"));
  ASSERT_EQ(11U, cache->GetQuickMRCReferenceCount());
  cache->ResetQuickMRCStats();
  ASSERT_EQ(nullptr, cache->Lookup("c"));
  ASSERT_EQ(12U, cache->GetQuickMRCReferenceCount());
}

TEST(LRUCacheQuickMRCTest, AppendsCompleteMissBucket) {
  LRUCacheOptions options;
  options.capacity = 3;
  options.num_shard_bits = 0;
  options.quick_mrc_enabled = true;
  const auto cache = NewLRUCache(options);

  ASSERT_EQ(nullptr, cache->Lookup("x"));
  ASSERT_EQ(nullptr, cache->Lookup("y"));
  ASSERT_EQ(std::vector<uint64_t>{2},
            cache->GetQuickMRCStackDistanceHistogram());
  cache->ResetQuickMRCStats();
  ASSERT_EQ(std::vector<uint64_t>{0},
            cache->GetQuickMRCStackDistanceHistogram());
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
