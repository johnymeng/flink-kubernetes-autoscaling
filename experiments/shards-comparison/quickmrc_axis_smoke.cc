// Focused native regression for whole-cache QuickMRC histogram coordinates.
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <numeric>
#include <string>

#include "cache/sharded_cache.h"
#include "rocksdb/cache.h"
#include "util/coding.h"

namespace r = ROCKSDB_NAMESPACE;

static uint64_t Run(const std::shared_ptr<r::Cache>& cache) {
  uint64_t misses = 0;
  for (int pass = 0; pass < 2; ++pass) {
    for (int i = 0; i < 512; ++i) {
      std::string key;
      r::PutFixed32(&key, i);
      for (int repeat = 0; repeat < 2; ++repeat) {
        auto* handle = cache->Lookup(key);
        if (handle) {
          cache->Release(handle);
        } else {
          ++misses;
          auto status = cache->Insert(key, nullptr, 4096, nullptr);
          if (!status.ok()) throw std::runtime_error(status.ToString());
        }
      }
    }
  }
  return misses;
}

int main() {
  int cases = 0;
  for (int bits : {0, 1, 4, -1}) {
    for (uint32_t bin : {1U, 8U}) {
      r::LRUCacheOptions options;
      options.capacity = 8 << 20;
      options.num_shard_bits = bits;
      options.high_pri_pool_ratio = 0;
      options.metadata_charge_policy = r::kDontChargeCacheMetadata;
      options.quick_mrc_enabled = true;
      options.quick_mrc_max_bucket_size = 1;
      options.quick_mrc_sampling_rate = 1;
      options.quick_mrc_histogram_bin_size = bin;
      auto measured = r::NewLRUCache(options);
      if (Run(measured) != 512) return 1;
      const auto histogram = measured->GetQuickMRCStackDistanceHistogram();
      if (histogram.empty() || histogram.back() != 512 ||
          std::accumulate(histogram.begin(), histogram.end(), uint64_t{0}) != 2048)
        return 2;
      const auto num_shards =
          size_t{1} << (bits < 0 ? r::GetDefaultCacheShardBits(8 << 20) : bits);
      for (size_t i = 0; i + 1 < histogram.size(); ++i)
        if (histogram[i] && (i + 1) % num_shards) return 3;
      options.quick_mrc_enabled = false;
      for (size_t capacity : {size_t{1} << 20, size_t{4} << 20}) {
        options.capacity = capacity;
        auto actual = Run(r::NewLRUCache(options));
        auto fitting = std::min(histogram.size() - 1, capacity / (bin * 4096));
        auto predicted = std::accumulate(histogram.begin() + fitting,
                                         histogram.end(), uint64_t{0});
        if (actual != predicted) {
          std::fprintf(stderr, "bits=%d bin=%u capacity=%zu expected=%llu actual=%llu\n",
                       bits, bin, capacity, (unsigned long long) predicted,
                       (unsigned long long) actual);
          return 4;
        }
        ++cases;
      }
    }
  }
  std::printf("PASS: %d whole-cache QuickMRC/reference capacity cases\n", cases);
}
