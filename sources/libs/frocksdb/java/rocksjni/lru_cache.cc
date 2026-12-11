// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// This file implements the "bridge" between Java and C++ for
// ROCKSDB_NAMESPACE::LRUCache.

#include <jni.h>
#include <vector>

#include "cache/lru_cache.h"
#include "cache/shards_mrc_estimator.h"
#include "include/org_rocksdb_LRUCache.h"

/*
 * Class:     org_rocksdb_LRUCache
 * Method:    newLRUCache
 * Signature: (JIZD)J
 */
// AGENT NOTE: MUST FIX: NewLRUCache returns nullptr on invalid num_shard_bits (>= 20),
// high_pri_pool_ratio, or QuickMRC parameters (even when quick_mrc_enabled == false),
// yet JNI wraps the empty shared_ptr in a non-zero handle without throwing a Java
// exception -> JVM SIGSEGV on first method call. Also negative jint/jlong args cast to
// unsigned size_t/uint32_t without checks.
jlong Java_org_rocksdb_LRUCache_newLRUCache(JNIEnv* /*env*/, jclass /*jcls*/,
                                            jlong jcapacity,
                                            jint jnum_shard_bits,
                                            jboolean jstrict_capacity_limit,
                                            jdouble jhigh_pri_pool_ratio) {
  auto* sptr_lru_cache = new std::shared_ptr<ROCKSDB_NAMESPACE::Cache>(
      ROCKSDB_NAMESPACE::NewLRUCache(
          static_cast<size_t>(jcapacity), static_cast<int>(jnum_shard_bits),
          static_cast<bool>(jstrict_capacity_limit),
          static_cast<double>(jhigh_pri_pool_ratio)));
  return reinterpret_cast<jlong>(sptr_lru_cache);
}

jlong Java_org_rocksdb_LRUCache_newLRUCacheWithQuickMRC(
    JNIEnv* /*env*/, jclass /*jcls*/, jlong jcapacity, jint jnum_shard_bits,
    jboolean jstrict_capacity_limit, jdouble jhigh_pri_pool_ratio,
    jboolean jquick_mrc_enabled, jint jquick_mrc_max_bucket_size,
    jint jquick_mrc_ghost_cache_multiplier, jdouble jquick_mrc_sampling_rate,
    jint jquick_mrc_histogram_bin_size) {
  auto* sptr_lru_cache = new std::shared_ptr<ROCKSDB_NAMESPACE::Cache>(
      ROCKSDB_NAMESPACE::NewLRUCache(
          static_cast<size_t>(jcapacity), static_cast<int>(jnum_shard_bits),
          static_cast<bool>(jstrict_capacity_limit),
          static_cast<double>(jhigh_pri_pool_ratio), nullptr,
          ROCKSDB_NAMESPACE::kDefaultToAdaptiveMutex,
          ROCKSDB_NAMESPACE::kDefaultCacheMetadataChargePolicy,
          static_cast<bool>(jquick_mrc_enabled),
          static_cast<uint32_t>(jquick_mrc_max_bucket_size),
          static_cast<uint32_t>(jquick_mrc_ghost_cache_multiplier),
          static_cast<double>(jquick_mrc_sampling_rate),
          static_cast<uint32_t>(jquick_mrc_histogram_bin_size)));
  return reinterpret_cast<jlong>(sptr_lru_cache);
}

// AGENT NOTE: MUST FIX: Missing C++ try/catch (std::bad_alloc&) across extern "C" JNI
// boundary in getStackDistanceHistogram/enableShardsMrc/getShardsMrcHistogram (e.g.
// unbounded num_bins in enableShardsMrc kills the JVM via std::terminate), and unchecked
// static_cast<jsize>(size) truncates lengths > INT32_MAX. Also missing null-check on
// *sptr_lru_cache / *cache across getStackDistanceHistogram, getQuickMRCReferenceCount,
// resetQuickMRCStats, enableShardsMrc, and getShardsMrcHistogram if NewLRUCache failed.
jlongArray Java_org_rocksdb_LRUCache_getStackDistanceHistogram(
    JNIEnv* env, jclass /*jcls*/, jlong jhandle) {
  auto* sptr_lru_cache =
      reinterpret_cast<std::shared_ptr<ROCKSDB_NAMESPACE::Cache>*>(jhandle);
  std::vector<uint64_t> histogram =
      (*sptr_lru_cache)->GetQuickMRCStackDistanceHistogram();
  jlongArray result = env->NewLongArray(static_cast<jsize>(histogram.size()));
  if (result == nullptr || histogram.empty()) {
    return result;
  }
  std::vector<jlong> java_histogram(histogram.begin(), histogram.end());
  env->SetLongArrayRegion(result, 0, static_cast<jsize>(java_histogram.size()),
                          java_histogram.data());
  return result;
}

jlong Java_org_rocksdb_LRUCache_getQuickMRCReferenceCount(JNIEnv*, jclass,
                                                          jlong jhandle) {
  auto* cache =
      reinterpret_cast<std::shared_ptr<ROCKSDB_NAMESPACE::Cache>*>(jhandle);
  return static_cast<jlong>((*cache)->GetQuickMRCReferenceCount());
}

void Java_org_rocksdb_LRUCache_resetQuickMRCStats(JNIEnv* /*env*/,
                                                   jclass /*jcls*/,
                                                   jlong jhandle) {
  auto* sptr_lru_cache =
      reinterpret_cast<std::shared_ptr<ROCKSDB_NAMESPACE::Cache>*>(jhandle);
  (*sptr_lru_cache)->ResetQuickMRCStats();
}

/*
 * Class:     org_rocksdb_LRUCache
 * Method:    enableShardsMrc
 * Signature: (JDJJJ)V
 */
void Java_org_rocksdb_LRUCache_enableShardsMrc(
    JNIEnv* /*env*/, jclass /*jcls*/, jlong jhandle, jdouble jsampling_rate,
    jlong jhash_seed, jlong jbin_bytes, jlong jmax_distance_bytes) {
  auto* sptr_lru_cache =
      reinterpret_cast<std::shared_ptr<ROCKSDB_NAMESPACE::Cache>*>(jhandle);
  (*sptr_lru_cache)
      ->SetShardsMrcEstimator(
          std::make_shared<ROCKSDB_NAMESPACE::ShardsMrcEstimator>(
              static_cast<double>(jsampling_rate),
              static_cast<uint64_t>(jhash_seed),
              static_cast<uint64_t>(jbin_bytes),
              static_cast<uint64_t>(jmax_distance_bytes)));
}

/*
 * Class:     org_rocksdb_LRUCache
 * Method:    getShardsMrcHistogram
 * Signature: (J)[J
 */
jlongArray Java_org_rocksdb_LRUCache_getShardsMrcHistogram(JNIEnv* env,
                                                           jclass /*jcls*/,
                                                           jlong jhandle) {
  auto* sptr_lru_cache =
      reinterpret_cast<std::shared_ptr<ROCKSDB_NAMESPACE::Cache>*>(jhandle);
  ROCKSDB_NAMESPACE::ShardsMrcEstimator* estimator =
      (*sptr_lru_cache)->shards_mrc_estimator();
  std::vector<uint64_t> snapshot;
  if (estimator != nullptr) {
    snapshot = estimator->Snapshot();
  }
  jlongArray result = env->NewLongArray(static_cast<jsize>(snapshot.size()));
  if (result == nullptr || snapshot.empty()) {
    return result;
  }
  std::vector<jlong> java_snapshot(snapshot.begin(), snapshot.end());
  env->SetLongArrayRegion(result, 0, static_cast<jsize>(java_snapshot.size()),
                          java_snapshot.data());
  return result;
}

/*
 * Class:     org_rocksdb_LRUCache
 * Method:    disposeInternal
 * Signature: (J)V
 */
void Java_org_rocksdb_LRUCache_disposeInternal(JNIEnv* /*env*/,
                                               jobject /*jobj*/,
                                               jlong jhandle) {
  auto* sptr_lru_cache =
      reinterpret_cast<std::shared_ptr<ROCKSDB_NAMESPACE::Cache>*>(jhandle);
  delete sptr_lru_cache;  // delete std::shared_ptr
}
