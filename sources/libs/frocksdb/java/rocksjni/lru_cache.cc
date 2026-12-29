// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// This file implements the "bridge" between Java and C++ for
// ROCKSDB_NAMESPACE::LRUCache.

#include "cache/lru_cache.h"

#include <jni.h>

#include <cstdint>
#include <limits>
#include <new>
#include <stdexcept>
#include <vector>

#include "cache/shards_mrc_estimator.h"
#include "include/org_rocksdb_LRUCache.h"

namespace {

void ThrowJavaException(JNIEnv* env, const char* class_name,
                        const char* message) {
  jclass cls = env->FindClass(class_name);
  if (cls != nullptr) {
    env->ThrowNew(cls, message);
  }
}

ROCKSDB_NAMESPACE::Cache* UnwrapCache(JNIEnv* env, jlong jhandle) {
  auto* sptr_lru_cache =
      reinterpret_cast<std::shared_ptr<ROCKSDB_NAMESPACE::Cache>*>(jhandle);
  if (sptr_lru_cache == nullptr || *sptr_lru_cache == nullptr) {
    ThrowJavaException(env, "java/lang/IllegalStateException",
                       "LRUCache native handle is null");
    return nullptr;
  }
  return sptr_lru_cache->get();
}

jlongArray ToJLongArray(JNIEnv* env, const std::vector<uint64_t>& values) {
  if (values.size() > static_cast<size_t>(std::numeric_limits<jsize>::max())) {
    ThrowJavaException(env, "java/lang/OutOfMemoryError",
                       "Histogram size exceeds Java array limit");
    return nullptr;
  }
  const jsize len = static_cast<jsize>(values.size());
  jlongArray result = env->NewLongArray(len);
  if (result == nullptr || len == 0) {
    return result;
  }
  std::vector<jlong> java_values(values.begin(), values.end());
  env->SetLongArrayRegion(result, 0, len, java_values.data());
  return result;
}

jlong WrapNewCache(JNIEnv* env,
                   std::shared_ptr<ROCKSDB_NAMESPACE::Cache> cache) {
  if (cache == nullptr) {
    ThrowJavaException(env, "java/lang/IllegalArgumentException",
                       "Invalid LRUCache parameters");
    return 0;
  }
  return reinterpret_cast<jlong>(
      new std::shared_ptr<ROCKSDB_NAMESPACE::Cache>(std::move(cache)));
}

}  // namespace

/*
 * Class:     org_rocksdb_LRUCache
 * Method:    newLRUCache
 * Signature: (JIZD)J
 */
jlong Java_org_rocksdb_LRUCache_newLRUCache(JNIEnv* env, jclass /*jcls*/,
                                            jlong jcapacity,
                                            jint jnum_shard_bits,
                                            jboolean jstrict_capacity_limit,
                                            jdouble jhigh_pri_pool_ratio) {
  if (jcapacity < 0) {
    ThrowJavaException(env, "java/lang/IllegalArgumentException",
                       "capacity must be >= 0");
    return 0;
  }
  try {
    return WrapNewCache(env, ROCKSDB_NAMESPACE::NewLRUCache(
                                 static_cast<size_t>(jcapacity),
                                 static_cast<int>(jnum_shard_bits),
                                 static_cast<bool>(jstrict_capacity_limit),
                                 static_cast<double>(jhigh_pri_pool_ratio)));
  } catch (const std::bad_alloc& e) {
    ThrowJavaException(env, "java/lang/OutOfMemoryError", e.what());
    return 0;
  }
}

jlong Java_org_rocksdb_LRUCache_newLRUCacheWithQuickMRC(
    JNIEnv* env, jclass /*jcls*/, jlong jcapacity, jint jnum_shard_bits,
    jboolean jstrict_capacity_limit, jdouble jhigh_pri_pool_ratio,
    jboolean jquick_mrc_enabled, jint jquick_mrc_max_bucket_size,
    jint jquick_mrc_ghost_cache_multiplier, jdouble jquick_mrc_sampling_rate,
    jint jquick_mrc_histogram_bin_size) {
  if (jcapacity < 0 || jquick_mrc_max_bucket_size < 0 ||
      jquick_mrc_ghost_cache_multiplier < 0 ||
      jquick_mrc_histogram_bin_size < 0) {
    ThrowJavaException(env, "java/lang/IllegalArgumentException",
                       "LRUCache/QuickMRC numeric arguments must be >= 0");
    return 0;
  }
  try {
    return WrapNewCache(
        env,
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
  } catch (const std::bad_alloc& e) {
    ThrowJavaException(env, "java/lang/OutOfMemoryError", e.what());
    return 0;
  }
}

jlongArray Java_org_rocksdb_LRUCache_getStackDistanceHistogram(
    JNIEnv* env, jclass /*jcls*/, jlong jhandle) {
  ROCKSDB_NAMESPACE::Cache* cache = UnwrapCache(env, jhandle);
  if (cache == nullptr) {
    return nullptr;
  }
  try {
    return ToJLongArray(env, cache->GetQuickMRCStackDistanceHistogram());
  } catch (const std::bad_alloc& e) {
    ThrowJavaException(env, "java/lang/OutOfMemoryError", e.what());
    return nullptr;
  }
}

jlong Java_org_rocksdb_LRUCache_getQuickMRCReferenceCount(JNIEnv* env, jclass,
                                                          jlong jhandle) {
  ROCKSDB_NAMESPACE::Cache* cache = UnwrapCache(env, jhandle);
  if (cache == nullptr) {
    return 0;
  }
  return static_cast<jlong>(cache->GetQuickMRCReferenceCount());
}

void Java_org_rocksdb_LRUCache_resetQuickMRCStats(JNIEnv* env, jclass /*jcls*/,
                                                  jlong jhandle) {
  ROCKSDB_NAMESPACE::Cache* cache = UnwrapCache(env, jhandle);
  if (cache == nullptr) {
    return;
  }
  cache->ResetQuickMRCStats();
}

/*
 * Class:     org_rocksdb_LRUCache
 * Method:    enableShardsMrc
 * Signature: (JDJJJ)V
 */
void Java_org_rocksdb_LRUCache_enableShardsMrc(
    JNIEnv* env, jclass /*jcls*/, jlong jhandle, jdouble jsampling_rate,
    jlong jhash_seed, jlong jbin_bytes, jlong jmax_distance_bytes) {
  ROCKSDB_NAMESPACE::Cache* cache = UnwrapCache(env, jhandle);
  if (cache == nullptr) {
    return;
  }
  if (!(jsampling_rate > 0.0 && jsampling_rate <= 1.0) || jbin_bytes <= 0 ||
      jmax_distance_bytes <= 0) {
    ThrowJavaException(
        env, "java/lang/IllegalArgumentException",
        "Require 0 < samplingRate <= 1, binBytes > 0, maxDistanceBytes > 0");
    return;
  }
  try {
    cache->SetShardsMrcEstimator(
        std::make_shared<ROCKSDB_NAMESPACE::ShardsMrcEstimator>(
            static_cast<double>(jsampling_rate),
            static_cast<uint64_t>(jhash_seed),
            static_cast<uint64_t>(jbin_bytes),
            static_cast<uint64_t>(jmax_distance_bytes)));
  } catch (const std::invalid_argument& e) {
    ThrowJavaException(env, "java/lang/IllegalArgumentException", e.what());
  } catch (const std::bad_alloc& e) {
    ThrowJavaException(env, "java/lang/OutOfMemoryError", e.what());
  }
}

/*
 * Class:     org_rocksdb_LRUCache
 * Method:    getShardsMrcHistogram
 * Signature: (J)[J
 */
jlongArray Java_org_rocksdb_LRUCache_getShardsMrcHistogram(JNIEnv* env,
                                                           jclass /*jcls*/,
                                                           jlong jhandle) {
  ROCKSDB_NAMESPACE::Cache* cache = UnwrapCache(env, jhandle);
  if (cache == nullptr) {
    return nullptr;
  }
  try {
    ROCKSDB_NAMESPACE::ShardsMrcEstimator* estimator =
        cache->shards_mrc_estimator();
    std::vector<uint64_t> snapshot;
    if (estimator != nullptr) {
      snapshot = estimator->Snapshot();
    }
    return ToJLongArray(env, snapshot);
  } catch (const std::bad_alloc& e) {
    ThrowJavaException(env, "java/lang/OutOfMemoryError", e.what());
    return nullptr;
  }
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
