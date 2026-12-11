// Replay the actual QuickMRC LRU hooks and independent capacity caches on the
// same ordered user-data-block trace. This is a diagnostic simulator, not a
// reconstruction of every live RocksDB cache lookup or pinned block.
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "rocksdb/env.h"
#include "rocksdb/trace_reader_writer.h"
#include "trace_replay/block_cache_tracer.h"
#include "utilities/simulator_cache/cache_simulator.h"

namespace r = ROCKSDB_NAMESPACE;

struct Experiment {
  std::shared_ptr<r::Cache> quick;
  r::CacheSimulator simulated;
  std::vector<uint64_t> capacities;
  std::vector<std::unique_ptr<r::CacheSimulator>> references;
  const uint64_t bin_bytes;

  Experiment(uint64_t physical_bytes, int shard_bits, double sampling,
             const std::vector<uint64_t>& sizes, uint32_t bin_units = 256)
      : quick(MakeCache(physical_bytes, shard_bits, sampling, true, bin_units)),
        simulated(nullptr, quick),
        capacities(sizes),
        bin_bytes(static_cast<uint64_t>(bin_units) * 4096) {
    for (uint64_t bytes : capacities) {
      references.emplace_back(new r::CacheSimulator(
          nullptr, MakeCache(bytes, shard_bits, sampling, false, bin_units)));
    }
  }

  static std::shared_ptr<r::Cache> MakeCache(uint64_t bytes, int bits,
                                             double rate, bool quick,
                                             uint32_t bin_units) {
    r::LRUCacheOptions options;
    options.capacity = bytes;
    options.num_shard_bits = bits;
    options.high_pri_pool_ratio = 0;
    options.metadata_charge_policy = r::kDontChargeCacheMetadata;
    options.quick_mrc_enabled = quick;
    options.quick_mrc_sampling_rate = rate;
    options.quick_mrc_histogram_bin_size = bin_units;  // 4 KiB units per shard
    return r::NewLRUCache(options);
  }

  void Access(const r::BlockCacheTraceRecord& record) {
    simulated.Access(record);
    for (auto& ref : references) ref->Access(record);
  }

  void Reset() {
    quick->ResetQuickMRCStats();
    simulated.reset_counter();
    for (auto& ref : references) ref->reset_counter();
  }

  void Write(std::ofstream& out, uint64_t window, uint64_t start,
             uint64_t end, uint64_t crossings) {
    const auto histogram = quick->GetQuickMRCStackDistanceHistogram();
    if (histogram.empty()) throw std::runtime_error("missing histogram tail");
    uint64_t total = 0;
    for (auto count : histogram) total += count;
    const size_t bins = histogram.size() - 1;
    for (size_t i = 0; i < capacities.size(); ++i) {
      const auto& stats = references[i]->miss_ratio_stats();
      const uint64_t grid_points = capacities[i] / bin_bytes;
      const bool supported = total && grid_points && grid_points <= bins;
      double estimate = 0;
      if (supported) {
        uint64_t hits = 0;
        for (size_t j = 0; j < grid_points; ++j) hits += histogram[j];
        estimate = 1.0 - static_cast<double>(hits) / total;
      }
      out << window << ',' << start << ',' << end << ',' << crossings << ','
          << capacities[i] << ',' << stats.total_accesses() << ','
          << stats.total_misses() << ',' << bins << ',' << total << ','
          << histogram.back() << ',' << (supported ? 1 : 0) << ',';
      if (supported) out << estimate;
      out << '\n';
    }
  }
};

static int SelfTest() {
  constexpr uint64_t block = 4096;
  Experiment e(block, 0, 1.0, {block});
  r::BlockCacheTraceRecord record;
  record.block_type = r::TraceType::kBlockTraceDataBlock;
  record.caller = r::TableReaderCaller::kUserGet;
  record.block_size = block;
  record.block_key = "a";
  e.Access(record);  // cold miss, admitted
  e.Access(record);  // hit
  record.block_key = "b";
  record.no_insert = r::Boolean::kTrue;
  e.Access(record);  // no-fill miss
  e.Access(record);  // still a miss
  record.block_key = "a";
  e.Access(record);  // still a hit
  const auto& first = e.references[0]->miss_ratio_stats();
  if (first.total_accesses() != 5 || first.total_misses() != 3) return 1;
  auto h = e.quick->GetQuickMRCStackDistanceHistogram();
  uint64_t total = 0;
  for (auto count : h) total += count;
  if (total != 5 || h.back() != 3) return 2;
  e.Reset();
  e.Access(record);  // resident cache survives reset
  const auto& after = e.references[0]->miss_ratio_stats();
  h = e.quick->GetQuickMRCStackDistanceHistogram();
  if (after.total_accesses() != 1 || after.total_misses() != 0 ||
      h.size() < 2 || h.back() != 0 || h[0] != 1) return 3;
  std::puts("PASS: independent counts, no-fill and reset/warm-cache semantics");
  return 0;
}

int main(int argc, char** argv) {
  if (argc == 2 && std::string(argv[1]) == "--self-test") return SelfTest();
  if (argc != 8 && argc != 9) {
    std::fprintf(stderr, "Usage: %s TRACE OUTPUT RATE SHARD_BITS "
        "PHYSICAL_BYTES WARMUP_SECONDS WINDOW_SECONDS [BIN_UNITS]\n", argv[0]);
    return 2;
  }
  const double rate = std::strtod(argv[3], nullptr);
  const int bits = std::atoi(argv[4]);
  const uint64_t physical = std::strtoull(argv[5], nullptr, 10);
  const uint64_t warmup = std::strtoull(argv[6], nullptr, 10) * 1000000;
  const uint64_t duration = std::strtoull(argv[7], nullptr, 10) * 1000000;
  const auto bin_units = argc == 9 ? std::strtoul(argv[8], nullptr, 10) : 256;
  if (!(rate > 0 && rate <= 1) || bits < 0 || bits > 6 || !physical ||
      !duration || !bin_units || bin_units > UINT32_MAX) return 2;
  const uint64_t m = 1024 * 1024;
  Experiment experiment(physical, bits, rate,
      {m, 2*m, 4*m, 8*m, 12*m, 16*m, 32*m, 64*m, 96*m,
       physical, 128*m, 192*m, 256*m, 512*m}, static_cast<uint32_t>(bin_units));
  std::unique_ptr<r::TraceReader> file;
  auto status = r::NewFileTraceReader(r::Env::Default(), r::EnvOptions(),
                                     argv[1], &file);
  if (!status.ok()) { std::fprintf(stderr, "%s\n", status.ToString().c_str()); return 1; }
  r::BlockCacheTraceReader reader(std::move(file));
  r::BlockCacheTraceHeader header;
  status = reader.ReadHeader(&header);
  if (!status.ok()) { std::fprintf(stderr, "%s\n", status.ToString().c_str()); return 1; }
  std::ofstream out(argv[2]);
  if (!out) return 1;
  out << std::setprecision(17);
  out << "window,start_us,end_us,cross_boundary_timestamps,capacity_bytes,"
         "references,reference_misses,finite_bins,histogram_total,complete_misses,"
         "supported,quickmrc_miss_fraction\n";
  bool started = false, measuring = false;
  uint64_t start = 0, boundary = 0, windows = 0, eligible = 0, all = 0;
  uint64_t crossings = 0, last = 0, reversals = 0;
  while (true) {
    r::BlockCacheTraceRecord record;
    status = reader.ReadAccess(&record);
    if (status.IsIncomplete() && status.getState() == nullptr) break;
    if (!status.ok()) {
      std::fprintf(stderr, "Bad trace at record %llu: %s\n",
                   static_cast<unsigned long long>(all), status.ToString().c_str());
      return 1;
    }
    ++all;
    if (!r::BlockCacheTraceHelper::IsUserDataBlockAccess(record.block_type,
                                                         record.caller)) continue;
    ++eligible;
    if (started && record.access_timestamp < last) ++reversals;
    last = record.access_timestamp;
    if (!started) {
      started = true;
      start = record.access_timestamp;
      boundary = start + warmup;
    }
    if (!measuring && record.access_timestamp >= boundary) {
      experiment.Reset();
      measuring = true;
      start = boundary;
      boundary = start + duration;
    }
    while (measuring && record.access_timestamp >= boundary) {
      experiment.Write(out, windows++, start, boundary, crossings);
      experiment.Reset();
      crossings = 0;
      start = boundary;
      boundary += duration;
    }
    if (measuring && record.access_timestamp < start) ++crossings;
    experiment.Access(record);
  }
  // An incomplete last window is deliberately not scored.
  std::printf("records=%llu eligible=%llu complete_windows=%llu "
              "timestamp_reversals=%llu tail_us=%llu\n",
      static_cast<unsigned long long>(all),
      static_cast<unsigned long long>(eligible),
      static_cast<unsigned long long>(windows),
      static_cast<unsigned long long>(reversals),
      static_cast<unsigned long long>(measuring && last >= start ? last-start : 0));
  return out && windows ? 0 : 1;
}
