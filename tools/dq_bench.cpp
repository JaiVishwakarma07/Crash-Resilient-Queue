#include "drq/durable_queue.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <numeric>
#include <vector>

namespace fs = std::filesystem;

template <typename T>
static T percentile_sorted(const std::vector<T>& sorted, double pct) {
  if (sorted.empty()) {
    return T{};
  }
  const double pos = (pct / 100.0) * static_cast<double>(sorted.size() - 1);
  const std::size_t lo = static_cast<std::size_t>(std::floor(pos));
  const std::size_t hi = static_cast<std::size_t>(std::ceil(pos));
  if (lo == hi) {
    return sorted[lo];
  }
  const double t = pos - static_cast<double>(lo);
  return sorted[lo] + (sorted[hi] - sorted[lo]) * static_cast<T>(t);
}

int main(int argc, char** argv) {
  const fs::path path =
      (argc > 1) ? argv[1] : (fs::temp_directory_path() / "dq_bench.wal");
  const bool strict = (argc > 2 && std::string(argv[2]) == "sync");

  drq::DurableQueueOptions opt;
  opt.fsync_each_record = strict;

  const int n = (argc > 3) ? std::atoi(argv[3]) : 2000;
  std::vector<std::byte> payload(128, std::byte{0x5A});

  // --- Phase A: write + read in one session ---
  std::vector<double> us_enqueue;
  std::vector<double> us_dequeue_ack;
  us_enqueue.reserve(static_cast<std::size_t>(n));
  us_dequeue_ack.reserve(static_cast<std::size_t>(n));

  drq::DurableQueue q;
  if (auto e = q.open(path, true, opt)) {
    std::cerr << "open failed: " << *e << "\n";
    return 1;
  }

  std::string err;
  for (int i = 0; i < n; ++i) {
    auto t0 = std::chrono::steady_clock::now();
    std::uint64_t seq = 0;
    if (!q.enqueue(payload, seq, err)) {
      std::cerr << "enqueue: " << err << "\n";
      return 1;
    }
    auto t1 = std::chrono::steady_clock::now();
    us_enqueue.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
  }

  for (int i = 0; i < n; ++i) {
    drq::QueueMessage m;
    auto t0 = std::chrono::steady_clock::now();
    if (!q.try_dequeue(m)) {
      std::cerr << "dequeue short at " << i << "\n";
      return 1;
    }
    if (!q.ack(m.seq, err)) {
      std::cerr << "ack: " << err << "\n";
      return 1;
    }
    auto t1 = std::chrono::steady_clock::now();
    us_dequeue_ack.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
  }

  const auto st = q.stats_snapshot();
  q.close();

  auto summarize = [](std::vector<double> v, const char* label) {
    std::sort(v.begin(), v.end());
    const double sum = std::accumulate(v.begin(), v.end(), 0.0);
    const double mean = sum / static_cast<double>(v.size());
    std::cout << label << " µs: mean=" << mean << " p50=" << percentile_sorted(v, 50)
              << " p90=" << percentile_sorted(v, 90) << " p99=" << percentile_sorted(v, 99)
              << "\n";
  };

  std::cout << "--- dq_bench ---\n";
  std::cout << "wal_path=" << path << "\n";
  std::cout << "messages=" << n << " payload_B=" << payload.size()
            << " fsync_each_record=" << (strict ? "true" : "false") << "\n";
  summarize(us_enqueue, "enqueue");
  summarize(us_dequeue_ack, "dequeue+ack");
  std::cout << "wal_bytes_final=" << fs::file_size(path) << "\n";
  std::cout << "stats: wal_appended=" << st.wal_bytes_appended << " syncs=" << st.wal_sync_count
            << " recovery_scanned=" << st.last_recovery_bytes_scanned << "\n";

  // --- Phase B: cold recovery (reopen existing WAL) ---
  auto tr0 = std::chrono::steady_clock::now();
  drq::DurableQueue q2;
  if (auto e = q2.open(path, false, opt)) {
    std::cerr << "reopen: " << *e << "\n";
    return 1;
  }
  auto tr1 = std::chrono::steady_clock::now();
  const double reopen_ms =
      std::chrono::duration<double, std::milli>(tr1 - tr0).count();
  const auto st2 = q2.stats_snapshot();
  std::cout << "reopen_scan_ms=" << reopen_ms
            << " recovery_bytes=" << st2.last_recovery_bytes_scanned << "\n";
  q2.close();

  return 0;
}
