#pragma once

#include <cstdint>

namespace drq {

// Counters updated with queue operations (under the queue mutex — consistent with state).
struct DurableQueueStats {
  std::uint64_t enqueue_ok = 0;
  std::uint64_t dequeue_ok = 0;
  std::uint64_t ack_ok = 0;
  std::uint64_t ack_noop = 0;  // ack <= already-acked watermark
  std::uint64_t wal_bytes_appended = 0;
  std::uint64_t wal_sync_count = 0;
  /// Bytes scanned during last successful open() recovery.
  std::uint64_t last_recovery_bytes_scanned = 0;
};

}  // namespace drq
