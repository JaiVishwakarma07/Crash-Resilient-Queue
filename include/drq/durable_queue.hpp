#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "drq/stats.hpp"

namespace drq {

class WalFile;

struct QueueMessage {
  std::uint64_t seq = 0;
  std::vector<std::byte> payload;
};

struct DurableQueueOptions {
  // If true, enqueue/ack return only after data is flushed (strict durability).
  bool fsync_each_record = true;
  std::size_t max_payload_bytes = 16 * 1024 * 1024;
  // Max undelivered messages in memory (backpressure). 0 = unlimited.
  std::size_t max_pending_messages = 0;
};

// At-least-once FIFO job queue backed by a write-ahead log. Watermark ack.
class DurableQueue {
 public:
  DurableQueue();
  ~DurableQueue();

  DurableQueue(const DurableQueue&) = delete;
  DurableQueue& operator=(const DurableQueue&) = delete;
  DurableQueue(DurableQueue&&) = delete;
  DurableQueue& operator=(DurableQueue&&) = delete;

  // Opens WAL at path. Creates new log if create_if_missing.
  [[nodiscard]] std::optional<std::string> open(const std::filesystem::path& path,
                                                bool create_if_missing,
                                                const DurableQueueOptions& options = {});

  void close();

  [[nodiscard]] bool enqueue(std::span<const std::byte> payload, std::uint64_t& out_seq,
                             std::string& err);

  [[nodiscard]] bool try_dequeue(QueueMessage& out);

  // Blocks until a message is available, timeout elapses, or close().
  // Returns false on timeout or closed empty.
  [[nodiscard]] bool dequeue_wait(QueueMessage& out, std::chrono::milliseconds timeout);

  // Durably records that all messages with seq <= watermark are complete.
  [[nodiscard]] bool ack(std::uint64_t watermark, std::string& err);

  [[nodiscard]] std::uint64_t acked_seq() const;
  [[nodiscard]] std::uint64_t next_seq_hint() const;
  [[nodiscard]] std::uint64_t pending_count() const;
  [[nodiscard]] std::uint64_t wal_file_size() const;

  [[nodiscard]] DurableQueueStats stats_snapshot() const;

 private:
  [[nodiscard]] std::optional<std::string> recover_and_truncate_tail();
  [[nodiscard]] bool append_record(const std::vector<std::byte>& bytes, std::string& err);

  std::filesystem::path path_;
  DurableQueueOptions options_;
  std::unique_ptr<WalFile> wal_;

  std::deque<QueueMessage> pending_;
  std::uint64_t acked_seq_ = 0;
  std::uint64_t next_seq_ = 1;

  mutable std::mutex mtx_;
  std::condition_variable cv_work_;
  std::condition_variable cv_space_;
  bool open_ = false;
  bool stopped_ = false;

  DurableQueueStats stats_{};
};

}  // namespace drq
