#include "drq/durable_queue.hpp"

#include "drq/record.hpp"
#include "drq/wal_file.hpp"

#include <algorithm>

namespace drq {

DurableQueue::DurableQueue() = default;

DurableQueue::~DurableQueue() { close(); }

void DurableQueue::close() {
  std::unique_lock<std::mutex> lock(mtx_);
  stopped_ = true;
  cv_work_.notify_all();
  cv_space_.notify_all();
  if (wal_) {
    wal_->close();
    wal_.reset();
  }
  open_ = false;
}

std::uint64_t DurableQueue::acked_seq() const {
  std::scoped_lock lock(mtx_);
  return acked_seq_;
}

std::uint64_t DurableQueue::next_seq_hint() const {
  std::scoped_lock lock(mtx_);
  return next_seq_;
}

std::uint64_t DurableQueue::pending_count() const {
  std::scoped_lock lock(mtx_);
  return pending_.size();
}

std::uint64_t DurableQueue::wal_file_size() const {
  std::scoped_lock lock(mtx_);
  if (!wal_) {
    return 0;
  }
  return wal_->file_size();
}

DurableQueueStats DurableQueue::stats_snapshot() const {
  std::scoped_lock lock(mtx_);
  return stats_;
}

std::optional<std::string> DurableQueue::recover_and_truncate_tail() {
  std::uint64_t off = 0;
  const std::uint64_t sz = wal_->file_size();
  std::uint64_t good_end = 0;

  std::uint64_t max_data_seq = 0;
  std::uint64_t acked = 0;
  std::deque<QueueMessage> rebuilt;

  std::vector<std::byte> header_buf(kRecordHeaderSize);

  while (off < sz) {
    const std::uint64_t remain = sz - off;
    if (remain < kRecordHeaderSize) {
      if (!wal_->truncate(good_end)) {
        return std::string("truncate (partial header) failed");
      }
      break;
    }

    if (!wal_->read_at(off, header_buf)) {
      return std::string("read header failed");
    }

    const auto plen_opt = record_payload_len_from_header(header_buf);
    if (!plen_opt) {
      if (off == good_end && off == 0) {
        return std::string("invalid WAL header (magic/version)");
      }
      return std::string("corrupt WAL: invalid record header mid-file");
    }

    const std::uint32_t payload_len = *plen_opt;
    const std::size_t total = record_total_size(payload_len);
    if (off + total > sz) {
      if (!wal_->truncate(good_end)) {
        return std::string("truncate (torn tail) failed");
      }
      break;
    }

    std::vector<std::byte> full(total);
    if (!wal_->read_at(off, full)) {
      return std::string("read full record failed");
    }

    DecodedRecord dr;
    std::size_t consumed = 0;
    if (!decode_record(full, dr, consumed) || consumed != total) {
      return std::string("corrupt WAL: CRC mismatch or decode error");
    }

    if (dr.type == RecordType::Data) {
      max_data_seq = std::max(max_data_seq, dr.seq);
      if (dr.seq > acked) {
        rebuilt.push_back(QueueMessage{dr.seq, std::move(dr.payload)});
      }
    } else if (dr.type == RecordType::AckWatermark) {
      if (dr.seq > acked) {
        acked = dr.seq;
      }
      while (!rebuilt.empty() && rebuilt.front().seq <= acked) {
        rebuilt.pop_front();
      }
    }

    good_end = off + total;
    off = good_end;
  }

  pending_ = std::move(rebuilt);
  acked_seq_ = acked;
  next_seq_ = std::max<std::uint64_t>(1, max_data_seq + 1);

  while (!pending_.empty() && pending_.front().seq <= acked_seq_) {
    pending_.pop_front();
  }

  stats_.last_recovery_bytes_scanned = good_end;
  return std::nullopt;
}

std::optional<std::string> DurableQueue::open(const std::filesystem::path& path,
                                             bool create_if_missing,
                                             const DurableQueueOptions& options) {
  close();

  std::scoped_lock lock(mtx_);
  path_ = path;
  options_ = options;
  stopped_ = false;
  stats_ = DurableQueueStats{};

  auto w = std::make_unique<WalFile>();
  if (auto e = WalFile::open(*w, path, create_if_missing)) {
    return e;
  }

  wal_ = std::move(w);
  if (auto e = recover_and_truncate_tail()) {
    wal_->close();
    wal_.reset();
    return e;
  }

  open_ = true;
  return std::nullopt;
}

bool DurableQueue::append_record(const std::vector<std::byte>& bytes, std::string& err) {
  const std::uint64_t tail_before = wal_->file_size();
  if (!wal_->append(bytes)) {
    err = "WAL append failed";
    static_cast<void>(wal_->truncate(tail_before));
    return false;
  }
  if (options_.fsync_each_record) {
    if (!wal_->sync()) {
      err = "WAL sync failed";
      static_cast<void>(wal_->truncate(tail_before));
      return false;
    }
    ++stats_.wal_sync_count;
  }
  stats_.wal_bytes_appended += static_cast<std::uint64_t>(bytes.size());
  return true;
}

bool DurableQueue::enqueue(std::span<const std::byte> payload, std::uint64_t& out_seq,
                           std::string& err) {
  if (payload.size() > options_.max_payload_bytes) {
    err = "payload too large";
    return false;
  }

  std::unique_lock<std::mutex> lock(mtx_);
  if (!open_ || stopped_) {
    err = "queue not open";
    return false;
  }

  if (options_.max_pending_messages > 0) {
    cv_space_.wait(lock, [this] {
      return stopped_ || !open_ ||
             pending_.size() < options_.max_pending_messages;
    });
    if (!open_ || stopped_) {
      err = "queue closed";
      return false;
    }
  }

  const std::uint64_t seq = next_seq_++;
  out_seq = seq;

  auto bytes = encode_record(RecordType::Data, seq, payload);
  if (!append_record(bytes, err)) {
    --next_seq_;
    return false;
  }

  pending_.push_back(QueueMessage{seq, std::vector<std::byte>(payload.begin(), payload.end())});
  ++stats_.enqueue_ok;
  cv_work_.notify_one();
  return true;
}

bool DurableQueue::try_dequeue(QueueMessage& out) {
  std::scoped_lock lock(mtx_);
  if (pending_.empty()) {
    return false;
  }
  out = std::move(pending_.front());
  pending_.pop_front();
  ++stats_.dequeue_ok;
  if (options_.max_pending_messages > 0) {
    cv_space_.notify_one();
  }
  return true;
}

bool DurableQueue::dequeue_wait(QueueMessage& out, std::chrono::milliseconds timeout) {
  std::unique_lock<std::mutex> lock(mtx_);
  const bool ready = cv_work_.wait_for(lock, timeout, [this] {
    return stopped_ || !pending_.empty();
  });
  if (!ready || pending_.empty()) {
    return false;
  }
  out = std::move(pending_.front());
  pending_.pop_front();
  ++stats_.dequeue_ok;
  if (options_.max_pending_messages > 0) {
    cv_space_.notify_one();
  }
  return true;
}

bool DurableQueue::ack(std::uint64_t watermark, std::string& err) {
  std::unique_lock<std::mutex> lock(mtx_);
  if (!open_ || stopped_) {
    err = "queue not open";
    return false;
  }

  const std::uint64_t high = next_seq_ - 1;
  if (watermark > high) {
    err = "watermark beyond last enqueued seq";
    return false;
  }

  if (watermark <= acked_seq_) {
    ++stats_.ack_noop;
    return true;
  }

  auto bytes = encode_record(RecordType::AckWatermark, watermark, {});
  if (!append_record(bytes, err)) {
    return false;
  }

  acked_seq_ = watermark;
  ++stats_.ack_ok;
  while (!pending_.empty() && pending_.front().seq <= watermark) {
    pending_.pop_front();
  }
  if (options_.max_pending_messages > 0) {
    cv_space_.notify_all();
  }
  return true;
}

}  // namespace drq
