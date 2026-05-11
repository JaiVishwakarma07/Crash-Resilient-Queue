#include "drq/durable_queue.hpp"
#include "drq/record.hpp"
#include "drq/wal_file.hpp"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

static int failures = 0;

#define CHECK(cond, msg)                                    \
  do {                                                      \
    if (!(cond)) {                                          \
      std::cerr << "FAIL: " << msg << " at " << __LINE__;  \
      ++failures;                                           \
    }                                                       \
  } while (0)

#define OPEN_OK(q, path, create, opts)                       \
  do {                                                       \
    auto _open_err = (q).open(path, create, opts);           \
    if (_open_err) {                                         \
      std::cerr << "OPEN FAIL: " << *_open_err << "\n";      \
      ++failures;                                            \
    }                                                        \
  } while (0)

static void test_record_roundtrip() {
  std::vector<std::byte> payload = {std::byte{'a'}, std::byte{'b'}};
  auto enc = drq::encode_record(drq::RecordType::Data, 42, payload);
  drq::DecodedRecord out;
  std::size_t consumed = 0;
  CHECK(drq::decode_record(enc, out, consumed), "decode");
  CHECK(consumed == enc.size(), "consumed size");
  CHECK(out.seq == 42, "seq");
  CHECK(out.type == drq::RecordType::Data, "type");
  CHECK(out.payload == payload, "payload");
}

static void test_enqueue_dequeue_ack(fs::path dir) {
  const auto path = dir / "q1.wal";
  drq::DurableQueue q;
  std::string err;
  OPEN_OK(q, path, true, {});

  std::uint64_t seq = 0;
  std::vector<std::byte> hello = {std::byte{'h'}, std::byte{'i'}};
  CHECK(q.enqueue(hello, seq, err), err);
  CHECK(seq == 1, "first seq");

  drq::QueueMessage m;
  CHECK(q.try_dequeue(m), "dequeue");
  CHECK(m.seq == 1, "msg seq");
  CHECK(m.payload == hello, "msg bytes");

  CHECK(q.ack(1, err), err);
  CHECK(!q.try_dequeue(m), "empty after ack");

  q.close();
}

static void test_recover_after_close(fs::path dir) {
  const auto path = dir / "q2.wal";
  {
    drq::DurableQueue q;
    std::string err;
    OPEN_OK(q, path, true, {});
    std::uint64_t seq = 0;
    std::vector<std::byte> a = {std::byte{1}};
    std::vector<std::byte> b = {std::byte{2}};
    CHECK(q.enqueue(a, seq, err), err);
    CHECK(q.enqueue(b, seq, err), err);
    q.close();
  }
  {
    drq::DurableQueue q;
    std::string err;
    OPEN_OK(q, path, false, {});
    drq::QueueMessage m;
    CHECK(q.try_dequeue(m), "recover dequeue 1");
    CHECK(m.seq == 1 && m.payload.size() == 1 && m.payload[0] == std::byte{1}, "first");
    CHECK(q.try_dequeue(m), "recover dequeue 2");
    CHECK(m.seq == 2, "second seq");
    CHECK(q.ack(2, err), err);
    q.close();
  }
  {
    drq::DurableQueue q;
    std::string err;
    OPEN_OK(q, path, false, {});
    drq::QueueMessage m;
    CHECK(!q.try_dequeue(m), "nothing after full ack");
    q.close();
  }
}

static void test_dequeue_without_ack_reappears(fs::path dir) {
  const auto path = dir / "q3.wal";
  {
    drq::DurableQueue q;
    std::string err;
    OPEN_OK(q, path, true, {});
    std::uint64_t seq = 0;
    std::vector<std::byte> p = {std::byte{'x'}};
    CHECK(q.enqueue(p, seq, err), err);
    drq::QueueMessage m;
    CHECK(q.try_dequeue(m), "dequeue");
    CHECK(m.seq == 1, "seq");
    // crash before ack — close without ack
    q.close();
  }
  {
    drq::DurableQueue q;
    std::string err;
    OPEN_OK(q, path, false, {});
    drq::QueueMessage m;
    CHECK(q.try_dequeue(m), "message back");
    CHECK(m.seq == 1, "same seq");
    CHECK(q.ack(1, err), err);
    q.close();
  }
}

static void test_torn_tail_truncates(fs::path dir) {
  const auto path = dir / "q4.wal";
  {
    drq::DurableQueue q;
    std::string err;
    OPEN_OK(q, path, true, {});
    std::uint64_t seq = 0;
    std::vector<std::byte> p = {std::byte{'z'}};
    CHECK(q.enqueue(p, seq, err), err);
    q.close();
  }
  // Append garbage partial record to end of file
  {
    std::vector<std::byte> garbage(10, std::byte{0xAB});
    drq::WalFile wf;
    if (auto we = drq::WalFile::open(wf, path, false)) {
      std::cerr << "wal open: " << *we << "\n";
      ++failures;
    } else if (!wf.append(garbage)) {
      std::cerr << "wal append failed\n";
      ++failures;
    }
    wf.close();
  }
  {
    drq::DurableQueue q;
    std::string err;
    OPEN_OK(q, path, false, {});
    drq::QueueMessage m;
    CHECK(q.try_dequeue(m), "valid record survives");
    CHECK(m.payload[0] == std::byte{'z'}, "payload");
    q.close();
  }
}

static void test_mt_stress(fs::path dir) {
  const auto path = dir / "q5.wal";
  drq::DurableQueue q;
  drq::DurableQueueOptions opt;
  opt.fsync_each_record = false;  // faster CI; still exercises locking
  std::string err;
  OPEN_OK(q, path, true, opt);

  constexpr int n = 2000;
  std::vector<std::thread> producers;
  for (int t = 0; t < 4; ++t) {
    producers.emplace_back([&q, t] {
      std::string e;
      for (int i = 0; i < n / 4; ++i) {
        std::uint64_t seq = 0;
        std::string s = "t" + std::to_string(t) + "i" + std::to_string(i);
        std::vector<std::byte> payload(s.begin(), s.end());
        if (!q.enqueue(payload, seq, e)) {
          std::cerr << "enqueue fail: " << e << "\n";
          std::abort();
        }
      }
    });
  }
  for (auto& th : producers) {
    th.join();
  }

  int got = 0;
  std::uint64_t max_seq = 0;
  while (true) {
    drq::QueueMessage m;
    if (!q.try_dequeue(m)) {
      break;
    }
    ++got;
    max_seq = std::max(max_seq, m.seq);
    CHECK(q.ack(m.seq, err), err);
  }
  CHECK(got == n, "all dequeued");
  CHECK(max_seq == static_cast<std::uint64_t>(n), "seq range");

  q.close();
}

static void test_stats_and_recovery_scan(fs::path dir) {
  const auto path = dir / "q6.wal";
  {
    drq::DurableQueue q;
    OPEN_OK(q, path, true, {});
    std::string err;
    std::uint64_t seq = 0;
    std::vector<std::byte> one = {std::byte{'1'}};
    CHECK(q.enqueue(one, seq, err), err);
    auto st = q.stats_snapshot();
    CHECK(st.enqueue_ok == 1, "enqueue_ok");
    CHECK(st.wal_bytes_appended > drq::kRecordHeaderSize, "wal grew");
    q.close();
  }
  {
    drq::DurableQueue q;
    OPEN_OK(q, path, false, {});
    auto st = q.stats_snapshot();
    CHECK(st.last_recovery_bytes_scanned > 0, "recovery scanned WAL");
    CHECK(st.enqueue_ok == 0, "stats reset on open");
    q.close();
  }
}

static void test_dequeue_wait(fs::path dir) {
  const auto path = dir / "q7.wal";
  drq::DurableQueue q;
  drq::DurableQueueOptions fast;
  fast.fsync_each_record = false;
  OPEN_OK(q, path, true, fast);

  std::thread producer([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    std::string e;
    std::uint64_t seq = 0;
    std::vector<std::byte> p = {std::byte{'w'}};
    if (!q.enqueue(p, seq, e)) {
      std::cerr << "enqueue in thread: " << e << "\n";
      std::abort();
    }
  });

  drq::QueueMessage m;
  const bool got = q.dequeue_wait(m, std::chrono::milliseconds(3000));
  producer.join();
  CHECK(got, "dequeue_wait");
  CHECK(m.payload.size() == 1 && m.payload[0] == std::byte{'w'}, "payload");
  q.close();
}

static void test_ack_idempotent_stats(fs::path dir) {
  const auto path = dir / "q8.wal";
  drq::DurableQueue q;
  drq::DurableQueueOptions fast;
  fast.fsync_each_record = false;
  OPEN_OK(q, path, true, fast);
  std::string err;
  std::uint64_t seq = 0;
  std::vector<std::byte> p = {std::byte{'a'}};
  CHECK(q.enqueue(p, seq, err), err);
  drq::QueueMessage m;
  CHECK(q.try_dequeue(m), "deq");
  CHECK(q.ack(1, err), err);
  CHECK(q.ack(1, err), "second ack");
  auto st = q.stats_snapshot();
  CHECK(st.ack_ok == 1, "ack_ok");
  CHECK(st.ack_noop == 1, "ack_noop");
  q.close();
}

#undef CHECK
#undef OPEN_OK

int main() {
  fs::path dir = fs::temp_directory_path() / "drq_test_tmp";
  fs::create_directories(dir);

  test_record_roundtrip();
  test_enqueue_dequeue_ack(dir);
  test_recover_after_close(dir);
  test_dequeue_without_ack_reappears(dir);
  test_torn_tail_truncates(dir);
  test_mt_stress(dir);
  test_stats_and_recovery_scan(dir);
  test_dequeue_wait(dir);
  test_ack_idempotent_stats(dir);

  fs::remove_all(dir);

  if (failures != 0) {
    std::cerr << failures << " failures\n";
    return 1;
  }
  std::cout << "all tests passed\n";
  return 0;
}
