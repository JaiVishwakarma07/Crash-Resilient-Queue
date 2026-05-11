// Demo CLI for interviews and README walkthroughs.
#include "drq/durable_queue.hpp"
#include "drq/version.hpp"

#include <chrono>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

namespace fs = std::filesystem;

static void usage() {
  std::cerr
      << "drq " << drq::version_string() << " — crash-resilient queue demo\n"
      << "  dq_cli version\n"
      << "  dq_cli put [--fast] <wal_path> <message...>\n"
      << "  dq_cli get <wal_path>              # try_dequeue; does not ack\n"
      << "  dq_cli wait <wal_path> <ms>        # blocking dequeue\n"
      << "  dq_cli ack <wal_path> <watermark>\n"
      << "  dq_cli info <wal_path>             # seq hints + pending + wal size\n";
}

static std::string join_args(int argc, char** argv, int from) {
  std::ostringstream o;
  for (int i = from; i < argc; ++i) {
    if (i > from) {
      o << ' ';
    }
    o << argv[i];
  }
  return o.str();
}

static int cmd_put(int argc, char** argv) {
  int i = 2;
  drq::DurableQueueOptions opt;
  while (i < argc && std::strncmp(argv[i], "--", 2) == 0) {
    if (std::strcmp(argv[i], "--fast") == 0) {
      opt.fsync_each_record = false;
    } else {
      usage();
      return 2;
    }
    ++i;
  }
  if (i + 1 >= argc) {
    usage();
    return 2;
  }
  const fs::path path = argv[i++];
  const std::string text = join_args(argc, argv, i);

  drq::DurableQueue q;
  if (auto e = q.open(path, true, opt)) {
    std::cerr << "open: " << *e << "\n";
    return 1;
  }

  std::uint64_t seq = 0;
  std::string err;
  std::vector<std::byte> payload(text.begin(), text.end());
  if (!q.enqueue(payload, seq, err)) {
    std::cerr << "enqueue: " << err << "\n";
    return 1;
  }
  std::cout << "seq=" << seq << " bytes=" << payload.size() << "\n";
  q.close();
  return 0;
}

static int cmd_get(int argc, char** argv) {
  if (argc != 3) {
    usage();
    return 2;
  }
  drq::DurableQueue q;
  if (auto e = q.open(argv[2], false, {})) {
    std::cerr << "open: " << *e << "\n";
    return 1;
  }
  drq::QueueMessage m;
  if (!q.try_dequeue(m)) {
    std::cerr << "(empty)\n";
    q.close();
    return 1;
  }
  std::cout << "seq=" << m.seq << '\t';
  std::cout.write(reinterpret_cast<const char*>(m.payload.data()),
                  static_cast<std::streamsize>(m.payload.size()));
  std::cout << '\n';
  q.close();
  return 0;
}

static int cmd_wait(int argc, char** argv) {
  if (argc != 4) {
    usage();
    return 2;
  }
  const int ms = std::atoi(argv[3]);
  drq::DurableQueue q;
  if (auto e = q.open(argv[2], false, {})) {
    std::cerr << "open: " << *e << "\n";
    return 1;
  }
  drq::QueueMessage m;
  if (!q.dequeue_wait(m, std::chrono::milliseconds(ms))) {
    std::cerr << "(timeout or closed)\n";
    q.close();
    return 1;
  }
  std::cout << "seq=" << m.seq << '\t';
  std::cout.write(reinterpret_cast<const char*>(m.payload.data()),
                  static_cast<std::streamsize>(m.payload.size()));
  std::cout << '\n';
  q.close();
  return 0;
}

static int cmd_ack(int argc, char** argv) {
  if (argc != 4) {
    usage();
    return 2;
  }
  const std::uint64_t w = std::strtoull(argv[3], nullptr, 10);
  drq::DurableQueue q;
  if (auto e = q.open(argv[2], false, {})) {
    std::cerr << "open: " << *e << "\n";
    return 1;
  }
  std::string err;
  if (!q.ack(w, err)) {
    std::cerr << "ack: " << err << "\n";
    q.close();
    return 1;
  }
  std::cout << "acked_watermark=" << q.acked_seq() << "\n";
  q.close();
  return 0;
}

static int cmd_info(int argc, char** argv) {
  if (argc != 3) {
    usage();
    return 2;
  }
  drq::DurableQueue q;
  if (auto e = q.open(argv[2], false, {})) {
    std::cerr << "open: " << *e << "\n";
    return 1;
  }
  const auto st = q.stats_snapshot();
  std::cout << "next_seq=" << q.next_seq_hint() << " acked_seq=" << q.acked_seq()
            << " pending=" << q.pending_count() << " wal_bytes=" << q.wal_file_size()
            << " recovery_scanned=" << st.last_recovery_bytes_scanned << "\n";
  q.close();
  return 0;
}

int main(int argc, char** argv) {
  if (argc < 2) {
    usage();
    return 2;
  }
  const std::string cmd = argv[1];
  if (cmd == "version" || cmd == "--version") {
    std::cout << drq::version_string() << " (" << drq::kLibraryId << ")\n";
    return 0;
  }
  if (cmd == "put") {
    return cmd_put(argc, argv);
  }
  if (cmd == "get") {
    return cmd_get(argc, argv);
  }
  if (cmd == "wait") {
    return cmd_wait(argc, argv);
  }
  if (cmd == "ack") {
    return cmd_ack(argc, argv);
  }
  if (cmd == "info") {
    return cmd_info(argc, argv);
  }
  usage();
  return 2;
}
