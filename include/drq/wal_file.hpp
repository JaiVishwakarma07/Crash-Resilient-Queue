#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string>

namespace drq {

// Append-only binary log with explicit sync and truncate (recovery).
class WalFile {
 public:
  WalFile() = default;
  WalFile(const WalFile&) = delete;
  WalFile& operator=(const WalFile&) = delete;
  WalFile(WalFile&& other) noexcept;
  WalFile& operator=(WalFile&& other) noexcept;
  ~WalFile();

  // Opens path for read/write; creates if missing when create_if_missing.
  static std::optional<std::string> open(WalFile& out, const std::filesystem::path& path,
                                          bool create_if_missing);

  void close();

  [[nodiscard]] bool append(std::span<const std::byte> data);
  [[nodiscard]] bool sync();

  [[nodiscard]] std::uint64_t file_size() const;
  [[nodiscard]] bool truncate(std::uint64_t new_size);

  // Read exactly buf.size() bytes at offset.
  [[nodiscard]] bool read_at(std::uint64_t offset, std::span<std::byte> buf) const;

  [[nodiscard]] bool is_open() const { return impl_ != nullptr; }

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace drq
