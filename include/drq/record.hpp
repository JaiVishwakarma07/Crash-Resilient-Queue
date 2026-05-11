#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace drq {

inline constexpr std::uint32_t kWalMagic = 0x31514444u;  // 'DQ1\0' little-endian style
inline constexpr std::uint16_t kWalVersion = 1;

enum class RecordType : std::uint16_t {
  Data = 1,
  AckWatermark = 2,
};

inline constexpr std::size_t kRecordHeaderSize = 32;

struct DecodedRecord {
  RecordType type{};
  std::uint64_t seq{};
  std::vector<std::byte> payload;
};

// Serialize one record (header + payload). seq = watermark for AckWatermark.
std::vector<std::byte> encode_record(RecordType type, std::uint64_t seq,
                                     std::span<const std::byte> payload);

// Parse record at start of `data`. Returns bytes consumed, or 0 on failure.
// On success, `out` is filled; `consumed` is total record length.
bool decode_record(std::span<const std::byte> data, DecodedRecord& out, std::size_t& consumed);

// Bytes needed to read a full record given header already validated (payload_len known).
std::size_t record_total_size(std::uint32_t payload_len);

// If `header` is 32 bytes and magic/version match, returns payload length for sizing reads.
std::optional<std::uint32_t> record_payload_len_from_header(std::span<const std::byte> header);

}  // namespace drq
