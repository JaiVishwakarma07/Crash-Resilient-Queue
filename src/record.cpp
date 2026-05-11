#include "drq/record.hpp"

#include "drq/crc32.hpp"

#include <cstring>

namespace drq {

namespace {

void write_le_u32(std::byte* p, std::uint32_t v) {
  p[0] = static_cast<std::byte>(v & 0xff);
  p[1] = static_cast<std::byte>((v >> 8) & 0xff);
  p[2] = static_cast<std::byte>((v >> 16) & 0xff);
  p[3] = static_cast<std::byte>((v >> 24) & 0xff);
}

void write_le_u16(std::byte* p, std::uint16_t v) {
  p[0] = static_cast<std::byte>(v & 0xff);
  p[1] = static_cast<std::byte>((v >> 8) & 0xff);
}

void write_le_u64(std::byte* p, std::uint64_t v) {
  for (int i = 0; i < 8; ++i) {
    p[i] = static_cast<std::byte>((v >> (8 * i)) & 0xff);
  }
}

std::uint32_t read_le_u32(const std::byte* p) {
  auto u = [](std::byte b) { return static_cast<std::uint32_t>(b); };
  return u(p[0]) | (u(p[1]) << 8) | (u(p[2]) << 16) | (u(p[3]) << 24);
}

std::uint16_t read_le_u16(const std::byte* p) {
  auto u = [](std::byte b) { return static_cast<std::uint32_t>(b); };
  return static_cast<std::uint16_t>(u(p[0]) | (u(p[1]) << 8));
}

std::uint64_t read_le_u64(const std::byte* p) {
  std::uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v |= static_cast<std::uint64_t>(p[i]) << (8 * i);
  }
  return v;
}

}  // namespace

std::vector<std::byte> encode_record(RecordType type, std::uint64_t seq,
                                     std::span<const std::byte> payload) {
  const std::uint32_t payload_len = static_cast<std::uint32_t>(payload.size());
  const std::uint32_t payload_crc = crc32_compute(payload);

  std::vector<std::byte> header(kRecordHeaderSize);
  std::byte* h = header.data();
  write_le_u32(h + 0, kWalMagic);
  write_le_u16(h + 4, kWalVersion);
  write_le_u16(h + 6, static_cast<std::uint16_t>(type));
  write_le_u64(h + 8, seq);
  write_le_u32(h + 16, payload_len);
  write_le_u32(h + 20, payload_crc);
  // header_crc covers bytes [0, 24)
  const std::uint32_t hdr_crc = crc32_compute({h, 24});
  write_le_u32(h + 24, hdr_crc);
  // bytes 28-31 reserved / zero
  write_le_u32(h + 28, 0);

  std::vector<std::byte> out;
  out.reserve(kRecordHeaderSize + payload.size());
  out.insert(out.end(), header.begin(), header.end());
  out.insert(out.end(), payload.begin(), payload.end());
  return out;
}

std::size_t record_total_size(std::uint32_t payload_len) {
  return kRecordHeaderSize + static_cast<std::size_t>(payload_len);
}

std::optional<std::uint32_t> record_payload_len_from_header(std::span<const std::byte> header) {
  if (header.size() < kRecordHeaderSize) {
    return std::nullopt;
  }
  const std::byte* h = header.data();
  if (read_le_u32(h + 0) != kWalMagic) {
    return std::nullopt;
  }
  if (read_le_u16(h + 4) != kWalVersion) {
    return std::nullopt;
  }
  return read_le_u32(h + 16);
}

bool decode_record(std::span<const std::byte> data, DecodedRecord& out, std::size_t& consumed) {
  consumed = 0;
  if (data.size() < kRecordHeaderSize) {
    return false;
  }
  const std::byte* h = data.data();
  if (read_le_u32(h + 0) != kWalMagic) {
    return false;
  }
  if (read_le_u16(h + 4) != kWalVersion) {
    return false;
  }
  const auto type_val = read_le_u16(h + 6);
  if (type_val != static_cast<std::uint16_t>(RecordType::Data) &&
      type_val != static_cast<std::uint16_t>(RecordType::AckWatermark)) {
    return false;
  }
  const std::uint64_t seq = read_le_u64(h + 8);
  const std::uint32_t payload_len = read_le_u32(h + 16);
  const std::uint32_t payload_crc_stored = read_le_u32(h + 20);
  const std::uint32_t header_crc_stored = read_le_u32(h + 24);

  const std::uint32_t header_crc_calc = crc32_compute({h, 24});
  if (header_crc_calc != header_crc_stored) {
    return false;
  }

  const std::size_t total = record_total_size(payload_len);
  if (data.size() < total) {
    return false;
  }

  std::span<const std::byte> pl = data.subspan(kRecordHeaderSize, payload_len);
  if (payload_len > 0 && crc32_compute(pl) != payload_crc_stored) {
    return false;
  }

  out.type = static_cast<RecordType>(type_val);
  out.seq = seq;
  out.payload.assign(pl.begin(), pl.end());
  consumed = total;
  return true;
}

}  // namespace drq
