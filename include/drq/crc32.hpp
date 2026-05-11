#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

namespace drq {

std::uint32_t crc32_compute(std::span<const std::byte> data);

}  // namespace drq
