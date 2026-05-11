#pragma once

namespace drq {

// For compatibility checks and demo binaries.
inline constexpr char kLibraryId[] = "drq";
inline constexpr int kVersionMajor = 1;
inline constexpr int kVersionMinor = 0;
inline constexpr int kVersionPatch = 0;

inline constexpr const char* version_string() {
  return "1.0.0";
}

}  // namespace drq
