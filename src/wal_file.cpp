#include "drq/wal_file.hpp"

#include <cstdio>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace drq {

struct WalFile::Impl {
#ifdef _WIN32
  HANDLE handle = INVALID_HANDLE_VALUE;
#else
  int fd = -1;
#endif
};

WalFile::WalFile(WalFile&& other) noexcept : impl_(std::move(other.impl_)) {}

WalFile& WalFile::operator=(WalFile&& other) noexcept {
  if (this != &other) {
    close();
    impl_ = std::move(other.impl_);
  }
  return *this;
}

WalFile::~WalFile() { close(); }

void WalFile::close() {
  if (!impl_) {
    return;
  }
#ifdef _WIN32
  if (impl_->handle != INVALID_HANDLE_VALUE) {
    CloseHandle(impl_->handle);
    impl_->handle = INVALID_HANDLE_VALUE;
  }
#else
  if (impl_->fd >= 0) {
    ::close(impl_->fd);
    impl_->fd = -1;
  }
#endif
  impl_.reset();
}

std::optional<std::string> WalFile::open(WalFile& out, const std::filesystem::path& path,
                                         bool create_if_missing) {
  out.close();
  auto impl = std::make_unique<Impl>();

#ifdef _WIN32
  DWORD access = GENERIC_READ | GENERIC_WRITE;
  DWORD share = FILE_SHARE_READ;  // others may read; exclusive write
  DWORD creat = create_if_missing ? OPEN_ALWAYS : OPEN_EXISTING;
  DWORD flags = FILE_ATTRIBUTE_NORMAL;
  std::wstring wpath = path.wstring();
  impl->handle =
      CreateFileW(wpath.c_str(), access, share, nullptr, creat, flags, nullptr);
  if (impl->handle == INVALID_HANDLE_VALUE) {
    return std::string("CreateFileW failed");
  }
#else
  int flags = O_RDWR;
#ifdef O_CLOEXEC
  flags |= O_CLOEXEC;
#endif
  auto p = path.string();
  if (create_if_missing) {
    impl->fd = ::open(p.c_str(), flags | O_CREAT | O_APPEND, 0644);
  } else {
    impl->fd = ::open(p.c_str(), flags | O_APPEND, 0644);
  }
  if (impl->fd < 0) {
    return std::string("open failed: ") + std::strerror(errno);
  }
#endif

  out.impl_ = std::move(impl);
  return std::nullopt;
}

bool WalFile::append(std::span<const std::byte> data) {
  if (!impl_) {
    return false;
  }
  const char* p = reinterpret_cast<const char*>(data.data());
  std::size_t n = data.size();
#ifdef _WIN32
  LARGE_INTEGER z{};
  if (SetFilePointerEx(impl_->handle, z, nullptr, FILE_END) == 0) {
    return false;
  }
  DWORD written = 0;
  while (n > 0) {
    DWORD chunk = static_cast<DWORD>(n > 0xffffffffu ? 0xffffffffu : n);
    if (!WriteFile(impl_->handle, p, chunk, &written, nullptr) || written == 0) {
      return false;
    }
    p += written;
    n -= written;
  }
  return true;
#else
  while (n > 0) {
    ssize_t w = ::write(impl_->fd, p, n);
    if (w <= 0) {
      return false;
    }
    p += static_cast<std::size_t>(w);
    n -= static_cast<std::size_t>(w);
  }
  return true;
#endif
}

bool WalFile::sync() {
  if (!impl_) {
    return false;
  }
#ifdef _WIN32
  return FlushFileBuffers(impl_->handle) != 0;
#else
  return ::fsync(impl_->fd) == 0;
#endif
}

std::uint64_t WalFile::file_size() const {
  if (!impl_) {
    return 0;
  }
#ifdef _WIN32
  LARGE_INTEGER li{};
  if (!GetFileSizeEx(impl_->handle, &li)) {
    return 0;
  }
  return static_cast<std::uint64_t>(li.QuadPart);
#else
  struct stat st {};
  if (fstat(impl_->fd, &st) != 0) {
    return 0;
  }
  return static_cast<std::uint64_t>(st.st_size);
#endif
}

bool WalFile::truncate(std::uint64_t new_size) {
  if (!impl_) {
    return false;
  }
#ifdef _WIN32
  LARGE_INTEGER pos{};
  pos.QuadPart = static_cast<LONGLONG>(new_size);
  if (SetFilePointerEx(impl_->handle, pos, nullptr, FILE_BEGIN) == 0) {
    return false;
  }
  return SetEndOfFile(impl_->handle) != 0;
#else
  return ::ftruncate(impl_->fd, static_cast<off_t>(new_size)) == 0;
#endif
}

bool WalFile::read_at(std::uint64_t offset, std::span<std::byte> buf) const {
  if (!impl_) {
    return false;
  }
#ifdef _WIN32
  LARGE_INTEGER pos{};
  pos.QuadPart = static_cast<LONGLONG>(offset);
  if (SetFilePointerEx(impl_->handle, pos, nullptr, FILE_BEGIN) == 0) {
    return false;
  }
  char* p = reinterpret_cast<char*>(buf.data());
  std::size_t n = buf.size();
  while (n > 0) {
    DWORD to_read = static_cast<DWORD>(n > 0xffffffffu ? 0xffffffffu : n);
    DWORD got = 0;
    if (!ReadFile(impl_->handle, p, to_read, &got, nullptr) || got == 0) {
      return false;
    }
    p += got;
    n -= got;
  }
  return true;
#else
  char* p = reinterpret_cast<char*>(buf.data());
  std::size_t n = buf.size();
  while (n > 0) {
    ssize_t r = ::pread(impl_->fd, p, n, static_cast<off_t>(offset));
    if (r <= 0) {
      return false;
    }
    p += r;
    n -= static_cast<std::size_t>(r);
    offset += static_cast<std::uint64_t>(r);
  }
  return true;
#endif
}

}  // namespace drq
