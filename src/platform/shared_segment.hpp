#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>

namespace pgaslite::platform {
  enum class SegmentErrc {
    invalid_argument,
    already_exists,
    not_found,
    system
  };

  class SegmentError : public std::runtime_error {
    public:
      SegmentError(SegmentErrc code, const std::string& message)
        : std::runtime_error(message), code_(code) {}
      SegmentErrc code() const noexcept { return code_; }
    private:
      SegmentErrc code_;
  };

  // A named operating-system shared memory segment, mapped read-write and shared
  // with every process that maps the same name. Names are "/" followed by up to 30
  // characters other than "/" (macOS allows 31 in total). Failures throw SegmentError.
  class SharedSegment {
    public:
      // Exclusive: fails with already_exists if the name is taken. The size is rounded
      // up to the system page size so openers report the same mapping size.
      static std::unique_ptr<SharedSegment> create(const std::string& name, std::size_t size);
      static std::unique_ptr<SharedSegment> open(const std::string& name);
      // Existing mappings stay valid. Removing a missing name is not an error.
      // Windows releases a name only after every process closes its mapping.
      static void remove(const std::string& name);
      ~SharedSegment();

      SharedSegment(const SharedSegment&) = delete;
      SharedSegment& operator=(const SharedSegment&) = delete;
      SharedSegment(SharedSegment&&) = delete;
      SharedSegment& operator=(SharedSegment&&) = delete;

      void* data() const noexcept { return data_; }
      std::size_t size() const noexcept { return size_; }
    private:
      SharedSegment(std::intptr_t handle, void* data, std::size_t size)
        : handle_(handle), data_(data), size_(size) {}
      // A file descriptor on POSIX; wide enough for a Windows HANDLE.
      std::intptr_t handle_;
      void* data_;
      std::size_t size_;
  };

  // True if the process exists, including one owned by another user.
  bool process_alive(unsigned long pid);
  unsigned long current_pid();
  void sleep_micros(unsigned us);
}
