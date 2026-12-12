#include "shared_segment.hpp"

#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>
#include <ctime>
#include <limits>
#include <system_error>

namespace pgaslite::platform {
  namespace {
    // macOS limit (PSHMNAMLEN), leading '/' included.
    constexpr std::size_t max_name_length = 31;

    [[noreturn]] void fail(const char* call, const std::string& name, int error) {
      const auto code = error == EEXIST ? SegmentErrc::already_exists
                      : error == ENOENT ? SegmentErrc::not_found
                      : SegmentErrc::system;
      throw SegmentError(code, std::string(call) + "(" + name + ") failed: "
                                 + std::generic_category().message(error));
    }

    void check_name(const std::string& name) {
      if (name.size() < 2 || name.size() > max_name_length || name[0] != '/'
          || name.find('/', 1) != std::string::npos) {
        throw SegmentError(SegmentErrc::invalid_argument,
                           "segment name must be '/' followed by 1..30 characters other than '/': " + name);
      }
    }

    void* map(int fd, std::size_t size, const std::string& name) {
      void* data = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
      if (data == MAP_FAILED) {
        const int error = errno;
        close(fd);
        fail("mmap", name, error);
      }
      return data;
    }
  }

  std::unique_ptr<SharedSegment> SharedSegment::create(const std::string& name, std::size_t size) {
    check_name(name);
    const auto page = static_cast<std::size_t>(sysconf(_SC_PAGESIZE));
    if (size == 0 || size > static_cast<std::size_t>(std::numeric_limits<off_t>::max()) - page) {
      throw SegmentError(SegmentErrc::invalid_argument, "segment size out of range: " + std::to_string(size));
    }
    const std::size_t rounded = (size + page - 1) / page * page;

    const int fd = shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd < 0) {
      fail("shm_open", name, errno);
    }
    // macOS accepts only one ftruncate per object, so size it exactly once.
    if (ftruncate(fd, static_cast<off_t>(rounded)) != 0) {
      const int error = errno;
      close(fd);
      shm_unlink(name.c_str());
      fail("ftruncate", name, error);
    }
    void* data = nullptr;
    try {
      data = map(fd, rounded, name);
    } catch (const SegmentError&) {
      shm_unlink(name.c_str());
      throw;
    }
    return std::unique_ptr<SharedSegment>(new SharedSegment(fd, data, rounded));
  }

  std::unique_ptr<SharedSegment> SharedSegment::open(const std::string& name) {
    check_name(name);
    const int fd = shm_open(name.c_str(), O_RDWR, 0);
    if (fd < 0) {
      fail("shm_open", name, errno);
    }
    struct stat status{};
    if (fstat(fd, &status) != 0) {
      const int error = errno;
      close(fd);
      fail("fstat", name, error);
    }
    if (status.st_size <= 0) {
      close(fd);
      throw SegmentError(SegmentErrc::system, "segment " + name + " exists but has not been sized yet");
    }
    const auto size = static_cast<std::size_t>(status.st_size);
    void* data = map(fd, size, name);
    return std::unique_ptr<SharedSegment>(new SharedSegment(fd, data, size));
  }

  void SharedSegment::remove(const std::string& name) {
    check_name(name);
    if (shm_unlink(name.c_str()) != 0 && errno != ENOENT) {
      fail("shm_unlink", name, errno);
    }
  }

  SharedSegment::~SharedSegment() {
    munmap(data_, size_);
    close(static_cast<int>(handle_));
  }

  bool process_alive(unsigned long pid) {
    // kill(0, ...) would signal our own process group, and larger values do not fit pid_t.
    if (pid == 0 || pid > static_cast<unsigned long>(std::numeric_limits<pid_t>::max())) {
      return false;
    }
    return kill(static_cast<pid_t>(pid), 0) == 0 || errno == EPERM;
  }

  unsigned long current_pid() {
    return static_cast<unsigned long>(getpid());
  }

  void sleep_micros(unsigned us) {
    timespec remaining{static_cast<std::time_t>(us / 1000000), static_cast<long>(us % 1000000) * 1000};
    while (nanosleep(&remaining, &remaining) != 0 && errno == EINTR) {
    }
  }
}
