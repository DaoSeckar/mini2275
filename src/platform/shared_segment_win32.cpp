#include "shared_segment.hpp"

#define WIN32_LEAN_AND_MEAN
#include <windows.h>

#include <limits>
#include <system_error>

namespace pgaslite::platform {
  namespace {
    [[noreturn]] void fail(const char* call, const std::string& name, DWORD error) {
      const auto code = error == ERROR_ALREADY_EXISTS ? SegmentErrc::already_exists
                      : error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND
                          ? SegmentErrc::not_found
                          : SegmentErrc::system;
      throw SegmentError(code, std::string(call) + "(" + name + ") failed: "
                                 + std::system_category().message(static_cast<int>(error)));
    }

    void check_name(const std::string& name) {
      if (name.size() < 2 || name.size() > 31 || name[0] != '/'
          || name.find('/', 1) != std::string::npos) {
        throw SegmentError(SegmentErrc::invalid_argument,
                           "segment name must be '/' followed by 1..30 characters other than '/': " + name);
      }
    }

    std::wstring object_name(const std::string& name) {
      const int length = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, name.data(),
                                             static_cast<int>(name.size()), nullptr, 0);
      if (length == 0) {
        throw SegmentError(SegmentErrc::invalid_argument, "segment name is not valid UTF-8: " + name);
      }
      std::wstring suffix(static_cast<std::size_t>(length), L'\0');
      if (MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, name.data(),
                              static_cast<int>(name.size()), &suffix[0], length) == 0) {
        throw SegmentError(SegmentErrc::invalid_argument, "segment name is not valid UTF-8: " + name);
      }
      return L"Local\\pgaslite" + suffix.substr(1);
    }

    void* map(HANDLE handle, std::size_t* size, const std::string& name) {
      void* data = MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, 0);
      if (data == nullptr) {
        const DWORD error = GetLastError();
        CloseHandle(handle);
        fail("MapViewOfFile", name, error);
      }
      MEMORY_BASIC_INFORMATION info{};
      if (VirtualQuery(data, &info, sizeof(info)) == 0) {
        const DWORD error = GetLastError();
        UnmapViewOfFile(data);
        CloseHandle(handle);
        fail("VirtualQuery", name, error);
      }
      *size = info.RegionSize;
      return data;
    }
  }

  std::unique_ptr<SharedSegment> SharedSegment::create(const std::string& name, std::size_t size) {
    check_name(name);
    SYSTEM_INFO system_info{};
    GetSystemInfo(&system_info);
    const auto page = static_cast<std::size_t>(system_info.dwPageSize);
    if (size == 0 || size > std::numeric_limits<std::size_t>::max() - (page - 1)) {
      throw SegmentError(SegmentErrc::invalid_argument, "segment size out of range: " + std::to_string(size));
    }
    const std::size_t rounded = (size + page - 1) / page * page;
    const auto wide_name = object_name(name);
    const auto wide_size = static_cast<std::uint64_t>(rounded);
    SetLastError(ERROR_SUCCESS);
    HANDLE handle = CreateFileMappingW(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE,
                                       static_cast<DWORD>(wide_size >> 32),
                                       static_cast<DWORD>(wide_size & 0xffffffffu),
                                       wide_name.c_str());
    if (handle == nullptr) {
      fail("CreateFileMapping", name, GetLastError());
    }
    if (GetLastError() == ERROR_ALREADY_EXISTS) {
      CloseHandle(handle);
      throw SegmentError(SegmentErrc::already_exists, "CreateFileMapping(" + name + ") already exists");
    }

    std::size_t mapped_size = 0;
    void* data = map(handle, &mapped_size, name);
    return std::unique_ptr<SharedSegment>(
        new SharedSegment(reinterpret_cast<std::intptr_t>(handle), data, mapped_size));
  }

  std::unique_ptr<SharedSegment> SharedSegment::open(const std::string& name) {
    check_name(name);
    const auto wide_name = object_name(name);
    HANDLE handle = OpenFileMappingW(FILE_MAP_ALL_ACCESS, FALSE, wide_name.c_str());
    if (handle == nullptr) {
      fail("OpenFileMapping", name, GetLastError());
    }
    std::size_t mapped_size = 0;
    void* data = map(handle, &mapped_size, name);
    if (mapped_size == 0) {
      UnmapViewOfFile(data);
      CloseHandle(handle);
      throw SegmentError(SegmentErrc::system, "shared mapping has zero size: " + name);
    }
    return std::unique_ptr<SharedSegment>(
        new SharedSegment(reinterpret_cast<std::intptr_t>(handle), data, mapped_size));
  }

  void SharedSegment::remove(const std::string& name) {
    check_name(name);
    const auto wide_name = object_name(name);
    HANDLE handle = OpenFileMappingW(FILE_MAP_ALL_ACCESS, FALSE, wide_name.c_str());
    if (handle == nullptr) {
      const DWORD error = GetLastError();
      if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) {
        return;
      }
      fail("OpenFileMapping", name, error);
    }
    CloseHandle(handle);
    throw SegmentError(
        SegmentErrc::system,
        "Windows keeps a named mapping until all processes close it; cannot remove active segment " + name);
  }

  SharedSegment::~SharedSegment() {
    UnmapViewOfFile(data_);
    CloseHandle(reinterpret_cast<HANDLE>(handle_));
  }

  bool process_alive(unsigned long pid) {
    if (pid == 0 || pid > std::numeric_limits<DWORD>::max()) {
      return false;
    }
    HANDLE process = OpenProcess(SYNCHRONIZE, FALSE, static_cast<DWORD>(pid));
    if (process == nullptr) {
      return GetLastError() == ERROR_ACCESS_DENIED;
    }
    const DWORD result = WaitForSingleObject(process, 0);
    CloseHandle(process);
    return result == WAIT_TIMEOUT;
  }

  unsigned long current_pid() {
    return static_cast<unsigned long>(GetCurrentProcessId());
  }

  void sleep_micros(unsigned us) {
    const DWORD milliseconds = static_cast<DWORD>(us / 1000 + (us % 1000 != 0));
    Sleep(milliseconds);
  }
}
