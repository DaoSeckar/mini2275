#include "platform/shared_segment.hpp"

#include <windows.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>

namespace {

using pgaslite::platform::SegmentErrc;
using pgaslite::platform::SegmentError;
using pgaslite::platform::SharedSegment;

void require(bool condition, const std::string& message) {
  if (!condition) {
    throw std::runtime_error(message);
  }
}

std::string segment_name() {
  return "/pglt" + std::to_string(GetCurrentProcessId()) + "_windows";
}

void require_segment_error(SegmentErrc expected, const std::string& operation,
                           const std::string& name) {
  try {
    operation == "open" ? static_cast<void>(SharedSegment::open(name))
                        : static_cast<void>(SharedSegment::create(name, 4096));
  } catch (const SegmentError& error) {
    require(error.code() == expected, operation + " returned the wrong error");
    return;
  }
  throw std::runtime_error(operation + " did not fail");
}

void test_mapping_lifecycle() {
  const auto name = segment_name();
  auto segment = SharedSegment::create(name, 4097);
  auto peer = SharedSegment::open(name);
  require(segment->size() == peer->size(), "opened mapping reports the created size");
  require(segment->size() >= 4097, "mapping is rounded to a page boundary");

  const std::uint64_t marker = 0x123456789abcdef0ull;
  std::memcpy(segment->data(), &marker, sizeof(marker));
  std::uint64_t observed = 0;
  std::memcpy(&observed, peer->data(), sizeof(observed));
  require(observed == marker, "writes are visible through another mapping");

  require_segment_error(SegmentErrc::already_exists, "create", name);
  try {
    SharedSegment::remove(name);
    throw std::runtime_error("remove unexpectedly detached an active Windows mapping");
  } catch (const SegmentError& error) {
    require(error.code() == SegmentErrc::system, "active remove reports its platform limitation");
  }

  peer.reset();
  segment.reset();
  SharedSegment::remove(name);
  require_segment_error(SegmentErrc::not_found, "open", name);

  auto fresh = SharedSegment::create(name, 4096);
  std::uint64_t zero = 1;
  std::memcpy(&zero, fresh->data(), sizeof(zero));
  require(zero == 0, "a new mapping starts zero-initialized");
}

void test_process_helpers() {
  using pgaslite::platform::current_pid;
  using pgaslite::platform::process_alive;
  require(process_alive(current_pid()), "current process is alive");
  require(!process_alive(0), "PID zero is not a process");

  STARTUPINFOW startup{};
  startup.cb = sizeof(startup);
  PROCESS_INFORMATION process{};
  std::wstring command = L"cmd.exe /c exit 0";
  require(CreateProcessW(nullptr, &command[0], nullptr, nullptr, FALSE, CREATE_NO_WINDOW,
                         nullptr, nullptr, &startup, &process) != FALSE,
          "can start a child process");
  require(WaitForSingleObject(process.hProcess, 5000) == WAIT_OBJECT_0,
          "child process exits");
  require(!process_alive(process.dwProcessId), "exited child is not alive");
  CloseHandle(process.hThread);
  CloseHandle(process.hProcess);
}

}

int main() {
  try {
    test_mapping_lifecycle();
    test_process_helpers();
  } catch (const std::exception& error) {
    std::cerr << "Windows shared-segment test failed: " << error.what() << '\n';
    return 1;
  }
  std::cout << "Windows shared-segment tests passed\n";
  return 0;
}
