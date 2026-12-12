// Tests for the block lock and SegmentStore (step 8).
#include "platform/shared_segment.hpp"
#include "shm/block_lock.hpp"
#include "shm/layout.hpp"
#include "store/segment_store.hpp"
#include "strategies/placement.hpp"
#include "test_support.hpp"

#include <sys/types.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>
#include <utility>
#include <vector>

namespace {

using pgaslite::StoreErrc;
using pgaslite::StoreError;
using pgaslite::fnv1a;
using pgaslite::platform::SharedSegment;
using pgaslite::shm::BlockHeader;
using pgaslite::shm::BlockLockGuard;
using pgaslite::shm::SymmetricAllocator;
using pgaslite::shm::block_data_at;
using pgaslite::shm::block_header_at;
using pgaslite::shm::create_or_reclaim;
using pgaslite::shm::lock_block;
using pgaslite::shm::open_peer_segment;
using pgaslite::shm::write_block_header;
using test_support::require;

std::string segment_name(const std::string& tag) {
  return "/pglt" + std::to_string(getpid()) + "_" + tag;
}

struct Cleanup {
  std::vector<std::string> names;
  explicit Cleanup(std::vector<std::string> segment_names) : names(std::move(segment_names)) {
    for (const auto& name : names) {
      SharedSegment::remove(name);
    }
  }
  ~Cleanup() {
    for (const auto& name : names) {
      try {
        SharedSegment::remove(name);
      } catch (const std::exception& error) {
        std::cerr << "cleanup of " << name << " failed: " << error.what() << '\n';
      }
    }
  }
};

template <typename Function>
void require_store_error(Function function, StoreErrc expected, const std::string& message) {
  try {
    function();
  } catch (const StoreError& error) {
    require(error.code() == expected, message + " (wrong code: " + error.what() + ")");
    return;
  }
  throw std::runtime_error(message + " (no exception)");
}

// Shared control words at the start of a results segment: ready flags then a status byte.
struct HammerControl {
  std::atomic<std::uint32_t> writers_ready;
  std::atomic<std::uint32_t> readers_ready;
  std::atomic<std::uint32_t> go;
  std::atomic<std::uint32_t> stop;
  std::atomic<std::uint32_t> fail;
};

void test_no_torn_reads() {
  const auto data_name = segment_name("torn");
  const auto ctrl_name = segment_name("tornc");
  Cleanup cleanup({data_name, ctrl_name});

  constexpr std::size_t block_size = 64;
  constexpr std::size_t processes = 4; // 1 writer + 3 readers
  constexpr auto duration = std::chrono::milliseconds(200);

  auto home = create_or_reclaim(data_name, 16 * 1024, 0);
  SymmetricAllocator allocator(1, home->size());
  const auto data_offset = allocator.allocate(0, block_size);
  write_block_header(home->data(), data_offset, block_size, fnv1a("torn"));
  std::memset(block_data_at(home->data(), data_offset), 0xA5, block_size);

  auto control_seg = SharedSegment::create(ctrl_name, sizeof(HammerControl));
  std::memset(control_seg->data(), 0, control_seg->size());
  auto* control = static_cast<HammerControl*>(control_seg->data());

  const bool ok = test_support::run_group(processes, "no torn reads", [&](std::size_t self) {
    auto mapped = open_peer_segment(data_name);
    auto ctrl_mapped = SharedSegment::open(ctrl_name);
    auto* ctrl = static_cast<HammerControl*>(ctrl_mapped->data());
    auto* header = block_header_at(mapped->data(), data_offset);
    char* data = block_data_at(mapped->data(), data_offset);

    if (self == 0) {
      ctrl->writers_ready.store(1, std::memory_order_release);
      while (ctrl->readers_ready.load(std::memory_order_acquire) < processes - 1) {
        pgaslite::platform::sleep_micros(100);
      }
      ctrl->go.store(1, std::memory_order_release);
      const auto deadline = std::chrono::steady_clock::now() + duration;
      std::uint8_t pattern = 0x00;
      while (std::chrono::steady_clock::now() < deadline) {
        pattern = static_cast<std::uint8_t>(pattern == 0x00 ? 0xFF : 0x00);
        {
          BlockLockGuard guard(*header);
          std::memset(data, pattern, block_size);
        }
      }
      ctrl->stop.store(1, std::memory_order_release);
    } else {
      ctrl->readers_ready.fetch_add(1, std::memory_order_acq_rel);
      while (ctrl->go.load(std::memory_order_acquire) == 0) {
        pgaslite::platform::sleep_micros(100);
      }
      std::vector<char> snapshot(block_size);
      while (ctrl->stop.load(std::memory_order_acquire) == 0) {
        {
          BlockLockGuard guard(*header);
          std::memcpy(snapshot.data(), data, block_size);
        }
        const char first = snapshot[0];
        for (std::size_t i = 1; i < block_size; ++i) {
          if (snapshot[i] != first) {
            ctrl->fail.store(1, std::memory_order_release);
            throw std::runtime_error("torn read: mixed bytes in locked snapshot");
          }
        }
        if (first != static_cast<char>(0x00) && first != static_cast<char>(0xFF)
            && first != static_cast<char>(0xA5)) {
          ctrl->fail.store(1, std::memory_order_release);
          throw std::runtime_error("torn read: unexpected byte value");
        }
      }
    }
  });
  require(ok, "torn-read children succeeded");
  require(control->fail.load() == 0, "no reader reported a tear");
}

void test_cas_counter() {
  const auto data_name = segment_name("cas");
  Cleanup cleanup({data_name});

  constexpr std::size_t processes = 4;
  constexpr std::size_t increments = 250;
  constexpr std::size_t block_size = 8;

  auto home = create_or_reclaim(data_name, 16 * 1024, 0);
  SymmetricAllocator allocator(1, home->size());
  const auto data_offset = allocator.allocate(0, block_size);
  write_block_header(home->data(), data_offset, block_size, fnv1a("cas"));
  std::memset(block_data_at(home->data(), data_offset), 0, block_size);

  const bool ok = test_support::run_group(processes, "cas counter", [&](std::size_t) {
    auto mapped = open_peer_segment(data_name);
    auto* header = block_header_at(mapped->data(), data_offset);
    char* word = block_data_at(mapped->data(), data_offset);
    for (std::size_t i = 0; i < increments; ++i) {
      for (;;) {
        BlockLockGuard guard(*header);
        std::uint64_t expected = 0;
        std::memcpy(&expected, word, sizeof expected);
        const std::uint64_t desired = expected + 1;
        std::uint64_t previous = 0;
        std::memcpy(&previous, word, sizeof previous);
        if (previous == expected) {
          std::memcpy(word, &desired, sizeof desired);
          break;
        }
      }
    }
  });
  require(ok, "cas children succeeded");

  auto* header = block_header_at(home->data(), data_offset);
  BlockLockGuard guard(*header);
  std::uint64_t total = 0;
  std::memcpy(&total, block_data_at(home->data(), data_offset), sizeof total);
  require(total == processes * increments, "CAS counter is exactly K × M");
}

void test_dead_holder_takeover() {
  const auto data_name = segment_name("dead");
  Cleanup cleanup({data_name});

  auto home = create_or_reclaim(data_name, 16 * 1024, 0);
  SymmetricAllocator allocator(1, home->size());
  const auto data_offset = allocator.allocate(0, 16);
  write_block_header(home->data(), data_offset, 16, fnv1a("dead"));
  std::memcpy(block_data_at(home->data(), data_offset), "before-takeover!", 16);

  // Child takes the lock and exits without releasing.
  const bool child_ok = test_support::run_group(1, "dead holder", [&](std::size_t) {
    auto mapped = open_peer_segment(data_name);
    auto* header = block_header_at(mapped->data(), data_offset);
    lock_block(*header);
    // Intentionally skip unlock_block; process exits with the lock held.
  });
  require(child_ok, "child took the lock and exited");

  auto* header = block_header_at(home->data(), data_offset);
  require(header->lock.load() != 0, "lock still held by dead child");
  {
    BlockLockGuard guard(*header);
    require(header->lock.load() == pgaslite::platform::current_pid(), "parent holds after takeover");
    char* data = block_data_at(home->data(), data_offset);
    require(std::memcmp(data, "before-takeover!", 16) == 0, "payload intact after takeover");
    std::memcpy(data, "after-takeover!!", 16);
  }
  require(header->lock.load() == 0, "lock released after guard");
  require(std::memcmp(block_data_at(home->data(), data_offset), "after-takeover!!", 16) == 0,
          "parent write visible");
}

void test_segment_store_round_trip() {
  const auto name = segment_name("store");
  Cleanup cleanup({name});

  auto segment = create_or_reclaim(name, 32 * 1024, 1);
  pgaslite::SegmentStore store(std::move(segment));

  store.create_block("records", 32);
  require_store_error([&] { store.create_block("records", 8); }, StoreErrc::already_exists,
                      "duplicate create");
  require_store_error([&] { store.create_block("", 8); }, StoreErrc::invalid_argument, "empty name");
  require_store_error([&] { store.create_block("zero", 0); }, StoreErrc::invalid_argument, "zero size");

  store.write("records", 0, "hello");
  std::string out;
  store.read("records", 0, 5, &out);
  require(out == "hello", "read back write");

  require_store_error([&] { store.write("records", 30, "too-long"); }, StoreErrc::out_of_range,
                      "write past end");
  require_store_error([&] { store.read("missing", 0, 1, &out); }, StoreErrc::not_found, "unknown read");

  require(store.compare_exchange("records", 8, 0, 42) == 0, "CAS from zero");
  require(store.compare_exchange("records", 8, 41, 99) == 42, "CAS miss returns previous");
  require(store.compare_exchange("records", 8, 42, 7) == 42, "CAS hit");
  require(store.compare_exchange("records", 8, 7, 7) == 7, "CAS same value");

  require_store_error([&] { store.compare_exchange("records", 4, 0, 1); }, StoreErrc::invalid_argument,
                      "misaligned CAS");
  require_store_error([&] { store.compare_exchange("records", 32, 0, 1); }, StoreErrc::out_of_range,
                      "CAS past end");
  require_store_error([&] { store.compare_exchange("ghost", 0, 0, 1); }, StoreErrc::not_found,
                      "CAS unknown block");

  const auto offset = store.data_offset("records");
  require(offset % pgaslite::shm::cache_line_size == 0, "data_offset aligned");

  store.remove_block("records");
  require_store_error([&] { store.read("records", 0, 1, &out); }, StoreErrc::not_found,
                      "removed block");
  require_store_error([&] { store.remove_block("records"); }, StoreErrc::not_found,
                      "double remove");
}

void test_multi_writer_no_tear() {
  // Two writers alternate distinct full-block patterns under the lock.
  const auto data_name = segment_name("mw");
  const auto ctrl_name = segment_name("mwc");
  Cleanup cleanup({data_name, ctrl_name});

  constexpr std::size_t block_size = 128;
  constexpr std::size_t processes = 4; // 2 writers + 2 readers
  constexpr auto duration = std::chrono::milliseconds(200);

  auto home = create_or_reclaim(data_name, 16 * 1024, 0);
  SymmetricAllocator allocator(1, home->size());
  const auto data_offset = allocator.allocate(0, block_size);
  write_block_header(home->data(), data_offset, block_size, fnv1a("mw"));
  std::memset(block_data_at(home->data(), data_offset), 0x11, block_size);

  auto control_seg = SharedSegment::create(ctrl_name, sizeof(HammerControl));
  std::memset(control_seg->data(), 0, control_seg->size());
  auto* control = static_cast<HammerControl*>(control_seg->data());

  const bool ok = test_support::run_group(processes, "multi-writer", [&](std::size_t self) {
    auto mapped = open_peer_segment(data_name);
    auto ctrl_mapped = SharedSegment::open(ctrl_name);
    auto* ctrl = static_cast<HammerControl*>(ctrl_mapped->data());
    auto* header = block_header_at(mapped->data(), data_offset);
    char* data = block_data_at(mapped->data(), data_offset);

    if (self < 2) {
      ctrl->writers_ready.fetch_add(1, std::memory_order_acq_rel);
      while (ctrl->writers_ready.load(std::memory_order_acquire) < 2
             || ctrl->readers_ready.load(std::memory_order_acquire) < 2) {
        pgaslite::platform::sleep_micros(100);
      }
      ctrl->go.store(1, std::memory_order_release);
      const auto pattern = static_cast<char>(self == 0 ? 0x22 : 0x33);
      const auto deadline = std::chrono::steady_clock::now() + duration;
      while (std::chrono::steady_clock::now() < deadline) {
        BlockLockGuard guard(*header);
        std::memset(data, pattern, block_size);
      }
      ctrl->stop.fetch_add(1, std::memory_order_acq_rel);
    } else {
      ctrl->readers_ready.fetch_add(1, std::memory_order_acq_rel);
      while (ctrl->go.load(std::memory_order_acquire) == 0) {
        pgaslite::platform::sleep_micros(100);
      }
      std::vector<char> snapshot(block_size);
      while (ctrl->stop.load(std::memory_order_acquire) < 2) {
        {
          BlockLockGuard guard(*header);
          std::memcpy(snapshot.data(), data, block_size);
        }
        const char first = snapshot[0];
        for (std::size_t i = 1; i < block_size; ++i) {
          if (snapshot[i] != first) {
            ctrl->fail.store(1, std::memory_order_release);
            throw std::runtime_error("multi-writer torn read");
          }
        }
        if (first != static_cast<char>(0x11) && first != static_cast<char>(0x22)
            && first != static_cast<char>(0x33)) {
          ctrl->fail.store(1, std::memory_order_release);
          throw std::runtime_error("multi-writer unexpected pattern");
        }
      }
    }
  });
  require(ok, "multi-writer children succeeded");
  require(control->fail.load() == 0, "no multi-writer tear");
}

}

int main() {
  const std::vector<std::pair<const char*, void (*)()>> tests{
      {"no torn reads", test_no_torn_reads},
      {"multi-writer no tear", test_multi_writer_no_tear},
      {"cas counter", test_cas_counter},
      {"dead holder takeover", test_dead_holder_takeover},
      {"segment store round trip", test_segment_store_round_trip},
  };
  try {
    for (const auto& test : tests) {
      std::cout << test.first << '\n';
      test.second();
    }
    std::cout << "All lock tests passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "Test failure: " << error.what() << '\n';
    return 1;
  }
}
