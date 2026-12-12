#pragma once

#include "platform/shared_segment.hpp"
#include "shm/layout.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>

namespace pgaslite::shm {

  // How long a waiter must see the same non-zero holder before checking liveness.
  // After this, a dead holder is stolen with CAS. The previous holder may have been
  // mid-write, so the block can be torn; callers must not assume a consistent value
  // after takeover (design 6.5 / 6.7).
  constexpr unsigned lock_dead_holder_us = 50'000;

  inline void unlock_block(BlockHeader& header) {
    header.lock.store(0, std::memory_order_release);
  }

  // Acquire BlockHeader::lock for the calling process. Readers and writers both
  // take it (no seqlock yet; that is step 15). Spins briefly, then sleeps with
  // exponential backoff. If the same holder PID has been seen for longer than
  // lock_dead_holder_us and process_alive is false, CAS from that PID to self
  // and proceed — the previous holder may have left the block torn.
  inline void lock_block(BlockHeader& header) {
    const auto self = static_cast<std::uint64_t>(platform::current_pid());
    unsigned backoff_us = 1;
    std::uint64_t seen_holder = 0;
    auto wait_started = std::chrono::steady_clock::time_point{};

    for (;;) {
      std::uint64_t expected = 0;
      if (header.lock.compare_exchange_weak(expected, self, std::memory_order_acquire,
                                            std::memory_order_relaxed)) {
        return;
      }

      const auto holder = expected;
      if (holder != 0) {
        if (holder != seen_holder) {
          seen_holder = holder;
          wait_started = std::chrono::steady_clock::now();
        } else {
          const auto waited = std::chrono::steady_clock::now() - wait_started;
          if (waited >= std::chrono::microseconds(lock_dead_holder_us)
              && !platform::process_alive(static_cast<unsigned long>(holder))) {
            // Takeover: block may be torn if the dead holder was mid-write.
            if (header.lock.compare_exchange_strong(expected, self, std::memory_order_acquire,
                                                    std::memory_order_relaxed)) {
              return;
            }
            continue;
          }
        }
      }

      for (int spin = 0; spin < 64; ++spin) {
        expected = 0;
        if (header.lock.compare_exchange_weak(expected, self, std::memory_order_acquire,
                                              std::memory_order_relaxed)) {
          return;
        }
      }

      platform::sleep_micros(backoff_us);
      if (backoff_us < 1024) {
        backoff_us *= 2;
      }
    }
  }

  // RAII so unlock cannot be skipped on return or exception.
  class BlockLockGuard {
    public:
      explicit BlockLockGuard(BlockHeader& header) : header_(&header) {
        lock_block(*header_);
      }

      ~BlockLockGuard() {
        if (header_ != nullptr) {
          unlock_block(*header_);
        }
      }

      BlockLockGuard(const BlockLockGuard&) = delete;
      BlockLockGuard& operator=(const BlockLockGuard&) = delete;

      BlockLockGuard(BlockLockGuard&& other) noexcept : header_(other.header_) {
        other.header_ = nullptr;
      }

      BlockLockGuard& operator=(BlockLockGuard&& other) noexcept {
        if (this != &other) {
          if (header_ != nullptr) {
            unlock_block(*header_);
          }
          header_ = other.header_;
          other.header_ = nullptr;
        }
        return *this;
      }

    private:
      BlockHeader* header_;
  };

}
