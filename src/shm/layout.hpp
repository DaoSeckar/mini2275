#pragma once

#include "platform/shared_segment.hpp"
#include "pgaslite/pgaslite.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace pgaslite::shm {

  // Distinctive ASCII "pgaslite" so a foreign or zeroed mapping is obvious.
  constexpr std::uint64_t segment_magic = 0x706761736c697465ULL;
  constexpr std::uint32_t layout_version = 1;
  constexpr std::size_t cache_line_size = 64;

  static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
                "segment lock word must be lock-free");
  static_assert(std::atomic<std::uint32_t>::is_always_lock_free,
                "segment ready/live words must be lock-free");

  // Fixed layout only: no pointers, no STL containers, fixed-width integers.
  // alignas(64) keeps the first block (and every later one) on its own cache line.
  struct alignas(cache_line_size) SegmentHeader {
    std::uint64_t magic;
    std::uint32_t layout_version;
    std::uint32_t owner_id;
    std::uint64_t owner_pid;
    std::uint64_t segment_size;            // actual mapped size (page-rounded)
    std::atomic<std::uint32_t> ready;      // set last by the owner (release)
  };

  struct alignas(cache_line_size) BlockHeader {
    std::atomic<std::uint64_t> lock;       // 0 = free; otherwise holder's PID (step 8)
    std::uint64_t size;
    std::uint64_t name_hash;               // fnv1a(name)
    std::atomic<std::uint32_t> live;       // 1 between register and release
  };

  static_assert(sizeof(SegmentHeader) == cache_line_size, "SegmentHeader must be one cache line");
  static_assert(sizeof(BlockHeader) == cache_line_size, "BlockHeader must be one cache line");
  static_assert(alignof(SegmentHeader) == cache_line_size);
  static_assert(alignof(BlockHeader) == cache_line_size);

  inline std::size_t align_up(std::size_t value, std::size_t alignment) {
    return (value + alignment - 1) / alignment * alignment;
  }

  // Bytes reserved for one block (header + data), rounded so the next header is aligned.
  inline std::size_t block_span(std::size_t size) {
    return align_up(sizeof(BlockHeader) + size, cache_line_size);
  }

  // Offset of the first BlockHeader; equal to sizeof(SegmentHeader) with the asserts above.
  inline std::size_t first_block_offset() {
    return sizeof(SegmentHeader);
  }

  inline SegmentHeader* header_at(void* base) {
    return static_cast<SegmentHeader*>(base);
  }

  inline const SegmentHeader* header_at(const void* base) {
    return static_cast<const SegmentHeader*>(base);
  }

  // data_offset points at the block's bytes; the header sits immediately before it.
  inline BlockHeader* block_header_at(void* base, std::uint64_t data_offset) {
    return reinterpret_cast<BlockHeader*>(static_cast<char*>(base) + data_offset - sizeof(BlockHeader));
  }

  inline const BlockHeader* block_header_at(const void* base, std::uint64_t data_offset) {
    return reinterpret_cast<const BlockHeader*>(static_cast<const char*>(base) + data_offset
                                               - sizeof(BlockHeader));
  }

  inline char* block_data_at(void* base, std::uint64_t data_offset) {
    return static_cast<char*>(base) + data_offset;
  }

  inline const char* block_data_at(const void* base, std::uint64_t data_offset) {
    return static_cast<const char*>(base) + data_offset;
  }

  // Owner: fill the header and set ready last. The mapping must already be zeroed
  // (POSIX shm is) so atomics start at 0 without placement new.
  inline void write_segment_header(void* base, std::size_t mapped_size, std::uint32_t owner_id,
                                   std::uint64_t owner_pid) {
    auto* header = header_at(base);
    header->magic = segment_magic;
    header->layout_version = layout_version;
    header->owner_id = owner_id;
    header->owner_pid = owner_pid;
    header->segment_size = mapped_size;
    header->ready.store(1, std::memory_order_release);
  }

  // Peer: reject a foreign, unfinished or size-mismatched mapping before touching blocks.
  inline void check_segment_header(const void* base, std::size_t mapped_size) {
    if (mapped_size < sizeof(SegmentHeader)) {
      throw Error(ErrorCode::internal, "shared segment is smaller than SegmentHeader");
    }
    const auto* header = header_at(base);
    if (header->ready.load(std::memory_order_acquire) != 1) {
      throw Error(ErrorCode::internal, "shared segment is not ready");
    }
    if (header->magic != segment_magic) {
      throw Error(ErrorCode::internal, "shared segment has a bad magic number");
    }
    if (header->layout_version != layout_version) {
      throw Error(ErrorCode::internal, "shared segment has an unsupported layout_version");
    }
    if (header->segment_size != mapped_size) {
      throw Error(ErrorCode::internal, "shared segment size does not match its header");
    }
  }

  // Home: publish the block before the register_block barrier. Peers may then check it.
  inline void write_block_header(void* base, std::uint64_t data_offset, std::uint64_t size,
                                 std::uint64_t name_hash) {
    auto* header = block_header_at(base, data_offset);
    header->lock.store(0, std::memory_order_relaxed);
    header->size = size;
    header->name_hash = name_hash;
    header->live.store(1, std::memory_order_release);
  }

  inline void mark_block_released(void* base, std::uint64_t data_offset) {
    block_header_at(base, data_offset)->live.store(0, std::memory_order_release);
  }

  // Peer: first access sanity check so an allocator mismatch is not silent corruption.
  inline void check_block_header(const void* base, std::uint64_t data_offset, std::uint64_t size,
                                 std::uint64_t name_hash) {
    const auto* header = block_header_at(base, data_offset);
    if (header->live.load(std::memory_order_acquire) != 1) {
      throw Error(ErrorCode::internal, "block header is not live");
    }
    if (header->size != size || header->name_hash != name_hash) {
      throw Error(ErrorCode::internal, "block header does not match the registered block");
    }
  }

  // Private bump cursors, one per home. Every process that sees the same register_block
  // sequence computes the same data_offset without messages (OpenSHMEM-style symmetric heap).
  class SymmetricAllocator {
    public:
      SymmetricAllocator(std::size_t homes, std::size_t segment_size)
        : segment_size_(segment_size), cursors_(homes, first_block_offset()) {
        if (homes == 0) {
          throw Error(ErrorCode::invalid, "SymmetricAllocator needs at least one home");
        }
        if (segment_size < first_block_offset()) {
          throw Error(ErrorCode::invalid, "segment is too small for SegmentHeader");
        }
      }

      std::size_t homes() const noexcept { return cursors_.size(); }
      std::size_t segment_size() const noexcept { return segment_size_; }
      std::size_t cursor(std::size_t home) const { return cursors_.at(home); }

      // Returns the data offset in the home's segment. Does not touch shared memory.
      std::uint64_t allocate(std::size_t home, std::size_t size) {
        if (home >= cursors_.size()) {
          throw Error(ErrorCode::invalid, "block home is out of range");
        }
        if (size == 0) {
          throw Error(ErrorCode::invalid, "block size must be greater than 0");
        }
        const std::size_t span = block_span(size);
        const std::size_t header_offset = cursors_[home];
        if (span > segment_size_ - header_offset) {
          throw Error(ErrorCode::invalid, "segment full");
        }
        cursors_[home] = header_offset + span;
        return static_cast<std::uint64_t>(header_offset + sizeof(BlockHeader));
      }

    private:
      std::size_t segment_size_;
      std::vector<std::size_t> cursors_;
  };

  // Exclusive create; if the name is taken by a dead (or garbage) owner, unlink and retry.
  // A live owner is ErrorCode::invalid ("name in use"). Uses the real SegmentHeader.
  inline std::unique_ptr<platform::SharedSegment> create_or_reclaim(const std::string& name,
                                                                    std::size_t size,
                                                                    std::uint32_t owner_id) {
    auto finish = [&](std::unique_ptr<platform::SharedSegment> segment) {
      write_segment_header(segment->data(), segment->size(), owner_id, platform::current_pid());
      return segment;
    };

    try {
      return finish(platform::SharedSegment::create(name, size));
    } catch (const platform::SegmentError& error) {
      if (error.code() != platform::SegmentErrc::already_exists) {
        throw;
      }
    }

    {
      auto existing = platform::SharedSegment::open(name);
      if (existing->size() >= sizeof(SegmentHeader)) {
        const auto* header = header_at(existing->data());
        if (header->magic == segment_magic && platform::process_alive(header->owner_pid)) {
          throw Error(ErrorCode::invalid, "segment " + name + " is in use by process "
                                            + std::to_string(header->owner_pid));
        }
      }
      existing.reset();
    }
    platform::SharedSegment::remove(name);
    return finish(platform::SharedSegment::create(name, size));
  }

  inline std::unique_ptr<platform::SharedSegment> open_peer_segment(const std::string& name) {
    auto segment = platform::SharedSegment::open(name);
    check_segment_header(segment->data(), segment->size());
    return segment;
  }

}
