#include "segment_store.hpp"

#include "common/limits.hpp"
#include "pgaslite/pgaslite.hpp"
#include "shm/block_lock.hpp"
#include "strategies/placement.hpp"

#include <cstddef>
#include <cstring>

namespace pgaslite {
  namespace {
    void check_bounds(std::uint64_t block_size, std::uint64_t offset, std::uint64_t size) {
      if (offset > block_size || size > block_size - offset) {
        throw StoreError(StoreErrc::out_of_range, "transfer is outside the block bounds");
      }
    }
  }

  SegmentStore::SegmentStore(std::unique_ptr<platform::SharedSegment> segment)
    : segment_(std::move(segment)), allocator_(1, segment_->size()) {
    shm::check_segment_header(segment_->data(), segment_->size());
  }

  void SegmentStore::create_block(const std::string& block_name, std::uint64_t size) {
    if (block_name.empty() || block_name.size() > max_block_name) {
      throw StoreError(StoreErrc::invalid_argument, "block name must be 1..1024 bytes");
    }
    if (size == 0) {
      throw StoreError(StoreErrc::invalid_argument, "Size must be greater than 0");
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (blocks_.find(block_name) != blocks_.end()) {
      throw StoreError(StoreErrc::already_exists, "Block already exists");
    }

    std::uint64_t data_offset = 0;
    try {
      data_offset = allocator_.allocate(0, static_cast<std::size_t>(size));
    } catch (const Error& error) {
      throw StoreError(StoreErrc::invalid_argument, error.what());
    }

    shm::write_block_header(segment_->data(), data_offset, size, fnv1a(block_name));
    std::memset(shm::block_data_at(segment_->data(), data_offset), 0, static_cast<std::size_t>(size));
    blocks_.emplace(block_name, data_offset);
  }

  void SegmentStore::publish_block(const std::string& block_name, std::uint64_t size,
                                   std::uint64_t data_offset) {
    if (block_name.empty() || block_name.size() > max_block_name) {
      throw StoreError(StoreErrc::invalid_argument, "block name must be 1..1024 bytes");
    }
    if (size == 0) {
      throw StoreError(StoreErrc::invalid_argument, "Size must be greater than 0");
    }
    if (data_offset < sizeof(shm::BlockHeader)
        || data_offset > segment_->size()
        || size > segment_->size() - data_offset) {
      throw StoreError(StoreErrc::invalid_argument, "block does not fit in the segment");
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (blocks_.find(block_name) != blocks_.end()) {
      throw StoreError(StoreErrc::already_exists, "Block already exists");
    }

    shm::write_block_header(segment_->data(), data_offset, size, fnv1a(block_name));
    std::memset(shm::block_data_at(segment_->data(), data_offset), 0, static_cast<std::size_t>(size));
    blocks_.emplace(block_name, data_offset);
  }

  std::uint64_t SegmentStore::lookup_offset(const std::string& block_name) const {
    const auto block = blocks_.find(block_name);
    if (block == blocks_.end()) {
      throw StoreError(StoreErrc::not_found, "block not found");
    }
    return block->second;
  }

  std::uint64_t SegmentStore::data_offset(const std::string& block_name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return lookup_offset(block_name);
  }

  void SegmentStore::write(const std::string& block_name, std::uint64_t offset,
                           const std::string& write_data) {
    std::uint64_t data_offset = 0;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      data_offset = lookup_offset(block_name);
    }

    auto* header = shm::block_header_at(segment_->data(), data_offset);
    shm::BlockLockGuard guard(*header);
    if (header->live.load(std::memory_order_relaxed) != 1) {
      throw StoreError(StoreErrc::not_found, "block not found");
    }
    check_bounds(header->size, offset, write_data.size());
    std::memcpy(shm::block_data_at(segment_->data(), data_offset) + static_cast<std::ptrdiff_t>(offset),
                write_data.data(), write_data.size());
  }

  void SegmentStore::read(const std::string& block_name, std::uint64_t offset, std::uint64_t size,
                          std::string* out) {
    std::uint64_t data_offset = 0;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      data_offset = lookup_offset(block_name);
    }

    auto* header = shm::block_header_at(segment_->data(), data_offset);
    shm::BlockLockGuard guard(*header);
    if (header->live.load(std::memory_order_relaxed) != 1) {
      throw StoreError(StoreErrc::not_found, "block not found");
    }
    check_bounds(header->size, offset, size);
    const char* data = shm::block_data_at(segment_->data(), data_offset)
                       + static_cast<std::ptrdiff_t>(offset);
    out->assign(data, static_cast<std::size_t>(size));
  }

  void SegmentStore::remove_block(const std::string& block_name) {
    std::uint64_t data_offset = 0;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      const auto block = blocks_.find(block_name);
      if (block == blocks_.end()) {
        throw StoreError(StoreErrc::not_found, "block not found");
      }
      data_offset = block->second;
      blocks_.erase(block);
    }
    // Callers must have stopped using the block; space is not reused.
    auto* header = shm::block_header_at(segment_->data(), data_offset);
    shm::BlockLockGuard guard(*header);
    shm::mark_block_released(segment_->data(), data_offset);
  }

  std::uint64_t SegmentStore::compare_exchange(const std::string& block_name, std::uint64_t offset,
                                               std::uint64_t expected, std::uint64_t desired) {
    if (offset % sizeof(std::uint64_t) != 0) {
      throw StoreError(StoreErrc::invalid_argument, "compare_exchange offset must be 8-byte aligned");
    }

    std::uint64_t data_offset = 0;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      data_offset = lookup_offset(block_name);
    }

    auto* header = shm::block_header_at(segment_->data(), data_offset);
    shm::BlockLockGuard guard(*header);
    if (header->live.load(std::memory_order_relaxed) != 1) {
      throw StoreError(StoreErrc::not_found, "block not found");
    }
    check_bounds(header->size, offset, sizeof(std::uint64_t));
    char* word = shm::block_data_at(segment_->data(), data_offset)
                 + static_cast<std::ptrdiff_t>(offset);
    std::uint64_t previous = 0;
    std::memcpy(&previous, word, sizeof previous);
    if (previous == expected) {
      std::memcpy(word, &desired, sizeof desired);
    }
    return previous;
  }
}
