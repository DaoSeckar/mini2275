#include "heap_store.hpp"
#include "common/limits.hpp"

#include <cstddef>
#include <cstring>
#include <mutex>

namespace pgaslite {
  namespace {
    void check_bounds(const std::vector<std::uint8_t>& block_data, std::uint64_t offset, std::uint64_t size) {
      if (offset > block_data.size() || size > block_data.size() - offset){
        throw StoreError(StoreErrc::out_of_range, "transfer is outside the block bounds");
      }
    }
  }

  void HeapStore::create_block(const std::string& block_name, std::uint64_t size){
    if (block_name.empty() || block_name.size() > max_block_name){
      throw StoreError(StoreErrc::invalid_argument, "block name must be 1..1024 bytes");
    }
    if (size == 0){
      throw StoreError(StoreErrc::invalid_argument, "Size must be greater than 0");
    }
    std::unique_lock<std::shared_mutex> lock(mutex_);
    const auto inserted = blocks_.emplace(block_name, std::vector<std::uint8_t>(size));
    if (!inserted.second){
      throw StoreError(StoreErrc::already_exists, "Block already exists");
    }
  }

  void HeapStore::write(const std::string& block_name, std::uint64_t offset, const std::string& write_data){
    std::unique_lock<std::shared_mutex> lock(mutex_);
    const auto block = blocks_.find(block_name);
    if (block == blocks_.end()){
      throw StoreError(StoreErrc::not_found, "block not found");
    }

    auto& block_data = block->second;
    check_bounds(block_data, offset, write_data.size());
    std::memcpy(block_data.data() + static_cast<std::ptrdiff_t>(offset),
                write_data.data(), write_data.size());
  }

  void HeapStore::read(const std::string& block_name, std::uint64_t offset, std::uint64_t size, std::string* out){
    std::shared_lock<std::shared_mutex> lock(mutex_);
    const auto block = blocks_.find(block_name);
    if (block == blocks_.end()){
      throw StoreError(StoreErrc::not_found, "block not found");
    }

    const auto& block_data = block->second;
    check_bounds(block_data, offset, size);
    const auto* data_read = reinterpret_cast<const char*>(block_data.data() + static_cast<std::ptrdiff_t>(offset));
    out->assign(data_read, static_cast<std::size_t>(size));
  }

  void HeapStore::remove_block(const std::string& block_name){
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (blocks_.erase(block_name) == 0){
      throw StoreError(StoreErrc::not_found, "block not found");
    }
  }

  std::uint64_t HeapStore::compare_exchange(const std::string& block_name, std::uint64_t offset,
                                            std::uint64_t expected, std::uint64_t desired){
    if (offset % sizeof(std::uint64_t) != 0){
      throw StoreError(StoreErrc::invalid_argument, "compare_exchange offset must be 8-byte aligned");
    }
    std::unique_lock<std::shared_mutex> lock(mutex_);
    const auto block = blocks_.find(block_name);
    if (block == blocks_.end()){
      throw StoreError(StoreErrc::not_found, "block not found");
    }

    auto& block_data = block->second;
    check_bounds(block_data, offset, sizeof(std::uint64_t));
    auto* word = block_data.data() + static_cast<std::ptrdiff_t>(offset);
    std::uint64_t previous = 0;
    std::memcpy(&previous, word, sizeof previous);
    if (previous == expected){
      std::memcpy(word, &desired, sizeof desired);
    }
    return previous;
  }
}
