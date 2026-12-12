#pragma once

#include "memory/block_memory.hpp"
#include <cstdint>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace pgaslite {
  // The process-local memory implementation used by the gRPC server.
  class HeapStore : public BlockMemory {
    public:
      void create_block(const std::string& block_name, std::uint64_t size) override;
      void write(const std::string& block_name, std::uint64_t offset, const std::string& write_data) override;
      void read(const std::string& block_name, std::uint64_t offset, std::uint64_t size, std::string* out) override;
      void remove_block(const std::string& block_name) override;
      std::uint64_t compare_exchange(const std::string& block_name, std::uint64_t offset,
                                     std::uint64_t expected, std::uint64_t desired) override;
    private:
      std::shared_mutex mutex_;
      std::unordered_map<std::string, std::vector<std::uint8_t>> blocks_;
  };
}
