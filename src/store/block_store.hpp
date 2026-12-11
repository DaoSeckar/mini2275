#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>

namespace pgaslite {
  enum class StoreErrc {
    invalid_argument,
    already_exists,
    not_found,
    out_of_range
  };

  class StoreError : public std::runtime_error {
    public:
      StoreError(StoreErrc code, const std::string& message)
        : std::runtime_error(message), code_(code) {}
      StoreErrc code() const noexcept { return code_; }
    private:
      StoreErrc code_;
  };

  // Implementations must be thread-safe. Failures throw StoreError.
  class BlockStore{
    public:
      virtual ~BlockStore() = default;
      virtual void create_block(const std::string& block_name, std::uint64_t size) = 0;
      virtual void write(const std::string& block_name, std::uint64_t offset, const std::string& bytes) = 0;
      virtual void read(const std::string& block_name, std::uint64_t offset, std::uint64_t size, std::string* out) = 0;
      virtual void remove_block(const std::string& block_name) = 0;
      // Atomic with respect to every other operation on the store. The offset
      // must be 8-byte aligned; returns the previous value.
      virtual std::uint64_t compare_exchange(const std::string& block_name, std::uint64_t offset,
                                             std::uint64_t expected, std::uint64_t desired) = 0;
  };
}
