#pragma once

#include "memory/block_memory.hpp"
#include "platform/shared_segment.hpp"
#include "shm/layout.hpp"

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace pgaslite {
  // Mode B process-local store: blocks live in this process's shared segment.
  // create_block allocates with a one-home SymmetricAllocator (unit tests).
  // Mode B register_block uses publish_block with a symmetrically computed offset.
  // The private name → data_offset map is mutex-protected; peers on the same host
  // use the per-block lock in the segment (not this map).
  class SegmentStore : public BlockMemory {
    public:
      // Takes ownership of an already-ready mapping (e.g. from create_or_reclaim).
      explicit SegmentStore(std::unique_ptr<platform::SharedSegment> segment);

      void create_block(const std::string& block_name, std::uint64_t size) override;
      // Home publishes at a precomputed data_offset (no internal allocate).
      void publish_block(const std::string& block_name, std::uint64_t size, std::uint64_t data_offset);
      void write(const std::string& block_name, std::uint64_t offset, const std::string& write_data) override;
      void read(const std::string& block_name, std::uint64_t offset, std::uint64_t size,
                std::string* out) override;
      void remove_block(const std::string& block_name) override;
      std::uint64_t compare_exchange(const std::string& block_name, std::uint64_t offset,
                                     std::uint64_t expected, std::uint64_t desired) override;

      // Offset of a registered block's data in the segment (for tests / peers).
      std::uint64_t data_offset(const std::string& block_name) const;

      void* segment_data() const noexcept { return segment_->data(); }
      std::size_t segment_size() const noexcept { return segment_->size(); }

    private:
      std::uint64_t lookup_offset(const std::string& block_name) const;

      std::unique_ptr<platform::SharedSegment> segment_;
      shm::SymmetricAllocator allocator_;
      mutable std::mutex mutex_;
      std::unordered_map<std::string, std::uint64_t> blocks_;
  };
}
