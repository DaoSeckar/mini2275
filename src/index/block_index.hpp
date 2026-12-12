#pragma once

#include "pgaslite/pgaslite.hpp"
#include "strategies/replicator.hpp"

#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace pgaslite {

// Thread-safe local index for block identity and ownership metadata. A future
// distributed index can implement the same lifecycle contract around this API.
class BlockIndex {
public:
    BlockHandle register_block(const Block& block);
    Block lookup(BlockHandle handle) const;
    std::optional<BlockHandle> find(const std::string& name) const;
    void release(BlockHandle handle);

private:
    mutable std::mutex mutex_;
    std::unordered_map<std::uint64_t, Block> blocks_;
    std::unordered_map<std::string, std::uint64_t> ids_;
    std::uint64_t next_id_ = 1;
};

}
