#include "index/block_index.hpp"

namespace pgaslite {

BlockHandle BlockIndex::register_block(const Block& block) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto existing = ids_.find(block.name);
    if (existing != ids_.end()) {
        const auto& current = blocks_.at(existing->second);
        if (current.size != block.size || current.home != block.home) {
            throw Error(ErrorCode::invalid,
                        "block '" + block.name +
                            "' is already registered with different metadata");
        }
        return BlockHandle{existing->second};
    }

    const BlockHandle handle{next_id_++};
    blocks_.emplace(handle.id, block);
    ids_.emplace(block.name, handle.id);
    return handle;
}

Block BlockIndex::lookup(BlockHandle handle) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = blocks_.find(handle.id);
    if (it == blocks_.end()) {
        throw Error(ErrorCode::not_found, "unknown block handle");
    }
    return it->second;
}

std::optional<BlockHandle> BlockIndex::find(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = ids_.find(name);
    if (it == ids_.end()) {
        return std::nullopt;
    }
    return BlockHandle{it->second};
}

void BlockIndex::release(BlockHandle handle) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = blocks_.find(handle.id);
    if (it == blocks_.end()) {
        throw Error(ErrorCode::not_found, "unknown block handle");
    }
    ids_.erase(it->second.name);
    blocks_.erase(it);
}

}
