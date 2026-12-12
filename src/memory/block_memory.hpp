#pragma once

#include "store/block_store.hpp"

namespace pgaslite {

// Process-local memory exposed by the transport layer. BlockStore remains the
// lower-level compatibility interface; this type names the ownership boundary.
class BlockMemory : public BlockStore {
public:
    ~BlockMemory() override = default;
};

}
