#include "index/block_index.hpp"
#include "memory/block_memory.hpp"
#include "store/heap_store.hpp"

#include <cstdint>
#include <iostream>
#include <stdexcept>

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void run_tests() {
    pgaslite::BlockIndex index;
    const pgaslite::Block block{"records", 64, 1};

    const auto first = index.register_block(block);
    require(first.id != 0, "index should allocate a handle");
    require(index.find("records") && index.find("records")->id == first.id,
            "index should resolve a name to its handle");
    require(index.lookup(first).home == 1, "index should preserve block ownership");

    const auto same = index.register_block(block);
    require(same.id == first.id, "identical registration should be idempotent");

    try {
        index.register_block(pgaslite::Block{"records", 128, 1});
        throw std::runtime_error("conflicting registration should fail");
    } catch (const pgaslite::Error& error) {
        require(error.code() == pgaslite::ErrorCode::invalid,
                "conflicting registration should be invalid");
    }

    index.release(first);
    require(!index.find("records"), "release should remove the name mapping");

    try {
        index.lookup(first);
        throw std::runtime_error("released handle should not resolve");
    } catch (const pgaslite::Error& error) {
        require(error.code() == pgaslite::ErrorCode::not_found,
                "released handle should report not found");
    }

    pgaslite::HeapStore store;
    pgaslite::BlockMemory& memory = store;
    memory.create_block("local", 8);
    const std::string bytes("owned");
    memory.write("local", 0, bytes);
    std::string result;
    memory.read("local", 0, bytes.size(), &result);
    require(result == bytes, "heap store should implement process-local memory");
}

}

int main() {
    try {
        run_tests();
        std::cout << "All index and memory tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Index/memory test failure: " << error.what() << '\n';
        return 1;
    }
}
