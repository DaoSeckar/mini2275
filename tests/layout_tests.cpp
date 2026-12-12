// Tests for the segment layout and per-home symmetric allocator (step 7).
#include "platform/shared_segment.hpp"
#include "shm/layout.hpp"
#include "strategies/placement.hpp"
#include "test_support.hpp"

#include <sys/types.h>
#include <unistd.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>
#include <utility>
#include <vector>

namespace {

using pgaslite::Error;
using pgaslite::ErrorCode;
using pgaslite::fnv1a;
using pgaslite::platform::SharedSegment;
using pgaslite::shm::BlockHeader;
using pgaslite::shm::SegmentHeader;
using pgaslite::shm::SymmetricAllocator;
using pgaslite::shm::block_data_at;
using pgaslite::shm::block_header_at;
using pgaslite::shm::block_span;
using pgaslite::shm::cache_line_size;
using pgaslite::shm::check_block_header;
using pgaslite::shm::check_segment_header;
using pgaslite::shm::create_or_reclaim;
using pgaslite::shm::first_block_offset;
using pgaslite::shm::header_at;
using pgaslite::shm::layout_version;
using pgaslite::shm::mark_block_released;
using pgaslite::shm::open_peer_segment;
using pgaslite::shm::segment_magic;
using pgaslite::shm::write_block_header;
using pgaslite::shm::write_segment_header;
using test_support::require;
using test_support::require_error;

std::string segment_name(const std::string& tag) {
    return "/pglt" + std::to_string(getpid()) + "_" + tag;
}

struct Cleanup {
    std::vector<std::string> names;
    explicit Cleanup(std::vector<std::string> segment_names) : names(std::move(segment_names)) {
        for (const auto& name : names) {
            SharedSegment::remove(name);
        }
    }
    ~Cleanup() {
        for (const auto& name : names) {
            try {
                SharedSegment::remove(name);
            } catch (const std::exception& error) {
                std::cerr << "cleanup of " << name << " failed: " << error.what() << '\n';
            }
        }
    }
};

struct Registration {
    const char* name;
    std::size_t size;
    std::size_t home;
};

// Same sequence on three independent allocators: every process would see these offsets.
void test_symmetric_offsets() {
    constexpr std::size_t homes = 3;
    constexpr std::size_t segment_size = 64 * 1024;
    const std::vector<Registration> sequence{
        {"A", 8, 0},
        {"B", 100, 1},
        {"C", 1, 0},
        {"D", 64, 2},
        {"E", 200, 1},
        {"F", 16, 0},
    };

    std::vector<SymmetricAllocator> allocators;
    for (std::size_t i = 0; i < homes; ++i) {
        allocators.emplace_back(homes, segment_size);
    }

    std::vector<std::uint64_t> expected;
    for (const auto& block : sequence) {
        const auto offset = allocators[0].allocate(block.home, block.size);
        require(offset % cache_line_size == 0, std::string(block.name) + " data_offset is 64-byte aligned");
        require(offset >= first_block_offset() + sizeof(BlockHeader),
                std::string(block.name) + " sits after SegmentHeader");
        expected.push_back(offset);
        for (std::size_t i = 1; i < homes; ++i) {
            const auto peer = allocators[i].allocate(block.home, block.size);
            require(peer == offset, std::string(block.name) + " offset matches across allocators");
        }
    }

    // Hand-check the first few placements against the layout rules.
    require(expected[0] == first_block_offset() + sizeof(BlockHeader), "A is the first block in home 0");
    require(expected[1] == first_block_offset() + sizeof(BlockHeader), "B is the first block in home 1");
    require(expected[2] == expected[0] + block_span(sequence[0].size), "C follows A in home 0");
    require(expected[3] == first_block_offset() + sizeof(BlockHeader), "D is the first block in home 2");
    require(expected[4] == expected[1] + block_span(sequence[1].size), "E follows B in home 1");
    require(expected[5] == expected[2] + block_span(sequence[2].size), "F follows C in home 0");
}

void test_segment_full() {
    // Room for SegmentHeader + one 8-byte block, but not a second.
    const std::size_t size = first_block_offset() + block_span(8);
    SymmetricAllocator allocator(1, size);
    require(allocator.allocate(0, 8) == first_block_offset() + sizeof(BlockHeader), "first block fits");
    require_error([&] { allocator.allocate(0, 1); }, ErrorCode::invalid, "second block is segment full");

    SymmetricAllocator tiny(2, first_block_offset());
    require_error([&] { tiny.allocate(0, 1); }, ErrorCode::invalid, "no room after the header");
    require_error([&] { tiny.allocate(1, 8); }, ErrorCode::invalid, "full on every home");
}

void test_headers_in_segment() {
    const auto name = segment_name("hdr");
    Cleanup cleanup({name});
    constexpr std::size_t mapped = 16 * 1024;
    auto segment = SharedSegment::create(name, mapped);
    require(segment->size() >= mapped, "create rounded size is at least the request");

    write_segment_header(segment->data(), segment->size(), 7, pgaslite::platform::current_pid());
    check_segment_header(segment->data(), segment->size());
    const auto* header = header_at(segment->data());
    require(header->magic == segment_magic, "magic");
    require(header->layout_version == layout_version, "layout_version");
    require(header->owner_id == 7, "owner_id");
    require(header->owner_pid == pgaslite::platform::current_pid(), "owner_pid");
    require(header->segment_size == segment->size(), "segment_size matches mapping");
    require(header->ready.load() == 1, "ready");

    SymmetricAllocator allocator(1, segment->size());
    const auto data_offset = allocator.allocate(0, 32);
    const auto hash = fnv1a("records");
    write_block_header(segment->data(), data_offset, 32, hash);
    check_block_header(segment->data(), data_offset, 32, hash);

    auto* data = block_data_at(segment->data(), data_offset);
    std::memset(data, 0x5A, 32);
    require(static_cast<unsigned char>(data[0]) == 0x5A, "data is writable");
    require(reinterpret_cast<std::uintptr_t>(data) % cache_line_size == 0, "data pointer is aligned");

    // A peer mapping sees the same headers and bytes.
    auto peer = open_peer_segment(name);
    check_block_header(peer->data(), data_offset, 32, hash);
    require(std::memcmp(block_data_at(peer->data(), data_offset), data, 32) == 0, "peer sees the bytes");

    mark_block_released(segment->data(), data_offset);
    require_error([&] { check_block_header(peer->data(), data_offset, 32, hash); }, ErrorCode::internal,
                  "released block is not live");
}

void test_header_rejects() {
    const auto name = segment_name("bad");
    Cleanup cleanup({name});
    auto segment = SharedSegment::create(name, 4096);
    write_segment_header(segment->data(), segment->size(), 0, pgaslite::platform::current_pid());

    auto* header = header_at(segment->data());
    header->ready.store(0);
    require_error([&] { check_segment_header(segment->data(), segment->size()); }, ErrorCode::internal,
                  "not ready");
    header->ready.store(1);
    header->magic = 0;
    require_error([&] { check_segment_header(segment->data(), segment->size()); }, ErrorCode::internal,
                  "bad magic");
    header->magic = segment_magic;
    header->layout_version = layout_version + 1;
    require_error([&] { check_segment_header(segment->data(), segment->size()); }, ErrorCode::internal,
                  "bad layout_version");
    header->layout_version = layout_version;
    header->segment_size = segment->size() - 1;
    require_error([&] { check_segment_header(segment->data(), segment->size()); }, ErrorCode::internal,
                  "size mismatch");
}

void test_create_or_reclaim() {
    const auto name = segment_name("own");
    const auto stale_name = segment_name("stale");
    Cleanup cleanup({name, stale_name});

    auto owned = create_or_reclaim(name, 8192, 3);
    check_segment_header(owned->data(), owned->size());
    require(header_at(owned->data())->owner_id == 3, "owner_id recorded");

    require_error([&] { create_or_reclaim(name, 8192, 4); }, ErrorCode::invalid,
                  "live owner is not reclaimed");
    require(header_at(owned->data())->owner_id == 3, "live segment left in place");

    // Child creates a segment and exits without unlinking (destructor only unmaps).
    const bool child_ok = test_support::run_group(1, "stale owner", [&](std::size_t) {
        auto stale = create_or_reclaim(stale_name, 4096, 9);
        check_segment_header(stale->data(), stale->size());
    });
    require(child_ok, "child created a stale segment");

    auto reclaimed = create_or_reclaim(stale_name, 4096, 1);
    check_segment_header(reclaimed->data(), reclaimed->size());
    require(header_at(reclaimed->data())->owner_id == 1, "reclaimed segment has the new owner");
    require(header_at(reclaimed->data())->owner_pid == pgaslite::platform::current_pid(),
            "reclaimed segment records this PID");
}

// Three forked processes run the same registration sequence and publish offsets into a
// shared result segment; the parent checks they all agree.
void test_cross_process_offsets() {
    const auto results_name = segment_name("off");
    Cleanup cleanup({results_name});
    constexpr std::size_t homes = 3;
    constexpr std::size_t segment_size = 32 * 1024;
    const std::vector<Registration> sequence{
        {"w", 24, 0},
        {"x", 7, 2},
        {"y", 128, 0},
        {"z", 40, 1},
    };
    // results[process][block] as uint64 words, plus a ready flag per process at the end.
    const std::size_t words = homes * sequence.size() + homes;
    auto results = SharedSegment::create(results_name, words * sizeof(std::uint64_t));
    std::memset(results->data(), 0, results->size());

    const bool ok = test_support::run_group(homes, "cross-process offsets", [&](std::size_t self) {
        SymmetricAllocator allocator(homes, segment_size);
        auto* words_out = static_cast<std::uint64_t*>(results->data());
        for (std::size_t i = 0; i < sequence.size(); ++i) {
            const auto& block = sequence[i];
            const auto offset = allocator.allocate(block.home, block.size);
            require(offset % cache_line_size == 0, "aligned in child");
            words_out[self * sequence.size() + i] = offset;
        }
        // Publish after all offsets are written.
        std::atomic_thread_fence(std::memory_order_release);
        words_out[homes * sequence.size() + self] = 1;
    });
    require(ok, "children computed offsets");

    auto* words_out = static_cast<std::uint64_t*>(results->data());
    for (std::size_t self = 0; self < homes; ++self) {
        require(words_out[homes * sequence.size() + self] == 1, "process published results");
        for (std::size_t i = 0; i < sequence.size(); ++i) {
            require(words_out[self * sequence.size() + i] == words_out[i],
                    "process " + std::to_string(self) + " matches process 0 on block " + std::to_string(i));
        }
    }
}

void test_home_publishes_block() {
    // Home writes the BlockHeader into its segment; a peer open checks it after ready.
    const auto name = segment_name("pub");
    Cleanup cleanup({name});
    constexpr std::size_t mapped = 16 * 1024;
    auto home = create_or_reclaim(name, mapped, 0);
    SymmetricAllocator allocator(1, home->size());
    const auto offset = allocator.allocate(0, 16);
    write_block_header(home->data(), offset, 16, fnv1a("pub"));
    std::memcpy(block_data_at(home->data(), offset), "hello-from-home!", 16);

    auto peer = open_peer_segment(name);
    check_block_header(peer->data(), offset, 16, fnv1a("pub"));
    require(std::memcmp(block_data_at(peer->data(), offset), "hello-from-home!", 16) == 0,
            "peer reads the home's payload");
    require(block_header_at(peer->data(), offset)->lock.load() == 0, "lock starts free");
}

}

int main() {
    const std::vector<std::pair<const char*, void (*)()>> tests{
        {"symmetric offsets", test_symmetric_offsets},
        {"segment full", test_segment_full},
        {"headers in segment", test_headers_in_segment},
        {"header rejects", test_header_rejects},
        {"create or reclaim", test_create_or_reclaim},
        {"cross-process offsets", test_cross_process_offsets},
        {"home publishes block", test_home_publishes_block},
    };
    try {
        for (const auto& test : tests) {
            std::cout << test.first << '\n';
            test.second();
        }
        std::cout << "All layout tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Test failure: " << error.what() << '\n';
        return 1;
    }
}
