// Tests for the platform shared-segment wrapper (POSIX).
#include "platform/shared_segment.hpp"
#include "test_support.hpp"

#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

using pgaslite::platform::SegmentErrc;
using pgaslite::platform::SegmentError;
using pgaslite::platform::SharedSegment;
using test_support::require;

// Unique per run, so concurrent ctest runs do not collide.
std::string segment_name(const std::string& tag) {
    return "/pglt" + std::to_string(getpid()) + "_" + tag;
}

// Unlinks the segments before (leftovers of an earlier crashed run with the same
// PID) and after the test, so a failed run does not leave segments behind.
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

template <typename Function>
void require_segment_error(Function function, SegmentErrc expected, const std::string& message) {
    try {
        function();
    } catch (const SegmentError& error) {
        require(error.code() == expected, message + " (wrong code: " + error.what() + ")");
        return;
    }
    throw std::runtime_error(message + " (no exception)");
}

std::size_t page_size() {
    return static_cast<std::size_t>(sysconf(_SC_PAGESIZE));
}

unsigned char* bytes(const SharedSegment& segment) {
    return static_cast<unsigned char*>(segment.data());
}

std::uint64_t load_word(const SharedSegment& segment) {
    std::uint64_t value = 0;
    std::memcpy(&value, segment.data(), sizeof value);
    return value;
}

void store_word(const SharedSegment& segment, std::uint64_t value) {
    std::memcpy(segment.data(), &value, sizeof value);
}

// Forks a child that runs body and _exits; returns its PID after reaping it.
template <typename Function>
pid_t run_child(Function body) {
    std::cout.flush();
    std::cerr.flush();
    const pid_t pid = fork();
    if (pid < 0) {
        throw std::runtime_error("fork failed");
    }
    if (pid == 0) {
        int code = 0;
        try {
            body();
        } catch (const std::exception& error) {
            std::cerr << "child failed: " << error.what() << '\n';
            code = 1;
        }
        _exit(code);
    }
    int status = 0;
    require(waitpid(pid, &status, 0) == pid, "waitpid");
    require(WIFEXITED(status) && WEXITSTATUS(status) == 0, "child succeeded");
    return pid;
}

void test_cross_process() {
    const auto name = segment_name("cross");
    Cleanup cleanup({name});
    const std::size_t size = 64 * 1024;
    const std::size_t half = size / 2;
    auto segment = SharedSegment::create(name, size);
    for (std::size_t i = 0; i < half; ++i) {
        bytes(*segment)[i] = static_cast<unsigned char>(i % 251);
    }

    // The child uses only its own mapping from open(), not the inherited one.
    const bool ok = test_support::run_group(1, "cross process", [&](std::size_t) {
        auto peer = SharedSegment::open(name);
        require(peer->size() == segment->size(), "child sees the created size");
        for (std::size_t i = 0; i < half; ++i) {
            require(bytes(*peer)[i] == static_cast<unsigned char>(i % 251),
                    "child reads the parent's pattern at " + std::to_string(i));
        }
        for (std::size_t i = half; i < size; ++i) {
            bytes(*peer)[i] = static_cast<unsigned char>(i % 13 + 1);
        }
        bytes(*peer)[0] = 0xAB;
    });
    require(ok, "child process passed");

    require(bytes(*segment)[0] == 0xAB, "parent sees the child's overwrite");
    for (std::size_t i = 1; i < half; ++i) {
        require(bytes(*segment)[i] == static_cast<unsigned char>(i % 251), "parent's pattern intact");
    }
    for (std::size_t i = half; i < size; ++i) {
        require(bytes(*segment)[i] == static_cast<unsigned char>(i % 13 + 1),
                "parent sees the child's write at " + std::to_string(i));
    }
}

void test_exclusive_and_missing() {
    const auto name = segment_name("excl");
    Cleanup cleanup({name});
    require_segment_error([&] { SharedSegment::open(name); }, SegmentErrc::not_found, "open of a missing name");

    auto segment = SharedSegment::create(name, 4096);
    store_word(*segment, 42);
    require_segment_error([&] { SharedSegment::create(name, 4096); }, SegmentErrc::already_exists,
                          "create of an existing name");
    require(load_word(*segment) == 42, "failed create leaves the segment intact");
}

void test_sizes() {
    const auto page = page_size();
    const auto exact_name = segment_name("exact");
    const auto rounded_name = segment_name("round");
    Cleanup cleanup({exact_name, rounded_name});

    auto exact = SharedSegment::create(exact_name, 4 * page);
    require(exact->size() == 4 * page, "page-multiple size is kept");
    auto exact_peer = SharedSegment::open(exact_name);
    require(exact_peer->size() == exact->size(), "opened size equals created size");

    auto rounded = SharedSegment::create(rounded_name, page + 1);
    require(rounded->size() == 2 * page, "size is rounded up to the page size");
    auto rounded_peer = SharedSegment::open(rounded_name);
    require(rounded_peer->size() == rounded->size(), "opened size equals rounded created size");

    // Two mappings in one process share the same memory (MAP_SHARED, not a copy).
    store_word(*exact, 7);
    require(load_word(*exact_peer) == 7, "write through one mapping is visible in the other");
    bytes(*exact_peer)[exact->size() - 1] = 9;
    require(bytes(*exact)[exact->size() - 1] == 9, "last byte is shared");

    require_segment_error([&] { SharedSegment::create(segment_name("zero"), 0); }, SegmentErrc::invalid_argument,
                          "zero size");
}

void test_remove() {
    const auto name = segment_name("remove");
    Cleanup cleanup({name});
    auto segment = SharedSegment::create(name, 4096);
    store_word(*segment, 5);
    SharedSegment::remove(name);
    require_segment_error([&] { SharedSegment::open(name); }, SegmentErrc::not_found, "open after remove");
    require(load_word(*segment) == 5, "existing mapping survives remove");
    store_word(*segment, 6);
    require(load_word(*segment) == 6, "existing mapping is still writable");

    SharedSegment::remove(name);
    SharedSegment::remove(segment_name("never"));

    auto fresh = SharedSegment::create(name, 4096);
    require(load_word(*fresh) == 0, "name can be reused; the new segment is zeroed");
    require(load_word(*segment) == 6, "old mapping is a different object");
}

void test_names() {
    const auto prefix = segment_name("");
    const auto longest = prefix + std::string(31 - prefix.size(), 'x');
    const auto too_long = longest + "x";
    Cleanup cleanup({longest});

    for (const std::string& bad : {std::string(), std::string("pgl_0"), std::string("/"),
                                   std::string("/a/b"), too_long}) {
        const auto label = "name '" + bad + "'";
        require_segment_error([&] { SharedSegment::create(bad, 4096); }, SegmentErrc::invalid_argument,
                              label + " rejected by create");
        require_segment_error([&] { SharedSegment::open(bad); }, SegmentErrc::invalid_argument,
                              label + " rejected by open");
        require_segment_error([&] { SharedSegment::remove(bad); }, SegmentErrc::invalid_argument,
                              label + " rejected by remove");
    }

    require(longest.size() == 31, "longest name is 31 characters");
    auto segment = SharedSegment::create(longest, 4096);
    require(SharedSegment::open(longest)->size() == segment->size(), "31-character name works");
}

void test_process_alive() {
    using pgaslite::platform::current_pid;
    using pgaslite::platform::process_alive;
    require(current_pid() == static_cast<unsigned long>(getpid()), "current_pid is getpid");
    require(process_alive(current_pid()), "self is alive");
    const pid_t child = run_child([] {});
    require(!process_alive(static_cast<unsigned long>(child)), "reaped child is dead");
    require(!process_alive(0), "pid 0 is not a process");
    require(!process_alive(~0UL), "pid that does not fit pid_t");
}

// Minimal stand-in for the step 7 policy: the owner's PID is the first word.
std::unique_ptr<SharedSegment> create_or_reclaim(const std::string& name, std::size_t size) {
    try {
        return SharedSegment::create(name, size);
    } catch (const SegmentError& error) {
        if (error.code() != SegmentErrc::already_exists) {
            throw;
        }
    }
    const auto owner = load_word(*SharedSegment::open(name));
    if (pgaslite::platform::process_alive(owner)) {
        throw std::runtime_error("segment " + name + " is in use by process " + std::to_string(owner));
    }
    SharedSegment::remove(name);
    return SharedSegment::create(name, size);
}

void test_stale_cleanup() {
    const auto name = segment_name("stale");
    Cleanup cleanup({name});
    // The child "crashes": it exits without unlinking its segment.
    const pid_t dead = run_child([&] {
        auto segment = SharedSegment::create(name, 4096);
        store_word(*segment, pgaslite::platform::current_pid());
        bytes(*segment)[100] = 0xEE;
    });
    {
        auto stale = SharedSegment::open(name);
        require(load_word(*stale) == static_cast<std::uint64_t>(dead), "stale segment records the dead owner");
    }
    require_segment_error([&] { SharedSegment::create(name, 4096); }, SegmentErrc::already_exists,
                          "exclusive create sees the stale segment");

    auto segment = create_or_reclaim(name, 4096);
    require(bytes(*segment)[100] == 0, "reclaimed segment is a fresh one");
    store_word(*segment, pgaslite::platform::current_pid());

    bool refused = false;
    try {
        create_or_reclaim(name, 4096);
    } catch (const std::runtime_error& error) {
        refused = dynamic_cast<const SegmentError*>(&error) == nullptr;
    }
    require(refused, "segment with a live owner is not reclaimed");
    require(load_word(*SharedSegment::open(name)) == pgaslite::platform::current_pid(),
            "live owner's segment is left in place");
}

void test_sleep() {
    const auto start = std::chrono::steady_clock::now();
    pgaslite::platform::sleep_micros(20000);
    require(std::chrono::steady_clock::now() - start >= std::chrono::milliseconds(20), "sleep_micros waits");
}

}

int main() {
    const std::vector<std::pair<const char*, void (*)()>> tests{
        {"cross process", test_cross_process},
        {"exclusive and missing", test_exclusive_and_missing},
        {"sizes", test_sizes},
        {"remove", test_remove},
        {"names", test_names},
        {"process alive", test_process_alive},
        {"stale cleanup", test_stale_cleanup},
        {"sleep", test_sleep},
    };
    try {
        for (const auto& test : tests) {
            std::cout << test.first << '\n';
            test.second();
        }
        std::cout << "All segment tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Test failure: " << error.what() << '\n';
        return 1;
    }
}
