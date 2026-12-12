// Tests written once against the public API and run for every strategy.
#include "pgaslite/pgaslite.hpp"
#include "test_support.hpp"

#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using test_support::require;
using test_support::require_error;

struct StrategyUnderTest {
    pgaslite::Strategy strategy;
    const char* name;
    int replicas;
};

const StrategyUnderTest strategies[] = {
    {pgaslite::Strategy::baseline, "baseline", 1},
};

struct Context {
    std::size_t self;
    std::size_t processes;
    std::size_t replicas;
};

std::vector<std::size_t> expected_replicas(const Context& ctx, std::size_t home) {
    std::vector<std::size_t> set;
    for (std::size_t i = 0; i < std::min(ctx.replicas, ctx.processes); ++i) {
        set.push_back((home + i) % ctx.processes);
    }
    return set;
}

std::uint64_t pattern(std::size_t writer, std::size_t index) {
    return (static_cast<std::uint64_t>(writer) << 32) | (index * 2654435761U);
}

// Each process writes its own slot of a block on every home, then reads it back
// without a barrier: in grpc_only mode, write() returns once acknowledged.
void write_then_read(const Context& ctx) {
    for (std::size_t home = 0; home < ctx.processes; ++home) {
        const auto block = pgaslite::register_block("wtr" + std::to_string(home), 64 * ctx.processes, home);
        std::uint64_t out[8];
        for (std::size_t i = 0; i < 8; ++i) {
            out[i] = pattern(ctx.self, i + home);
        }
        pgaslite::write(block, 64 * ctx.self, out, sizeof out);
        pgaslite::quiet();
        std::uint64_t in[8] = {};
        pgaslite::read(block, 64 * ctx.self, in, sizeof in);
        require(std::memcmp(in, out, sizeof out) == 0, "read back own write, home " + std::to_string(home));

        std::uint8_t byte = 0x5a;
        pgaslite::write(block, 64 * ctx.self + 3, &byte, 1);
        std::uint8_t back = 0;
        pgaslite::read(block, 64 * ctx.self + 3, &back, 1);
        require(back == 0x5a, "single-byte write at an unaligned offset");
        pgaslite::release_block(block);
    }

    // Larger than one transfer chunk, so the strategy must split it.
    const std::size_t big_size = 64 * 1024 * 1024 + 4099;
    const auto big = pgaslite::register_block("wtr-big", big_size, ctx.processes - 1);
    if (ctx.self == 0) {
        std::vector<std::uint8_t> payload(big_size);
        for (std::size_t i = 0; i < big_size; ++i) {
            payload[i] = static_cast<std::uint8_t>(i * 31 + 7);
        }
        pgaslite::write(big, 0, payload.data(), payload.size());
    }
    pgaslite::barrier();
    if (ctx.self == 0 || ctx.self == ctx.processes - 1) {
        std::vector<std::uint8_t> received(big_size);
        pgaslite::read(big, 0, received.data(), received.size());
        for (std::size_t i = 0; i < big_size; i += 4093) {
            require(received[i] == static_cast<std::uint8_t>(i * 31 + 7), "multi-chunk payload content");
        }
        require(received[big_size - 1] == static_cast<std::uint8_t>((big_size - 1) * 31 + 7),
                "multi-chunk payload tail");
    }
    pgaslite::release_block(big);
}

// After a barrier, every process sees every other process's writes, whichever process is home.
void barrier_visibility(const Context& ctx) {
    std::vector<pgaslite::BlockHandle> blocks;
    for (std::size_t home = 0; home < ctx.processes; ++home) {
        blocks.push_back(pgaslite::register_block("vis" + std::to_string(home), 8 * ctx.processes, home));
    }
    for (std::size_t home = 0; home < ctx.processes; ++home) {
        const auto value = pattern(ctx.self, home);
        pgaslite::write(blocks[home], 8 * ctx.self, &value, sizeof value);
    }
    pgaslite::barrier();
    for (std::size_t home = 0; home < ctx.processes; ++home) {
        for (std::size_t writer = 0; writer < ctx.processes; ++writer) {
            std::uint64_t value = 0;
            pgaslite::read(blocks[home], 8 * writer, &value, sizeof value);
            require(value == pattern(writer, home), "slot of process " + std::to_string(writer) +
                    " in block homed on " + std::to_string(home));
        }
    }
    // Overwrites are visible too, not just the first write.
    pgaslite::barrier();
    if (ctx.self == 0) {
        const std::uint64_t value = 42;
        for (const auto block : blocks) {
            pgaslite::write(block, 0, &value, sizeof value);
        }
    }
    pgaslite::barrier();
    for (const auto block : blocks) {
        std::uint64_t value = 0;
        pgaslite::read(block, 0, &value, sizeof value);
        require(value == 42, "overwrite visible after barrier");
        pgaslite::release_block(block);
    }
}

void out_of_range(const Context& ctx) {
    const std::size_t size = 32;
    const auto block = pgaslite::register_block("oor", size, ctx.processes - 1);
    std::uint8_t buffer[64] = {};
    const auto max_offset = std::numeric_limits<std::uint64_t>::max();
    require_error([&] { pgaslite::read(block, size, buffer, 1); },
                  pgaslite::ErrorCode::out_of_range, "read at the end");
    require_error([&] { pgaslite::read(block, 0, buffer, size + 1); },
                  pgaslite::ErrorCode::out_of_range, "read longer than the block");
    require_error([&] { pgaslite::read(block, max_offset, buffer, 2); },
                  pgaslite::ErrorCode::out_of_range, "read with an overflowing offset");
    require_error([&] { pgaslite::write(block, size - 1, buffer, 2); },
                  pgaslite::ErrorCode::out_of_range, "write past the end");
    require_error([&] { pgaslite::write(block, size + 1, buffer, 0); },
                  pgaslite::ErrorCode::out_of_range, "empty write beyond the end");
    require_error([&] { pgaslite::write(block, max_offset, buffer, 1); },
                  pgaslite::ErrorCode::out_of_range, "write with an overflowing offset");

    // Boundaries that are in range.
    pgaslite::read(block, size, nullptr, 0);
    pgaslite::write(block, size, nullptr, 0);
    pgaslite::write(block, 0, buffer, size);
    pgaslite::read(block, 0, buffer, size);
    require_error([&] { pgaslite::read(block, 0, nullptr, 1); },
                  pgaslite::ErrorCode::invalid, "null read destination");
    require_error([&] { pgaslite::write(block, 0, nullptr, 1); },
                  pgaslite::ErrorCode::invalid, "null write source");
    pgaslite::release_block(block);
}

void unknown_block(const Context&) {
    const pgaslite::BlockHandle never_registered{987654321};
    std::uint8_t byte = 0;
    require_error([&] { pgaslite::read(never_registered, 0, &byte, 1); },
                  pgaslite::ErrorCode::not_found, "read of an unknown handle");
    require_error([&] { pgaslite::write(never_registered, 0, &byte, 1); },
                  pgaslite::ErrorCode::not_found, "write to an unknown handle");
    require_error([&] { pgaslite::block_metadata(never_registered); },
                  pgaslite::ErrorCode::not_found, "metadata of an unknown handle");
    require_error([&] { pgaslite::release_block(never_registered); },
                  pgaslite::ErrorCode::not_found, "release of an unknown handle");

    const auto released = pgaslite::register_block("released", 8);
    pgaslite::release_block(released);
    require_error([&] { pgaslite::read(released, 0, &byte, 1); },
                  pgaslite::ErrorCode::not_found, "read of a released handle");
    require_error([&] { pgaslite::write(released, 0, &byte, 1); },
                  pgaslite::ErrorCode::not_found, "write to a released handle");
    require_error([&] { pgaslite::block_metadata(released); },
                  pgaslite::ErrorCode::not_found, "metadata of a released handle");

    // The name is free again after release, with a different size.
    const auto again = pgaslite::register_block("released", 16);
    require(pgaslite::block_metadata(again).size == 16, "re-register after release");
    pgaslite::release_block(again);
}

void mismatched_register(const Context& ctx) {
    const auto block = pgaslite::register_block("mismatch", 24, 0);
    require(pgaslite::register_block("mismatch", 24, 0).id == block.id, "same arguments, same handle");
    require_error([] { pgaslite::register_block("mismatch", 48, 0); },
                  pgaslite::ErrorCode::invalid, "different size");
    if (ctx.processes > 1) {
        require_error([] { pgaslite::register_block("mismatch", 24, 1); },
                      pgaslite::ErrorCode::invalid, "different home");
    }
    require_error([&] { pgaslite::register_block("bad-home", 8, ctx.processes); },
                  pgaslite::ErrorCode::invalid, "home out of range");
    require_error([] { pgaslite::register_block("empty", 0); },
                  pgaslite::ErrorCode::invalid, "zero size");
    require_error([] { pgaslite::register_block("", 8); },
                  pgaslite::ErrorCode::invalid, "empty name");
    require_error([] { pgaslite::register_block(std::string(1025, 'x'), 8); },
                  pgaslite::ErrorCode::invalid, "name too long");

    // Failed registrations must leave the original block usable.
    const std::uint32_t value = 0xfeedbeef;
    if (ctx.self == ctx.processes - 1) {
        pgaslite::write(block, 4, &value, sizeof value);
    }
    pgaslite::barrier();
    std::uint32_t read_back = 0;
    pgaslite::read(block, 4, &read_back, sizeof read_back);
    require(read_back == value, "block still usable after failed registrations");
    pgaslite::release_block(block);
}

void metadata(const Context& ctx) {
    for (std::size_t home = 0; home < ctx.processes; ++home) {
        const std::size_t size = 100 + home;
        const auto block = pgaslite::register_block("meta" + std::to_string(home), size, home);
        const auto meta = pgaslite::block_metadata(block);
        require(meta.size == size, "metadata size");
        require(meta.home == home, "metadata home");
        require(meta.replicas == expected_replicas(ctx, home), "metadata replica set");
        pgaslite::release_block(block);
    }

    // Every process must compute the same default home.
    const auto homes = pgaslite::register_block("meta-homes", 8 * ctx.processes, 0);
    const auto hashed = pgaslite::register_block("meta-hashed", 8);
    const auto meta = pgaslite::block_metadata(hashed);
    require(meta.home < ctx.processes, "default home in range");
    require(meta.replicas == expected_replicas(ctx, meta.home), "default home replica set");
    const std::uint64_t mine = meta.home;
    pgaslite::write(homes, 8 * ctx.self, &mine, sizeof mine);
    pgaslite::barrier();
    for (std::size_t i = 0; i < ctx.processes; ++i) {
        std::uint64_t theirs = 0;
        pgaslite::read(homes, 8 * i, &theirs, sizeof theirs);
        require(theirs == mine, "process " + std::to_string(i) + " chose the same default home");
    }
    pgaslite::release_block(hashed);
    pgaslite::release_block(homes);
}

// Every process increments a counter on every home with CAS; no increment may be lost.
void cas_counter(const Context& ctx) {
    constexpr std::uint64_t increments = 200;
    std::vector<pgaslite::BlockHandle> counters;
    for (std::size_t home = 0; home < ctx.processes; ++home) {
        counters.push_back(pgaslite::register_block("cas" + std::to_string(home), 16, home));
    }
    for (std::uint64_t i = 0; i < increments; ++i) {
        for (const auto counter : counters) {
            std::uint64_t seen = 0;
            for (;;) {
                const auto previous = pgaslite::compare_exchange(counter, 8, seen, seen + 1);
                if (previous == seen) {
                    break;
                }
                seen = previous;
            }
        }
    }
    pgaslite::barrier();
    const std::uint64_t total = increments * ctx.processes;
    for (std::size_t home = 0; home < ctx.processes; ++home) {
        std::uint64_t value = 0;
        pgaslite::read(counters[home], 8, &value, sizeof value);
        require(value == total, "counter homed on " + std::to_string(home) + " is " +
                std::to_string(value) + ", expected " + std::to_string(total));
        std::uint64_t untouched = 1;
        pgaslite::read(counters[home], 0, &untouched, sizeof untouched);
        require(untouched == 0, "neighbouring word untouched by CAS");
    }
    pgaslite::barrier();
    for (const auto counter : counters) {
        pgaslite::release_block(counter);
    }
}

void cas_errors(const Context& ctx) {
    const auto block = pgaslite::register_block("cas-errors", 20, ctx.processes - 1);
    require_error([&] { pgaslite::compare_exchange(block, 4, 0, 1); },
                  pgaslite::ErrorCode::invalid, "misaligned CAS");
    require_error([&] { pgaslite::compare_exchange(block, 16, 0, 1); },
                  pgaslite::ErrorCode::out_of_range, "CAS word crosses the end");
    require_error([&] { pgaslite::compare_exchange(block, std::numeric_limits<std::uint64_t>::max() - 7, 0, 1); },
                  pgaslite::ErrorCode::out_of_range, "CAS with an overflowing offset");
    require_error([] { pgaslite::compare_exchange(pgaslite::BlockHandle{987654321}, 0, 0, 1); },
                  pgaslite::ErrorCode::not_found, "CAS on an unknown handle");

    // A failed CAS returns the current value and leaves it unchanged.
    if (ctx.self == 0) {
        const std::uint64_t value = 0xabcdef;
        pgaslite::write(block, 8, &value, sizeof value);
    }
    pgaslite::barrier();
    require(pgaslite::compare_exchange(block, 8, 1, 2) == 0xabcdef, "failed CAS returns current value");
    pgaslite::barrier();
    std::uint64_t value = 0;
    pgaslite::read(block, 8, &value, sizeof value);
    require(value == 0xabcdef, "failed CAS leaves the word unchanged");
    pgaslite::release_block(block);
}

struct Case {
    const char* name;
    void (*run)(const Context&);
};

const Case cases[] = {
    {"write_then_read", write_then_read},
    {"barrier_visibility", barrier_visibility},
    {"out_of_range", out_of_range},
    {"unknown_block", unknown_block},
    {"mismatched_register", mismatched_register},
    {"metadata", metadata},
    {"cas_counter", cas_counter},
    {"cas_errors", cas_errors},
};

struct ModeUnderTest {
    pgaslite::AccessMode mode;
    const char* name;
};

const ModeUnderTest modes[] = {
    {pgaslite::AccessMode::grpc_only, "grpc_only"},
    {pgaslite::AccessMode::shared_memory, "shared_memory"},
};

void run_process(const StrategyUnderTest& tested, const ModeUnderTest& mode, std::size_t self,
                 std::size_t processes, std::uint16_t base_port, const std::string& job) {
    auto config = test_support::config_for(self, processes, base_port);
    config.strategy = tested.strategy;
    config.replicas = tested.replicas;
    config.mode = mode.mode;
    if (mode.mode == pgaslite::AccessMode::shared_memory) {
        config.job = job;
        // Room for the multi-chunk ~64 MiB block plus bump-allocated leftovers.
        config.segment_size = 128u << 20;
    }
    pgaslite::initialize(config);
    const Context ctx{self, processes, static_cast<std::size_t>(tested.replicas)};
    for (const auto& test : cases) {
        try {
            test.run(ctx);
        } catch (const std::exception& error) {
            throw std::runtime_error(std::string(test.name) + ": " + error.what());
        }
    }
    pgaslite::finalize();
}

}

int main() {
    // gRPC must not be initialized in this process before forking.
    auto port = test_support::base_port();
    bool ok = true;
    for (const auto& mode : modes) {
        for (const auto& tested : strategies) {
            for (const std::size_t processes : {1, 3}) {
                const auto label = std::string(mode.name) + "/" + tested.name + " x"
                                   + std::to_string(processes);
                const auto base = port;
                port = static_cast<std::uint16_t>(port + 10);
                // Short unique job so Mode B segment names stay within 31 chars.
                const auto job = "c" + std::to_string(getpid() % 10000) + std::to_string(base % 100);
                if (!test_support::run_group(processes, label, [&](std::size_t self) {
                        run_process(tested, mode, self, processes, base, job);
                    })) {
                    std::cerr << label << " failed\n";
                    ok = false;
                } else {
                    std::cout << label << " passed\n";
                }
            }
        }
    }
    if (!ok) {
        std::cerr << "pgaslite conformance tests failed\n";
        return 1;
    }
    std::cout << "pgaslite conformance tests passed\n";
    return 0;
}
