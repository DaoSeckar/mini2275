// Failure injection: one of three processes dies or hangs after a barrier. The
// survivors must get bounded, descriptive errors for everything that needs it and
// keep using the blocks homed elsewhere.
#include "pgaslite/pgaslite.hpp"
#include "test_support.hpp"

#include <signal.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

using test_support::require;
using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

constexpr std::size_t processes = 3;
constexpr milliseconds rpc_timeout{300};
constexpr milliseconds barrier_timeout{1000};
// Scheduling slack on a loaded machine.
constexpr milliseconds margin{500};
constexpr std::uint64_t block_size = 64;
constexpr std::uint64_t cas_base = 32;   // CAS words; the first 8 * processes bytes are data slots

enum class Death { exit, hang };

struct Scenario {
    const char* name;
    std::size_t victim;
    Death death;
};

const Scenario scenarios[] = {
    // A dead process refuses connections: RPCs fail fast with unavailable.
    {"home exits", 2, Death::exit},
    // A stopped process accepts connections but never answers: only deadlines save the caller.
    {"home hangs", 2, Death::hang},
    {"coordinator exits", 0, Death::exit},
};

std::uint64_t value_for(std::size_t writer, std::size_t home) {
    return 0x1000 * (writer + 1) + home;
}

std::string to_ms(Clock::duration elapsed) {
    return std::to_string(std::chrono::duration_cast<milliseconds>(elapsed).count()) + " ms";
}

bool is_failure(pgaslite::ErrorCode code) {
    return code == pgaslite::ErrorCode::unavailable || code == pgaslite::ErrorCode::timeout;
}

// `operation` must fail with unavailable or timeout within `bound`; returns the message.
template <typename Function>
std::string expect_failure(Function operation, milliseconds bound, const std::string& what) {
    const auto start = Clock::now();
    try {
        operation();
    } catch (const pgaslite::Error& error) {
        const auto elapsed = Clock::now() - start;
        require(is_failure(error.code()), what + ": wrong error: " + error.what());
        require(elapsed < bound, what + " took " + to_ms(elapsed) + ", bound " + to_ms(bound));
        return error.what();
    }
    throw std::runtime_error(what + " succeeded");
}

bool ends_with(const std::string& text, const std::string& suffix) {
    return text.size() >= suffix.size() && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

[[noreturn]] void die(Death death) {
    if (death == Death::hang) {
        // The harness kills it once the survivors are done.
        raise(SIGSTOP);
    }
    _exit(0);
}

// The victim dies only after every survivor has left the barrier; otherwise process 0
// could die before sending the survivors' barrier replies.
void wait_for_acks(pgaslite::BlockHandle acks, std::size_t victim) {
    const auto give_up = Clock::now() + std::chrono::seconds(5);
    for (;;) {
        bool all = true;
        for (std::size_t i = 0; i < processes; ++i) {
            std::uint64_t ack = 0;
            pgaslite::read(acks, 8 * i, &ack, sizeof ack);
            all = all && (i == victim || ack == 1);
        }
        if (all) {
            return;
        }
        require(Clock::now() < give_up, "survivors did not acknowledge the barrier");
        std::this_thread::sleep_for(milliseconds(10));
    }
}

// The victim stops some time after the barrier; poll until its server stops answering.
void wait_until_unreachable(pgaslite::BlockHandle block) {
    const auto give_up = Clock::now() + std::chrono::seconds(5);
    for (;;) {
        std::uint64_t word = 0;
        const auto start = Clock::now();
        try {
            pgaslite::read(block, 0, &word, sizeof word);
        } catch (const pgaslite::Error& error) {
            const auto elapsed = Clock::now() - start;
            require(is_failure(error.code()), std::string("first failing read: wrong error: ") + error.what());
            require(elapsed < rpc_timeout + margin, "first failing read took " + to_ms(elapsed));
            return;
        }
        require(Clock::now() < give_up, "the victim's block is still reachable after 5 s");
        std::this_thread::sleep_for(milliseconds(10));
    }
}

void survive(const Scenario& scenario, std::size_t self, const std::vector<pgaslite::BlockHandle>& blocks) {
    const auto victim = blocks[scenario.victim];
    const auto rpc_bound = rpc_timeout + margin;
    wait_until_unreachable(victim);

    std::uint64_t word = 0;
    expect_failure([&] { pgaslite::read(victim, 0, &word, sizeof word); }, rpc_bound,
                   "read on the victim's block");
    expect_failure([&] { pgaslite::write(victim, 8 * self, &word, sizeof word); }, rpc_bound,
                   "write on the victim's block");
    expect_failure([&] { pgaslite::compare_exchange(victim, cas_base + 8 * self, 0, 1); }, rpc_bound,
                   "compare_exchange on the victim's block");

    for (std::size_t home = 0; home < processes; ++home) {
        if (home == scenario.victim) {
            continue;
        }
        const auto block = blocks[home];
        const auto where = " (block homed on " + std::to_string(home) + ")";
        for (std::size_t writer = 0; writer < processes; ++writer) {
            std::uint64_t value = 0;
            pgaslite::read(block, 8 * writer, &value, sizeof value);
            // The other survivor may already have overwritten its own slot below.
            const bool overwritten = writer != self && writer != scenario.victim &&
                                     value == value_for(writer, home) + 100;
            require(value == value_for(writer, home) || overwritten,
                    "slot of process " + std::to_string(writer) + where);
        }
        const std::uint64_t updated = value_for(self, home) + 100;
        pgaslite::write(block, 8 * self, &updated, sizeof updated);
        std::uint64_t back = 0;
        pgaslite::read(block, 8 * self, &back, sizeof back);
        require(back == updated, "write after the failure" + where);
        require(pgaslite::compare_exchange(block, cas_base + 8 * self, 0, 7) == 0, "CAS after the failure" + where);
        require(pgaslite::compare_exchange(block, cas_base + 8 * self, 7, 8) == 7, "second CAS" + where);
    }

    const auto barrier_bound = barrier_timeout + rpc_timeout + margin;
    const auto message = expect_failure([] { pgaslite::barrier(); }, barrier_bound, "barrier without the victim");
    if (scenario.victim == 0) {
        require(message.find("process 0") != std::string::npos, "barrier error names the coordinator: " + message);
    } else {
        require(ends_with(message, "missing processes: " + std::to_string(scenario.victim)),
                "barrier error names the victim: " + message);
    }

    // finalize's barrier cannot complete either, but finalize must still shut down.
    expect_failure([] { pgaslite::finalize(); }, barrier_bound, "finalize without the victim");
    test_support::require_error([] { pgaslite::process_id(); }, pgaslite::ErrorCode::invalid,
                                "finalize released the state");
}

void run_process(const Scenario& scenario, std::size_t self, std::uint16_t base_port) {
    auto config = test_support::config_for(self, processes, base_port);
    config.rpc_timeout = rpc_timeout;
    config.barrier_timeout = barrier_timeout;
    pgaslite::initialize(config);

    std::vector<pgaslite::BlockHandle> blocks;
    for (std::size_t home = 0; home < processes; ++home) {
        blocks.push_back(pgaslite::register_block("failure" + std::to_string(home), block_size, home));
    }
    const auto acks = pgaslite::register_block("acks", 8 * processes, 0);
    for (std::size_t home = 0; home < processes; ++home) {
        const auto value = value_for(self, home);
        pgaslite::write(blocks[home], 8 * self, &value, sizeof value);
    }
    pgaslite::barrier();

    if (self == scenario.victim) {
        wait_for_acks(acks, scenario.victim);
        die(scenario.death);
    }
    const std::uint64_t ack = 1;
    pgaslite::write(acks, 8 * self, &ack, sizeof ack);
    survive(scenario, self, blocks);
}

}

// Usage: pgaslite_failure_tests [scenario name]   (default: all scenarios)
int main(int argc, char** argv) {
    // gRPC must not be initialized in this process before forking.
    auto port = test_support::base_port();
    bool ok = true;
    for (const auto& scenario : scenarios) {
        if (argc > 1 && std::string(argv[1]) != scenario.name) {
            continue;
        }
        const auto base = port;
        port = static_cast<std::uint16_t>(port + 10);
        test_support::GroupOptions options;
        options.expendable = {scenario.victim};
        options.limit = std::chrono::seconds(30);
        const auto start = Clock::now();
        if (!test_support::run_group(processes, scenario.name, [&](std::size_t self) {
                run_process(scenario, self, base);
            }, options)) {
            std::cerr << scenario.name << " failed\n";
            ok = false;
        } else {
            std::cout << scenario.name << " passed (" << to_ms(Clock::now() - start) << ")\n";
        }
    }
    if (!ok) {
        std::cerr << "pgaslite failure tests failed\n";
        return 1;
    }
    std::cout << "pgaslite failure tests passed\n";
    return 0;
}
