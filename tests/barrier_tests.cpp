// Unit tests for BarrierCoordinator (no gRPC).
#include "common/barrier.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using Missing = std::optional<std::vector<std::size_t>>;
using std::chrono::milliseconds;

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

std::string describe(const Missing& missing) {
    if (!missing) {
        return "released";
    }
    return pgaslite::barrier_timeout_message(*missing);
}

void require_missing(const Missing& actual, const std::vector<std::size_t>& expected, const std::string& message) {
    require(actual && *actual == expected, message + " (got: " + describe(actual) + ")");
}

// Each arrival runs on its own thread after `delay`; results are in arrival order.
struct Arrival {
    std::uint64_t epoch;
    std::size_t id;
    milliseconds delay{0};
};

std::vector<Missing> arrive_all(pgaslite::BarrierCoordinator& coordinator, const std::vector<Arrival>& arrivals) {
    std::vector<Missing> results(arrivals.size());
    std::vector<std::thread> threads;
    for (std::size_t i = 0; i < arrivals.size(); ++i) {
        threads.emplace_back([&, i] {
            std::this_thread::sleep_for(arrivals[i].delay);
            results[i] = coordinator.arrive(arrivals[i].epoch, arrivals[i].id);
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    return results;
}

void test_all_arrive() {
    pgaslite::BarrierCoordinator coordinator(3, std::chrono::seconds(5));
    for (std::uint64_t epoch = 1; epoch <= 3; ++epoch) {
        const auto start = Clock::now();
        const auto results = arrive_all(coordinator, {{epoch, 0}, {epoch, 1}, {epoch, 2}});
        for (const auto& result : results) {
            require(!result, "epoch " + std::to_string(epoch) + " released for everyone (" + describe(result) + ")");
        }
        require(Clock::now() - start < std::chrono::seconds(2), "release does not wait for the timeout");
    }

    pgaslite::BarrierCoordinator single(1, milliseconds(100));
    require(!single.arrive(1, 0), "a single participant releases itself");
}

void test_one_missing() {
    const milliseconds timeout(300);
    pgaslite::BarrierCoordinator coordinator(5, timeout);
    const auto start = Clock::now();
    const auto results = arrive_all(coordinator, {{1, 0}, {1, 1}, {1, 3}});
    const auto elapsed = Clock::now() - start;
    for (const auto& result : results) {
        require_missing(result, {2, 4}, "every waiter names the missing processes");
    }
    require(elapsed >= timeout, "waiters give up only after the timeout");
    require(elapsed < timeout + std::chrono::seconds(1), "waiters give up soon after the timeout");
}

void test_duplicate_arrival() {
    pgaslite::BarrierCoordinator coordinator(2, milliseconds(200));
    const auto twice = arrive_all(coordinator, {{1, 0}, {1, 0}});
    require_missing(twice[0], {1}, "a duplicate arrival does not count twice (first call)");
    require_missing(twice[1], {1}, "a duplicate arrival does not count twice (second call)");

    // A duplicate alongside the others neither blocks nor triggers the release.
    pgaslite::BarrierCoordinator three(3, milliseconds(200));
    const auto with_duplicate = arrive_all(three, {{1, 0}, {1, 1}, {1, 1}});
    for (const auto& result : with_duplicate) {
        require_missing(result, {2}, "duplicate among partial arrivals");
    }
    const auto complete = arrive_all(three, {{2, 0}, {2, 1}, {2, 1}, {2, 2}});
    for (const auto& result : complete) {
        require(!result, "duplicate plus everyone else releases the epoch (" + describe(result) + ")");
    }
}

void test_late_arrival() {
    pgaslite::BarrierCoordinator coordinator(2, std::chrono::seconds(5));
    const auto results = arrive_all(coordinator, {{1, 0}, {1, 1}});
    require(!results[0] && !results[1], "epoch 1 released");
    const auto start = Clock::now();
    require(!coordinator.arrive(1, 1), "late arrival for a released epoch succeeds");
    require(Clock::now() - start < milliseconds(100), "late arrival returns immediately");
}

void test_withdrawn_arrival() {
    pgaslite::BarrierCoordinator coordinator(2, milliseconds(150));
    require_missing(coordinator.arrive(1, 0), {1}, "lone arrival times out");
    // Process 0 has given up, so process 1 alone must not release epoch 1.
    require_missing(coordinator.arrive(1, 1), {0}, "withdrawn arrival does not count");

    // Process 0 gives up while 1 is still waiting; 2 arrives after that.
    pgaslite::BarrierCoordinator three(3, milliseconds(1000));
    const auto results = arrive_all(three, {{1, 0, milliseconds(0)},
                                            {1, 1, milliseconds(300)},
                                            {1, 2, milliseconds(1150)}});
    require_missing(results[0], {2}, "process 0 sees 2 missing");
    require_missing(results[1], {0}, "process 1 sees that 0 gave up");
}

void test_errors() {
    pgaslite::BarrierCoordinator coordinator(2, milliseconds(100));
    bool threw = false;
    try {
        coordinator.arrive(1, 2);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    require(threw, "participant id out of range");
    require(pgaslite::barrier_timeout_message({2, 4}) == "barrier timed out; missing processes: 2, 4",
            "timeout message format");
}

}

int main() {
    const std::vector<std::pair<const char*, void (*)()>> tests{
        {"all arrive", test_all_arrive},
        {"one missing", test_one_missing},
        {"duplicate arrival", test_duplicate_arrival},
        {"late arrival", test_late_arrival},
        {"withdrawn arrival", test_withdrawn_arrival},
        {"errors", test_errors},
    };
    try {
        for (const auto& test : tests) {
            std::cout << test.first << '\n';
            test.second();
        }
        std::cout << "All barrier tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Test failure: " << error.what() << '\n';
        return 1;
    }
}
