#include "common/barrier.hpp"
#include "common/net.hpp"
#include "transport/client.hpp"
#include "store/block_store.hpp"
#include "store/heap_store.hpp"
#include "transport/server.hpp"
#include "region.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

const std::string loopback = "127.0.0.1";

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename Function>
void require_transport_error(Function function, pgaslite::TransportErrc expected,
                             const std::string& message) {
    try {
        function();
    } catch (const pgaslite::TransportError& error) {
        require(error.code() == expected, message + " (wrong code: " + error.what() + ")");
        return;
    }
    throw std::runtime_error(message + " (no exception)");
}

template <typename Function>
void require_store_error(Function function, pgaslite::StoreErrc expected, const std::string& message) {
    try {
        function();
    } catch (const pgaslite::StoreError& error) {
        require(error.code() == expected, message + " (wrong code: " + error.what() + ")");
        return;
    }
    throw std::runtime_error(message + " (no exception)");
}

class SlowStore final : public pgaslite::BlockStore {
public:
    void create_block(const std::string&, std::uint64_t) override {}
    void write(const std::string&, std::uint64_t, const std::string&) override {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
    void read(const std::string&, std::uint64_t, std::uint64_t, std::string*) override {}
    void remove_block(const std::string&) override {}
    std::uint64_t compare_exchange(const std::string&, std::uint64_t, std::uint64_t, std::uint64_t) override {
        return 0;
    }
};

void test_endpoint_formatting() {
    require(pgaslite::endpoint_for("127.0.0.1", 7400) == "127.0.0.1:7400", "IPv4 endpoint");
    require(pgaslite::endpoint_for("node1", 7400) == "node1:7400", "hostname endpoint");
    require(pgaslite::endpoint_for("::1", 7400) == "[::1]:7400", "IPv6 needs brackets");
    require(pgaslite::endpoint_for("[::1]", 7400) == "[::1]:7400", "already bracketed");
}

void test_heap_store() {
    pgaslite::HeapStore store;
    store.create_block("A", 8);
    std::string out;
    store.read("A", 0, 8, &out);
    require(out == std::string(8, '\0'), "new blocks are zero-initialized");
    store.write("A", 2, "xyz");
    store.read("A", 2, 3, &out);
    require(out == "xyz", "local read");
    require_store_error([&] { store.read("B", 0, 1, &out); },
                        pgaslite::StoreErrc::not_found, "missing block");
    require_store_error([&] { store.write("A", 6, "xyz"); },
                        pgaslite::StoreErrc::out_of_range, "write past the end");
    require_store_error([&] { store.create_block("A", 1); },
                        pgaslite::StoreErrc::already_exists, "duplicate block creation");
    require_store_error([&] { store.create_block("", 1); },
                        pgaslite::StoreErrc::invalid_argument, "empty block name");
}

void test_heap_store_compare_exchange() {
    pgaslite::HeapStore store;
    store.create_block("W", 16);
    require(store.compare_exchange("W", 8, 0, 7) == 0, "swap from zero returns the old value");
    require(store.compare_exchange("W", 8, 0, 9) == 7, "failed swap returns the current value");
    require(store.compare_exchange("W", 8, 7, 9) == 7, "swap with the right expected value");
    std::string out;
    store.read("W", 8, 8, &out);
    std::uint64_t stored = 0;
    std::memcpy(&stored, out.data(), sizeof stored);
    require(stored == 9, "the swapped value is visible to read");
    require(store.compare_exchange("W", 0, 0, 0) == 0, "other word untouched");

    require_store_error([&] { store.compare_exchange("W", 4, 0, 1); },
                        pgaslite::StoreErrc::invalid_argument, "misaligned offset");
    require_store_error([&] { store.compare_exchange("W", 16, 0, 1); },
                        pgaslite::StoreErrc::out_of_range, "word past the end");
    require_store_error([&] { store.compare_exchange("missing", 0, 0, 1); },
                        pgaslite::StoreErrc::not_found, "missing block");
}

void test_round_trip_and_errors() {
    pgaslite::HeapStore store;
    store.create_block("shared", 32);
    pgaslite::Server server(store, loopback, 0);
    server.start();
    pgaslite::Client client;
    const auto port = server.port();

    const std::string input("\x10\x00\x30\x40", 4);
    client.put(loopback, port, "shared", 7, input);
    require(client.get(loopback, port, "shared", 7, 4) == input,
            "remote put/get should preserve bytes, including zeros");

    require_transport_error([&] { client.get(loopback, port, "missing", 0, 1); },
                            pgaslite::TransportErrc::not_found, "missing block");
    require_transport_error([&] { client.get(loopback, port, "shared", 31, 2); },
                            pgaslite::TransportErrc::out_of_range, "out-of-bounds read");
    require_transport_error([&] { client.get(loopback, port, "shared", 0, 0); },
                            pgaslite::TransportErrc::invalid_argument, "zero-length read");
    require_transport_error(
        [&] { client.put(loopback, port, "shared", std::numeric_limits<std::uint64_t>::max(), "x"); },
        pgaslite::TransportErrc::invalid_argument, "offset overflow is rejected by the client");
}

// Bypasses the client's own checks to prove the server validates on its own.
void test_server_validation() {
    pgaslite::HeapStore store;
    store.create_block("shared", 32);
    pgaslite::Server server(store, loopback, 0);
    server.start();
    auto stub = pgaslite::rpc::RegionService::NewStub(
        pgaslite::make_channel(pgaslite::endpoint_for(loopback, server.port())));

    auto put = [&](const std::string& region, std::uint64_t offset, const std::string& data) {
        pgaslite::rpc::PutRequest request;
        request.set_region(region);
        request.set_offset(offset);
        request.set_data(data);
        pgaslite::rpc::PutReply reply;
        grpc::ClientContext context;
        return stub->Put(&context, request, &reply).error_code();
    };

    require(put("", 0, "x") == grpc::StatusCode::INVALID_ARGUMENT, "empty name");
    require(put(std::string(1025, 'n'), 0, "x") == grpc::StatusCode::INVALID_ARGUMENT, "long name");
    require(put("shared", 0, "") == grpc::StatusCode::INVALID_ARGUMENT, "empty data");
    require(put("shared", std::numeric_limits<std::uint64_t>::max(), "x") ==
                grpc::StatusCode::INVALID_ARGUMENT, "offset overflow");
    require(put("shared", 40, "x") == grpc::StatusCode::OUT_OF_RANGE, "bad offset");
    require(put("missing", 0, "x") == grpc::StatusCode::NOT_FOUND, "missing block");

    auto cas = [&](const std::string& region, std::uint64_t offset) {
        pgaslite::rpc::CasRequest request;
        request.set_region(region);
        request.set_offset(offset);
        pgaslite::rpc::CasReply reply;
        grpc::ClientContext context;
        return stub->CompareExchange(&context, request, &reply).error_code();
    };

    require(cas("shared", 0) == grpc::StatusCode::OK, "aligned CAS");
    require(cas("", 0) == grpc::StatusCode::INVALID_ARGUMENT, "CAS with an empty name");
    require(cas("shared", 3) == grpc::StatusCode::INVALID_ARGUMENT, "misaligned CAS");
    require(cas("shared", std::numeric_limits<std::uint64_t>::max() - 7) ==
                grpc::StatusCode::INVALID_ARGUMENT, "CAS offset overflow");
    require(cas("shared", 32) == grpc::StatusCode::OUT_OF_RANGE, "CAS past the end");
    require(cas("missing", 0) == grpc::StatusCode::NOT_FOUND, "CAS on a missing block");
}

// Concurrent remote increments through CAS must never lose an update.
void test_concurrent_compare_exchange() {
    constexpr int threads = 8;
    constexpr int increments_per_thread = 100;
    pgaslite::HeapStore store;
    store.create_block("counter", 8);
    pgaslite::Server server(store, loopback, 0);
    server.start();
    pgaslite::Client client;

    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&] {
            for (int i = 0; i < increments_per_thread; ++i) {
                std::uint64_t seen = 0;
                for (;;) {
                    const auto previous = client.compare_exchange(loopback, server.port(), "counter", 0,
                                                                  seen, seen + 1);
                    if (previous == seen) {
                        break;
                    }
                    seen = previous;
                }
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    const std::uint64_t total = threads * increments_per_thread;
    require(client.compare_exchange(loopback, server.port(), "counter", 0, 0, 0) == total,
            "every CAS increment is counted exactly once");
    require_transport_error([&] { client.compare_exchange(loopback, server.port(), "counter", 4, 0, 1); },
                            pgaslite::TransportErrc::invalid_argument, "client rejects misaligned CAS");
}

void test_deadline() {
    SlowStore store;
    pgaslite::Server server(store, loopback, 0);
    server.start();
    pgaslite::Client client(std::chrono::milliseconds(100));
    require_transport_error([&] { client.put(loopback, server.port(), "any", 0, "x"); },
                            pgaslite::TransportErrc::timeout, "slow server should hit the deadline");
}

void test_unavailable() {
    std::uint16_t port = 0;
    {
        pgaslite::HeapStore store;
        pgaslite::Server server(store, loopback, 0);
        server.start();
        port = server.port();
    }
    pgaslite::Client client(std::chrono::seconds(2));
    require_transport_error([&] { client.get(loopback, port, "A", 0, 1); },
                            pgaslite::TransportErrc::unavailable, "stopped server");
}

// The coordinator's timeout reaches the caller as DEADLINE_EXCEEDED naming the missing processes.
void test_barrier_rpc() {
    pgaslite::HeapStore store;
    pgaslite::BarrierCoordinator coordinator(3, std::chrono::milliseconds(300));
    pgaslite::Server server(store, loopback, 0, &coordinator);
    server.start();
    pgaslite::Client client(std::chrono::seconds(2));
    try {
        client.barrier(loopback, server.port(), 1, 1, std::chrono::seconds(2));
        throw std::runtime_error("barrier with absent processes should time out");
    } catch (const pgaslite::TransportError& error) {
        require(error.code() == pgaslite::TransportErrc::timeout,
                std::string("barrier timeout code: ") + error.what());
        require(std::string(error.what()).find("missing processes: 0, 2") != std::string::npos,
                std::string("barrier timeout names the missing processes: ") + error.what());
    }
    require_transport_error([&] { client.barrier(loopback, server.port(), 2, 3, std::chrono::seconds(2)); },
                            pgaslite::TransportErrc::invalid_argument, "process id out of range");

    pgaslite::Server plain(store, loopback, 0);
    plain.start();
    require_transport_error([&] { client.barrier(loopback, plain.port(), 1, 1, std::chrono::seconds(2)); },
                            pgaslite::TransportErrc::other, "barrier on a non-coordinator");
}

void test_concurrent_writers() {
    constexpr int threads = 8;
    constexpr int writes_per_thread = 50;
    pgaslite::HeapStore store;
    store.create_block("counters", threads * 4);
    pgaslite::Server server(store, loopback, 0);
    server.start();
    pgaslite::Client client;

    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
            for (int i = 0; i < writes_per_thread; ++i) {
                client.put(loopback, server.port(), "counters", static_cast<std::uint64_t>(t) * 4,
                           std::string(4, static_cast<char>('a' + t)));
                client.get(loopback, server.port(), "counters", 0, threads * 4);
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    const auto result = client.get(loopback, server.port(), "counters", 0, threads * 4);
    for (int t = 0; t < threads; ++t) {
        require(result.substr(static_cast<std::size_t>(t) * 4, 4) ==
                    std::string(4, static_cast<char>('a' + t)),
                "each writer's range should hold its own bytes");
    }
}

void test_large_payload() {
    const std::uint64_t size = 5ULL * 1024ULL * 1024ULL;
    pgaslite::HeapStore store;
    store.create_block("big", size);
    pgaslite::Server server(store, loopback, 0);
    server.start();
    pgaslite::Client client;

    std::string payload(static_cast<std::size_t>(size), '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>(i % 251);
    }
    client.put(loopback, server.port(), "big", 0, payload);
    require(client.get(loopback, server.port(), "big", 0, size) == payload,
            "payloads above gRPC's 4 MiB default should round-trip");
}

void test_ipv6_loopback() {
    pgaslite::HeapStore store;
    store.create_block("v6", 4);
    pgaslite::Server server(store, "::1", 0);
    try {
        server.start();
    } catch (const std::runtime_error&) {
        std::cout << "  skipped: IPv6 loopback is not available\n";
        return;
    }
    pgaslite::Client client;
    client.put("::1", server.port(), "v6", 0, "six!");
    require(client.get("::1", server.port(), "v6", 0, 4) == "six!", "IPv6 round trip");
}

}

int main() {
    const std::vector<std::pair<const char*, void (*)()>> tests{
        {"endpoint formatting", test_endpoint_formatting},
        {"heap store", test_heap_store},
        {"heap store compare_exchange", test_heap_store_compare_exchange},
        {"round trip and errors", test_round_trip_and_errors},
        {"server validation", test_server_validation},
        {"concurrent compare_exchange", test_concurrent_compare_exchange},
        {"deadline", test_deadline},
        {"unavailable", test_unavailable},
        {"barrier rpc", test_barrier_rpc},
        {"concurrent writers", test_concurrent_writers},
        {"large payload", test_large_payload},
        {"ipv6 loopback", test_ipv6_loopback},
    };
    try {
        for (const auto& test : tests) {
            std::cout << test.first << '\n';
            test.second();
        }
        std::cout << "All network tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Test failure: " << error.what() << '\n';
        return 1;
    }
}
