#include "pgaslite/pgaslite.hpp"
#include "state/process_states.hpp"
#include "region.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace {
using namespace pgaslite;
using namespace std::chrono_literals;

void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}
template<class F> void expect_error(F operation, ErrorCode expected) {
    try { operation(); }
    catch (const Error& error) {
        require(error.code() == expected, "unexpected public error code");
        return;
    }
    throw std::runtime_error("operation did not fail");
}

// A controlled peer provides real RPC responses, including protocol faults.
// Its barrier deliberately completes without a cluster to isolate attribution.
class ControlledPeer final : public rpc::RegionService::Service {
public:
    enum Mode { good, short_reply, long_reply, missing, bounds, invalid, offline, broken, slow };
    std::atomic<Mode> mode{good};
    std::atomic<grpc::StatusCode> barrier_code{grpc::StatusCode::OK};

    grpc::Status outcome() {
        switch (mode.load()) {
            case missing: return {grpc::StatusCode::NOT_FOUND, "missing block"};
            case bounds: return {grpc::StatusCode::OUT_OF_RANGE, "bad range"};
            case invalid: return {grpc::StatusCode::INVALID_ARGUMENT, "bad argument"};
            case offline: return {grpc::StatusCode::UNAVAILABLE, "injected unavailable"};
            case broken: return {grpc::StatusCode::INTERNAL, "injected server failure"};
            case slow: std::this_thread::sleep_for(800ms); break;
            default: break;
        }
        return grpc::Status::OK;
    }
    grpc::Status Barrier(grpc::ServerContext*, const rpc::BarrierRequest*, rpc::BarrierReply*) override {
        const auto code = barrier_code.load();
        return code == grpc::StatusCode::OK ? grpc::Status::OK : grpc::Status(code, "injected barrier failure");
    }
    grpc::Status Get(grpc::ServerContext*, const rpc::GetRequest* request, rpc::GetReply* reply) override {
        const auto status = outcome();
        if (!status.ok()) return status;
        auto size = request->size();
        if (mode == short_reply) --size;
        if (mode == long_reply) ++size;
        reply->set_data(std::string(static_cast<std::size_t>(size), 'x'));
        return grpc::Status::OK;
    }
    grpc::Status Put(grpc::ServerContext*, const rpc::PutRequest*, rpc::PutReply*) override {
        return outcome();
    }
    grpc::Status CompareExchange(grpc::ServerContext*, const rpc::CasRequest*, rpc::CasReply* reply) override {
        reply->set_previous(37); // A valid comparison mismatch is not corruption.
        return outcome();
    }
};

class Listener {
public:
    ControlledPeer service;
    std::unique_ptr<grpc::Server> server;
    int port = 0;
    Listener() {
        grpc::ServerBuilder builder;
        builder.AddChannelArgument("grpc.so_reuseport", 0);
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&service);
        server = builder.BuildAndStart();
        require(server && port > 0, "test listener failed to start");
    }
    ~Listener() { stop(); }
    void stop() {
        if (server) { server->Shutdown(); server->Wait(); server.reset(); }
    }
    std::string address() const { return "127.0.0.1:" + std::to_string(port); }
};

void test_tracker_concurrency() {
    ProcessStates tracker({"p0", "p1", "p2"}, 0);
    auto initial = tracker.snapshot();
    require(initial[0].status == ProcessStatus::healthy && initial[1].status == ProcessStatus::unknown,
            "initial local/remote states");
    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i) threads.emplace_back([&] {
        for (int n = 0; n < 1000; ++n) {
            tracker.observe(1);
            tracker.observe(1, ProcessFailure::timeout);
            const auto copy = tracker.snapshot();
            if (copy.size() != 3) std::terminate();
        }
    });
    for (auto& thread : threads) thread.join();
    tracker.observe(1);
    const auto result = tracker.snapshot();
    require(result[1].status == ProcessStatus::corrupt && result[1].failed_operations == 8000 &&
            result[1].successful_operations == 8001, "concurrent observations must not be lost");
    require(initial[1].status == ProcessStatus::unknown && result[2].status == ProcessStatus::unknown,
            "snapshots and unrelated peers stay independent");
}

void test_public_operations() {
    require(state_vector().empty(), "vector is empty before initialization");
    Listener coordinator, target, local_port;
    Config config;
    config.self = 1;
    config.peers = {coordinator.address(), local_port.address(), target.address()};
    config.bind_address = "127.0.0.1";
    config.rpc_timeout = 500ms;
    config.barrier_timeout = 500ms;
    local_port.stop(); // Give the public runtime its own listener.
    initialize(config);
    auto snapshot = state_vector();
    require(snapshot.size() == 3 && snapshot[2].rank == 2 && snapshot[2].endpoint == target.address(),
            "rank and endpoint order");
    require(snapshot[0].status == ProcessStatus::healthy && snapshot[1].status == ProcessStatus::healthy &&
            snapshot[2].status == ProcessStatus::unknown, "only contacted peers become healthy");
    auto remote = register_block("remote", 16, 2);
    auto local = register_block("local", 16, 1);
    std::uint64_t value = 4, output = 0;
    write(local, 0, &value, sizeof value);
    read(local, 0, &output, sizeof output);
    require(output == value && state_vector()[2].status == ProcessStatus::unknown, "local access is local");

    expect_error([&] { read(remote, 0, nullptr, 8); }, ErrorCode::invalid);
    expect_error([&] { write(remote, 15, &value, 8); }, ErrorCode::out_of_range);
    expect_error([&] { compare_exchange(remote, 1, 0, 1); }, ErrorCode::invalid);
    expect_error([&] { read(BlockHandle{99999}, 0, &output, 8); }, ErrorCode::not_found);
    read(remote, 0, nullptr, 0);
    write(remote, 0, nullptr, 0);
    require(state_vector()[2].status == ProcessStatus::unknown, "caller errors and no-ops do not observe peers");

    for (const auto pair : {std::make_pair(ControlledPeer::missing, ErrorCode::not_found),
                            std::make_pair(ControlledPeer::bounds, ErrorCode::out_of_range),
                            std::make_pair(ControlledPeer::invalid, ErrorCode::invalid)}) {
        target.service.mode = pair.first;
        expect_error([&] { read(remote, 0, &output, 8); }, pair.second);
    }
    require(state_vector()[2].failed_operations == 0, "application errors do not imply corruption");

    target.service.mode = ControlledPeer::good;
    read(remote, 0, &output, 8);
    write(remote, 0, &value, 8);
    require(compare_exchange(remote, 0, 0, 1) == 37, "CAS returns comparison mismatch normally");
    snapshot = state_vector();
    require(snapshot[2].status == ProcessStatus::healthy && snapshot[2].successful_operations == 3,
            "all three data operations record success");
    snapshot[2].status = ProcessStatus::corrupt;
    require(state_vector()[2].status == ProcessStatus::healthy, "snapshot is a caller-owned copy");

    std::vector<std::thread> clients;
    std::atomic<bool> bad{false};
    for (int i = 0; i < 4; ++i) clients.emplace_back([&] {
        try {
            for (int n = 0; n < 25; ++n) {
                if (compare_exchange(remote, 0, 0, 1) != 37 || state_vector().size() != 3) bad = true;
            }
        } catch (...) { bad = true; }
    });
    for (auto& client : clients) client.join();
    require(!bad && state_vector()[2].successful_operations == 103, "concurrent API observation counts");

    for (auto mode : {ControlledPeer::short_reply, ControlledPeer::long_reply}) {
        target.service.mode = mode;
        output = 123;
        expect_error([&] { read(remote, 0, &output, 8); }, ErrorCode::internal);
        require(output == 123 && state_vector()[2].last_failure == ProcessFailure::invalid_response,
                "malformed length flags the owner without copying invalid bytes");
    }
    target.service.mode = ControlledPeer::good;
    write(remote, 0, &value, 8);
    require(state_vector()[2].status == ProcessStatus::corrupt && state_vector()[2].failed_operations == 2,
            "success does not clear a corruption flag");
    target.service.mode = ControlledPeer::slow;
    expect_error([&] { write(remote, 0, &value, 8); }, ErrorCode::timeout);
    require(state_vector()[2].last_failure == ProcessFailure::timeout, "write timeout attribution");
    target.service.mode = ControlledPeer::broken;
    expect_error([&] { compare_exchange(remote, 0, 0, 1); }, ErrorCode::internal);
    require(state_vector()[2].last_failure == ProcessFailure::remote_error, "CAS server error attribution");
    target.service.mode = ControlledPeer::offline;
    expect_error([&] { read(remote, 0, &output, 8); }, ErrorCode::unavailable);
    require(state_vector()[2].last_failure == ProcessFailure::unavailable &&
            state_vector()[2].failed_operations == 5, "unavailable attribution and failure count");

    coordinator.service.barrier_code = grpc::StatusCode::DEADLINE_EXCEEDED;
    expect_error([] { barrier(); }, ErrorCode::timeout);
    require(state_vector()[0].status == ProcessStatus::healthy, "collective timeout has no known culprit");
    coordinator.service.barrier_code = grpc::StatusCode::UNAVAILABLE;
    expect_error([] { barrier(); }, ErrorCode::unavailable);
    require(state_vector()[0].status == ProcessStatus::corrupt && state_vector()[1].status == ProcessStatus::healthy,
            "direct coordinator failure only flags coordinator");
    coordinator.service.barrier_code = grpc::StatusCode::OK;

    target.stop();
    try { read(remote, 0, &output, 8); throw std::runtime_error("stopped peer succeeded"); }
    catch (const Error& error) {
        require(error.code() == ErrorCode::timeout || error.code() == ErrorCode::unavailable,
                "stopped peer must fail as timeout or unavailable");
    }
    require(state_vector()[2].failed_operations == 6, "actual disconnected peer recorded");
    finalize();
    require(state_vector()[2].status == ProcessStatus::corrupt, "observations survive finalize");
    initialize(config);
    require(state_vector()[2].status == ProcessStatus::unknown && state_vector()[2].failed_operations == 0,
            "new runtime starts a fresh vector");
    finalize();

    coordinator.service.barrier_code = grpc::StatusCode::UNAVAILABLE;
    expect_error([&] { initialize(config); }, ErrorCode::unavailable);
    require(state_vector()[0].status == ProcessStatus::corrupt, "failed initialization preserves observations");
    finalize();
}
}

int main() {
    try {
        test_tracker_concurrency();
        test_public_operations();
        std::cout << "PASS process state concurrency, operations, attribution, retention and reset\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        try { pgaslite::finalize(); } catch (...) {}
        return 1;
    }
}
