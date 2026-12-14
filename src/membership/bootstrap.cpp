#include "pgaslite/bootstrap.hpp"
#include "membership/coordinator.hpp"
#include "region.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <functional>
#include <iomanip>
#include <random>
#include <sstream>
#include <thread>

namespace pgaslite {
// Failure cleanup is local, unlike collective finalize().
void discard_runtime_after_startup_failure();
void observe_bootstrap_peer(std::size_t rank, ProcessFailure failure);
namespace {
using Clock = std::chrono::steady_clock;
using Snapshot = rpc::MembershipSnapshot;
using Request = rpc::MembershipRequest;
using Stub = rpc::MembershipService::Stub;
std::string unique_id() {
    std::random_device random;
    std::ostringstream out;
    for (int i = 0; i < 4; ++i)
        out << std::hex << std::setw(8) << std::setfill('0') << random();
    return out.str();
}
std::string endpoint(const std::string& host, unsigned port) {
    return host + ":" + std::to_string(port);
}
std::shared_ptr<grpc::Channel> channel(const std::string& address) {
    return grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
}
void require_status(const grpc::Status& status) {
    if (status.ok()) return;
    const auto code = status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED
        ? ErrorCode::timeout : status.error_code() == grpc::StatusCode::UNAVAILABLE
        ? ErrorCode::unavailable : ErrorCode::invalid;
    throw Error(code, "membership RPC: " + status.error_message());
}
bool transient(const grpc::Status& status) {
    return status.error_code() == grpc::StatusCode::UNAVAILABLE ||
           status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED;
}

class ControlService final : public rpc::MembershipService::Service {
public:
    std::string instance;
    bool allow_loopback = false;
    std::chrono::milliseconds timeout{5000};
    MembershipCoordinator* coordinator = nullptr;
    grpc::Status Ping(grpc::ServerContext*, const rpc::PingRequest*, rpc::PingReply* reply) override {
        reply->set_instance_id(instance); return grpc::Status::OK;
    }
    template<class F> grpc::Status invoke(F function, Snapshot* reply) {
        if (!coordinator) return {grpc::StatusCode::FAILED_PRECONDITION, "only p0 manages membership"};
        try { *reply = function(); return grpc::Status::OK; }
        catch (const std::exception& e) { return {grpc::StatusCode::FAILED_PRECONDITION, e.what()}; }
    }
    grpc::Status GetMembership(grpc::ServerContext*, const Request* request, Snapshot* reply) override {
        return invoke([&] { return coordinator->snapshot(request->run_id()); }, reply);
    }
    grpc::Status RegisterProcess(grpc::ServerContext* incoming, const rpc::Registration* request,
                                 Snapshot* reply) override {
        if (!coordinator) return {grpc::StatusCode::FAILED_PRECONDITION, "only p0 admits workers"};
        const auto& member = request->member();
        if (!valid_lan_ipv4(member.host(), allow_loopback) || member.membership_port() == 0 ||
            member.membership_port() > 65535 || member.data_port() == 0 || member.data_port() > 65535 ||
            member.data_port() == member.membership_port() || member.instance_id().empty())
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid LAN endpoint"};
        // Validate run/version before probing any supplied destination.
        const auto current = coordinator->snapshot();
        if (request->run_id() != current.run_id() || request->protocol_version() != 1)
            return {grpc::StatusCode::FAILED_PRECONDITION, "wrong run or protocol version"};
        grpc::ClientContext context;
        context.set_deadline(std::min(incoming->deadline(), std::chrono::system_clock::now() + timeout));
        rpc::PingRequest ping; rpc::PingReply pong;
        auto stub = rpc::MembershipService::NewStub(channel(endpoint(member.host(), member.membership_port())));
        const auto status = stub->Ping(&context, ping, &pong);
        if (!status.ok()) return {grpc::StatusCode::UNAVAILABLE, "advertised membership listener unreachable"};
        if (pong.instance_id() != member.instance_id())
            return {grpc::StatusCode::FAILED_PRECONDITION, "advertised listener belongs to another instance"};
        return invoke([&] { return coordinator->admit(*request); }, reply);
    }
    grpc::Status AcknowledgeRoster(grpc::ServerContext*, const Request* request, Snapshot* reply) override {
        return invoke([&] { return coordinator->acknowledge(*request, false); }, reply);
    }
    grpc::Status Ready(grpc::ServerContext*, const Request* request, Snapshot* reply) override {
        return invoke([&] { return coordinator->acknowledge(*request, true); }, reply);
    }
    grpc::Status AbortStartup(grpc::ServerContext*, const Request* request, Snapshot* reply) override {
        return invoke([&] { return coordinator->abort(*request); }, reply);
    }
};
}

class LanBootstrap::Impl {
public:
    explicit Impl(BootstrapConfig c) : config(std::move(c)) {}
    ~Impl() {
        if (server) { server->Shutdown(); server->Wait(); }
    }
    BootstrapResult start() {
        if (started) throw Error(ErrorCode::invalid, "bootstrap session can only start once");
        started = true;
        if (!valid_lan_ipv4(config.lan_ip, config.allow_loopback) ||
            !config.membership_port || !config.data_port || config.membership_port == config.data_port ||
            config.startup_timeout.count() <= 0 || config.rpc_timeout.count() <= 0 ||
            (config.create_default_blocks &&
             (config.block_size < 16 || config.block_size > 64ULL * 1024ULL * 1024ULL)) ||
            (!config.coordinator && (!valid_lan_ipv4(config.bootstrap_ip, config.allow_loopback) ||
                                     !config.bootstrap_port)))
            throw Error(ErrorCode::invalid, "explicit IPv4 LAN addresses, distinct ports and positive timeouts required");
        deadline = Clock::now() + config.startup_timeout;
        service.instance = unique_id(); service.allow_loopback = config.allow_loopback;
        service.timeout = config.rpc_timeout;
        rpc::Member local;
        local.set_instance_id(service.instance); local.set_host(config.lan_ip);
        local.set_membership_port(config.membership_port); local.set_data_port(config.data_port);
        if (config.coordinator) {
            coordinator = std::make_unique<MembershipCoordinator>(unique_id(), local,
                config.expected_processes, config.block_size, deadline);
            service.coordinator = coordinator.get();
        }
        grpc::ServerBuilder builder;
        builder.AddChannelArgument("grpc.so_reuseport", 0);
        int selected = 0;
        builder.AddListeningPort(endpoint(config.lan_ip, config.membership_port),
                                 grpc::InsecureServerCredentials(), &selected);
        builder.RegisterService(&service);
        server = builder.BuildAndStart();
        if (!server || selected != config.membership_port)
            throw Error(ErrorCode::unavailable, "cannot start membership listener");
        stub = rpc::MembershipService::NewStub(channel(config.coordinator
            ? endpoint(config.lan_ip, config.membership_port)
            : endpoint(config.bootstrap_ip, config.bootstrap_port)));
        bool runtime_started = false;
        try {
            Request request;
            auto snapshot = call([&](grpc::ClientContext& ctx, Snapshot& out) {
                return stub->GetMembership(&ctx, request, &out);
            });
            request.set_run_id(snapshot.run_id()); request.set_instance_id(service.instance);
            identity = request;
            if (snapshot.protocol_version() != 1) throw Error(ErrorCode::unsupported, "protocol version mismatch");
            if (!config.coordinator) {
                rpc::Registration registration;
                registration.set_run_id(snapshot.run_id()); registration.set_protocol_version(1);
                *registration.mutable_member() = local;
                snapshot = call([&](grpc::ClientContext& ctx, Snapshot& out) {
                    return stub->RegisterProcess(&ctx, registration, &out);
                });
            }
            if (config.on_registered) {
                const auto member = std::find_if(snapshot.members().begin(), snapshot.members().end(),
                    [&](const rpc::Member& m) { return m.instance_id() == service.instance; });
                if (member == snapshot.members().end())
                    throw Error(ErrorCode::invalid, "registered process missing from roster");
                config.on_registered(member->rank());
            }
            snapshot = wait_phase(request, Snapshot::FROZEN);
            if (snapshot.members_size() != static_cast<int>(snapshot.expected_processes()) ||
                snapshot.roster_digest() != roster_digest(snapshot))
                throw Error(ErrorCode::invalid, "incomplete or inconsistent frozen roster");
            BootstrapResult result;
            result.run_id = snapshot.run_id(); result.roster_digest = snapshot.roster_digest();
            result.runtime.bind_address = config.lan_ip;
            result.runtime.rpc_timeout = config.rpc_timeout;
            result.runtime.create_default_blocks = config.create_default_blocks;
            result.runtime.max_total_block_bytes = config.max_total_block_bytes;
            result.runtime.device_identifier = config.device_identifier;
            result.runtime.metrics_interval = config.metrics_interval;
            result.runtime.metrics_sink = config.metrics_sink;
            bool found = false;
            for (int i = 0; i < snapshot.members_size(); ++i) {
                const auto& m = snapshot.members(i);
                if (m.rank() != static_cast<unsigned>(i)) throw Error(ErrorCode::invalid, "noncontiguous ranks");
                result.runtime.peers.push_back(endpoint(m.host(), m.data_port()));
                if (m.instance_id() == service.instance) { result.runtime.self = i; found = true; }
            }
            if (!found) throw Error(ErrorCode::invalid, "local process missing from roster");
            request.set_roster_digest(snapshot.roster_digest()); identity = request;
            call([&](grpc::ClientContext& ctx, Snapshot& out) { return stub->AcknowledgeRoster(&ctx, request, &out); });
            wait_phase(request, Snapshot::START_DATA);
            // Bound collective initialization by the remaining startup budget.
            result.runtime.barrier_timeout = remaining();
            initialize(result.runtime); runtime_started = true;
            for (std::size_t rank = 0; rank < result.runtime.peers.size(); ++rank) {
                auto data = rpc::RegionService::NewStub(channel(result.runtime.peers[rank]));
                grpc::ClientContext context; set_deadline(context);
                rpc::PingRequest ping; rpc::PingReply pong;
                const auto status = data->Ping(&context, ping, &pong);
                const auto failure = status.ok() ? ProcessFailure::none :
                    status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED ? ProcessFailure::timeout :
                    status.error_code() == grpc::StatusCode::UNAVAILABLE ? ProcessFailure::unavailable :
                    ProcessFailure::remote_error;
                observe_bootstrap_peer(rank, failure);
                require_status(status);
            }
            call([&](grpc::ClientContext& ctx, Snapshot& out) { return stub->Ready(&ctx, request, &out); });
            wait_phase(request, Snapshot::RUNNING);
            if (config.create_default_blocks) {
                for (std::size_t rank = 0; rank < result.runtime.peers.size(); ++rank) {
                    remaining();
                    result.blocks.push_back(register_block("process/" + std::to_string(rank) + "/memory",
                        static_cast<std::size_t>(snapshot.block_size()), rank));
                }
            }
            return result;
        } catch (const std::exception& e) {
            if (!identity.run_id().empty()) {
                identity.set_reason(e.what());
                grpc::ClientContext context;
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(500));
                Snapshot ignored; stub->AbortStartup(&context, identity, &ignored);
            }
            if (runtime_started) discard_runtime_after_startup_failure();
            throw;
        }
    }
private:
    std::chrono::milliseconds remaining() const {
        auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
        if (left.count() <= 0) throw Error(ErrorCode::timeout, "LAN startup deadline exceeded");
        return left;
    }
    void set_deadline(grpc::ClientContext& context) const {
        context.set_deadline(std::chrono::system_clock::now() + std::min(remaining(), config.rpc_timeout));
    }
    template<class F> Snapshot call(F operation) {
        unsigned attempt = 0;
        for (;;) {
            grpc::ClientContext context; set_deadline(context);
            Snapshot reply; auto status = operation(context, reply);
            if (status.ok()) {
                if (reply.phase() == Snapshot::ABORTED) throw Error(ErrorCode::unavailable, reply.reason());
                return reply;
            }
            if (!transient(status)) require_status(status);
            const auto delay = std::chrono::milliseconds(std::min(2000U, 250U << std::min(attempt++, 3U))
                                                        + std::random_device{}() % 100);
            std::this_thread::sleep_for(std::min(delay, remaining()));
        }
    }
    Snapshot wait_phase(const Request& request, Snapshot::Phase phase) {
        for (;;) {
            auto reply = call([&](grpc::ClientContext& ctx, Snapshot& out) {
                return stub->GetMembership(&ctx, request, &out);
            });
            if (reply.phase() >= phase) return reply;
            std::this_thread::sleep_for(std::min(std::chrono::milliseconds(100), remaining()));
        }
    }
    BootstrapConfig config;
    bool started = false;
    Clock::time_point deadline;
    Request identity;
    std::unique_ptr<MembershipCoordinator> coordinator;
    ControlService service;
    std::unique_ptr<grpc::Server> server;
    std::unique_ptr<Stub> stub;
};

LanBootstrap::LanBootstrap(BootstrapConfig config) : impl_(new Impl(std::move(config))) {}
LanBootstrap::~LanBootstrap() = default;
BootstrapResult LanBootstrap::start() { return impl_->start(); }
}
