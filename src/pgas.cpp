#include "pgaslite/pgas.hpp"

#include "region.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>

namespace pgaslite {
namespace {

namespace rpc = ::pgaslite::rpc;

constexpr std::size_t max_region_name = 1024;
constexpr std::uint64_t max_transfer_size = 64ULL * 1024ULL * 1024ULL;
constexpr int max_rpc_message_size =
    static_cast<int>(max_transfer_size + max_region_name + 64);

std::string endpoint_for(const std::string& host, std::uint16_t port) {
    std::string formatted_host = host;
    if (formatted_host.find(':') != std::string::npos &&
        (formatted_host.empty() || formatted_host.front() != '[')) {
        formatted_host = '[' + formatted_host + ']';
    }
    return formatted_host + ':' + std::to_string(port);
}

void validate_region_name(const std::string& region) {
    if (region.empty() || region.size() > max_region_name) {
        throw std::invalid_argument("region name must be 1..1024 bytes");
    }
}

void validate_transfer(const Peer& peer, const std::string& region,
                       std::uint64_t offset, std::size_t size) {
    validate_region_name(region);
    if (peer.host.empty() || peer.port == 0) {
        throw std::invalid_argument("peer host and port are required");
    }
    if (size == 0 || size > max_transfer_size) {
        throw std::invalid_argument("transfer size must be 1..64 MiB");
    }
    if (offset > std::numeric_limits<std::uint64_t>::max() - size) {
        throw std::invalid_argument("transfer range overflows");
    }
}

std::runtime_error rpc_error(const char* operation,
                             const grpc::Status& status) {
    return std::runtime_error(std::string("gRPC ") + operation + " failed: " +
                              status.error_message());
}

}

class Node::Impl {
private:
    class RegionServiceImpl final : public rpc::RegionService::Service {
    public:
        explicit RegionServiceImpl(Impl& owner) : owner_(owner) {}

        grpc::Status Put(grpc::ServerContext*,
                         const rpc::PutRequest* request,
                         rpc::PutReply*) override {
            return owner_.put_local(*request);
        }

        grpc::Status Get(grpc::ServerContext*,
                         const rpc::GetRequest* request,
                         rpc::GetReply* response) override {
            return owner_.get_local(*request, response);
        }

    private:
        Impl& owner_;
    };

public:
    Impl(std::string address, std::uint16_t requested_port)
        : bind_address(std::move(address)),
          requested_port(requested_port),
          bound_port(requested_port),
          service(*this) {
        if (bind_address.empty()) {
            bind_address = "0.0.0.0";
        }
    }

    ~Impl() {
        stop();
    }

    void start() {
        std::lock_guard<std::mutex> lock(lifecycle_mutex);
        if (started) {
            throw std::logic_error("node can only be started once");
        }

        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(max_rpc_message_size);
        builder.SetMaxSendMessageSize(max_rpc_message_size);
        int selected_port = 0;
        builder.AddListeningPort(endpoint_for(bind_address, requested_port),
                                 grpc::InsecureServerCredentials(),
                                 &selected_port);
        builder.RegisterService(&service);
        server = builder.BuildAndStart();
        if (!server || selected_port <= 0 || selected_port > 65535) {
            server.reset();
            throw std::runtime_error("failed to start gRPC server");
        }
        bound_port = static_cast<std::uint16_t>(selected_port);
        started = true;
    }

    void stop() {
        std::lock_guard<std::mutex> lock(lifecycle_mutex);
        if (!server) {
            return;
        }
        server->Shutdown();
        server->Wait();
        server.reset();
    }

    std::uint16_t port() const noexcept {
        return bound_port;
    }

    void create_region(const std::string& id, std::size_t size) {
        validate_region_name(id);
        if (size == 0) {
            throw std::invalid_argument("region size must be greater than zero");
        }
        std::unique_lock<std::shared_mutex> lock(regions_mutex);
        const auto inserted = regions.emplace(id, std::vector<std::uint8_t>(size));
        if (!inserted.second) {
            throw std::logic_error("region already exists");
        }
    }

    void put(const Peer& peer, const std::string& region, std::uint64_t offset,
             const std::vector<std::uint8_t>& bytes) {
        validate_transfer(peer, region, offset, bytes.size());
        rpc::PutRequest request;
        request.set_region(region);
        request.set_offset(offset);
        request.set_data(reinterpret_cast<const char*>(bytes.data()),
                         bytes.size());

        rpc::PutReply response;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() +
                             std::chrono::seconds(5));
        const auto status = stub_for(peer)->Put(&context, request, &response);
        if (!status.ok()) {
            throw rpc_error("Put", status);
        }
    }

    std::vector<std::uint8_t> get(const Peer& peer, const std::string& region,
                                  std::uint64_t offset, std::size_t size) {
        validate_transfer(peer, region, offset, size);
        rpc::GetRequest request;
        request.set_region(region);
        request.set_offset(offset);
        request.set_size(size);

        rpc::GetReply response;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() +
                             std::chrono::seconds(5));
        const auto status = stub_for(peer)->Get(&context, request, &response);
        if (!status.ok()) {
            throw rpc_error("Get", status);
        }
        return std::vector<std::uint8_t>(response.data().begin(),
                                         response.data().end());
    }

private:
    std::unique_ptr<rpc::RegionService::Stub> stub_for(const Peer& peer) {
        const auto endpoint = endpoint_for(peer.host, peer.port);
        std::shared_ptr<grpc::Channel> channel;
        {
            std::lock_guard<std::mutex> lock(channels_mutex);
            const auto found = channels.find(endpoint);
            if (found != channels.end()) {
                channel = found->second;
            } else {
                grpc::ChannelArguments arguments;
                arguments.SetMaxReceiveMessageSize(max_rpc_message_size);
                arguments.SetMaxSendMessageSize(max_rpc_message_size);
                channel = grpc::CreateCustomChannel(
                    endpoint, grpc::InsecureChannelCredentials(), arguments);
                channels.emplace(endpoint, channel);
            }
        }
        return rpc::RegionService::NewStub(std::move(channel));
    }

    grpc::Status put_local(const rpc::PutRequest& request) {
        if (request.region().empty() ||
            request.region().size() > max_region_name) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid region name"};
        }
        if (request.data().empty() ||
            request.data().size() > max_transfer_size) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid transfer size"};
        }

        std::unique_lock<std::shared_mutex> lock(regions_mutex);
        const auto found = regions.find(request.region());
        if (found == regions.end()) {
            return {grpc::StatusCode::NOT_FOUND, "region not found"};
        }
        auto& region = found->second;
        if (request.offset() > region.size() ||
            request.data().size() > region.size() - request.offset()) {
            return {grpc::StatusCode::OUT_OF_RANGE,
                    "transfer is outside the region bounds"};
        }

        std::memcpy(region.data() + static_cast<std::ptrdiff_t>(request.offset()),
                    request.data().data(), request.data().size());
        return grpc::Status::OK;
    }

    grpc::Status get_local(const rpc::GetRequest& request,
                           rpc::GetReply* response) {
        if (request.region().empty() ||
            request.region().size() > max_region_name) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid region name"};
        }
        if (request.size() == 0 || request.size() > max_transfer_size) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid transfer size"};
        }

        std::shared_lock<std::shared_mutex> lock(regions_mutex);
        const auto found = regions.find(request.region());
        if (found == regions.end()) {
            return {grpc::StatusCode::NOT_FOUND, "region not found"};
        }
        const auto& region = found->second;
        if (request.offset() > region.size() ||
            request.size() > region.size() - request.offset()) {
            return {grpc::StatusCode::OUT_OF_RANGE,
                    "transfer is outside the region bounds"};
        }

        const auto* data = reinterpret_cast<const char*>(
            region.data() + static_cast<std::ptrdiff_t>(request.offset()));
        response->set_data(data, static_cast<std::size_t>(request.size()));
        return grpc::Status::OK;
    }

    std::string bind_address;
    const std::uint16_t requested_port;
    std::uint16_t bound_port;
    RegionServiceImpl service;
    std::unique_ptr<grpc::Server> server;
    bool started = false;
    std::mutex lifecycle_mutex;
    std::shared_mutex regions_mutex;
    std::unordered_map<std::string, std::vector<std::uint8_t>> regions;
    std::mutex channels_mutex;
    std::unordered_map<std::string, std::shared_ptr<grpc::Channel>> channels;
};

Node::Node(std::string bind_address, std::uint16_t port)
    : impl_(new Impl(std::move(bind_address), port)) {}

Node::~Node() = default;

void Node::start() {
    impl_->start();
}

void Node::stop() {
    impl_->stop();
}

std::uint16_t Node::port() const noexcept {
    return impl_->port();
}

void Node::create_region(const std::string& id, std::size_t size) {
    impl_->create_region(id, size);
}

void Node::put(const Peer& peer, const std::string& region,
               std::uint64_t offset,
               const std::vector<std::uint8_t>& bytes) {
    impl_->put(peer, region, offset, bytes);
}

std::vector<std::uint8_t> Node::get(const Peer& peer, const std::string& region,
                                    std::uint64_t offset, std::size_t size) {
    return impl_->get(peer, region, offset, size);
}

}
