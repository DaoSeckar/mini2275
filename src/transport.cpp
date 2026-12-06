#include "pgaslite/transport.hpp"
#include "region.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <utility>

namespace pgaslite {
namespace {

namespace rpc = ::pgaslite::rpc;

constexpr std::size_t max_block_id_size = 256;
constexpr std::size_t max_request_id_size = 128;
constexpr std::size_t max_process_id_size = 128;
constexpr std::size_t max_replica_workers = 64;
constexpr std::uint64_t max_atomic_range = 64ULL * 1024ULL * 1024ULL;
constexpr std::uint64_t max_block_size = max_atomic_range;
constexpr std::size_t max_deduplicated_requests = 4096;
constexpr std::uint32_t max_timeout_ms = 30000;
constexpr int max_rpc_message_size =
    static_cast<int>(max_atomic_range + max_block_id_size + 4096);

std::string endpoint_address(const std::string& host, std::uint16_t port) {
    std::string formatted_host = host;
    if (formatted_host.find(':') != std::string::npos &&
        (formatted_host.empty() || formatted_host.front() != '[')) {
        formatted_host = '[' + formatted_host + ']';
    }
    return formatted_host + ':' + std::to_string(port);
}

void set_version(const LamportVersion& source, rpc::Version* destination) {
    destination->set_counter(source.counter);
    destination->set_writer_id(source.writer_id);
}

LamportVersion get_version(const rpc::Version& version) {
    return {version.counter(), version.writer_id()};
}

rpc::ReplicaResponse::Status to_proto_status(TransportStatus status) {
    switch (status) {
        case TransportStatus::ok:
            return rpc::ReplicaResponse::STATUS_OK;
        case TransportStatus::invalid_request:
            return rpc::ReplicaResponse::STATUS_INVALID_REQUEST;
        case TransportStatus::block_not_found:
            return rpc::ReplicaResponse::STATUS_BLOCK_NOT_FOUND;
        case TransportStatus::version_conflict:
            return rpc::ReplicaResponse::STATUS_VERSION_CONFLICT;
        case TransportStatus::request_timeout:
            return rpc::ReplicaResponse::STATUS_REQUEST_TIMEOUT;
        case TransportStatus::shutting_down:
            return rpc::ReplicaResponse::STATUS_SHUTTING_DOWN;
        case TransportStatus::transport_error:
            return rpc::ReplicaResponse::STATUS_TRANSPORT_ERROR;
    }
    return rpc::ReplicaResponse::STATUS_TRANSPORT_ERROR;
}

TransportStatus from_proto_status(rpc::ReplicaResponse::Status status) {
    switch (status) {
        case rpc::ReplicaResponse::STATUS_OK:
            return TransportStatus::ok;
        case rpc::ReplicaResponse::STATUS_INVALID_REQUEST:
            return TransportStatus::invalid_request;
        case rpc::ReplicaResponse::STATUS_BLOCK_NOT_FOUND:
            return TransportStatus::block_not_found;
        case rpc::ReplicaResponse::STATUS_VERSION_CONFLICT:
            return TransportStatus::version_conflict;
        case rpc::ReplicaResponse::STATUS_REQUEST_TIMEOUT:
            return TransportStatus::request_timeout;
        case rpc::ReplicaResponse::STATUS_SHUTTING_DOWN:
            return TransportStatus::shutting_down;
        case rpc::ReplicaResponse::STATUS_TRANSPORT_ERROR:
            return TransportStatus::transport_error;
    }
    return TransportStatus::transport_error;
}

ReplicaResponse make_response(TransportStatus status, std::string message = {}) {
    ReplicaResponse response;
    response.status = status;
    response.message = std::move(message);
    return response;
}

bool valid_request(const ReplicaRequest& request, std::string& reason) {
    if (request.request_id.empty() ||
        request.request_id.size() > max_request_id_size ||
        request.source_process_id.empty() ||
        request.source_process_id.size() > max_process_id_size ||
        request.block_id.empty() || request.block_id.size() > max_block_id_size) {
        reason = "request, source, and block identifiers are required and bounded";
        return false;
    }

    switch (request.operation) {
        case ReplicaOperation::create:
            if (request.block_size == 0 ||
                request.block_size > max_block_size) {
                reason = "block size must be 1..64 MiB";
                return false;
            }
            return true;
        case ReplicaOperation::release:
            return true;
        case ReplicaOperation::query:
            if (request.size == 0 || request.size > max_atomic_range ||
                request.offset >
                    std::numeric_limits<std::uint64_t>::max() - request.size) {
                reason = "query range must be 1..64 MiB and must not overflow";
                return false;
            }
            return true;
        case ReplicaOperation::prepare:
            if (!request.expected_version ||
                request.version.writer_id.empty() ||
                request.version.writer_id != request.source_process_id) {
                reason =
                    "prepare requires an expected version and matching writer id";
                return false;
            }
            return true;
        case ReplicaOperation::accept:
            if (request.version.writer_id.empty() ||
                request.version.writer_id != request.source_process_id ||
                request.data.empty() ||
                request.data.size() > max_atomic_range ||
                request.offset >
                    std::numeric_limits<std::uint64_t>::max() -
                        request.data.size()) {
                reason = "accept requires a version and a valid 1..64 MiB range";
                return false;
            }
            return true;
        case ReplicaOperation::repair:
            if (request.version.writer_id.empty() || request.data.empty() ||
                request.data.size() > max_block_size || request.offset != 0) {
                reason = "repair requires a version and a complete block snapshot";
                return false;
            }
            return true;
    }
    reason = "unknown replica operation";
    return false;
}

rpc::ReplicaRequest to_proto_request(const ReplicaRequest& request,
                                     std::chrono::milliseconds timeout) {
    rpc::ReplicaRequest encoded;
    encoded.set_request_id(request.request_id);
    encoded.set_source_process_id(request.source_process_id);
    encoded.set_block_id(request.block_id);
    switch (request.operation) {
        case ReplicaOperation::create:
            encoded.set_operation(rpc::REPLICA_OPERATION_CREATE);
            break;
        case ReplicaOperation::release:
            encoded.set_operation(rpc::REPLICA_OPERATION_RELEASE);
            break;
        case ReplicaOperation::query:
            encoded.set_operation(rpc::REPLICA_OPERATION_QUERY);
            break;
        case ReplicaOperation::prepare:
            encoded.set_operation(rpc::REPLICA_OPERATION_PREPARE);
            break;
        case ReplicaOperation::accept:
            encoded.set_operation(rpc::REPLICA_OPERATION_ACCEPT);
            break;
        case ReplicaOperation::repair:
            encoded.set_operation(rpc::REPLICA_OPERATION_REPAIR);
            break;
    }
    encoded.set_offset(request.offset);
    encoded.set_size(request.size);
    encoded.set_block_size(request.block_size);
    if (!request.data.empty()) {
        encoded.set_data(reinterpret_cast<const char*>(request.data.data()),
                         request.data.size());
    }
    set_version(request.version, encoded.mutable_version());
    encoded.set_expected_version_present(request.expected_version.has_value());
    if (request.expected_version) {
        set_version(*request.expected_version, encoded.mutable_expected_version());
    }
    const auto bounded_timeout = std::clamp<std::int64_t>(
        timeout.count(), 1, max_timeout_ms);
    encoded.set_timeout_ms(static_cast<std::uint32_t>(bounded_timeout));
    return encoded;
}

bool decode_operation(rpc::ReplicaOperation encoded,
                      ReplicaOperation& operation) {
    switch (encoded) {
        case rpc::REPLICA_OPERATION_CREATE:
            operation = ReplicaOperation::create;
            return true;
        case rpc::REPLICA_OPERATION_RELEASE:
            operation = ReplicaOperation::release;
            return true;
        case rpc::REPLICA_OPERATION_QUERY:
            operation = ReplicaOperation::query;
            return true;
        case rpc::REPLICA_OPERATION_PREPARE:
            operation = ReplicaOperation::prepare;
            return true;
        case rpc::REPLICA_OPERATION_ACCEPT:
            operation = ReplicaOperation::accept;
            return true;
        case rpc::REPLICA_OPERATION_REPAIR:
            operation = ReplicaOperation::repair;
            return true;
        default:
            return false;
    }
}

ReplicaRequest from_proto_request(const rpc::ReplicaRequest& encoded) {
    ReplicaRequest request;
    request.request_id = encoded.request_id();
    request.source_process_id = encoded.source_process_id();
    request.block_id = encoded.block_id();
    decode_operation(encoded.operation(), request.operation);
    request.offset = encoded.offset();
    request.size = encoded.size();
    request.block_size = encoded.block_size();
    request.data.assign(encoded.data().begin(), encoded.data().end());
    request.version = get_version(encoded.version());
    if (encoded.expected_version_present()) {
        request.expected_version = get_version(encoded.expected_version());
    }
    return request;
}

ReplicaResponse from_proto_response(const rpc::ReplicaResponse& encoded) {
    ReplicaResponse response;
    response.status = from_proto_status(encoded.status());
    response.message = encoded.message();
    response.version = get_version(encoded.version());
    response.promised = encoded.promised();
    response.data.assign(encoded.data().begin(), encoded.data().end());
    return response;
}

void to_proto_response(const ReplicaResponse& response,
                       rpc::ReplicaResponse* encoded) {
    encoded->set_status(to_proto_status(response.status));
    encoded->set_message(response.message);
    set_version(response.version, encoded->mutable_version());
    encoded->set_promised(response.promised);
    if (!response.data.empty()) {
        encoded->set_data(reinterpret_cast<const char*>(response.data.data()),
                          response.data.size());
    }
}

class ReplicaWorker {
public:
    ReplicaWorker() : thread_([this] { run(); }) {}

    ~ReplicaWorker() {
        stop();
    }

    std::future<ReplicaResponse> submit(
        ReplicaRequest request, std::chrono::steady_clock::time_point deadline) {
        auto promise = std::make_shared<std::promise<ReplicaResponse>>();
        auto result = promise->get_future();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_) {
                promise->set_value(make_response(
                    TransportStatus::shutting_down, "replica worker is stopping"));
                return result;
            }
            queue_.push([this, request = std::move(request), deadline,
                         promise]() mutable {
                if (std::chrono::steady_clock::now() >= deadline) {
                    promise->set_value(make_response(
                        TransportStatus::request_timeout,
                        "request expired before replica worker processed it"));
                    return;
                }
                promise->set_value(execute(request));
            });
        }
        condition_.notify_one();
        return result;
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_) {
                return;
            }
            stopping_ = true;
        }
        condition_.notify_all();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

private:
    ReplicaResponse execute(const ReplicaRequest& request) {
        const auto fingerprint = to_proto_request(
            request, std::chrono::milliseconds(1)).SerializeAsString();
        const auto previous = deduplicated_.find(request.request_id);
        if (previous != deduplicated_.end()) {
            if (previous->second.first != fingerprint) {
                return make_response(TransportStatus::invalid_request,
                                     "request id was reused with different contents");
            }
            return previous->second.second;
        }

        auto response = apply(request);
        deduplicated_.emplace(request.request_id,
                              std::make_pair(fingerprint, response));
        deduplicated_order_.push_back(request.request_id);
        if (deduplicated_order_.size() > max_deduplicated_requests) {
            deduplicated_.erase(deduplicated_order_.front());
            deduplicated_order_.pop_front();
        }
        return response;
    }

    ReplicaResponse apply(const ReplicaRequest& request) {
        if (request.operation == ReplicaOperation::create) {
            if (block_exists_) {
                return make_response(TransportStatus::version_conflict,
                                     "block already exists on this replica");
            }
            block_.resize(static_cast<std::size_t>(request.block_size));
            block_exists_ = true;
            committed_version_ = {};
            promised_version_ = {};
            return {TransportStatus::ok, {}, committed_version_, true, {}};
        }

        if (!block_exists_) {
            return make_response(TransportStatus::block_not_found,
                                 "block is not registered on this replica");
        }

        if (request.operation == ReplicaOperation::release) {
            std::vector<std::uint8_t>().swap(block_);
            block_exists_ = false;
            committed_version_ = {};
            promised_version_ = {};
            return {TransportStatus::ok, {}, {}, true, {}};
        }

        if (request.operation == ReplicaOperation::query) {
            if (request.offset > block_.size() ||
                request.size > block_.size() - request.offset) {
                return make_response(TransportStatus::invalid_request,
                                     "query range exceeds block size");
            }
            const auto begin = block_.begin() +
                               static_cast<std::ptrdiff_t>(request.offset);
            const auto end = begin +
                             static_cast<std::ptrdiff_t>(request.size);
            return {TransportStatus::ok, {}, committed_version_, false,
                    std::vector<std::uint8_t>(begin, end)};
        }

        if (request.operation == ReplicaOperation::prepare) {
            if (request.expected_version &&
                *request.expected_version != committed_version_) {
                return {TransportStatus::version_conflict,
                        "expected version does not match replica state",
                        committed_version_, false, {}};
            }
            if (request.version <= committed_version_ ||
                request.version <= promised_version_) {
                return {TransportStatus::version_conflict,
                        "a newer or equal Lamport version is already promised",
                        committed_version_, false, {}};
            }
            promised_version_ = request.version;
            return {TransportStatus::ok, {}, committed_version_, true, {}};
        }

        if (request.operation == ReplicaOperation::accept) {
            if (request.version != promised_version_ ||
                request.version <= committed_version_) {
                return {TransportStatus::version_conflict,
                        "accept does not match the outstanding promise",
                        committed_version_, false, {}};
            }
            if (request.offset > block_.size() ||
                request.data.size() > block_.size() - request.offset) {
                return make_response(TransportStatus::invalid_request,
                                     "accepted range exceeds block size");
            }
            std::copy(request.data.begin(), request.data.end(),
                      block_.begin() +
                          static_cast<std::ptrdiff_t>(request.offset));
            committed_version_ = request.version;
            return {TransportStatus::ok, {}, committed_version_, true, {}};
        }

        if (request.operation == ReplicaOperation::repair) {
            if (request.data.size() != block_.size()) {
                return make_response(TransportStatus::invalid_request,
                                     "repair snapshot must match block size");
            }
            if (request.version <= committed_version_ ||
                (promised_version_ > committed_version_ &&
                 request.version <= promised_version_) ||
                request.version < promised_version_) {
                return {TransportStatus::version_conflict,
                        "repair is older than committed or promised state",
                        committed_version_, false, {}};
            }
            block_ = request.data;
            committed_version_ = request.version;
            promised_version_ = request.version;
            return {TransportStatus::ok, {}, committed_version_, true, {}};
        }

        return make_response(TransportStatus::invalid_request,
                             "unsupported replica operation");
    }

    void run() {
        while (true) {
            std::function<void()> task;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                condition_.wait(lock, [this] {
                    return stopping_ || !queue_.empty();
                });
                if (queue_.empty() && stopping_) {
                    return;
                }
                task = std::move(queue_.front());
                queue_.pop();
            }
            task();
        }
    }

    std::mutex mutex_;
    std::condition_variable condition_;
    std::queue<std::function<void()>> queue_;
    bool stopping_ = false;
    std::thread thread_;
    bool block_exists_ = false;
    std::vector<std::uint8_t> block_;
    LamportVersion committed_version_;
    LamportVersion promised_version_;
    std::unordered_map<
        std::string,
        std::pair<std::string, ReplicaResponse>> deduplicated_;
    std::deque<std::string> deduplicated_order_;
};

}  // namespace

class PeerTransport::Impl {
private:
    class Service final : public rpc::RegionService::Service {
    public:
        explicit Service(Impl& owner) : owner_(owner) {}

        grpc::Status Exchange(grpc::ServerContext* context,
                              const rpc::ReplicaRequest* encoded,
                              rpc::ReplicaResponse* response) override {
            ReplicaOperation operation;
            if (!decode_operation(encoded->operation(), operation)) {
                to_proto_response(
                    make_response(TransportStatus::invalid_request,
                                  "unknown replica operation"),
                    response);
                return grpc::Status::OK;
            }
            auto request = from_proto_request(*encoded);
            request.operation = operation;
            std::string reason;
            if (!valid_request(request, reason) || encoded->timeout_ms() == 0 ||
                encoded->timeout_ms() > max_timeout_ms) {
                const auto message =
                    reason.empty() ? "timeout must be between 1 and 30000 ms"
                                   : reason;
                to_proto_response(
                    make_response(TransportStatus::invalid_request, message),
                    response);
                return grpc::Status::OK;
            }
            const auto now = std::chrono::steady_clock::now();
            auto deadline = now + std::chrono::milliseconds(encoded->timeout_ms());
            const auto grpc_deadline = context->deadline();
            if (grpc_deadline != std::chrono::system_clock::time_point::max()) {
                const auto grpc_remaining = grpc_deadline -
                                            std::chrono::system_clock::now();
                deadline = std::min(
                    deadline, now + std::chrono::duration_cast<
                                        std::chrono::steady_clock::duration>(
                                        grpc_remaining));
            }
            auto* worker = owner_.worker_for(
                request.block_id, request.operation == ReplicaOperation::create);
            if (!worker) {
                const auto status = request.operation == ReplicaOperation::create
                                         ? TransportStatus::invalid_request
                                         : TransportStatus::block_not_found;
                const auto message =
                    request.operation == ReplicaOperation::create
                        ? "replica worker limit reached"
                        : "block is not registered on this replica";
                to_proto_response(make_response(status, message), response);
                return grpc::Status::OK;
            }
            auto future = worker->submit(request, deadline);
            if (future.wait_until(deadline) != std::future_status::ready) {
                to_proto_response(
                    make_response(TransportStatus::request_timeout,
                                  "request timed out waiting for replica worker"),
                    response);
                return grpc::Status::OK;
            }
            const auto result = future.get();
            to_proto_response(result, response);
            return grpc::Status::OK;
        }

        grpc::Status Join(grpc::ServerContext*,
                          const rpc::JoinRequest* request,
                          rpc::JoinReply* response) override {
            return owner_.join(*request, response);
        }

    private:
        Impl& owner_;
    };

public:
    Impl(std::string process_id, std::string bind_address,
         std::uint16_t requested_port, std::string advertised_address)
        : local_{std::move(process_id), std::move(advertised_address),
                 requested_port},
          bind_address_(std::move(bind_address)),
          service_(*this) {
        if (local_.process_id.empty() ||
            local_.process_id.size() > max_process_id_size) {
            throw std::invalid_argument("process id must be 1..128 bytes");
        }
        if (bind_address_.empty()) {
            bind_address_ = "0.0.0.0";
        }
        if (local_.host.empty()) {
            local_.host = bind_address_ == "0.0.0.0" ||
                                  bind_address_ == "::"
                              ? "127.0.0.1"
                              : bind_address_;
        }
    }

    ~Impl() {
        stop();
    }

    void start_bootstrap() {
        if (local_.process_id != "0") {
            throw std::logic_error("bootstrap coordinator must use process id 0");
        }
        start_server();
        std::lock_guard<std::mutex> lock(members_mutex_);
        members_.emplace(local_.process_id, local_);
    }

    void start() {
        if (local_.process_id == "0") {
            throw std::logic_error("process 0 must be started as bootstrap");
        }
        start_server();
    }

    std::vector<ProcessEndpoint> join(const ProcessEndpoint& bootstrap,
                                      std::chrono::milliseconds timeout) {
        validate_timeout(timeout);
        {
            std::lock_guard<std::mutex> lock(lifecycle_mutex_);
            if (!started_ || stopped_) {
                throw std::logic_error("transport must be running to join");
            }
        }
        if (bootstrap.host.empty() || bootstrap.port == 0 ||
            bootstrap.process_id != "0") {
            throw std::invalid_argument("a valid process-0 bootstrap endpoint is required");
        }

        rpc::JoinRequest request;
        request.set_process_id(local_.process_id);
        request.set_host(local_.host);
        request.set_port(local_.port);
        rpc::JoinReply response;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + timeout);
        const auto channel = make_channel(bootstrap);
        const auto status =
            rpc::RegionService::NewStub(channel)->Join(&context, request, &response);
        if (!status.ok()) {
            throw std::runtime_error("gRPC Join failed: " +
                                     status.error_message());
        }
        if (response.status() != rpc::ReplicaResponse::STATUS_OK) {
            throw std::runtime_error("bootstrap rejected join: " +
                                     response.message());
        }

        std::vector<ProcessEndpoint> discovered;
        discovered.reserve(static_cast<std::size_t>(response.peers_size()));
        for (const auto& peer : response.peers()) {
            discovered.push_back(
                {peer.process_id(), peer.host(),
                 static_cast<std::uint16_t>(peer.port())});
        }
        {
            std::lock_guard<std::mutex> lock(members_mutex_);
            members_.clear();
            for (const auto& peer : discovered) {
                members_.emplace(peer.process_id, peer);
            }
        }
        return discovered;
    }

    void stop() {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        if (stopped_) {
            return;
        }
        stopped_ = true;
        if (server_) {
            server_->Shutdown();
            server_->Wait();
            server_.reset();
        }
        std::unordered_map<std::string, std::unique_ptr<ReplicaWorker>> workers;
        {
            std::lock_guard<std::mutex> workers_lock(workers_mutex_);
            workers.swap(workers_);
        }
        for (auto& worker : workers) {
            worker.second->stop();
        }
    }

    ProcessEndpoint endpoint() const {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        return local_;
    }

    std::vector<ProcessEndpoint> members() const {
        std::lock_guard<std::mutex> lock(members_mutex_);
        std::vector<ProcessEndpoint> result;
        result.reserve(members_.size());
        for (const auto& member : members_) {
            result.push_back(member.second);
        }
        return result;
    }

    ReplicaResponse request(const ProcessEndpoint& peer,
                            const ReplicaRequest& request,
                            std::chrono::milliseconds timeout) {
        validate_timeout(timeout);
        {
            std::lock_guard<std::mutex> lock(lifecycle_mutex_);
            if (stopped_) {
                return make_response(TransportStatus::shutting_down,
                                     "transport has been finalized");
            }
        }
        std::string reason;
        if (!valid_request(request, reason)) {
            throw std::invalid_argument(reason);
        }
        if (request.source_process_id != local_.process_id) {
            throw std::invalid_argument(
                "request source process id must match this transport");
        }
        if (peer.process_id.empty() || peer.host.empty() || peer.port == 0) {
            throw std::invalid_argument("peer process id, host, and port are required");
        }
        const auto encoded = to_proto_request(request, timeout);
        rpc::ReplicaResponse response;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + timeout);
        const auto channel = make_channel(peer);
        const auto status = rpc::RegionService::NewStub(channel)->Exchange(
            &context, encoded, &response);
        if (!status.ok()) {
            const auto code = status.error_code();
            if (code == grpc::StatusCode::DEADLINE_EXCEEDED) {
                return make_response(TransportStatus::request_timeout,
                                     status.error_message());
            }
            if (code == grpc::StatusCode::UNAVAILABLE) {
                return make_response(TransportStatus::transport_error,
                                     status.error_message());
            }
            if (code == grpc::StatusCode::INVALID_ARGUMENT) {
                return make_response(TransportStatus::invalid_request,
                                     status.error_message());
            }
            if (code == grpc::StatusCode::NOT_FOUND) {
                return make_response(TransportStatus::block_not_found,
                                     status.error_message());
            }
            if (code == grpc::StatusCode::ABORTED ||
                code == grpc::StatusCode::FAILED_PRECONDITION) {
                return make_response(TransportStatus::version_conflict,
                                     status.error_message());
            }
            return make_response(TransportStatus::transport_error,
                                 status.error_message());
        }
        return from_proto_response(response);
    }

private:
    static void validate_timeout(std::chrono::milliseconds timeout) {
        if (timeout.count() <= 0 || timeout.count() > max_timeout_ms) {
            throw std::invalid_argument("timeout must be between 1 and 30000 ms");
        }
    }

    std::shared_ptr<grpc::Channel> make_channel(
        const ProcessEndpoint& peer) const {
        grpc::ChannelArguments arguments;
        arguments.SetMaxReceiveMessageSize(max_rpc_message_size);
        arguments.SetMaxSendMessageSize(max_rpc_message_size);
        return grpc::CreateCustomChannel(
            endpoint_address(peer.host, peer.port),
            grpc::InsecureChannelCredentials(), arguments);
    }

    void start_server() {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        if (started_ || stopped_) {
            throw std::logic_error(
                "transport can only be started once and before shutdown");
        }
        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(max_rpc_message_size);
        builder.SetMaxSendMessageSize(max_rpc_message_size);
        int selected_port = 0;
        builder.AddListeningPort(
            endpoint_address(bind_address_, local_.port),
            grpc::InsecureServerCredentials(), &selected_port);
        builder.RegisterService(&service_);
        auto server = builder.BuildAndStart();
        if (!server || selected_port <= 0 || selected_port > 65535) {
            throw std::runtime_error("failed to start peer gRPC server");
        }
        local_.port = static_cast<std::uint16_t>(selected_port);
        server_ = std::move(server);
        started_ = true;
    }

    grpc::Status join(const rpc::JoinRequest& request,
                      rpc::JoinReply* response) {
        if (local_.process_id != "0") {
            response->set_status(rpc::ReplicaResponse::STATUS_INVALID_REQUEST);
            response->set_message("this process is not the bootstrap coordinator");
            return grpc::Status::OK;
        }
        if (request.process_id().empty() ||
            request.process_id().size() > max_process_id_size ||
            request.host().empty() || request.port() == 0 ||
            request.port() > 65535 || request.process_id() == "0") {
            response->set_status(rpc::ReplicaResponse::STATUS_INVALID_REQUEST);
            response->set_message("invalid process id or endpoint");
            return grpc::Status::OK;
        }

        std::lock_guard<std::mutex> lock(members_mutex_);
        const ProcessEndpoint joining{request.process_id(), request.host(),
                                     static_cast<std::uint16_t>(request.port())};
        const auto existing = members_.find(joining.process_id);
        if (existing != members_.end() &&
            (existing->second.host != joining.host ||
             existing->second.port != joining.port)) {
            response->set_status(rpc::ReplicaResponse::STATUS_INVALID_REQUEST);
            response->set_message("process id is already registered at another endpoint");
            return grpc::Status::OK;
        }
        members_.emplace(joining.process_id, joining);
        response->set_status(rpc::ReplicaResponse::STATUS_OK);
        for (const auto& member : members_) {
            auto* peer = response->add_peers();
            peer->set_process_id(member.second.process_id);
            peer->set_host(member.second.host);
            peer->set_port(member.second.port);
        }
        return grpc::Status::OK;
    }

    ReplicaWorker* worker_for(const std::string& block_id, bool create) {
        std::lock_guard<std::mutex> lock(workers_mutex_);
        const auto found = workers_.find(block_id);
        if (found != workers_.end()) {
            return found->second.get();
        }
        if (!create || workers_.size() >= max_replica_workers) {
            return nullptr;
        }
        auto worker = std::unique_ptr<ReplicaWorker>(new ReplicaWorker());
        auto* result = worker.get();
        workers_.emplace(block_id, std::move(worker));
        return result;
    }

    ProcessEndpoint local_;
    std::string bind_address_;
    Service service_;
    mutable std::mutex lifecycle_mutex_;
    std::unique_ptr<grpc::Server> server_;
    bool started_ = false;
    bool stopped_ = false;
    mutable std::mutex members_mutex_;
    std::map<std::string, ProcessEndpoint> members_;
    std::mutex workers_mutex_;
    std::unordered_map<std::string, std::unique_ptr<ReplicaWorker>> workers_;
};

PeerTransport::PeerTransport(std::string process_id, std::string bind_address,
                             std::uint16_t port,
                             std::string advertised_address)
    : impl_(new Impl(std::move(process_id), std::move(bind_address), port,
                     std::move(advertised_address))) {}

PeerTransport::~PeerTransport() = default;

void PeerTransport::start_bootstrap() {
    impl_->start_bootstrap();
}

void PeerTransport::start() {
    impl_->start();
}

std::vector<ProcessEndpoint> PeerTransport::join(
    const ProcessEndpoint& bootstrap, std::chrono::milliseconds timeout) {
    return impl_->join(bootstrap, timeout);
}

void PeerTransport::stop() {
    impl_->stop();
}

ProcessEndpoint PeerTransport::endpoint() const {
    return impl_->endpoint();
}

std::vector<ProcessEndpoint> PeerTransport::members() const {
    return impl_->members();
}

ReplicaResponse PeerTransport::request(const ProcessEndpoint& peer,
                                       const ReplicaRequest& request,
                                       std::chrono::milliseconds timeout) {
    return impl_->request(peer, request, timeout);
}

}  // namespace pgaslite
