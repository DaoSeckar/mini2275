#include "client.hpp"
#include "common/limits.hpp"
#include "common/net.hpp"
#include "region.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <limits>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

namespace pgaslite {
  namespace {
    namespace rpc = ::pgaslite::rpc;

    TransportErrc errc_for(grpc::StatusCode code) {
      switch (code) {
        case grpc::StatusCode::INVALID_ARGUMENT: return TransportErrc::invalid_argument;
        case grpc::StatusCode::NOT_FOUND: return TransportErrc::not_found;
        case grpc::StatusCode::OUT_OF_RANGE: return TransportErrc::out_of_range;
        case grpc::StatusCode::UNAVAILABLE: return TransportErrc::unavailable;
        case grpc::StatusCode::DEADLINE_EXCEEDED: return TransportErrc::timeout;
        default: return TransportErrc::other;
      }
    }

    TransportError rpc_error(const char* operation, const grpc::Status& status) {
      return TransportError(errc_for(status.error_code()),
                            std::string("gRPC ") + operation + " failed (code " +
                            std::to_string(static_cast<int>(status.error_code())) + "): " +
                            status.error_message());
    }

    void invalid(const char* message) {
      throw TransportError(TransportErrc::invalid_argument, message);
    }

    void validate_transfer(const std::string& host, std::uint16_t port, const std::string& block,
                           std::uint64_t offset, std::uint64_t size) {
      if (host.empty() || port == 0) {
        invalid("host and port are required");
      }
      if (block.empty() || block.size() > max_block_name) {
        invalid("block name must be 1..1024 bytes");
      }
      if (size == 0 || size > max_transfer_size) {
        invalid("transfer size must be 1..64 MiB");
      }
      if (offset > std::numeric_limits<std::uint64_t>::max() - size) {
        invalid("transfer range overflows");
      }
    }
  }

  struct Client::Impl {
    std::chrono::milliseconds timeout;
    std::mutex channels_mutex;
    std::unordered_map<std::string, std::shared_ptr<grpc::Channel>> channels;
    std::atomic<std::uint64_t> data_rpc_count{0};

    explicit Impl(std::chrono::milliseconds timeout) : timeout(timeout) {}

    // Channels are expensive and shared; stubs are cheap, so one is made per call.
    std::unique_ptr<rpc::RegionService::Stub> stub_for(const std::string& host, std::uint16_t port) {
      const auto endpoint = endpoint_for(host, port);
      std::shared_ptr<grpc::Channel> channel;
      {
        std::lock_guard<std::mutex> lock(channels_mutex);
        auto& cached = channels[endpoint];
        if (!cached) {
          cached = make_channel(endpoint);
        }
        channel = cached;
      }
      return rpc::RegionService::NewStub(std::move(channel));
    }

    void set_deadline(grpc::ClientContext& context) const {
      context.set_deadline(std::chrono::system_clock::now() + timeout);
    }
  };

  Client::Client(std::chrono::milliseconds timeout) : impl_(new Impl(timeout)) {
    if (timeout.count() <= 0) {
      throw std::invalid_argument("client timeout must be positive");
    }
  }

  Client::~Client() = default;

  std::uint64_t Client::data_rpc_count() const {
    return impl_->data_rpc_count.load(std::memory_order_relaxed);
  }

  void Client::reset_data_rpc_count() {
    impl_->data_rpc_count.store(0, std::memory_order_relaxed);
  }

  void Client::put(const std::string& host, std::uint16_t port, const std::string& block,
                   std::uint64_t offset, const std::string& bytes) {
    validate_transfer(host, port, block, offset, bytes.size());
    impl_->data_rpc_count.fetch_add(1, std::memory_order_relaxed);
    rpc::PutRequest request;
    request.set_region(block);
    request.set_offset(offset);
    request.set_data(bytes);

    rpc::PutReply response;
    grpc::ClientContext context;
    impl_->set_deadline(context);
    const auto status = impl_->stub_for(host, port)->Put(&context, request, &response);
    if (!status.ok()) {
      throw rpc_error("Put", status);
    }
  }

  std::string Client::get(const std::string& host, std::uint16_t port, const std::string& block,
                          std::uint64_t offset, std::uint64_t size) {
    validate_transfer(host, port, block, offset, size);
    impl_->data_rpc_count.fetch_add(1, std::memory_order_relaxed);
    rpc::GetRequest request;
    request.set_region(block);
    request.set_offset(offset);
    request.set_size(size);

    rpc::GetReply response;
    grpc::ClientContext context;
    impl_->set_deadline(context);
    const auto status = impl_->stub_for(host, port)->Get(&context, request, &response);
    if (!status.ok()) {
      throw rpc_error("Get", status);
    }
    return std::move(*response.mutable_data());
  }

  std::uint64_t Client::compare_exchange(const std::string& host, std::uint16_t port, const std::string& block,
                                         std::uint64_t offset, std::uint64_t expected, std::uint64_t desired) {
    validate_transfer(host, port, block, offset, sizeof(std::uint64_t));
    if (offset % sizeof(std::uint64_t) != 0) {
      invalid("compare_exchange offset must be 8-byte aligned");
    }
    impl_->data_rpc_count.fetch_add(1, std::memory_order_relaxed);
    rpc::CasRequest request;
    request.set_region(block);
    request.set_offset(offset);
    request.set_expected(expected);
    request.set_desired(desired);

    rpc::CasReply response;
    grpc::ClientContext context;
    impl_->set_deadline(context);
    const auto status = impl_->stub_for(host, port)->CompareExchange(&context, request, &response);
    if (!status.ok()) {
      throw rpc_error("CompareExchange", status);
    }
    return response.previous();
  }

  void Client::barrier(const std::string& host, std::uint16_t port, std::uint64_t epoch,
                       std::size_t process_id, std::chrono::milliseconds timeout) {
    if (host.empty() || port == 0) {
      invalid("host and port are required");
    }
    if (process_id > std::numeric_limits<std::uint32_t>::max()) {
      invalid("process id does not fit in 32 bits");
    }
    rpc::BarrierRequest request;
    request.set_epoch(epoch);
    request.set_process_id(static_cast<std::uint32_t>(process_id));

    rpc::BarrierReply response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout);
    context.set_wait_for_ready(true);
    const auto status = impl_->stub_for(host, port)->Barrier(&context, request, &response);
    if (!status.ok()) {
      throw rpc_error("Barrier", status);
    }
  }
}
