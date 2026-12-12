#include "server.hpp"
#include "store/block_store.hpp"
#include "common/barrier.hpp"
#include "common/limits.hpp"
#include "common/net.hpp"
#include "region.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace pgaslite {
  namespace {
    namespace rpc = ::pgaslite::rpc;

    // Checks that depend only on the request; the store checks existence and bounds.
    grpc::Status check_request(const std::string& block, std::uint64_t offset, std::uint64_t size) {
      if (block.empty() || block.size() > max_block_name) {
        return {grpc::StatusCode::INVALID_ARGUMENT, "invalid block name"};
      }
      if (size == 0 || size > max_transfer_size) {
        return {grpc::StatusCode::INVALID_ARGUMENT, "invalid transfer size"};
      }
      if (offset > std::numeric_limits<std::uint64_t>::max() - size) {
        return {grpc::StatusCode::INVALID_ARGUMENT, "transfer range overflows"};
      }
      return grpc::Status::OK;
    }

    grpc::Status to_grpc_status(const StoreError& error) {
      switch (error.code()) {
        case StoreErrc::invalid_argument: return {grpc::StatusCode::INVALID_ARGUMENT, error.what()};
        case StoreErrc::already_exists: return {grpc::StatusCode::ALREADY_EXISTS, error.what()};
        case StoreErrc::not_found: return {grpc::StatusCode::NOT_FOUND, error.what()};
        case StoreErrc::out_of_range: return {grpc::StatusCode::OUT_OF_RANGE, error.what()};
      }
      return {grpc::StatusCode::INTERNAL, error.what()};
    }

    class RegionServiceImpl final : public rpc::RegionService::Service {
      public:
        RegionServiceImpl(BlockStore& store, BarrierCoordinator* barrier)
          : store_(store), barrier_(barrier) {}

        grpc::Status Ping(grpc::ServerContext*, const rpc::PingRequest*,
                          rpc::PingReply*) override {
          return grpc::Status::OK;
        }

        grpc::Status Put(grpc::ServerContext*,
                         const rpc::PutRequest* request,
                         rpc::PutReply*) override {
          const auto status = check_request(request->region(), request->offset(), request->data().size());
          if (!status.ok()) {
            return status;
          }
          try {
            store_.write(request->region(), request->offset(), request->data());
          } catch (const StoreError& error) {
            return to_grpc_status(error);
          }
          return grpc::Status::OK;
        }

        grpc::Status Get(grpc::ServerContext*,
                         const rpc::GetRequest* request,
                         rpc::GetReply* response) override {
          const auto status = check_request(request->region(), request->offset(), request->size());
          if (!status.ok()) {
            return status;
          }
          try {
            store_.read(request->region(), request->offset(), request->size(), response->mutable_data());
          } catch (const StoreError& error) {
            return to_grpc_status(error);
          }
          return grpc::Status::OK;
        }

        grpc::Status Barrier(grpc::ServerContext*,
                             const rpc::BarrierRequest* request,
                             rpc::BarrierReply*) override {
          if (!barrier_) {
            return {grpc::StatusCode::UNIMPLEMENTED, "this process does not coordinate barriers"};
          }
          std::optional<std::vector<std::size_t>> missing;
          try {
            missing = barrier_->arrive(request->epoch(), request->process_id());
          } catch (const std::invalid_argument& error) {
            return {grpc::StatusCode::INVALID_ARGUMENT, error.what()};
          }
          if (missing) {
            return {grpc::StatusCode::DEADLINE_EXCEEDED, barrier_timeout_message(*missing)};
          }
          return grpc::Status::OK;
        }

        grpc::Status CompareExchange(grpc::ServerContext*,
                                     const rpc::CasRequest* request,
                                     rpc::CasReply* response) override {
          const auto status = check_request(request->region(), request->offset(), sizeof(std::uint64_t));
          if (!status.ok()) {
            return status;
          }
          if (request->offset() % sizeof(std::uint64_t) != 0) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "compare_exchange offset must be 8-byte aligned"};
          }
          try {
            response->set_previous(store_.compare_exchange(request->region(), request->offset(),
                                                           request->expected(), request->desired()));
          } catch (const StoreError& error) {
            return to_grpc_status(error);
          }
          return grpc::Status::OK;
        }

      private:
        BlockStore& store_;
        BarrierCoordinator* barrier_;
    };
  }

  struct Server::Impl {
    RegionServiceImpl service;
    std::string address;
    std::uint16_t requested_port;
    std::chrono::milliseconds shutdown_grace;
    std::uint16_t actual_port = 0;
    std::mutex lifecycle_mutex;
    std::unique_ptr<grpc::Server> server;

    Impl(BlockStore& store, std::string address, std::uint16_t port, BarrierCoordinator* barrier,
         std::chrono::milliseconds shutdown_grace) :
      service(store, barrier),
      address(std::move(address)),
      requested_port(port),
      shutdown_grace(shutdown_grace) {
      if (this->address.empty()) {
        this->address = "0.0.0.0";
      }
    }
  };

  Server::Server(BlockStore& store, std::string address, std::uint16_t port,
                 BarrierCoordinator* barrier, std::chrono::milliseconds shutdown_grace) :
    impl_(new Impl(store, std::move(address), port, barrier, shutdown_grace)) {}

  Server::~Server(){
    stop();
  }

  void Server::start() {
    std::lock_guard<std::mutex> lock(impl_->lifecycle_mutex);
    if (impl_->server) {
      throw std::logic_error("server is already running");
    }

    grpc::ServerBuilder builder;
    builder.AddChannelArgument("grpc.so_reuseport", 0);
    apply_message_limits(builder);
    int selected_port = 0;
    builder.AddListeningPort(endpoint_for(impl_->address, impl_->requested_port),
                             grpc::InsecureServerCredentials(),
                             &selected_port);
    builder.RegisterService(&impl_->service);
    impl_->server = builder.BuildAndStart();
    if (!impl_->server || selected_port <= 0 || selected_port > 65535) {
      impl_->server.reset();
      throw std::runtime_error("failed to start gRPC server on " +
                               endpoint_for(impl_->address, impl_->requested_port));
    }
    impl_->actual_port = static_cast<std::uint16_t>(selected_port);
  }

  void Server::stop() {
    std::lock_guard<std::mutex> lock(impl_->lifecycle_mutex);
    if (!impl_->server) {
      return;
    }
    impl_->server->Shutdown(std::chrono::system_clock::now() + impl_->shutdown_grace);
    impl_->server->Wait();
    impl_->server.reset();
  }

  std::uint16_t Server::port() const {
    return impl_->actual_port;
  }
}
