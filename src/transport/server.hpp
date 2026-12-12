#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>

namespace pgaslite {
  class BlockStore;
  class BarrierCoordinator;

  // The store and the barrier must outlive the server. Without a barrier,
  // Barrier RPCs are rejected as unimplemented.
  class Server {
    public:
      // stop() cancels calls still running after shutdown_grace. Without a deadline gRPC
      // waits ~20 s for a hung peer to acknowledge GOAWAY.
      Server(BlockStore& store, std::string address, std::uint16_t port,
             BarrierCoordinator* barrier = nullptr,
             std::chrono::milliseconds shutdown_grace = std::chrono::seconds(5));
      ~Server();

      Server(const Server&) = delete;
      Server& operator=(const Server&) = delete;
      Server(Server&&) = delete;
      Server& operator=(Server&&) = delete;

      void start();
      void stop();
      std::uint16_t port() const;
    private:
      struct Impl;
      std::unique_ptr<Impl> impl_;
  };
}
