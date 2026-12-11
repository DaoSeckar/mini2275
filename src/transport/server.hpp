#pragma once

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
      Server(BlockStore& store, std::string address, std::uint16_t port,
             BarrierCoordinator* barrier = nullptr);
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
