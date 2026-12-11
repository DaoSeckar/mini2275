#pragma once

#include <cstdint>
#include <memory>
#include <string>

namespace pgaslite {
  class BlockStore;

  // The store must outlive the server.
  class Server {
    public:
      Server(BlockStore& store, std::string address, std::uint16_t port);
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
