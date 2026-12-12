#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>

namespace pgaslite {
  enum class TransportErrc {
    invalid_argument,
    not_found,
    out_of_range,
    unavailable,
    timeout,
    other
  };

  class TransportError : public std::runtime_error {
    public:
      TransportError(TransportErrc code, const std::string& message)
        : std::runtime_error(message), code_(code) {}
      TransportErrc code() const noexcept { return code_; }
    private:
      TransportErrc code_;
  };

  // Thread-safe. Keeps one channel per endpoint; every call has a deadline.
  class Client {
    public:
      explicit Client(std::chrono::milliseconds timeout = std::chrono::seconds(5));
      ~Client();

      Client(const Client&) = delete;
      Client& operator=(const Client&) = delete;
      Client(Client&&) = delete;
      Client& operator=(Client&&) = delete;

      void put(const std::string& host, std::uint16_t port, const std::string& block,
               std::uint64_t offset, const std::string& bytes);
      std::string get(const std::string& host, std::uint16_t port, const std::string& block,
                      std::uint64_t offset, std::uint64_t size);
      // Not retried: a lost reply does not mean the swap did not happen.
      std::uint64_t compare_exchange(const std::string& host, std::uint16_t port, const std::string& block,
                                     std::uint64_t offset, std::uint64_t expected, std::uint64_t desired);
      // Waits for the server to come up, so it can be the first call to a peer.
      void barrier(const std::string& host, std::uint16_t port, std::uint64_t epoch,
                   std::size_t process_id, std::chrono::milliseconds timeout);

      // Put/Get/CompareExchange calls only (not barrier). Used to assert Mode B same-host paths.
      std::uint64_t data_rpc_count() const;
      void reset_data_rpc_count();

    private:
      struct Impl;
      std::unique_ptr<Impl> impl_;
  };
}
