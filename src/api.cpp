#include "pgaslite/pgaslite.hpp"

#include "common/barrier.hpp"
#include "common/limits.hpp"
#include "store/heap_store.hpp"
#include "transport/client.hpp"
#include "transport/server.hpp"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>

namespace pgaslite {
  namespace {
    struct PeerAddress {
      std::string host;
      std::uint16_t port;
    };

    struct Block {
      std::string name;
      std::size_t size;
      std::size_t home;
    };

    [[noreturn]] void fail(ErrorCode code, const std::string& message) {
      throw Error(code, message);
    }

    // Accepts "host:port" and "[ipv6]:port".
    PeerAddress parse_peer(const std::string& peer) {
      std::string host;
      std::string port_text;
      if (!peer.empty() && peer.front() == '[') {
        const auto close = peer.find(']');
        if (close == std::string::npos || close + 1 >= peer.size() || peer[close + 1] != ':') {
          fail(ErrorCode::invalid, "peer must be [host]:port: " + peer);
        }
        host = peer.substr(1, close - 1);
        port_text = peer.substr(close + 2);
      } else {
        const auto colon = peer.rfind(':');
        if (colon == std::string::npos || peer.find(':') != colon) {
          fail(ErrorCode::invalid, "peer must be host:port (bracket IPv6 addresses): " + peer);
        }
        host = peer.substr(0, colon);
        port_text = peer.substr(colon + 1);
      }
      if (host.empty() || port_text.empty() ||
          !std::all_of(port_text.begin(), port_text.end(), [](char c) { return c >= '0' && c <= '9'; }) ||
          port_text.size() > 5) {
        fail(ErrorCode::invalid, "invalid peer address: " + peer);
      }
      const auto port = std::stoul(port_text);
      if (port == 0 || port > 65535) {
        fail(ErrorCode::invalid, "peer port must be 1..65535: " + peer);
      }
      return {host, static_cast<std::uint16_t>(port)};
    }

    // std::hash differs between standard libraries, and every host must agree on the home.
    std::uint64_t fnv1a(const std::string& text) {
      std::uint64_t hash = 14695981039346656037ULL;
      for (const unsigned char c : text) {
        hash ^= c;
        hash *= 1099511628211ULL;
      }
      return hash;
    }

    std::vector<PeerAddress> validate(const Config& config) {
      if (config.mode != AccessMode::grpc_only) {
        fail(ErrorCode::unsupported, "only AccessMode::grpc_only is implemented");
      }
      if (config.strategy != Strategy::baseline) {
        fail(ErrorCode::unsupported, "only Strategy::baseline is implemented");
      }
      if (config.peers.empty()) {
        fail(ErrorCode::invalid, "Config::peers must list every process");
      }
      if (config.self >= config.peers.size()) {
        fail(ErrorCode::invalid, "Config::self must index Config::peers");
      }
      if (config.rpc_timeout.count() <= 0 || config.barrier_timeout.count() <= 0) {
        fail(ErrorCode::invalid, "timeouts must be positive");
      }
      std::vector<PeerAddress> peers;
      peers.reserve(config.peers.size());
      for (const auto& peer : config.peers) {
        peers.push_back(parse_peer(peer));
      }
      return peers;
    }

    struct State {
      Config config;
      std::vector<PeerAddress> peers;
      HeapStore store;
      // Process 0 coordinates barriers; declared before the server that uses it.
      std::unique_ptr<BarrierCoordinator> coordinator;
      Server server;
      Client client;
      std::atomic<std::uint64_t> barrier_epoch{0};

      std::mutex blocks_mutex;
      std::unordered_map<std::uint64_t, Block> blocks;
      std::unordered_map<std::string, std::uint64_t> ids;
      std::uint64_t next_id = 1;

      State(Config cfg, std::vector<PeerAddress> addresses)
        : config(std::move(cfg)),
          peers(std::move(addresses)),
          coordinator(config.self == 0
                        ? std::make_unique<BarrierCoordinator>(peers.size(), config.barrier_timeout)
                        : nullptr),
          server(store, config.bind_address, peers[config.self].port, coordinator.get()),
          client(config.rpc_timeout) {}

      Block lookup(BlockHandle handle) {
        std::lock_guard<std::mutex> lock(blocks_mutex);
        const auto it = blocks.find(handle.id);
        if (it == blocks.end()) {
          fail(ErrorCode::not_found, "unknown block handle");
        }
        return it->second;
      }

      void barrier() {
        const auto epoch = ++barrier_epoch;
        if (coordinator) {
          if (!coordinator->arrive(epoch)) {
            fail(ErrorCode::timeout, "barrier timed out waiting for other processes");
          }
          return;
        }
        client.barrier(peers[0].host, peers[0].port, epoch, config.barrier_timeout + config.rpc_timeout);
      }
    };

    std::shared_mutex state_mutex;
    std::unique_ptr<State> state;

    ErrorCode code_for(StoreErrc code) {
      switch (code) {
        case StoreErrc::invalid_argument: return ErrorCode::invalid;
        case StoreErrc::already_exists: return ErrorCode::invalid;
        case StoreErrc::not_found: return ErrorCode::not_found;
        case StoreErrc::out_of_range: return ErrorCode::out_of_range;
      }
      return ErrorCode::internal;
    }

    ErrorCode code_for(TransportErrc code) {
      switch (code) {
        case TransportErrc::invalid_argument: return ErrorCode::invalid;
        case TransportErrc::not_found: return ErrorCode::not_found;
        case TransportErrc::out_of_range: return ErrorCode::out_of_range;
        case TransportErrc::unavailable: return ErrorCode::unavailable;
        case TransportErrc::timeout: return ErrorCode::timeout;
        case TransportErrc::other: return ErrorCode::internal;
      }
      return ErrorCode::internal;
    }

    // Internal errors never cross the public API.
    [[noreturn]] void rethrow_public(std::exception_ptr error) {
      try {
        std::rethrow_exception(error);
      } catch (const Error&) {
        throw;
      } catch (const StoreError& e) {
        throw Error(code_for(e.code()), e.what());
      } catch (const TransportError& e) {
        throw Error(code_for(e.code()), e.what());
      } catch (const std::exception& e) {
        throw Error(ErrorCode::internal, e.what());
      }
    }

    template <typename Function>
    auto with_state(Function function) -> decltype(function(*state)) {
      std::shared_lock<std::shared_mutex> lock(state_mutex);
      if (!state) {
        fail(ErrorCode::invalid, "pgaslite is not initialized");
      }
      try {
        return function(*state);
      } catch (...) {
        rethrow_public(std::current_exception());
      }
    }

    void check_range(const Block& block, std::uint64_t offset, std::size_t n) {
      if (offset > block.size || n > block.size - offset) {
        fail(ErrorCode::out_of_range, "access is outside block '" + block.name + "'");
      }
    }
  }

  void initialize(const Config& config) {
    auto peers = validate(config);
    std::unique_lock<std::shared_mutex> lock(state_mutex);
    if (state) {
      fail(ErrorCode::invalid, "pgaslite is already initialized");
    }
    try {
      auto created = std::make_unique<State>(config, std::move(peers));
      created->server.start();
      created->barrier();
      state = std::move(created);
    } catch (...) {
      rethrow_public(std::current_exception());
    }
  }

  void finalize() {
    std::unique_lock<std::shared_mutex> lock(state_mutex);
    if (!state) {
      return;
    }
    std::exception_ptr error;
    try {
      state->barrier();
    } catch (...) {
      error = std::current_exception();
    }
    state.reset();
    if (error) {
      rethrow_public(error);
    }
  }

  std::size_t process_id() {
    return with_state([](State& s) { return s.config.self; });
  }

  std::size_t num_processes() {
    return with_state([](State& s) { return s.peers.size(); });
  }

  void barrier() {
    with_state([](State& s) { s.barrier(); });
  }

  void quiet() {
    with_state([](State&) {});
  }

  BlockHandle register_block(const std::string& name, std::size_t size,
                             std::optional<std::size_t> home) {
    return with_state([&](State& s) {
      if (name.empty() || name.size() > max_block_name) {
        fail(ErrorCode::invalid, "block name must be 1..1024 bytes");
      }
      if (size == 0) {
        fail(ErrorCode::invalid, "block size must be greater than 0");
      }
      const auto n = s.peers.size();
      const auto owner = home ? *home : static_cast<std::size_t>(fnv1a(name) % n);
      if (owner >= n) {
        fail(ErrorCode::invalid, "block home must be less than num_processes()");
      }

      BlockHandle handle{};
      {
        std::lock_guard<std::mutex> lock(s.blocks_mutex);
        const auto existing = s.ids.find(name);
        if (existing != s.ids.end()) {
          const auto& block = s.blocks.at(existing->second);
          if (block.size != size || block.home != owner) {
            fail(ErrorCode::invalid, "block '" + name + "' is already registered with a different size or home");
          }
          handle.id = existing->second;
        } else {
          if (owner == s.config.self) {
            s.store.create_block(name, size);
          }
          handle.id = s.next_id++;
          s.blocks.emplace(handle.id, Block{name, size, owner});
          s.ids.emplace(name, handle.id);
        }
      }
      // The home must have created the block before anyone accesses it.
      s.barrier();
      return handle;
    });
  }

  void release_block(BlockHandle handle) {
    with_state([&](State& s) {
      const auto block = s.lookup(handle);
      // Every process must be done with the block before the home frees it.
      s.barrier();
      {
        std::lock_guard<std::mutex> lock(s.blocks_mutex);
        s.blocks.erase(handle.id);
        s.ids.erase(block.name);
      }
      if (block.home == s.config.self) {
        s.store.remove_block(block.name);
      }
    });
  }

  BlockMetadata block_metadata(BlockHandle handle) {
    return with_state([&](State& s) {
      const auto block = s.lookup(handle);
      return BlockMetadata{block.size, block.home, {block.home}, 0};
    });
  }

  void read(BlockHandle handle, std::uint64_t offset, void* dst, std::size_t n) {
    with_state([&](State& s) {
      const auto block = s.lookup(handle);
      check_range(block, offset, n);
      if (n == 0) {
        return;
      }
      if (!dst) {
        fail(ErrorCode::invalid, "read destination is null");
      }
      auto* out = static_cast<char*>(dst);
      const auto& peer = s.peers[block.home];
      std::string chunk;
      for (std::size_t done = 0; done < n;) {
        const auto len = static_cast<std::size_t>(
            std::min<std::uint64_t>(n - done, max_transfer_size));
        if (block.home == s.config.self) {
          s.store.read(block.name, offset + done, len, &chunk);
        } else {
          chunk = s.client.get(peer.host, peer.port, block.name, offset + done, len);
        }
        if (chunk.size() != len) {
          fail(ErrorCode::internal, "short read from block '" + block.name + "'");
        }
        std::memcpy(out + done, chunk.data(), len);
        done += len;
      }
    });
  }

  void write(BlockHandle handle, std::uint64_t offset, const void* src, std::size_t n) {
    with_state([&](State& s) {
      const auto block = s.lookup(handle);
      check_range(block, offset, n);
      if (n == 0) {
        return;
      }
      if (!src) {
        fail(ErrorCode::invalid, "write source is null");
      }
      const auto* in = static_cast<const char*>(src);
      const auto& peer = s.peers[block.home];
      for (std::size_t done = 0; done < n;) {
        const auto len = static_cast<std::size_t>(
            std::min<std::uint64_t>(n - done, max_transfer_size));
        const std::string chunk(in + done, len);
        if (block.home == s.config.self) {
          s.store.write(block.name, offset + done, chunk);
        } else {
          s.client.put(peer.host, peer.port, block.name, offset + done, chunk);
        }
        done += len;
      }
    });
  }
}
