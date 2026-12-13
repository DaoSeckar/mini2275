#include "pgaslite/pgaslite.hpp"

#include "common/barrier.hpp"
#include "common/limits.hpp"
#include "index/block_index.hpp"
#include "store/heap_store.hpp"
#include "store/segment_store.hpp"
#include "strategies/placement.hpp"
#include "strategies/replicator.hpp"
#include "transport/client.hpp"
#include "transport/server.hpp"

#include <algorithm>
#include <atomic>
#include <exception>
#include <memory>
#include <shared_mutex>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace pgaslite {
  namespace {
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

    std::vector<std::string> resolve_nodes(const Config& config, const std::vector<PeerAddress>& peers) {
      if (config.nodes.empty()) {
        std::vector<std::string> nodes;
        nodes.reserve(peers.size());
        for (const auto& peer : peers) {
          nodes.push_back(peer.host);
        }
        return nodes;
      }
      if (config.nodes.size() != config.peers.size()) {
        fail(ErrorCode::invalid, "Config::nodes must be empty or match Config::peers in size");
      }
      for (const auto& node : config.nodes) {
        if (node.empty()) {
          fail(ErrorCode::invalid, "Config::nodes entries must be non-empty");
        }
      }
      return config.nodes;
    }

    void validate_mode_b(const Config& config, std::size_t process_count) {
      if (config.job.empty() || config.job.find('/') != std::string::npos) {
        fail(ErrorCode::invalid, "Config::job must be non-empty and contain no '/'");
      }
      if (config.segment_size < sizeof(shm::SegmentHeader)) {
        fail(ErrorCode::invalid, "Config::segment_size is too small for SegmentHeader");
      }
      const auto longest = shm::segment_name_for(config.job, process_count > 0 ? process_count - 1 : 0);
      if (longest.size() > 31) {
        fail(ErrorCode::invalid, "Config::job is too long for shared segment names (macOS 31-char limit)");
      }
    }

    std::vector<PeerAddress> validate(const Config& config) {
      if (config.mode != AccessMode::grpc_only && config.mode != AccessMode::shared_memory) {
        fail(ErrorCode::unsupported, "unknown AccessMode");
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
      if (config.mode == AccessMode::shared_memory) {
        validate_mode_b(config, peers.size());
      }
      return peers;
    }

    std::unique_ptr<Replicator> make_replicator(const Config& config, BlockStore& store, Client& client,
                                                shm::LocalPeers& local_peers,
                                                const std::vector<PeerAddress>& peers,
                                                void* own_segment) {
      switch (config.strategy) {
        case Strategy::baseline:
          return make_baseline(store, client, local_peers, peers, config.self, own_segment);
        case Strategy::primary_backup:
        case Strategy::quorum:
        case Strategy::full_replication:
          break;
      }
      fail(ErrorCode::unsupported, "only Strategy::baseline is implemented");
    }

    struct State {
      Config config;
      std::vector<PeerAddress> peers;
      HeapStore store;
      // Process 0 coordinates barriers; declared before the server that uses it.
      std::unique_ptr<BarrierCoordinator> coordinator;
      Server server;
      Client client;
      std::unique_ptr<Replicator> replicator;
      std::atomic<std::uint64_t> barrier_epoch{0};

      BlockIndex index;

      State(Config cfg, std::vector<PeerAddress> addresses)
        : config(std::move(cfg)),
          peers(std::move(addresses)),
          coordinator(config.self == 0
                        ? std::make_unique<BarrierCoordinator>(peers.size(), config.barrier_timeout)
                        : nullptr),
          server(store, config.bind_address, peers[config.self].port, coordinator.get()),
          client(config.rpc_timeout),
          replicator(make_replicator(config, store, client, peers)) {}

      bool stores(const Block& block) const {
        const auto set = replicator->replicas(block.home);
        return std::find(set.begin(), set.end(), config.self) != set.end();
      }

      Block lookup(BlockHandle handle) {
        return index.lookup(handle);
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

    ErrorCode code_for(platform::SegmentErrc code) {
      switch (code) {
        case platform::SegmentErrc::invalid_argument: return ErrorCode::invalid;
        case platform::SegmentErrc::already_exists: return ErrorCode::invalid;
        case platform::SegmentErrc::not_found: return ErrorCode::internal;
        case platform::SegmentErrc::system: return ErrorCode::internal;
      }
      return ErrorCode::internal;
    }

    struct Storage {
      std::unique_ptr<BlockStore> store;
      SegmentStore* segment_store = nullptr;
      std::unique_ptr<shm::SymmetricAllocator> allocator;
      std::string own_segment_name;

      static Storage make(const Config& config, std::size_t process_count) {
        Storage out;
        if (config.mode != AccessMode::shared_memory) {
          out.store = std::make_unique<HeapStore>();
          return out;
        }
        out.own_segment_name = shm::segment_name_for(config.job, config.self);
        auto segment = shm::create_or_reclaim(out.own_segment_name, config.segment_size,
                                              static_cast<std::uint32_t>(config.self));
        out.allocator = std::make_unique<shm::SymmetricAllocator>(process_count, segment->size());
        auto owned = std::make_unique<SegmentStore>(std::move(segment));
        out.segment_store = owned.get();
        out.store = std::move(owned);
        return out;
      }
    };

    struct State {
      Config config;
      std::vector<PeerAddress> peers;
      std::vector<std::string> node_of;
      Storage storage;
      shm::LocalPeers local_peers;
      // Process 0 coordinates barriers; declared before the server that uses it.
      std::unique_ptr<BarrierCoordinator> coordinator;
      Server server;
      Client client;
      std::unique_ptr<Replicator> replicator;
      std::atomic<std::uint64_t> barrier_epoch{0};
      BlockIndex index;

      State(Config cfg, std::vector<PeerAddress> addresses, std::vector<std::string> nodes)
        : config(std::move(cfg)),
          peers(std::move(addresses)),
          node_of(std::move(nodes)),
          storage(Storage::make(config, peers.size())),
          coordinator(config.self == 0
                        ? std::make_unique<BarrierCoordinator>(peers.size(), config.barrier_timeout)
                        : nullptr),
          server(*storage.store, config.bind_address, peers[config.self].port, coordinator.get(),
                 config.rpc_timeout),
          client(config.rpc_timeout),
          replicator(make_replicator(config, *storage.store, client, local_peers, peers,
                                     storage.segment_store != nullptr
                                       ? storage.segment_store->segment_data()
                                       : nullptr)) {}

      ~State() {
        local_peers.clear();
        storage.store.reset();
        storage.segment_store = nullptr;
        if (!storage.own_segment_name.empty()) {
          try {
            platform::SharedSegment::remove(storage.own_segment_name);
          } catch (...) {
          }
        }
      }

      bool stores(const Block& block) const {
        const auto set = replicator->replicas(block.home);
        return std::find(set.begin(), set.end(), config.self) != set.end();
      }

      Block lookup(BlockHandle handle) {
        return index.lookup(handle);
      }

      void map_local_peers() {
        if (config.mode != AccessMode::shared_memory) {
          return;
        }
        std::vector<std::string> names;
        names.reserve(peers.size());
        for (std::size_t i = 0; i < peers.size(); ++i) {
          names.push_back(shm::segment_name_for(config.job, i));
        }
        local_peers.map_peers(config.self, node_of, names);
      }

      // On timeout every survivor's error names the processes that did not arrive: process 0
      // builds the message itself, the others receive it in the Barrier RPC status.
      void barrier() {
        const auto epoch = ++barrier_epoch;
        if (coordinator) {
          if (const auto missing = coordinator->arrive(epoch, config.self)) {
            fail(ErrorCode::timeout, barrier_timeout_message(*missing));
          }
          return;
        }
        try {
          client.barrier(peers[0].host, peers[0].port, epoch, config.self,
                         config.barrier_timeout + config.rpc_timeout);
        } catch (const TransportError& e) {
          throw Error(code_for(e.code()), std::string("barrier coordinator (process 0): ") + e.what());
        }
      }
    };

    std::shared_mutex state_mutex;
    std::unique_ptr<State> state;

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
      } catch (const platform::SegmentError& e) {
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
    auto nodes = resolve_nodes(config, peers);
    std::unique_lock<std::shared_mutex> lock(state_mutex);
    if (state) {
      fail(ErrorCode::invalid, "pgaslite is already initialized");
    }
    try {
      auto created = std::make_unique<State>(config, std::move(peers));
      created->server.start();
      created->barrier();
      created->map_local_peers();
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

  // Used only after a failed LAN startup; no collective operation is safe then.
  void discard_runtime_after_startup_failure() {
    std::unique_lock<std::shared_mutex> lock(state_mutex);
    state.reset();
  }

  std::size_t process_id() {
    return with_state([](State& s) { return s.config.self; });
  }

  StateVector state_vector() {
    std::shared_lock<std::shared_mutex> lock(state_mutex);
    return last_observations ? last_observations->snapshot() : StateVector{};
  }

  // Bootstrap's explicit data Ping is also an operation against a known rank.
  void observe_bootstrap_peer(std::size_t rank, ProcessFailure failure) {
    std::shared_lock<std::shared_mutex> lock(state_mutex);
    if (state) state->observations->observe(rank, failure);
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
      const auto owner = home ? *home : default_home(name, n);
      if (owner >= n) {
        fail(ErrorCode::invalid, "block home must be less than num_processes()");
      }

      Block block{name, size, owner, 0};
      const auto existing = s.index.find(name);
      BlockHandle handle{};
      if (existing) {
        handle = *existing;
        const auto current = s.index.lookup(handle);
        if (current.size != size || current.home != owner) {
          fail(ErrorCode::invalid, "block '" + name + "' is already registered with a different size or home");
        }
      } else {
        if (s.storage.allocator) {
          try {
            block.data_offset = s.storage.allocator->allocate(owner, size);
          } catch (const Error& error) {
            fail(error.code(), error.what());
          }
        }
        if (s.stores(block)) {
          if (s.storage.segment_store != nullptr) {
            s.storage.segment_store->publish_block(name, size, block.data_offset);
          } else {
            s.storage.store->create_block(name, size);
          }
        }
        handle = s.index.register_block(block);
      }
      // Every replica must have created the block before anyone accesses it.
      s.barrier();
      return handle;
    });
  }

  void release_block(BlockHandle handle) {
    with_state([&](State& s) {
      const auto block = s.lookup(handle);
      // Every process must be done with the block before the replicas free it.
      s.barrier();
      s.index.release(handle);
      if (s.stores(block)) {
        s.storage.store->remove_block(block.name);
      }
    });
  }

  BlockMetadata block_metadata(BlockHandle handle) {
    return with_state([&](State& s) {
      const auto block = s.lookup(handle);
      return BlockMetadata{block.size, block.home, s.replicator->replicas(block.home), 0};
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
      s.observe_data(block.home, [&] { s.replicator->read(block, offset, dst, n); });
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
      s.observe_data(block.home, [&] { s.replicator->write(block, offset, src, n); });
    });
  }

  std::uint64_t compare_exchange(BlockHandle handle, std::uint64_t offset,
                                 std::uint64_t expected, std::uint64_t desired) {
    return with_state([&](State& s) {
      const auto block = s.lookup(handle);
      check_range(block, offset, sizeof(std::uint64_t));
      if (offset % sizeof(std::uint64_t) != 0) {
        fail(ErrorCode::invalid, "compare_exchange offset must be 8-byte aligned");
      }
      return s.observe_data(block.home, [&] {
        return s.replicator->compare_exchange(block, offset, expected, desired);
      });
    });
  }

  // Test/helpers for Mode B RPC accounting (not in the public header).
  std::uint64_t debug_data_rpc_count() {
    return with_state([](State& s) { return s.client.data_rpc_count(); });
  }

  void debug_reset_data_rpc_count() {
    with_state([](State& s) { s.client.reset_data_rpc_count(); });
  }
}
