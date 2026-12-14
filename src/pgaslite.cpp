#include "pgaslite/pgaslite.hpp"

#include "common/barrier.hpp"
#include "common/limits.hpp"
#include "index/block_index.hpp"
#include "state/process_states.hpp"
#include "store/heap_store.hpp"
#include "strategies/placement.hpp"
#include "strategies/replicator.hpp"
#include "transport/client.hpp"
#include "transport/server.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <condition_variable>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>
#include <shared_mutex>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace pgaslite {
  namespace {
    using SteadyClock = std::chrono::steady_clock;
    [[noreturn]] void fail(ErrorCode code, const std::string& message);

    class OperationMetricsStore {
    public:
      void record_read(bool write, bool success, std::size_t bytes, double latency_us) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto& latency = write ? write_latencies_ : read_latencies_;
        if (!success) {
          if (write) ++snapshot_.write_errors; else ++snapshot_.read_errors;
          ++snapshot_.errors; ++snapshot_.error_count;
          return;
        }
        if (write) {
          ++snapshot_.writes; snapshot_.write_bytes += bytes;
          snapshot_.total_write_latency_us += latency_us;
        } else {
          ++snapshot_.reads; snapshot_.read_bytes += bytes;
          snapshot_.total_read_latency_us += latency_us;
        }
        // Fixed-memory histogram: 1% logarithmic bins in microseconds.
        const auto bin = std::min<std::size_t>(2047,
            static_cast<std::size_t>(std::ceil(std::log1p(std::max(0.0, latency_us)) / std::log(1.01))));
        ++latency[bin];
      }

      OperationMetrics snapshot() const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto result = snapshot_;
        result.read_p95_us = percentile(read_latencies_, 0.95);
        result.read_p99_us = percentile(read_latencies_, 0.99);
        result.write_p95_us = percentile(write_latencies_, 0.95);
        result.write_p99_us = percentile(write_latencies_, 0.99);
        return result;
      }

      void reset() {
        std::lock_guard<std::mutex> lock(mutex_);
        snapshot_ = {};
        read_latencies_.fill(0);
        write_latencies_.fill(0);
      }

    private:
      static double percentile(const std::array<std::uint64_t, 2048>& values, double fraction) {
        std::uint64_t total = 0, seen = 0;
        for (auto n : values) total += n;
        if (!total) return 0;
        const auto target = static_cast<std::uint64_t>(std::ceil(total * fraction));
        for (std::size_t i = 0; i < values.size(); ++i) {
          seen += values[i];
          if (seen >= target) return std::expm1(i * std::log(1.01));
        }
        return 0;
      }

      mutable std::mutex mutex_;
      OperationMetrics snapshot_;
      std::array<std::uint64_t, 2048> read_latencies_{};
      std::array<std::uint64_t, 2048> write_latencies_{};
    };

    class QueueTracker {
    public:
      QueueHandle register_queue(const std::string& name, std::size_t capacity) {
        if (name.empty() || name.size() > max_block_name || capacity == 0)
          fail(ErrorCode::invalid, "queue name must be non-empty and capacity must be positive");
        std::lock_guard<std::mutex> lock(mutex_);
        QueueHandle handle{next_id_++};
        Entry entry;
        entry.metrics.handle = handle;
        entry.metrics.name = name;
        entry.metrics.capacity_bytes = capacity;
        queues_.emplace(handle.id, std::move(entry));
        return handle;
      }

      void update(QueueHandle handle, std::size_t depth, std::size_t item_count) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = queues_.find(handle.id);
        if (handle.id == 0 || it == queues_.end())
          fail(ErrorCode::not_found, "unknown queue handle");
        auto& entry = it->second;
        if (depth > entry.metrics.capacity_bytes)
          fail(ErrorCode::out_of_range, "queue depth exceeds configured capacity");
        const bool threshold = static_cast<long double>(depth) * 100.0L >=
                               static_cast<long double>(entry.metrics.capacity_bytes) * 20.0L;
        const bool full = depth == entry.metrics.capacity_bytes;
        if (threshold && !entry.threshold) ++entry.metrics.threshold_crossings;
        if (full && !entry.full) ++entry.metrics.full_queue_events;
        entry.threshold = threshold;
        entry.full = full;
        entry.metrics.depth_bytes = depth;
        entry.metrics.item_count = item_count;
        entry.metrics.occupancy_percent =
            100.0 * static_cast<double>(depth) / static_cast<double>(entry.metrics.capacity_bytes);
        entry.metrics.high_water_mark_bytes =
            std::max(entry.metrics.high_water_mark_bytes, depth);
        prioritize_ = prioritize_locked();
      }

      std::vector<QueueMetrics> snapshot() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<QueueMetrics> result;
        result.reserve(queues_.size());
        for (const auto& item : queues_) result.push_back(item.second.metrics);
        return result;
      }

      bool prioritize() const noexcept { return prioritize_.load(std::memory_order_acquire); }

      void reset() {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto& item : queues_) {
          item.second.metrics.threshold_crossings = 0;
          item.second.metrics.full_queue_events = 0;
        }
      }

    private:
      struct Entry { QueueMetrics metrics; bool threshold = false; bool full = false; };
      bool prioritize_locked() const {
        return std::any_of(queues_.begin(), queues_.end(),
                           [](const auto& item) { return item.second.threshold; });
      }

      mutable std::mutex mutex_;
      std::unordered_map<std::uint64_t, Entry> queues_;
      std::uint64_t next_id_ = 1;
      std::atomic<bool> prioritize_{false};
    };

    class ApplicationMetricsStore {
    public:
      void set(const ApplicationMetrics& value) {
        std::lock_guard<std::mutex> lock(mutex_); value_ = value;
      }
      ApplicationMetrics snapshot() const {
        std::lock_guard<std::mutex> lock(mutex_); return value_;
      }
      void reset() { std::lock_guard<std::mutex> lock(mutex_); value_ = {}; }
    private:
      mutable std::mutex mutex_;
      ApplicationMetrics value_;
    };

    class MetricsCollector {
    public:
      explicit MetricsCollector(const Config& config)
          : rank_(config.self), device_(config.device_identifier),
            interval_(config.metrics_interval), sink_(config.metrics_sink) {}
      ~MetricsCollector() { stop(); }

      void start() {
        std::lock_guard<std::mutex> lock(thread_mutex_);
        if (running_) return;
        running_ = true;
        thread_ = std::thread([this] { run(); });
      }

      void stop() {
        {
          std::lock_guard<std::mutex> lock(thread_mutex_);
          if (!running_) return;
          running_ = false;
        }
        condition_.notify_all();
        if (thread_.joinable()) thread_.join();
        emit();
      }

      void reset() { operations_[0].reset(); operations_[1].reset(); queues_.reset(); application_.reset(); }
      MetricsSnapshot snapshot() const { return {operations_[0].snapshot(), operations_[1].snapshot()}; }
      QueueHandle register_queue(const std::string& name, std::size_t capacity) {
        return queues_.register_queue(name, capacity);
      }
      void update_queue(QueueHandle queue, std::size_t depth, std::size_t count) {
        queues_.update(queue, depth, count);
      }
      std::vector<QueueMetrics> queue_snapshot() const { return queues_.snapshot(); }
      bool prioritize() const noexcept { return queues_.prioritize(); }
      void set_application(const ApplicationMetrics& value) { application_.set(value); }
      std::vector<MetricsRecord> records() const {
        std::lock_guard<std::mutex> lock(records_mutex_); return records_;
      }
      void clear_records() {
        std::lock_guard<std::mutex> lock(records_mutex_); records_.clear();
      }
      void record_operation(bool remote, bool write, bool success, std::size_t bytes,
                            double latency_us) {
        operations_[remote ? 1 : 0].record_read(write, success, bytes, latency_us);
      }

    private:
      void run() {
        std::unique_lock<std::mutex> lock(thread_mutex_);
        while (running_) {
          if (condition_.wait_for(lock, interval_, [this] { return !running_; })) break;
          lock.unlock(); emit(); lock.lock();
        }
      }

      void emit() {
        MetricsRecord record;
        record.timestamp_unix_us = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count());
        record.process_rank = rank_;
        record.device_identifier = device_;
        record.queues = queues_.snapshot();
        const auto operations = snapshot();
        record.local = operations.local;
        record.remote = operations.remote;
        record.application = application_.snapshot();
        record.prioritize_incoming = queues_.prioritize();
        {
          std::lock_guard<std::mutex> lock(records_mutex_);
          if (records_.size() >= 3600) records_.erase(records_.begin());
          records_.push_back(record);
        }
        if (sink_) {
          try { sink_(record); } catch (...) { /* telemetry must not stop the application */ }
        }
      }

      OperationMetricsStore operations_[2];
      QueueTracker queues_;
      ApplicationMetricsStore application_;
      std::size_t rank_;
      std::string device_;
      std::chrono::milliseconds interval_;
      std::function<void(const MetricsRecord&)> sink_;
      mutable std::mutex records_mutex_;
      std::vector<MetricsRecord> records_;
      std::mutex thread_mutex_;
      std::condition_variable condition_;
      bool running_ = false;
      std::thread thread_;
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

    std::vector<PeerAddress> validate(const Config& config) {
      if (config.mode != AccessMode::grpc_only) {
        fail(ErrorCode::unsupported, "only AccessMode::grpc_only is implemented");
      }
      if (config.peers.empty()) {
        fail(ErrorCode::invalid, "Config::peers must list every process");
      }
      if (config.self >= config.peers.size()) {
        fail(ErrorCode::invalid, "Config::self must index Config::peers");
      }
      if (config.rpc_timeout.count() <= 0 || config.barrier_timeout.count() <= 0 ||
          config.metrics_interval.count() <= 0) {
        fail(ErrorCode::invalid, "timeouts and metrics interval must be positive");
      }
      std::vector<PeerAddress> peers;
      peers.reserve(config.peers.size());
      for (const auto& peer : config.peers) {
        peers.push_back(parse_peer(peer));
      }
      return peers;
    }

    std::unique_ptr<Replicator> make_replicator(const Config& config, BlockStore& store, Client& client,
                                                const std::vector<PeerAddress>& peers) {
      switch (config.strategy) {
        case Strategy::baseline:
          return make_baseline(store, client, peers, config.self);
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
      MetricsCollector metrics;
      std::size_t total_block_bytes = 0;

      BlockIndex index;
      std::shared_ptr<ProcessStates> observations;

      State(Config cfg, std::vector<PeerAddress> addresses)
        : config(std::move(cfg)),
          peers(std::move(addresses)),
          coordinator(config.self == 0
                        ? std::make_unique<BarrierCoordinator>(peers.size(), config.barrier_timeout)
                        : nullptr),
          server(store, config.bind_address, peers[config.self].port, coordinator.get()),
          client(config.rpc_timeout),
          replicator(make_replicator(config, store, client, peers)),
          metrics(config),
          observations(std::make_shared<ProcessStates>(config.peers, config.self)) {}

      template<class Function>
      auto observe_data(std::size_t owner, Function operation) -> decltype(operation()) {
        try {
          if constexpr (std::is_void_v<decltype(operation())>) {
            operation();
            observations->observe(owner);
          } else {
            auto result = operation();
            observations->observe(owner);
            return result;
          }
        } catch (const TransportError& error) {
          switch (error.code()) {
            case TransportErrc::timeout:
              observations->observe(owner, ProcessFailure::timeout); break;
            case TransportErrc::unavailable:
              observations->observe(owner, ProcessFailure::unavailable); break;
            case TransportErrc::other:
              observations->observe(owner, ProcessFailure::remote_error); break;
            default: break; // Valid application error responses are not corruption.
          }
          throw;
        } catch (const Error& error) {
          // The baseline checks reply length before copying any returned bytes.
          if (owner != config.self && error.code() == ErrorCode::internal)
            observations->observe(owner, ProcessFailure::invalid_response);
          throw;
        }
      }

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
        try {
          client.barrier(peers[0].host, peers[0].port, epoch, config.barrier_timeout + config.rpc_timeout);
          observations->observe(0);
        } catch (const TransportError& error) {
          // A collective timeout cannot identify which participant is missing.
          if (error.code() == TransportErrc::unavailable)
            observations->observe(0, ProcessFailure::unavailable);
          else if (error.code() == TransportErrc::other)
            observations->observe(0, ProcessFailure::remote_error);
          throw;
        }
      }
    };

    std::shared_mutex state_mutex;
    std::unique_ptr<State> state;
    std::shared_ptr<ProcessStates> last_observations;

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
      last_observations = created->observations;
      created->server.start();
      created->barrier();
      state = std::move(created);
      state->metrics.start();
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
      state->metrics.stop();
    } catch (...) {
      error = std::current_exception();
      state->metrics.stop();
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
    const auto handles = register_blocks({BlockSpec{name, size, home}});
    return handles.front();
  }

  std::vector<BlockHandle> register_blocks(const std::vector<BlockSpec>& specs) {
    return with_state([&](State& s) {
      if (specs.empty()) fail(ErrorCode::invalid, "at least one block is required");
      const auto n = s.peers.size();
      std::vector<Block> blocks;
      blocks.reserve(specs.size());
      std::unordered_map<std::string, bool> names;
      std::size_t additional = 0;
      for (const auto& spec : specs) {
        if (spec.name.empty() || spec.name.size() > max_block_name)
          fail(ErrorCode::invalid, "block name must be 1..1024 bytes");
        if (spec.size == 0 || spec.size > max_transfer_size)
          fail(ErrorCode::invalid, "block size must be greater than 0 and no larger than 64 MiB");
        if (!names.emplace(spec.name, true).second)
          fail(ErrorCode::invalid, "duplicate block name in batch: " + spec.name);
        const auto owner = spec.home ? *spec.home : default_home(spec.name, n);
        if (owner >= n) fail(ErrorCode::invalid, "block home must be less than num_processes()");
        const Block block{spec.name, spec.size, owner};
        const auto existing = s.index.find(spec.name);
        if (existing) {
          const auto current = s.index.lookup(*existing);
          if (current.size != block.size || current.home != block.home)
            fail(ErrorCode::invalid, "block '" + spec.name + "' is already registered with different metadata");
        } else {
          if (additional > std::numeric_limits<std::size_t>::max() - block.size)
            fail(ErrorCode::invalid, "block allocation size overflows");
          additional += block.size;
        }
        blocks.push_back(block);
      }
      if (s.total_block_bytes > s.config.max_total_block_bytes ||
          additional > s.config.max_total_block_bytes - s.total_block_bytes)
        fail(ErrorCode::invalid, "configured total block allocation budget exceeded");

      std::vector<BlockHandle> handles;
      handles.reserve(blocks.size());
      for (const auto& block : blocks) {
        if (s.index.find(block.name)) {
          handles.push_back(*s.index.find(block.name));
          continue;
        }
        if (s.stores(block)) s.store.create_block(block.name, block.size);
        handles.push_back(s.index.register_block(block));
      }
      s.total_block_bytes += additional;
      // Every replica must have created the blocks before anyone accesses them.
      s.barrier();
      return handles;
    });
  }

  void release_block(BlockHandle handle) {
    with_state([&](State& s) {
      const auto block = s.lookup(handle);
      // Every process must be done with the block before the replicas free it.
      s.barrier();
      s.index.release(handle);
      if (s.stores(block)) {
        s.store.remove_block(block.name);
      }
      s.total_block_bytes -= block.size;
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
        s.metrics.record_operation(block.home != s.config.self, false, true, 0, 0);
        return;
      }
      if (!dst) {
        fail(ErrorCode::invalid, "read destination is null");
      }
      const bool remote = block.home != s.config.self;
      const auto started = SteadyClock::now();
      try {
        s.observe_data(block.home, [&] { s.replicator->read(block, offset, dst, n); });
        const auto elapsed = std::chrono::duration<double, std::micro>(SteadyClock::now() - started).count();
        s.metrics.record_operation(remote, false, true, n, elapsed);
      } catch (...) {
        const auto elapsed = std::chrono::duration<double, std::micro>(SteadyClock::now() - started).count();
        s.metrics.record_operation(remote, false, false, 0, elapsed);
        throw;
      }
    });
  }

  void write(BlockHandle handle, std::uint64_t offset, const void* src, std::size_t n) {
    with_state([&](State& s) {
      const auto block = s.lookup(handle);
      check_range(block, offset, n);
      if (n == 0) {
        s.metrics.record_operation(block.home != s.config.self, true, true, 0, 0);
        return;
      }
      if (!src) {
        fail(ErrorCode::invalid, "write source is null");
      }
      const bool remote = block.home != s.config.self;
      const auto started = SteadyClock::now();
      try {
        s.observe_data(block.home, [&] { s.replicator->write(block, offset, src, n); });
        const auto elapsed = std::chrono::duration<double, std::micro>(SteadyClock::now() - started).count();
        s.metrics.record_operation(remote, true, true, n, elapsed);
      } catch (...) {
        const auto elapsed = std::chrono::duration<double, std::micro>(SteadyClock::now() - started).count();
        s.metrics.record_operation(remote, true, false, 0, elapsed);
        throw;
      }
    });
  }

  MetricsSnapshot metrics_snapshot() {
    return with_state([](State& s) { return s.metrics.snapshot(); });
  }

  void reset_metrics() {
    with_state([](State& s) { s.metrics.reset(); });
  }

  QueueHandle register_queue(const std::string& name, std::size_t capacity_bytes) {
    return with_state([&](State& s) { return s.metrics.register_queue(name, capacity_bytes); });
  }

  void update_queue_depth(QueueHandle queue, std::size_t depth_bytes, std::size_t item_count) {
    with_state([&](State& s) { s.metrics.update_queue(queue, depth_bytes, item_count); });
  }

  std::vector<QueueMetrics> queue_metrics_snapshot() {
    return with_state([](State& s) { return s.metrics.queue_snapshot(); });
  }

  bool prioritize_incoming() {
    return with_state([](State& s) { return s.metrics.prioritize(); });
  }

  void set_application_metrics(const ApplicationMetrics& metrics) {
    with_state([&](State& s) { s.metrics.set_application(metrics); });
  }

  std::vector<MetricsRecord> metrics_records_snapshot() {
    return with_state([](State& s) { return s.metrics.records(); });
  }

  void clear_metrics_records() {
    with_state([](State& s) { s.metrics.clear_records(); });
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
}
