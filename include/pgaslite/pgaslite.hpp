#pragma once

#include "pgaslite/process_state.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace pgaslite {

enum class Strategy { baseline, primary_backup, quorum, full_replication };
enum class AccessMode { grpc_only, shared_memory };

struct OperationMetrics {
    std::uint64_t reads = 0;
    std::uint64_t writes = 0;
    std::uint64_t read_bytes = 0;
    std::uint64_t write_bytes = 0;
    double total_read_latency_us = 0;
    double total_write_latency_us = 0;
    double read_p95_us = 0;
    double read_p99_us = 0;
    double write_p95_us = 0;
    double write_p99_us = 0;
    std::uint64_t read_errors = 0;
    std::uint64_t write_errors = 0;
    std::uint64_t errors = 0;
    std::uint64_t error_count = 0;
};

struct QueueHandle { std::uint64_t id = 0; };

struct QueueMetrics {
    QueueHandle handle;
    std::string name;
    std::size_t capacity_bytes = 0;
    std::size_t depth_bytes = 0;
    std::size_t item_count = 0;
    double occupancy_percent = 0;
    std::size_t high_water_mark_bytes = 0;
    std::uint64_t threshold_crossings = 0;
    std::uint64_t full_queue_events = 0;
};

struct ApplicationMetrics {
    std::uint64_t records_read = 0;
    std::uint64_t records_routed_locally = 0;
    std::uint64_t records_sent_remotely = 0;
    std::uint64_t records_received = 0;
    std::uint64_t records_indexed = 0;
    std::uint64_t resident_memory_bytes = 0;
    double throughput_records_per_second = 0;
    std::uint64_t elapsed_ingestion_us = 0;
};

struct MetricsRecord {
    std::uint64_t timestamp_unix_us = 0;
    std::size_t process_rank = 0;
    std::string device_identifier;
    std::vector<QueueMetrics> queues;
    OperationMetrics local;
    OperationMetrics remote;
    ApplicationMetrics application;
    bool prioritize_incoming = false;
};

struct MetricsSnapshot {
    OperationMetrics local;
    OperationMetrics remote;
};

struct BlockSpec {
    std::string name;
    std::size_t size = 0;
    std::optional<std::size_t> home;
};

struct Config {
    AccessMode mode = AccessMode::grpc_only;
    Strategy strategy = Strategy::baseline;
    std::vector<std::string> peers;   // "host:port" of every process, same order everywhere
    std::size_t self = 0;             // this process's index in peers
    std::string bind_address = "0.0.0.0";
    int replicas = 1;                 // N
    int write_quorum = 1;             // W
    int read_quorum = 1;              // R
    std::chrono::milliseconds rpc_timeout{5000};
    std::chrono::milliseconds barrier_timeout{30000};
    bool create_default_blocks = true;
    std::size_t max_total_block_bytes = std::numeric_limits<std::size_t>::max();
    std::string device_identifier;
    std::chrono::milliseconds metrics_interval{1000};
    std::function<void(const MetricsRecord&)> metrics_sink;
};

struct BlockHandle { std::uint64_t id; };

struct BlockMetadata {
    std::size_t size;
    std::size_t home;
    std::vector<std::size_t> replicas;
    std::uint64_t version;
};

enum class ErrorCode { not_found, out_of_range, timeout, unavailable, unsupported, invalid, internal };

class Error : public std::runtime_error {
public:
    Error(ErrorCode code, const std::string& message)
        : std::runtime_error(message), code_(code) {}
    ErrorCode code() const noexcept { return code_; }

private:
    ErrorCode code_;
};

// Collective: every process calls it. Returns once every process's server is up.
void initialize(const Config&);
// Collective: barrier, then shut down. Safe to call when not initialized.
void finalize();
std::size_t process_id();
std::size_t num_processes();
void barrier();
// Writes are acknowledged before write() returns in grpc_only mode, so this is a no-op.
void quiet();

// Collective, same arguments on every process and in the same order.
// Without a home, the block is placed on fnv1a(name) % num_processes().
BlockHandle register_block(const std::string& name, std::size_t size,
                           std::optional<std::size_t> home = std::nullopt);
// Collective batch form of register_block. Every process must provide the
// same specs in the same order.
std::vector<BlockHandle> register_blocks(const std::vector<BlockSpec>& blocks);
// Collective: no process may use the block afterwards.
void release_block(BlockHandle);
BlockMetadata block_metadata(BlockHandle);

void read(BlockHandle, std::uint64_t offset, void* dst, std::size_t n);
void write(BlockHandle, std::uint64_t offset, const void* src, std::size_t n);

// Cumulative counts; percentiles are upper bounds of fixed logarithmic
// histogram buckets (~1% spacing in microseconds), with a final overflow bin.
MetricsSnapshot metrics_snapshot();
void reset_metrics();
QueueHandle register_queue(const std::string& name, std::size_t capacity_bytes);
void update_queue_depth(QueueHandle queue, std::size_t depth_bytes,
                        std::size_t item_count);
std::vector<QueueMetrics> queue_metrics_snapshot();
bool prioritize_incoming();
void set_application_metrics(const ApplicationMetrics& metrics);
// Most recent 3,600 samples; use metrics_sink for durable full-run history.
std::vector<MetricsRecord> metrics_records_snapshot();
void clear_metrics_records();
// Atomic on the block's home: if the 64-bit word at offset equals expected, it is
// replaced by desired. Returns the previous value; the offset must be 8-byte aligned.
// Words are in native byte order, so all hosts must share one endianness.
std::uint64_t compare_exchange(BlockHandle, std::uint64_t offset,
                               std::uint64_t expected, std::uint64_t desired);

}
