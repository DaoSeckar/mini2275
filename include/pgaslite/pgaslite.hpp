#pragma once

#include "pgaslite/process_state.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace pgaslite {

enum class Strategy { baseline, primary_backup, quorum, full_replication };
enum class AccessMode { grpc_only, shared_memory };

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

    // Mode B only. Empty nodes = host part of each peers[i] entry.
    std::vector<std::string> nodes;   // node of each peer; same-node processes share segments
    std::string job = "pgl";          // segment name prefix (macOS name limit is 31 chars)
    std::size_t segment_size = 64u << 20;   // bytes per process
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
// Collective: no process may use the block afterwards.
void release_block(BlockHandle);
BlockMetadata block_metadata(BlockHandle);

void read(BlockHandle, std::uint64_t offset, void* dst, std::size_t n);
void write(BlockHandle, std::uint64_t offset, const void* src, std::size_t n);
// Atomic on the block's home: if the 64-bit word at offset equals expected, it is
// replaced by desired. Returns the previous value; the offset must be 8-byte aligned.
// Words are in native byte order, so all hosts must share one endianness.
std::uint64_t compare_exchange(BlockHandle, std::uint64_t offset,
                               std::uint64_t expected, std::uint64_t desired);

}
