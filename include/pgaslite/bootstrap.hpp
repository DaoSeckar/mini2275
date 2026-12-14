#pragma once

#include "pgaslite/pgaslite.hpp"
#include <functional>
#include <limits>
#include <memory>

namespace pgaslite {

struct BootstrapConfig {
    bool coordinator = false; // Exactly one designated p0.
    std::string lan_ip;       // Explicit IPv4 bind and advertised address.
    std::uint16_t membership_port = 7400;
    std::uint16_t data_port = 7401;
    std::string bootstrap_ip; // Workers need only p0's address and port.
    std::uint16_t bootstrap_port = 7400;
    std::size_t expected_processes = 1; // p0 only, includes itself.
    std::size_t block_size = 4096;      // p0 only, one block per process.
    bool create_default_blocks = true;
    std::size_t max_total_block_bytes = std::numeric_limits<std::size_t>::max();
    std::string device_identifier;
    std::chrono::milliseconds metrics_interval{1000};
    std::function<void(const MetricsRecord&)> metrics_sink;
    std::chrono::milliseconds startup_timeout{120000};
    std::chrono::milliseconds rpc_timeout{5000};
    bool allow_loopback = false;       // Explicit local-test opt-in.
    // Optional progress notification, once after admission, before roster freeze.
    // Runs on the start() caller; keep it short. Throwing aborts this startup.
    // PGAS is not initialized yet, so the callback must not call runtime APIs.
    std::function<void(std::size_t)> on_registered;
};

struct BootstrapResult {
    std::string run_id;
    std::string roster_digest;
    Config runtime; // Numeric rank order; self is p0-assigned.
    std::vector<BlockHandle> blocks; // blocks[rank] is owned by that rank.
};

// One session per OS process. start() initializes PGAS, waits for the fixed
// roster and ready gate, and collectively registers one block per process.
// Keep this object alive through collective finalize(). Destruction stops only
// the membership listener. Failures require restarting the whole experiment.
class LanBootstrap {
public:
    explicit LanBootstrap(BootstrapConfig config);
    ~LanBootstrap();
    LanBootstrap(const LanBootstrap&) = delete;
    LanBootstrap& operator=(const LanBootstrap&) = delete;
    BootstrapResult start();
private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};
}
