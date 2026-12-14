#include "pgaslite/pgaslite.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

void run_tests() {
    pgaslite::Config config;
    config.peers = {"127.0.0.1:48127"};
    config.bind_address = "127.0.0.1";
    config.metrics_interval = std::chrono::milliseconds(10);
    config.max_total_block_bytes = 64;
    pgaslite::initialize(config);

    const auto queue = pgaslite::register_queue("incoming", 100);
    pgaslite::update_queue_depth(queue, 20, 2);
    require(pgaslite::prioritize_incoming(), "20 percent queue occupancy should prioritize input");
    pgaslite::update_queue_depth(queue, 100, 10);
    const auto queues = pgaslite::queue_metrics_snapshot();
    require(queues.size() == 1 && queues[0].full_queue_events == 1 &&
            queues[0].threshold_crossings == 1 && queues[0].occupancy_percent == 100.0,
            "queue metrics should record threshold and full events");

    const auto blocks = pgaslite::register_blocks({
        {"metrics/a", 8, 0}, {"metrics/b", 16, 0}});
    std::uint64_t value = 42;
    pgaslite::write(blocks[0], 0, &value, sizeof value);
    value = 0;
    pgaslite::read(blocks[0], 0, &value, sizeof value);
    require(value == 42, "registered batch block should round-trip");
    const auto metrics = pgaslite::metrics_snapshot();
    require(metrics.local.reads == 1 && metrics.local.writes == 1 &&
            metrics.local.read_bytes == 8 && metrics.local.write_bytes == 8 &&
            metrics.local.read_p95_us >= 0 && metrics.local.write_p99_us >= 0,
            "local operation metrics should be populated");

    pgaslite::set_application_metrics(pgaslite::ApplicationMetrics{7, 3, 2, 1, 7, 4096, 10.0, 1000});
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    require(!pgaslite::metrics_records_snapshot().empty(), "metrics thread should emit records");

    pgaslite::release_block(blocks[1]);
    pgaslite::release_block(blocks[0]);
    pgaslite::finalize();

    config.max_total_block_bytes = 8;
    pgaslite::initialize(config);
    try {
        pgaslite::register_block("too-large", 16, 0);
        throw std::runtime_error("allocation budget should reject a block");
    } catch (const pgaslite::Error& error) {
        require(error.code() == pgaslite::ErrorCode::invalid, "budget failure should be invalid");
    }
    pgaslite::finalize();
}
}

int main() {
    try {
        run_tests();
        std::cout << "Metrics tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Metrics test failure: " << error.what() << '\n';
        return 1;
    }
}
