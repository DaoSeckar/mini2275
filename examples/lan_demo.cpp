#include "pgaslite/bootstrap.hpp"
#include <iostream>
#include <stdexcept>
#include <string>

namespace {
unsigned number(const std::string& text, unsigned maximum) {
    if (text.empty() || text.find_first_not_of("0123456789") != std::string::npos)
        throw std::invalid_argument("expected an unsigned integer");
    const auto value = std::stoul(text);
    if (value == 0 || value > maximum) throw std::invalid_argument("number out of range");
    return static_cast<unsigned>(value);
}
}
int main(int argc, char** argv) {
    try {
        pgaslite::BootstrapConfig config;
        if (argc < 2 || (std::string(argv[1]) != "p0" && std::string(argv[1]) != "worker"))
            throw std::invalid_argument("Usage: pgaslite_lan_demo p0|worker --ip LAN_IP --membership-port PORT --data-port PORT [--count N | --bootstrap IP:PORT] [--local-test] [--timeout-ms N]");
        config.coordinator = std::string(argv[1]) == "p0";
        for (int i = 2; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--local-test") { config.allow_loopback = true; continue; }
            if (++i >= argc) throw std::invalid_argument("missing option value");
            const std::string value = argv[i];
            if (option == "--ip") config.lan_ip = value;
            else if (option == "--membership-port") config.membership_port = static_cast<std::uint16_t>(number(value, 65535));
            else if (option == "--data-port") config.data_port = static_cast<std::uint16_t>(number(value, 65535));
            else if (option == "--count") config.expected_processes = number(value, 64);
            else if (option == "--timeout-ms") config.startup_timeout = std::chrono::milliseconds(number(value, 300000));
            else if (option == "--bootstrap") {
                const auto colon = value.find(':');
                if (colon == std::string::npos) throw std::invalid_argument("bootstrap must be IPv4:port");
                config.bootstrap_ip = value.substr(0, colon);
                config.bootstrap_port = static_cast<std::uint16_t>(number(value.substr(colon + 1), 65535));
            } else throw std::invalid_argument("unknown option: " + option);
        }
        std::cout << "Starting " << (config.coordinator ? "p0" : "worker") << " at "
                  << config.lan_ip << ':' << config.membership_port << std::endl;
        pgaslite::LanBootstrap session(config);
        const auto result = session.start();
        const auto self = pgaslite::process_id();
        const auto initial_states = pgaslite::state_vector();
        if (initial_states.size() != result.runtime.peers.size())
            throw std::runtime_error("state vector size mismatch");
        for (std::size_t rank = 0; rank < initial_states.size(); ++rank) {
            const auto& entry = initial_states[rank];
            if (entry.rank != rank || entry.endpoint != result.runtime.peers[rank] ||
                entry.status != pgaslite::ProcessStatus::healthy || entry.failed_operations != 0)
                throw std::runtime_error("bootstrap peer observation mismatch");
        }
        std::cout << "RUNNING rank=" << self << " run=" << result.run_id
                  << " digest=" << result.roster_digest << std::endl;
        // Each owner initializes its own block; every process verifies all owners.
        const std::uint64_t pattern = 1000 + self;
        pgaslite::write(result.blocks[self], 0, &pattern, sizeof pattern);
        pgaslite::barrier();
        for (std::size_t rank = 0; rank < result.blocks.size(); ++rank) {
            std::uint64_t actual = 0;
            pgaslite::read(result.blocks[rank], 0, &actual, sizeof actual);
            const auto metadata = pgaslite::block_metadata(result.blocks[rank]);
            if (actual != 1000 + rank || metadata.home != rank || result.blocks[rank].id != rank + 1)
                throw std::runtime_error("owner pattern or index mismatch");
            // All processes concurrently increment a counter on every owner.
            for (int iteration = 0; iteration < 25; ++iteration) {
                std::uint64_t seen = 0;
                for (;;) {
                    const auto previous = pgaslite::compare_exchange(result.blocks[rank], 8, seen, seen + 1);
                    if (previous == seen) break;
                    seen = previous;
                }
            }
        }
        pgaslite::barrier();
        for (auto block : result.blocks) {
            std::uint64_t actual = 0;
            pgaslite::read(block, 8, &actual, sizeof actual);
            if (actual != 25 * result.blocks.size()) throw std::runtime_error("CAS counter mismatch");
        }
        for (auto block : result.blocks) {
            pgaslite::release_block(block);
            try { pgaslite::block_metadata(block); throw std::runtime_error("released handle survived"); }
            catch (const pgaslite::Error& e) { if (e.code() != pgaslite::ErrorCode::not_found) throw; }
        }
        pgaslite::finalize();
        for (const auto& entry : pgaslite::state_vector()) {
            if (entry.status != pgaslite::ProcessStatus::healthy || entry.failed_operations != 0)
                throw std::runtime_error("unexpected failed peer operation");
        }
        std::cout << "PASS rank=" << self << " owners=" << result.blocks.size() << std::endl;
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "LAN failure: " << error.what() << std::endl;
        return 1;
    }
}
