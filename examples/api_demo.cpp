// Two or more hosts, same peer list everywhere, a different <self> on each:
//   host A: pgaslite_api_demo 0 10.0.0.1:7600 10.0.0.2:7600
//   host B: pgaslite_api_demo 1 10.0.0.1:7600 10.0.0.2:7600
// Process 0 writes into a block homed on the last process; everyone reads it back.
#include "pgaslite/pgaslite.hpp"

#include <cstring>
#include <exception>
#include <iostream>
#include <string>

int main(int argc, char** argv) {
    if (argc < 3) {
        std::cerr << "Usage: pgaslite_api_demo <self> <host:port> [host:port ...]\n";
        return 2;
    }

    try {
        pgaslite::Config config;
        config.self = std::stoul(argv[1]);
        for (int i = 2; i < argc; ++i) {
            config.peers.emplace_back(argv[i]);
        }

        pgaslite::initialize(config);
        const auto self = pgaslite::process_id();
        const auto last = pgaslite::num_processes() - 1;
        std::cout << "process " << self << " of " << pgaslite::num_processes() << " is up\n";

        const auto block = pgaslite::register_block("greeting", 64, last);
        if (self == 0) {
            const std::string message = "hello from process 0";
            pgaslite::write(block, 0, message.data(), message.size());
        }
        pgaslite::barrier();

        char text[64] = {};
        pgaslite::read(block, 0, text, sizeof text - 1);
        std::cout << "process " << self << " read \"" << text << "\" from block homed on process "
                  << pgaslite::block_metadata(block).home << '\n';

        pgaslite::release_block(block);
        pgaslite::finalize();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Error: " << error.what() << '\n';
        return 1;
    }
}
