#include "pgaslite/pgas.hpp"

#include <chrono>
#include <csignal>
#include <cstdint>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

namespace {

volatile std::sig_atomic_t keep_running = 1;

void handle_signal(int) {
    keep_running = 0;
}

std::uint16_t parse_port(const char* value) {
    const auto parsed = std::stoul(value);
    if (parsed == 0 || parsed > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(parsed);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 3) {
        std::cerr << "Usage: pgaslite_owner [bind-address] [port]\n";
        return 2;
    }

    try {
        const std::string bind_address = argc > 1 ? argv[1] : "127.0.0.1";
        const auto port = argc > 2 ? parse_port(argv[2]) : 7400;

        pgaslite::Node owner(bind_address, port);
        owner.create_region("records", 1024);
        owner.start();

        std::cout << "Region 'records' ready at " << bind_address << ':'
                  << owner.port() << ". Press Ctrl+C to stop." << std::endl;
        std::signal(SIGINT, handle_signal);
        std::signal(SIGTERM, handle_signal);
        while (keep_running) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        owner.stop();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Owner error: " << error.what() << '\n';
        return 1;
    }
}
