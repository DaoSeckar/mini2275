#include "pgaslite/pgas.hpp"

#include <cstdint>
#include <exception>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

std::uint16_t parse_port(const char* value) {
    const auto parsed = std::stoul(value);
    if (parsed == 0 || parsed > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(parsed);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 3) {
        std::cerr << "Usage: pgaslite_client <owner-host> <port>\n";
        return 2;
    }

    try {
        const pgaslite::Peer owner{argv[1], parse_port(argv[2])};
        pgaslite::Node client;
        client.start();

        const std::vector<std::uint8_t> update{0x10, 0x20, 0x30, 0x40};
        client.put(owner, "records", 16, update);
        const auto result = client.get(owner, "records", 16, update.size());

        std::cout << "Read " << result.size() << " bytes:";
        for (const auto byte : result) {
            std::cout << " 0x" << std::hex << std::setw(2) << std::setfill('0')
                      << static_cast<unsigned int>(byte);
        }
        std::cout << '\n';
        client.stop();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Client error: " << error.what() << '\n';
        return 1;
    }
}
