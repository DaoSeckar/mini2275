#include "transport/client.hpp"

#include <cstdint>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>

namespace {

std::uint16_t parse_port(const char* value) {
    const auto parsed = std::stoul(value);
    if (parsed == 0 || parsed > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(parsed);
}

}

int main(int argc, char** argv) {
    if (argc < 3 || argc > 4) {
        std::cerr << "Usage: pgaslite_net_client <owner-host> <port> [offset]\n";
        return 2;
    }

    try {
        const std::string host = argv[1];
        const auto port = parse_port(argv[2]);
        const std::uint64_t offset = argc > 3 ? std::stoull(argv[3]) : 16;

        pgaslite::Client client;
        const std::string message = "hello from the client";
        client.put(host, port, "records", offset, message);
        const auto result = client.get(host, port, "records", offset, message.size());
        std::cout << "Read " << result.size() << " bytes at offset " << offset << ": "
                  << result << '\n';
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Client error: " << error.what() << '\n';
        return 1;
    }
}
