#include "pgaslite/pgas.hpp"

#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename Function>
void require_throws(Function function, const std::string& message) {
    try {
        function();
    } catch (const std::exception&) {
        return;
    }
    throw std::runtime_error(message);
}

void run_tests() {
    pgaslite::Node writer("127.0.0.1", 0);
    pgaslite::Node owner("127.0.0.1", 0);
    owner.create_region("shared", 32);
    owner.start();
    writer.start();

    const pgaslite::Peer peer{"127.0.0.1", owner.port()};
    const std::vector<std::uint8_t> input{0x10, 0x20, 0x30, 0x40};
    writer.put(peer, "shared", 7, input);
    const auto output = writer.get(peer, "shared", 7, input.size());
    require(output == input, "remote put/get did not preserve bytes");

    const auto zeros = writer.get(peer, "shared", 0, 3);
    require(zeros == std::vector<std::uint8_t>({0, 0, 0}),
            "new regions should be zero-initialized");

    require_throws(
        [&] { writer.get(peer, "missing", 0, 1); },
        "get from a missing region should fail");
    require_throws(
        [&] { writer.get(peer, "shared", 31, 2); },
        "out-of-bounds read should fail");
    require_throws(
        [&] { owner.create_region("shared", 1); },
        "duplicate region creation should fail");
    require_throws(
        [&] { writer.get(peer, "shared", 0, 0); },
        "zero-length transfers should fail");

    writer.stop();
    owner.stop();
}

}

int main() {
    try {
        run_tests();
        std::cout << "All pgaslite tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Test failure: " << error.what() << '\n';
        return 1;
    }
}
