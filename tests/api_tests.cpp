#include "pgaslite/pgaslite.hpp"

#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdint>
#include <cstring>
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
void require_error(Function function, pgaslite::ErrorCode expected, const std::string& message) {
    try {
        function();
    } catch (const pgaslite::Error& error) {
        require(error.code() == expected, message + " (wrong code: " + error.what() + ")");
        return;
    }
    throw std::runtime_error(message + " (no exception)");
}

pgaslite::Config config_for(std::size_t self, std::size_t processes, std::uint16_t base_port) {
    pgaslite::Config config;
    config.bind_address = "127.0.0.1";
    config.self = self;
    for (std::size_t i = 0; i < processes; ++i) {
        config.peers.push_back("127.0.0.1:" + std::to_string(base_port + i));
    }
    config.barrier_timeout = std::chrono::seconds(10);
    return config;
}

void test_config_validation() {
    pgaslite::Config config = config_for(0, 1, 1);
    config.strategy = pgaslite::Strategy::primary_backup;
    require_error([&] { pgaslite::initialize(config); },
                  pgaslite::ErrorCode::unsupported, "unimplemented strategy");

    config = config_for(2, 2, 1);
    require_error([&] { pgaslite::initialize(config); },
                  pgaslite::ErrorCode::invalid, "self out of range");

    config = config_for(0, 1, 1);
    config.peers = {"::1:7000"};
    require_error([&] { pgaslite::initialize(config); },
                  pgaslite::ErrorCode::invalid, "unbracketed IPv6 peer");

    require_error([] { pgaslite::process_id(); },
                  pgaslite::ErrorCode::invalid, "API used before initialize");
    pgaslite::finalize();
}

// Runs in each of the forked processes.
void run_process(std::size_t self, std::size_t processes, std::uint16_t base_port) {
    pgaslite::initialize(config_for(self, processes, base_port));
    require(pgaslite::process_id() == self, "process_id");
    require(pgaslite::num_processes() == processes, "num_processes");

    // Every process writes its own slot of one shared block.
    const std::size_t home = 1 % processes;
    const auto shared = pgaslite::register_block("shared", 8 * processes, home);
    const auto meta = pgaslite::block_metadata(shared);
    require(meta.size == 8 * processes && meta.home == home, "metadata size and home");
    require(meta.replicas == std::vector<std::size_t>{home}, "baseline has one replica");

    const std::uint64_t mine = 1000 + self;
    pgaslite::write(shared, 8 * self, &mine, sizeof mine);
    pgaslite::barrier();
    for (std::size_t i = 0; i < processes; ++i) {
        std::uint64_t value = 0;
        pgaslite::read(shared, 8 * i, &value, sizeof value);
        require(value == 1000 + i, "slot written by process " + std::to_string(i));
    }

    // Default placement must agree everywhere.
    const auto hashed = pgaslite::register_block("hashed", 16);
    require(pgaslite::block_metadata(hashed).home < processes, "hashed home in range");
    if (self == 0) {
        pgaslite::write(hashed, 4, "abc", 3);
    }
    pgaslite::barrier();
    char text[3] = {};
    pgaslite::read(hashed, 4, text, sizeof text);
    require(std::memcmp(text, "abc", 3) == 0, "write from process 0 visible everywhere");

    // Registering the same block again returns the same handle.
    require(pgaslite::register_block("hashed", 16).id == hashed.id, "idempotent register");
    require_error([] { pgaslite::register_block("hashed", 32); },
                  pgaslite::ErrorCode::invalid, "register with a different size");

    // A payload larger than gRPC's default 4 MiB message limit, homed on the last process.
    const std::size_t big_size = 5 * 1024 * 1024;
    const auto big = pgaslite::register_block("big", big_size, processes - 1);
    if (self == 0) {
        std::vector<std::uint8_t> payload(big_size);
        for (std::size_t i = 0; i < big_size; ++i) {
            payload[i] = static_cast<std::uint8_t>(i * 31);
        }
        pgaslite::write(big, 0, payload.data(), payload.size());
    }
    pgaslite::barrier();
    std::vector<std::uint8_t> received(big_size);
    pgaslite::read(big, 0, received.data(), received.size());
    for (std::size_t i = 0; i < big_size; i += 4099) {
        require(received[i] == static_cast<std::uint8_t>(i * 31), "large payload content");
    }

    std::uint8_t byte = 0;
    require_error([&] { pgaslite::read(shared, 8 * processes, &byte, 1); },
                  pgaslite::ErrorCode::out_of_range, "read past the end");
    require_error([&] { pgaslite::write(shared, 8 * processes - 1, "ab", 2); },
                  pgaslite::ErrorCode::out_of_range, "write past the end");
    pgaslite::read(shared, 8 * processes, nullptr, 0);

    pgaslite::release_block(big);
    require_error([&] { pgaslite::read(big, 0, &byte, 1); },
                  pgaslite::ErrorCode::not_found, "released handle");

    pgaslite::finalize();
    require_error([] { pgaslite::num_processes(); },
                  pgaslite::ErrorCode::invalid, "API used after finalize");
}

// Forks one OS process per PGAS process; returns true if all of them succeed.
bool run_group(std::size_t processes, std::uint16_t base_port) {
    std::vector<pid_t> children;
    for (std::size_t self = 0; self < processes; ++self) {
        const pid_t pid = fork();
        if (pid < 0) {
            throw std::runtime_error("fork failed");
        }
        if (pid == 0) {
            int code = 0;
            try {
                run_process(self, processes, base_port);
            } catch (const std::exception& error) {
                std::cerr << "process " << self << '/' << processes << " failed: " << error.what() << '\n';
                code = 1;
            }
            _exit(code);
        }
        children.push_back(pid);
    }
    bool ok = true;
    for (const auto pid : children) {
        int status = 0;
        waitpid(pid, &status, 0);
        ok = ok && WIFEXITED(status) && WEXITSTATUS(status) == 0;
    }
    return ok;
}

}

int main() {
    // gRPC must not be initialized in this process before forking.
    const auto base_port = static_cast<std::uint16_t>(20000 + getpid() % 20000);
    if (!run_group(1, base_port) || !run_group(3, static_cast<std::uint16_t>(base_port + 10))) {
        std::cerr << "pgaslite API tests failed\n";
        return 1;
    }
    try {
        test_config_validation();
    } catch (const std::exception& error) {
        std::cerr << "pgaslite API tests failed: " << error.what() << '\n';
        return 1;
    }
    std::cout << "pgaslite API tests passed\n";
    return 0;
}
