#pragma once

#include "pgaslite/pgaslite.hpp"

#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace test_support {

inline void require(bool condition, const std::string& message) {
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

inline pgaslite::Config config_for(std::size_t self, std::size_t processes, std::uint16_t base_port) {
    pgaslite::Config config;
    config.bind_address = "127.0.0.1";
    config.self = self;
    for (std::size_t i = 0; i < processes; ++i) {
        config.peers.push_back("127.0.0.1:" + std::to_string(base_port + i));
    }
    config.barrier_timeout = std::chrono::seconds(10);
    return config;
}

// Forks one OS process per PGAS process and runs body(self) in each; returns true
// if all of them succeed. gRPC must not be initialized in the calling process.
inline bool run_group(std::size_t processes, const std::string& label,
                      const std::function<void(std::size_t self)>& body) {
    // Children inherit unflushed stdio buffers and would print them again.
    std::cout.flush();
    std::cerr.flush();
    std::vector<pid_t> children;
    for (std::size_t self = 0; self < processes; ++self) {
        const pid_t pid = fork();
        if (pid < 0) {
            throw std::runtime_error("fork failed");
        }
        if (pid == 0) {
            int code = 0;
            try {
                body(self);
            } catch (const std::exception& error) {
                std::cerr << label << ": process " << self << '/' << processes
                          << " failed: " << error.what() << '\n';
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

inline std::uint16_t base_port() {
    return static_cast<std::uint16_t>(20000 + getpid() % 20000);
}

}
